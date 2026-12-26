package notify

import "sync"

type Signal struct{ Seq int64 }
type Subscription struct {
	Events <-chan Signal
	Close  func()
}
type Notifier interface {
	Subscribe(namespace string) Subscription
	Publish(namespace string, signal Signal)
	Close()
}
type MemoryHub struct {
	mu     sync.Mutex
	spaces map[string]map[chan Signal]bool
	closed bool
}

func NewMemoryHub() *MemoryHub {
	return &MemoryHub{spaces: map[string]map[chan Signal]bool{}}
}
func (h *MemoryHub) Subscribe(namespace string) Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()
	channel := make(chan Signal, 1)
	if h.closed {
		close(channel)
		return Subscription{channel, func() {}}
	}
	if h.spaces[namespace] == nil {
		h.spaces[namespace] = map[chan Signal]bool{}
	}
	h.spaces[namespace][channel] = true
	return Subscription{channel, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.spaces[namespace][channel] {
			delete(h.spaces[namespace], channel)
			close(channel)
			if len(h.spaces[namespace]) == 0 {
				delete(h.spaces, namespace)
			}
		}
	}}
}
func (h *MemoryHub) Publish(namespace string, signal Signal) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for channel := range h.spaces[namespace] {
		// Only publishers fill the single slot, and all publishers hold the lock.
		latest := signal
		select {
		case queued := <-channel:
			if queued.Seq > latest.Seq {
				latest = queued
			}
		default:
		}
		channel <- latest
	}
}
func (h *MemoryHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for _, channels := range h.spaces {
		for channel := range channels {
			close(channel)
		}
	}
	h.spaces = map[string]map[chan Signal]bool{}
}
