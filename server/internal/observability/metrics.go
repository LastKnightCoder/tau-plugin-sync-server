package observability

import "sync/atomic"

type Metrics struct {
	Connections atomic.Int64
	Requests    atomic.Uint64
	Errors      atomic.Uint64
	Uploaded    atomic.Uint64
	Downloaded  atomic.Uint64
}

func (m *Metrics) Snapshot() map[string]any {
	return map[string]any{"connections": m.Connections.Load(), "requests": m.Requests.Load(), "errors": m.Errors.Load(), "uploadedBytes": m.Uploaded.Load(), "downloadedBytes": m.Downloaded.Load()}
}
