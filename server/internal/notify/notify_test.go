package notify

import "testing"

func TestBurstRetainsLatestSignalWithoutDisconnectingSubscribers(t *testing.T) {
	hub := NewMemoryHub()
	slow := hub.Subscribe("a")
	fast := hub.Subscribe("b")
	defer fast.Close()
	for n := 0; n < 1000; n++ {
		hub.Publish("a", Signal{Seq: int64(n)})
	}
	// A later publisher can arrive with an older commit sequence.
	hub.Publish("a", Signal{Seq: 57})
	hub.Publish("b", Signal{Seq: 2000})
	if actual := <-fast.Events; actual.Seq != 2000 {
		t.Fatal("unrelated subscriber missed change")
	}
	if actual, ok := <-slow.Events; !ok || actual.Seq != 999 {
		t.Fatalf("expected latest signal after burst, got %v (open %v)", actual, ok)
	}
	hub.Publish("a", Signal{Seq: 1001})
	if actual, ok := <-slow.Events; !ok || actual.Seq != 1001 {
		t.Fatalf("expected next signal on same subscription, got %v (open %v)", actual, ok)
	}
	slow.Close()
	slow.Close()
	hub.Close()
	hub.Close()
	if _, ok := <-fast.Events; ok {
		t.Fatal("shutdown retained subscription")
	}
}
