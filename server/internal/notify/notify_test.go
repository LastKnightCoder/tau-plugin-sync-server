package notify

import "testing"

func TestSlowSubscribersAreRemovedWithoutBlockingOtherNamespaces(t *testing.T) {
	hub := NewMemoryHub(1)
	slow := hub.Subscribe("a")
	fast := hub.Subscribe("b")
	defer fast.Close()
	for n := 0; n < 1000; n++ {
		hub.Publish("a", Signal{Seq: int64(n)})
	}
	hub.Publish("b", Signal{Seq: 2000})
	if actual := <-fast.Events; actual.Seq != 2000 {
		t.Fatal("unrelated subscriber missed change")
	}
	<-slow.Events
	if _, ok := <-slow.Events; ok {
		t.Fatal("slow subscriber was not disconnected")
	}
	slow.Close()
	slow.Close()
	hub.Close()
	hub.Close()
	if _, ok := <-fast.Events; ok {
		t.Fatal("shutdown retained subscription")
	}
}
