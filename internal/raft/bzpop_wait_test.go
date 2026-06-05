package raft

import (
	"testing"
	"time"
)

func TestBZPopWaitersWakeOnNotify(t *testing.T) {
	table := &bzpopWaitTable{}
	ch, unregister := table.register([]string{"0-zset"})
	defer unregister()

	done := make(chan struct{})
	go func() {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Error("waiter not notified in time")
		}
		close(done)
	}()

	table.notify("0-zset")
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("notify handler did not complete")
	}
}
