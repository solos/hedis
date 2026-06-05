package raft

import "sync"

var bzpopWaiters = &bzpopWaitTable{}

type bzpopWaitTable struct {
	mu    sync.Mutex
	byKey map[string]map[chan struct{}]struct{}
}

func (t *bzpopWaitTable) register(keys []string) (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	t.mu.Lock()
	if t.byKey == nil {
		t.byKey = make(map[string]map[chan struct{}]struct{})
	}
	for _, key := range keys {
		if t.byKey[key] == nil {
			t.byKey[key] = make(map[chan struct{}]struct{})
		}
		t.byKey[key][ch] = struct{}{}
	}
	t.mu.Unlock()

	unregister := func() {
		t.mu.Lock()
		for _, key := range keys {
			if waiters, ok := t.byKey[key]; ok {
				delete(waiters, ch)
				if len(waiters) == 0 {
					delete(t.byKey, key)
				}
			}
		}
		t.mu.Unlock()
	}
	return ch, unregister
}

func (t *bzpopWaitTable) notify(key string) {
	t.mu.Lock()
	waiters := t.byKey[key]
	chans := make([]chan struct{}, 0, len(waiters))
	for ch := range waiters {
		chans = append(chans, ch)
	}
	t.mu.Unlock()

	for _, ch := range chans {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// NotifyBZPopWaiters wakes local BZPOP waiters blocked on the given zset key.
func NotifyBZPopWaiters(key string) {
	if key != "" {
		bzpopWaiters.notify(key)
	}
}
