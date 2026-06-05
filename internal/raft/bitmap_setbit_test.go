package raft

import (
	"sync"
	"testing"
)

func TestSetbitReturnsPreviousValue(t *testing.T) {
	bm := &sync.Map{}
	key := "0-bm"

	prev, err := setbit(bm, []string{"setbit", key, "10", "1"})
	if err != nil || prev != 0 {
		t.Fatalf("first setbit prev=%d err=%v, want 0", prev, err)
	}

	prev, err = setbit(bm, []string{"setbit", key, "10", "1"})
	if err != nil || prev != 1 {
		t.Fatalf("second setbit prev=%d err=%v, want 1", prev, err)
	}

	prev, err = setbit(bm, []string{"setbit", key, "10", "0"})
	if err != nil || prev != 1 {
		t.Fatalf("clear setbit prev=%d err=%v, want 1", prev, err)
	}
}

func TestSetbitArityErrors(t *testing.T) {
	bm := &sync.Map{}

	_, err := setbit(bm, []string{"setbit", "k"})
	if err == nil {
		t.Fatal("expected arity error for SETBIT key")
	}
	_, err = setbit(bm, []string{"setbit", "k", "0"})
	if err == nil {
		t.Fatal("expected arity error for SETBIT key 0")
	}
}
