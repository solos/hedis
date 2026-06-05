package raft

import "testing"

func TestIncrInt64StringOverflow(t *testing.T) {
	_, err := incrInt64String([]byte("9223372036854775807"), 1)
	if err == nil {
		t.Fatal("expected overflow error for INCR at MaxInt64")
	}
	_, err = incrInt64String([]byte("-9223372036854775808"), -1)
	if err == nil {
		t.Fatal("expected overflow error for decrement at MinInt64")
	}
	val, err := incrInt64String([]byte("10"), 5)
	if err != nil || val != 15 {
		t.Fatalf("incrInt64String(10, 5) = (%d, %v)", val, err)
	}
}
