package raft

import (
	"testing"

	"github.com/RoaringBitmap/roaring/roaring64"
)

func TestBitNotCountMinusOneReturnsXorCardinality(t *testing.T) {
	rb := roaring64.BitmapOf(1, 2, 3)
	notRb := roaring64.BitmapOf(2, 3, 4)

	results := bitNot(rb, notRb, -1)
	if len(results) != 1 || results[0] != 1 {
		t.Fatalf("bitNot count=-1 = %v, want [1]", results)
	}
}
