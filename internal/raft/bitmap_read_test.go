package raft

import (
	"sync"
	"testing"
)

func TestGetbitsMissingKeyReturnsZeros(t *testing.T) {
	bm := &sync.Map{}
	arr, err := getbits(bm, []string{"getbits", "missing", "1", "2", "3"})
	if err != nil {
		t.Fatalf("getbits: %v", err)
	}
	if len(arr) != 3 {
		t.Fatalf("getbits returned %#v, want three zeros", arr)
	}
	for i, v := range arr {
		if v != 0 {
			t.Fatalf("getbits[%d] = %d, want 0", i, v)
		}
	}
}

func TestBitofindexesMissingKeyReturnsNegativeOnes(t *testing.T) {
	bm := &sync.Map{}
	arr, err := bitofindexes(bm, []string{"bitofindexes", "missing", "1", "2"})
	if err != nil {
		t.Fatalf("bitofindexes: %v", err)
	}
	if len(arr) != 2 {
		t.Fatalf("bitofindexes returned %#v", arr)
	}
	for i, v := range arr {
		if v != -1 {
			t.Fatalf("bitofindexes[%d] = %d, want -1", i, v)
		}
	}
}

func TestBitindexesofMissingKeyReturnsNegativeOnes(t *testing.T) {
	bm := &sync.Map{}
	arr, err := bitindexesof(bm, []string{"bitindexesof", "missing", "10", "20"})
	if err != nil {
		t.Fatalf("bitindexesof: %v", err)
	}
	if len(arr) != 2 {
		t.Fatalf("bitindexesof returned %#v", arr)
	}
	for i, v := range arr {
		if v != -1 {
			t.Fatalf("bitindexesof[%d] = %d, want -1", i, v)
		}
	}
}

func TestBitcountMissingKeyReturnsZero(t *testing.T) {
	bm := &sync.Map{}
	count, err := bitcount(bm, []string{"bitcount", "missing"})
	if err != nil {
		t.Fatalf("bitcount: %v", err)
	}
	if count != 0 {
		t.Fatalf("bitcount on missing key = %d, want 0", count)
	}
}

func TestValidDBIndex(t *testing.T) {
	if !validDBIndex(0) || !validDBIndex(15) {
		t.Fatal("expected 0 and 15 to be valid DB indices")
	}
	if validDBIndex(-1) || validDBIndex(16) || validDBIndex(256) {
		t.Fatal("expected out-of-range DB indices to be invalid")
	}
}
