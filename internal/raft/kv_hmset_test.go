package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func TestHmsetWritesMultipleFields(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-hash"
	added, err := hset(bitdb, kvdb, []string{"hmset", key, "f1", "v1", "f2", "v2"})
	if err != nil {
		t.Fatalf("hmset: %v", err)
	}
	if added != 2 {
		t.Fatalf("hmset added %d fields, want 2", added)
	}

	v1, err := hget(bitdb, kvdb, []string{"hget", key, "f1"})
	if err != nil || v1 != "v1" {
		t.Fatalf("hget f1 = %#v, err=%v", v1, err)
	}
	v2, err := hget(bitdb, kvdb, []string{"hget", key, "f2"})
	if err != nil || v2 != "v2" {
		t.Fatalf("hget f2 = %#v, err=%v", v2, err)
	}
}
