package raft

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
)

func TestSmoveSingleBatch(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	src := "0-src"
	dst := "0-dst"
	if _, err := sadd(bitdb, kvdb, []string{"sadd", src, "m1", "m2"}); err != nil {
		t.Fatalf("sadd: %v", err)
	}

	moved, err := smove(bitdb, kvdb, []string{"smove", src, dst, "m1"})
	if err != nil || moved != 1 {
		t.Fatalf("smove = (%d, %v)", moved, err)
	}

	if _, err := kvdb.lookup([]byte(src + ":s:m1")); err != pebble.ErrNotFound {
		t.Fatal("member should be removed from source")
	}
	if _, err := kvdb.lookup([]byte(dst + ":s:m1")); err != nil {
		t.Fatal("member should exist in destination")
	}

	members, err := smembers(bitdb, kvdb, []string{"smembers", src})
	if err != nil || len(members) != 1 || members[0] != "m2" {
		t.Fatalf("source members = %#v, err=%v", members, err)
	}
}

func TestSpopSingleBatch(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-set"
	if _, err := sadd(bitdb, kvdb, []string{"sadd", key, "a", "b", "c"}); err != nil {
		t.Fatalf("sadd: %v", err)
	}

	val, err := spop(bitdb, kvdb, []string{"spop", key, "2"})
	if err != nil {
		t.Fatalf("spop: %v", err)
	}
	picked, ok := val.([]string)
	if !ok || len(picked) != 2 {
		t.Fatalf("spop returned %#v", val)
	}

	remaining, err := smembers(bitdb, kvdb, []string{"smembers", key})
	if err != nil || len(remaining) != 1 {
		t.Fatalf("remaining = %#v, err=%v", remaining, err)
	}
}
