package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func setupTestKV(t *testing.T) (*sync.Map, *pebbledb) {
	t.Helper()
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	return bitdb, kvdb
}

func TestExistsAndType(t *testing.T) {
	bitdb, kvdb := setupTestKV(t)

	if n, err := exists(bitdb, kvdb, []string{"exists", "missing"}); err != nil || n != 0 {
		t.Fatalf("exists missing = (%d, %v)", n, err)
	}
	typ, err := keytype(bitdb, kvdb, []string{"type", "missing"})
	if err != nil || typ != "none" {
		t.Fatalf("type missing = (%q, %v)", typ, err)
	}

	if err := writeStringKey(bitdb, kvdb, "k", "42", 0); err != nil {
		t.Fatal(err)
	}
	if n, err := exists(bitdb, kvdb, []string{"exists", "k", "missing"}); err != nil || n != 1 {
		t.Fatalf("exists string = (%d, %v)", n, err)
	}
	typ, err = keytype(bitdb, kvdb, []string{"type", "k"})
	if err != nil || typ != "string" {
		t.Fatalf("type string = (%q, %v)", typ, err)
	}

	if _, err := hset(bitdb, kvdb, []string{"hset", "h", "f", "v"}); err != nil {
		t.Fatal(err)
	}
	typ, err = keytype(bitdb, kvdb, []string{"type", "h"})
	if err != nil || typ != "hash" {
		t.Fatalf("type hash = (%q, %v)", typ, err)
	}

	if _, err := lpush(bitdb, kvdb, []string{"lpush", "l", "a"}); err != nil {
		t.Fatal(err)
	}
	typ, err = keytype(bitdb, kvdb, []string{"type", "l"})
	if err != nil || typ != "list" {
		t.Fatalf("type list = (%q, %v)", typ, err)
	}

	if _, err := sadd(bitdb, kvdb, []string{"sadd", "s", "m"}); err != nil {
		t.Fatal(err)
	}
	typ, err = keytype(bitdb, kvdb, []string{"type", "s"})
	if err != nil || typ != "set" {
		t.Fatalf("type set = (%q, %v)", typ, err)
	}

	if _, err := zadd(bitdb, kvdb, []string{"zadd", "z", "1", "m"}); err != nil {
		t.Fatal(err)
	}
	typ, err = keytype(bitdb, kvdb, []string{"type", "z"})
	if err != nil || typ != "zset" {
		t.Fatalf("type zset = (%q, %v)", typ, err)
	}
}

func TestDecrDecrby(t *testing.T) {
	bitdb, kvdb := setupTestKV(t)

	if n, err := decr(bitdb, kvdb, []string{"decr", "n"}); err != nil || n != -1 {
		t.Fatalf("decr new key = (%d, %v)", n, err)
	}
	if n, err := decrby(bitdb, kvdb, []string{"decrby", "n", "3"}); err != nil || n != -4 {
		t.Fatalf("decrby = (%d, %v)", n, err)
	}
	if n, err := incr(bitdb, kvdb, []string{"incr", "n"}); err != nil || n != -3 {
		t.Fatalf("incr after decr = (%d, %v)", n, err)
	}

	if _, err := hset(bitdb, kvdb, []string{"hset", "h", "f", "v"}); err != nil {
		t.Fatal(err)
	}
	if _, err := decr(bitdb, kvdb, []string{"decr", "h"}); err == nil {
		t.Fatal("expected WRONGTYPE for decr on hash")
	}
}

func TestLLen(t *testing.T) {
	bitdb, kvdb := setupTestKV(t)

	if n, err := llen(bitdb, kvdb, []string{"llen", "missing"}); err != nil || n != 0 {
		t.Fatalf("llen missing = (%d, %v)", n, err)
	}
	if _, err := lpush(bitdb, kvdb, []string{"lpush", "l", "a", "b", "c"}); err != nil {
		t.Fatal(err)
	}
	if n, err := llen(bitdb, kvdb, []string{"llen", "l"}); err != nil || n != 3 {
		t.Fatalf("llen = (%d, %v)", n, err)
	}
	if err := writeStringKey(bitdb, kvdb, "s", "v", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := llen(bitdb, kvdb, []string{"llen", "s"}); err == nil {
		t.Fatal("expected WRONGTYPE for llen on string")
	}
}
