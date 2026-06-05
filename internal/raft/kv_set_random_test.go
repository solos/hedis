package raft

import (
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
)

func seedSetRandomTests(t *testing.T) {
	t.Helper()
	rand.Seed(42)
}

func addSetMembers(t *testing.T, bitdb *sync.Map, kvdb *pebbledb, key string, members ...string) {
	t.Helper()
	args := append([]string{"sadd", key}, members...)
	if _, err := sadd(bitdb, kvdb, args); err != nil {
		t.Fatalf("sadd: %v", err)
	}
}

func TestSpopReturnsRandomMember(t *testing.T) {
	seen := make(map[string]struct{})
	for trial := 0; trial < 30; trial++ {
		bitdb := &sync.Map{}
		kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatalf("createDB: %v", err)
		}
		key := "0-set"
		addSetMembers(t, bitdb, kvdb, key, "a", "b", "c")

		val, err := spop(bitdb, kvdb, []string{"spop", key})
		kvdb.close()
		if err != nil {
			t.Fatalf("spop trial %d: %v", trial, err)
		}
		member, ok := val.(string)
		if !ok || member == "" {
			t.Fatalf("spop trial %d returned %#v", trial, val)
		}
		seen[member] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("spop returned only one member across trials: %#v", seen)
	}
}

func TestSpopCountReturnsDistinctMembers(t *testing.T) {
	seedSetRandomTests(t)

	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-set"
	addSetMembers(t, bitdb, kvdb, key, "a", "b", "c", "d")

	val, err := spop(bitdb, kvdb, []string{"spop", key, "3"})
	if err != nil {
		t.Fatalf("spop: %v", err)
	}
	picked, ok := val.([]string)
	if !ok || len(picked) != 3 {
		t.Fatalf("spop count=3 returned %#v", val)
	}
	seen := make(map[string]struct{}, len(picked))
	for _, m := range picked {
		if _, dup := seen[m]; dup {
			t.Fatalf("spop returned duplicate member %q: %#v", m, picked)
		}
		seen[m] = struct{}{}
	}

	remaining, err := smembers(bitdb, kvdb, []string{"smembers", key})
	if err != nil {
		t.Fatalf("smembers: %v", err)
	}
	if len(remaining) != 1 {
		t.Fatalf("remaining members = %#v, want one left", remaining)
	}
}

func TestSrandmemberNegativeCountAllowsDuplicates(t *testing.T) {
	seedSetRandomTests(t)

	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-set"
	addSetMembers(t, bitdb, kvdb, key, "only")

	val, err := srandmember(bitdb, kvdb, []string{"srandmember", key, "-5"})
	if err != nil {
		t.Fatalf("srandmember: %v", err)
	}
	picked, ok := val.([]string)
	if !ok || len(picked) != 5 {
		t.Fatalf("srandmember -5 returned %#v", val)
	}
	for _, m := range picked {
		if m != "only" {
			t.Fatalf("unexpected member %q in %#v", m, picked)
		}
	}
}

func TestSrandmemberPositiveCountDistinct(t *testing.T) {
	seedSetRandomTests(t)

	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-set"
	addSetMembers(t, bitdb, kvdb, key, "a", "b", "c", "d")

	val, err := srandmember(bitdb, kvdb, []string{"srandmember", key, "3"})
	if err != nil {
		t.Fatalf("srandmember: %v", err)
	}
	picked, ok := val.([]string)
	if !ok || len(picked) != 3 {
		t.Fatalf("srandmember 3 returned %#v", val)
	}
	seen := make(map[string]struct{}, len(picked))
	for _, m := range picked {
		if _, dup := seen[m]; dup {
			t.Fatalf("srandmember returned duplicate member %q: %#v", m, picked)
		}
		seen[m] = struct{}{}
	}
}
