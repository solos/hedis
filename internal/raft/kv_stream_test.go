package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func setupStreamTestKV(t *testing.T) (*sync.Map, *pebbledb) {
	t.Helper()
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	return bitdb, kvdb
}

func addStreamEntry(t *testing.T, bitdb *sync.Map, kvdb *pebbledb, key, id, field, value string) {
	t.Helper()
	if _, err := xadd(bitdb, kvdb, []string{"xadd", key, id, field, value}); err != nil {
		t.Fatalf("xadd: %v", err)
	}
}

func TestStreamReadCommands(t *testing.T) {
	bitdb, kvdb := setupStreamTestKV(t)
	key := "0\x1es"

	addStreamEntry(t, bitdb, kvdb, key, "1-0", "f1", "v1")
	addStreamEntry(t, bitdb, kvdb, key, "2-0", "f2", "v2")

	n, err := xlen(bitdb, kvdb, []string{"xlen", key})
	if err != nil || n != 2 {
		t.Fatalf("xlen = (%d, %v)", n, err)
	}

	msgs, err := xrange(bitdb, kvdb, []string{"xrange", key, "-", "+"})
	if err != nil || len(msgs) != 2 {
		t.Fatalf("xrange all = (%d, %v)", len(msgs), err)
	}
	if msgs[0].ID != "1-0" || msgs[0].Fields[0] != "f1" || msgs[0].Fields[1] != "v1" {
		t.Fatalf("first entry = %+v", msgs[0])
	}

	msgs, err = xrange(bitdb, kvdb, []string{"xrange", key, "1-0", "1-0"})
	if err != nil || len(msgs) != 1 || msgs[0].ID != "1-0" {
		t.Fatalf("xrange single = %+v err=%v", msgs, err)
	}

	reply, err := xread(bitdb, kvdb, []string{"xread", "STREAMS", key, "0"})
	if err != nil || len(reply) != 1 || len(reply[0].Messages) != 2 {
		t.Fatalf("xread from 0 = %+v err=%v", reply, err)
	}

	reply, err = xread(bitdb, kvdb, []string{"xread", "STREAMS", key, "1-0"})
	if err != nil || len(reply) != 1 || len(reply[0].Messages) != 1 || reply[0].Messages[0].ID != "2-0" {
		t.Fatalf("xread after 1-0 = %+v err=%v", reply, err)
	}

	reply, err = xread(bitdb, kvdb, []string{"xread", "COUNT", "1", "STREAMS", key, "0"})
	if err != nil || len(reply) != 1 || len(reply[0].Messages) != 1 {
		t.Fatalf("xread count = %+v err=%v", reply, err)
	}

	if err := writeStringKey(bitdb, kvdb, "0\x1ewrong", "s", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := xlen(bitdb, kvdb, []string{"xlen", "0\x1ewrong"}); err == nil {
		t.Fatal("expected WRONGTYPE on string key")
	}
}

func TestStreamMissingKey(t *testing.T) {
	bitdb, kvdb := setupStreamTestKV(t)
	key := "0\x1emissing"

	n, err := xlen(bitdb, kvdb, []string{"xlen", key})
	if err != nil || n != 0 {
		t.Fatalf("xlen missing = (%d, %v)", n, err)
	}
	msgs, err := xrange(bitdb, kvdb, []string{"xrange", key, "-", "+"})
	if err != nil || len(msgs) != 0 {
		t.Fatalf("xrange missing = (%d, %v)", len(msgs), err)
	}
}
