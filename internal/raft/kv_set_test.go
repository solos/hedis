package raft

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
)

func TestSetkeyClearsCompositeSubkeys(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	batch.Set([]byte(key+":-1"), []byte("listitem"), nil)
	batch.Set([]byte(key+":x:meta"), []byte("meta"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed subkeys: %v", err)
	}

	applied, err := setkey(bitdb, kvdb, []string{"set", key, "string"})
	if err != nil || !applied {
		t.Fatalf("setkey: applied=%v err=%v", applied, err)
	}

	val, err := kvdb.lookup([]byte(key))
	if err != nil {
		t.Fatalf("main key missing: %v", err)
	}
	if string(val) == "" {
		t.Fatal("main key empty")
	}

	for _, sub := range []string{key + ":h:field", key + ":-1", key + ":x:meta"} {
		if _, err := kvdb.lookup([]byte(sub)); err != pebble.ErrNotFound {
			t.Fatalf("subkey %q still present after SET, err=%v", sub, err)
		}
	}

	resp, err := getkey(bitdb, kvdb, []string{"get", key})
	if err != nil {
		t.Fatalf("getkey: %v", err)
	}
	if string(resp.Response.([]byte)) != "string" {
		t.Fatalf("get returned %q, want %q", resp.Response, "string")
	}
}

func TestSetkeyRejectsMissingEXKeyword(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	_, err = setkey(bitdb, kvdb, []string{"set", "0-k", "v", "foo", "10"})
	if err == nil || err.Error() != "ERR syntax error" {
		t.Fatalf("setkey without EX = %v, want ERR syntax error", err)
	}
}

func TestSetkeyEXSetsExpiry(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	applied, err := setkey(bitdb, kvdb, []string{"set", "0-k", "v", "EX", "60"})
	if err != nil || !applied {
		t.Fatalf("setkey EX: applied=%v err=%v", applied, err)
	}

	val, err := kvdb.lookup([]byte("0-k"))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	obj, err := unmarshalValue(val)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if obj.ExpireAt == 0 {
		t.Fatal("ExpireAt should be set for SET EX")
	}
}
