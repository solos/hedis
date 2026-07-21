package raft

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func TestSetkeyWrongTypeOnHash(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed subkeys: %v", err)
	}

	_, err = setkey(bitdb, kvdb, []string{"set", key, "string"})
	if err == nil || err.Error() != wrongTypeErr {
		t.Fatalf("setkey on hash err=%v, want WRONGTYPE", err)
	}
	if _, err := kvdb.lookup([]byte(key + ":h:field")); err != nil {
		t.Fatalf("hash subkey should remain: %v", err)
	}
}

func TestMsetOverwritesHash(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed subkeys: %v", err)
	}

	// MSET should overwrite any key type (Redis behavior)
	err = mset(bitdb, kvdb, []string{"mset", key, "v", "0-other", "ok"})
	if err != nil {
		t.Fatalf("mset on hash err=%v, want nil", err)
	}
	// Hash subkeys should be deleted
	if _, err := kvdb.lookup([]byte(key + ":h:field")); err != pebble.ErrNotFound {
		t.Fatal("hash subkey should be deleted after mset")
	}
	// New string value should exist
	val, err := kvdb.lookup([]byte(key))
	if err != nil {
		t.Fatalf("lookup key: %v", err)
	}
	var obj pb.Value
	if err := proto.Unmarshal(val, &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if string(obj.Value) != "v" {
		t.Fatalf("value = %q, want %q", obj.Value, "v")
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
