package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func TestSetNXAndXX(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	applied, err := setkey(bitdb, kvdb, []string{"set", key, "a", "NX"})
	if err != nil || !applied {
		t.Fatalf("set NX first: applied=%v err=%v", applied, err)
	}

	applied, err = setkey(bitdb, kvdb, []string{"set", key, "b", "NX"})
	if err != nil || applied {
		t.Fatalf("set NX second: applied=%v err=%v", applied, err)
	}

	applied, err = setkey(bitdb, kvdb, []string{"set", key, "c", "XX"})
	if err != nil || !applied {
		t.Fatalf("set XX existing: applied=%v err=%v", applied, err)
	}

	applied, err = setkey(bitdb, kvdb, []string{"set", "0-missing", "x", "XX"})
	if err != nil || applied {
		t.Fatalf("set XX missing: applied=%v err=%v", applied, err)
	}
}

func TestSetPX(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	applied, err := setkey(bitdb, kvdb, []string{"set", "0-k", "v", "PX", "60000"})
	if err != nil || !applied {
		t.Fatalf("set PX: applied=%v err=%v", applied, err)
	}

	val, err := kvdb.lookup([]byte("0-k"))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	obj, err := unmarshalValue(val)
	if err != nil || obj.ExpireAt == 0 {
		t.Fatalf("ExpireAt not set: %v", err)
	}
}
