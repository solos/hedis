package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func TestKeyExistsReturnsErrorOnClosedDB(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	kvdb.close()

	_, err = keyExists(bitdb, kvdb, "0-k")
	if err == nil {
		t.Fatal("keyExists on closed db should return error")
	}
}

func TestDelPropagatesKeyExistsError(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	kvdb.close()

	_, err = del(bitdb, kvdb, []string{"del", "0-k"})
	if err == nil {
		t.Fatal("del on closed db should return error")
	}
}
