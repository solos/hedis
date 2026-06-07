package raft

import (
	"path/filepath"
	"sync"
	"testing"
)

func seedCompositeTypes(t *testing.T, bitdb *sync.Map, kvdb *pebbledb, key string) {
	t.Helper()
	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	batch.Set([]byte(key+":hlen"), []byte("1"), nil)
	batch.Set([]byte(key+":s:member"), []byte("1"), nil)
	batch.Set([]byte(key+":len"), []byte("1"), nil)
	batch.Set([]byte(key+":head"), []byte("-1"), nil)
	batch.Set([]byte(key+":-1"), []byte("listitem"), nil)
	batch.Set([]byte(key+":zlen"), []byte("1"), nil)
	batch.Set([]byte(key+":z:m:member"), []byte("score"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed composite: %v", err)
	}
}

func TestForeachDBKeyCountsCompositeTypes(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	seedCompositeTypes(t, bitdb, kvdb, key)

	sizeResp, err := dbsize(bitdb, kvdb, []string{"dbsize", "0"})
	if err != nil {
		t.Fatalf("dbsize: %v", err)
	}
	if sizeResp.Response.(int64) != 1 {
		t.Fatalf("dbsize = %v, want 1", sizeResp.Response)
	}

	scanRes, err := scan(bitdb, kvdb, []string{"scan", "0"}, 0)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(scanRes) != 2 {
		t.Fatalf("scan page = %#v", scanRes)
	}
	keys, ok := scanRes[1].([]string)
	if !ok || len(keys) != 1 || keys[0] != "k" {
		t.Fatalf("scan keys = %#v", scanRes[1])
	}

	if _, err := flushdb(bitdb, kvdb, []string{"flushdb", "0"}); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	sizeResp, err = dbsize(bitdb, kvdb, []string{"dbsize", "0"})
	if err != nil {
		t.Fatalf("dbsize after flush: %v", err)
	}
	if sizeResp.Response.(int64) != 0 {
		t.Fatalf("dbsize after flush = %v", sizeResp.Response)
	}
}

func TestForeachDBKeyStringWithColonNotList(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-item:123"
	if _, err := setkey(bitdb, kvdb, []string{"set", key, "v"}); err != nil {
		t.Fatalf("set: %v", err)
	}

	sizeResp, err := dbsize(bitdb, kvdb, []string{"dbsize", "0"})
	if err != nil {
		t.Fatalf("dbsize: %v", err)
	}
	if sizeResp.Response.(int64) != 1 {
		t.Fatalf("dbsize = %v, want 1 for string key with colon", sizeResp.Response)
	}
}
