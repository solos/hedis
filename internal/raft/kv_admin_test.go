package raft

import (
	"bytes"
	"path/filepath"
	"sync"
	"testing"
)

func TestMgetAndDbsizeFlushdb(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	db := 2
	k1 := GenKey("a", db)
	k2 := GenKey("b", db)

	if _, err := setkey(bitdb, kvdb, []string{"set", k1, "v1"}); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if _, err := setkey(bitdb, kvdb, []string{"set", k2, "v2"}); err != nil {
		t.Fatalf("set k2: %v", err)
	}

	mgetResp, err := mget(bitdb, kvdb, []string{"mget", k1, k2, GenKey("missing", db)})
	if err != nil {
		t.Fatalf("mget: %v", err)
	}
	items, ok := mgetResp.Response.([]interface{})
	if !ok || len(items) != 3 {
		t.Fatalf("mget response = %#v", mgetResp.Response)
	}
	if string(items[0].([]byte)) != "v1" || string(items[1].([]byte)) != "v2" || items[2] != nil {
		t.Fatalf("mget values = %#v", items)
	}

	sizeResp, err := dbsize(bitdb, kvdb, []string{"dbsize", "2"})
	if err != nil {
		t.Fatalf("dbsize: %v", err)
	}
	if sizeResp.Response.(int64) != 2 {
		t.Fatalf("dbsize = %v", sizeResp.Response)
	}

	if _, err := flushdb(bitdb, kvdb, []string{"flushdb", "2"}); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	sizeResp, err = dbsize(bitdb, kvdb, []string{"dbsize", "2"})
	if err != nil {
		t.Fatalf("dbsize after flush: %v", err)
	}
	if sizeResp.Response.(int64) != 0 {
		t.Fatalf("dbsize after flush = %v", sizeResp.Response)
	}
}

func TestGenKeyV2SnapshotRoundtrip(t *testing.T) {
	clusterID := uint64(99)
	nodeID := uint64(7)
	dkv := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkv.Open(nil); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer dkv.Close()

	key := GenKey("dash-key", 1)
	if _, err := setkey(dkv.bitdb, (*pebbledb)(dkv.db), []string{"set", key, "ok"}); err != nil {
		t.Fatalf("set: %v", err)
	}

	buf := new(bytes.Buffer)
	ctx, _ := dkv.PrepareSnapshot()
	if err := dkv.SaveSnapshot(ctx, buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	dkvNew := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkvNew.Open(nil); err != nil {
		t.Fatalf("open new: %v", err)
	}
	defer dkvNew.Close()
	if err := dkvNew.RecoverFromSnapshot(buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	resp, err := getkey(dkvNew.bitdb, (*pebbledb)(dkvNew.db), []string{"get", key})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(resp.Response.([]byte)) != "ok" {
		t.Fatalf("value = %#v", resp.Response)
	}
}
