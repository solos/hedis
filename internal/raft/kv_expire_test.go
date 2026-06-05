package raft

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func setupExpiredKeyWithSubkeys(t *testing.T) (*sync.Map, *pebbledb, string) {
	t.Helper()

	dir := t.TempDir()
	kvdb, err := createDB(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}

	key := "0-foo"
	blocker := "0-foobar"
	past := uint64(time.Now().UnixNano() - int64(time.Second))
	obj := &pb.Value{Value: []byte("v"), ExpireAt: past}
	mainVal, err := proto.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal main value: %v", err)
	}

	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key), mainVal, nil)
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	batch.Set([]byte(key+":z:s:1.0"), []byte("member"), nil)
	batch.Set([]byte(key+":s:item"), []byte("1"), nil)
	batch.Set([]byte(key+":head"), []byte("-1"), nil)
	batch.Set([]byte(key+":len"), []byte("2"), nil)
	batch.Set([]byte(key+":-1"), []byte("list-a"), nil)
	batch.Set([]byte(key+":0"), []byte("list-b"), nil)
	batch.Set([]byte(key+":x:meta"), []byte(`{"length":1,"last_id":{"Ms":1,"Seq":0}}`), nil)
	batch.Set([]byte(key+":x:e:1-0"), []byte(`{"f":"v"}`), nil)
	batch.Set([]byte(blocker), []byte("block"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("apply seed data: %v", err)
	}

	return &sync.Map{}, kvdb, key
}

func assertKeyMissing(t *testing.T, kvdb *pebbledb, key string) {
	t.Helper()
	if _, err := kvdb.lookup([]byte(key)); err != pebble.ErrNotFound {
		t.Fatalf("key %q expected missing, got err=%v", key, err)
	}
}

func TestDeleteOneKeyCleansSubkeysDespiteLexOrdering(t *testing.T) {
	bitdb, kvdb, key := setupExpiredKeyWithSubkeys(t)
	defer kvdb.close()

	if err := deleteOneKey(bitdb, kvdb, key); err != nil {
		t.Fatalf("deleteOneKey: %v", err)
	}

	assertKeyMissing(t, kvdb, key)
	assertKeyMissing(t, kvdb, key+":h:field")
	assertKeyMissing(t, kvdb, key+":z:s:1.0")
	assertKeyMissing(t, kvdb, key+":s:item")
	assertKeyMissing(t, kvdb, key+":head")
	assertKeyMissing(t, kvdb, key+":len")
	assertKeyMissing(t, kvdb, key+":-1")
	assertKeyMissing(t, kvdb, key+":0")
	assertKeyMissing(t, kvdb, key+":x:meta")
	assertKeyMissing(t, kvdb, key+":x:e:1-0")

	val, err := kvdb.lookup([]byte("0-foobar"))
	if err != nil {
		t.Fatalf("blocker key should remain: %v", err)
	}
	if string(val) != "block" {
		t.Fatalf("blocker value = %q, want %q", val, "block")
	}
}

func TestGetkeyExpireMarksExpiredWithoutLocalDelete(t *testing.T) {
	bitdb, kvdb, key := setupExpiredKeyWithSubkeys(t)
	defer kvdb.close()

	resp, err := getkey(bitdb, kvdb, []string{"get", key})
	if err != nil {
		t.Fatalf("getkey: %v", err)
	}
	if resp.Response != nil {
		t.Fatalf("expired get should return nil, got %#v", resp.Response)
	}
	if !resp.Expired {
		t.Fatal("expired get should set Expired flag")
	}

	if _, err := kvdb.lookup([]byte(key)); err == pebble.ErrNotFound {
		t.Fatal("read path must not delete expired key locally")
	}
	if _, err := kvdb.lookup([]byte(key + ":h:field")); err == pebble.ErrNotFound {
		t.Fatal("read path must not delete expired subkeys locally")
	}
}
