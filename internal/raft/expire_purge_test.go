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

func TestDeleteExpiredStringKey(t *testing.T) {
	bitdb, kvdb, key := setupExpiredKeyWithSubkeys(t)
	defer kvdb.close()

	deleted, err := deleteExpiredStringKey(bitdb, kvdb, key)
	if err != nil {
		t.Fatalf("deleteExpiredStringKey: %v", err)
	}
	if !deleted {
		t.Fatal("expected expired key to be deleted")
	}
	if _, err := kvdb.lookup([]byte(key)); err != pebble.ErrNotFound {
		t.Fatalf("expired key should be removed, err=%v", err)
	}
	if _, err := kvdb.lookup([]byte(key + ":h:field")); err != pebble.ErrNotFound {
		t.Fatal("expired key subkeys should be removed")
	}
}

func TestPurgeExpiredKeys(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	past := uint64(time.Now().UnixNano() - int64(time.Second))
	active := &pb.Value{Value: []byte("live"), ExpireAt: 0}
	expired := &pb.Value{Value: []byte("dead"), ExpireAt: past}
	activeVal, _ := proto.Marshal(active)
	expiredVal, _ := proto.Marshal(expired)

	batch := kvdb.db.NewBatch()
	batch.Set([]byte("0-live"), activeVal, nil)
	batch.Set([]byte("0-dead"), expiredVal, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed: %v", err)
	}

	count, err := purgeExpiredKeys(bitdb, kvdb)
	if err != nil {
		t.Fatalf("purgeExpiredKeys: %v", err)
	}
	if count != 1 {
		t.Fatalf("purged = %d, want 1", count)
	}
	if _, err := kvdb.lookup([]byte("0-dead")); err != pebble.ErrNotFound {
		t.Fatal("expired key should be purged")
	}
	if _, err := kvdb.lookup([]byte("0-live")); err != nil {
		t.Fatal("active key should remain")
	}
}

func TestKeysSkipsExpiredStringKeys(t *testing.T) {
	bitdb, kvdb, key := setupExpiredKeyWithSubkeys(t)
	defer kvdb.close()

	resp, err := keys(bitdb, kvdb, []string{"keys", "0-*"})
	if err != nil {
		t.Fatalf("keys: %v", err)
	}
	names, ok := resp.Response.([]string)
	if !ok {
		t.Fatalf("keys response type = %T", resp.Response)
	}
	for _, name := range names {
		if name == "foo" {
			t.Fatalf("expired key should not appear in KEYS, got %#v", names)
		}
	}
	_ = key
}
