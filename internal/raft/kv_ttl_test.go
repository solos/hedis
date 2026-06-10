package raft

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func TestExpireAndTTL(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	applied, err := setkey(bitdb, kvdb, []string{"set", key, "v"})
	if err != nil || !applied {
		t.Fatalf("set: %v", err)
	}

	n, err := expire(bitdb, kvdb, []string{"expire", key, "120"})
	if err != nil || n != 1 {
		t.Fatalf("expire = (%d, %v)", n, err)
	}

	ttlVal, err := ttl(bitdb, kvdb, []string{"ttl", key})
	if err != nil || ttlVal <= 0 || ttlVal > 120 {
		t.Fatalf("ttl = (%d, %v)", ttlVal, err)
	}

	pttlVal, err := pttl(bitdb, kvdb, []string{"pttl", key})
	if err != nil || pttlVal <= 0 {
		t.Fatalf("pttl = (%d, %v)", pttlVal, err)
	}

	n, err = persist(bitdb, kvdb, []string{"persist", key})
	if err != nil || n != 1 {
		t.Fatalf("persist = (%d, %v)", n, err)
	}
	ttlVal, err = ttl(bitdb, kvdb, []string{"ttl", key})
	if err != nil || ttlVal != -1 {
		t.Fatalf("ttl after persist = (%d, %v)", ttlVal, err)
	}
}

func TestExpireAndTTLWithHashTagKey(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := GenKey("{c}:ttl", 0)
	applied, err := setkey(bitdb, kvdb, []string{"set", key, "v"})
	if err != nil || !applied {
		t.Fatalf("set: %v", err)
	}

	n, err := expire(bitdb, kvdb, []string{"expire", key, "3600"})
	if err != nil || n != 1 {
		t.Fatalf("expire = (%d, %v)", n, err)
	}

	ttlVal, err := ttl(bitdb, kvdb, []string{"ttl", key})
	if err != nil || ttlVal <= 0 || ttlVal > 3600 {
		t.Fatalf("ttl = (%d, %v)", ttlVal, err)
	}
	if hasCompositeSubkeys(kvdb, key) {
		t.Fatal("unexpected composite subkeys after set+expire")
	}
}

func TestTTLStringKeyWithCompositeSubkeys(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := GenKey("{c}:ttl", 0)
	applied, err := setkey(bitdb, kvdb, []string{"set", key, "v"})
	if err != nil || !applied {
		t.Fatalf("set: %v", err)
	}
	// Simulate composite subkeys left under the same prefix (e.g. stale list index).
	if err := kvdb.db.Set([]byte(key+":head"), []byte("0"), kvdb.wo); err != nil {
		t.Fatalf("seed composite subkey: %v", err)
	}

	n, err := expire(bitdb, kvdb, []string{"expire", key, "120"})
	if err != nil || n != 1 {
		t.Fatalf("expire = (%d, %v)", n, err)
	}
	ttlVal, err := ttl(bitdb, kvdb, []string{"ttl", key})
	if err != nil || ttlVal <= 0 || ttlVal > 120 {
		t.Fatalf("ttl = (%d, %v)", ttlVal, err)
	}
}

func TestSaddDedupesMembersInSameCommand(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := GenKey("{c}:set", 0)
	added, err := sadd(bitdb, kvdb, []string{"sadd", key, "x", "y", "x"})
	if err != nil || added != 2 {
		t.Fatalf("sadd = (%d, %v)", added, err)
	}
	n, err := scard(bitdb, kvdb, []string{"scard", key})
	if err != nil || n != 2 {
		t.Fatalf("scard = (%d, %v)", n, err)
	}
}

func TestTTLExpiredKeyReturnsMinusTwo(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-k"
	past := uint64(time.Now().UnixNano() - int64(time.Second))
	obj := &pb.Value{Value: []byte("v"), ExpireAt: past}
	raw, _ := proto.Marshal(obj)
	if err := kvdb.db.Set([]byte(key), raw, kvdb.wo); err != nil {
		t.Fatalf("seed: %v", err)
	}

	ttlVal, err := ttl(bitdb, kvdb, []string{"ttl", key})
	if err != nil || ttlVal != -2 {
		t.Fatalf("ttl expired = (%d, %v)", ttlVal, err)
	}
}
