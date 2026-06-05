package raft

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func seedHashOnly(t *testing.T, kvdb *pebbledb, key string) {
	t.Helper()
	batch := kvdb.db.NewBatch()
	batch.Set([]byte(key+":h:field"), []byte("v"), nil)
	batch.Set([]byte(key+":hlen"), []byte("1"), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		t.Fatalf("seed hash: %v", err)
	}
}

func TestGetkeyWrongTypeOnHashOnly(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-h"
	seedHashOnly(t, kvdb, key)

	_, err = getkey(bitdb, kvdb, []string{"get", key})
	if err == nil || err.Error() != wrongTypeErr {
		t.Fatalf("get on hash key err=%v, want WRONGTYPE", err)
	}
}

func TestIncrWrongTypeOnHashOnly(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-h"
	seedHashOnly(t, kvdb, key)

	_, err = incr(bitdb, kvdb, []string{"incr", key})
	if err == nil || err.Error() != wrongTypeErr {
		t.Fatalf("incr on hash key err=%v, want WRONGTYPE", err)
	}
}

func TestIncrExpiredKeyStartsFresh(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-exp"
	past := uint64(time.Now().UnixNano() - int64(time.Second))
	obj := &pb.Value{Value: []byte("99"), ExpireAt: past}
	mainVal, err := proto.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := kvdb.db.Set([]byte(key), mainVal, kvdb.wo); err != nil {
		t.Fatalf("set expired key: %v", err)
	}

	val, err := incr(bitdb, kvdb, []string{"incr", key})
	if err != nil {
		t.Fatalf("incr expired: %v", err)
	}
	if val != 1 {
		t.Fatalf("incr expired = %d, want 1", val)
	}

	got, err := kvdb.lookup([]byte(key))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	stored, err := unmarshalValue(got)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if string(stored.Value) != "1" || stored.ExpireAt != 0 {
		t.Fatalf("stored value = %q expire=%d, want 1 with no TTL", stored.Value, stored.ExpireAt)
	}
}

func TestHmgetWrongTypeOnStringKey(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-s"
	if _, err := setkey(bitdb, kvdb, []string{"set", key, "hello"}); err != nil {
		t.Fatalf("set: %v", err)
	}

	_, err = hmget(bitdb, kvdb, []string{"hmget", key, "f1"})
	if err == nil || err.Error() != wrongTypeErr {
		t.Fatalf("hmget on string key err=%v, want WRONGTYPE", err)
	}
}

func TestHmgetMissingHashReturnsNulls(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	res, err := hmget(bitdb, kvdb, []string{"hmget", "0-missing", "a", "b"})
	if err != nil {
		t.Fatalf("hmget: %v", err)
	}
	if len(res) != 2 || res[0] != nil || res[1] != nil {
		t.Fatalf("hmget missing hash = %#v, want [nil nil]", res)
	}
}

func TestHmgetOnHashWorks(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-h"
	seedHashOnly(t, kvdb, key)

	res, err := hmget(bitdb, kvdb, []string{"hmget", key, "field", "missing"})
	if err != nil {
		t.Fatalf("hmget: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("hmget len = %d", len(res))
	}
	if res[0] != "v" || res[1] != nil {
		t.Fatalf("hmget = %#v", res)
	}
}

func TestIncrbyExpiredKeyStartsFresh(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-exp"
	past := uint64(time.Now().UnixNano() - int64(time.Second))
	obj := &pb.Value{Value: []byte("10"), ExpireAt: past}
	mainVal, _ := proto.Marshal(obj)
	kvdb.db.Set([]byte(key), mainVal, kvdb.wo)

	val, err := incrby(bitdb, kvdb, []string{"incrby", key, "5"})
	if err != nil || val != 5 {
		t.Fatalf("incrby expired = %d err=%v, want 5", val, err)
	}
}
