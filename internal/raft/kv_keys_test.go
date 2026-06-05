package raft

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"hedis/internal/base"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/golang/protobuf/proto"
)

func TestKeysDedupesBitmapInPebbleAndBitdb(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	key := "0-bm"
	rb := roaring64.New()
	rb.Add(7)
	ts := uint64(time.Now().UnixNano())
	bitdb.Store(key, &base.KeyNode{
		Key:       key,
		KeyType:   "bitmap",
		Bitmap:    rb,
		UpdatedAt: ts,
	})

	node, _ := bitdb.Load(key)
	val, err := bitmapToValue(key, node.(*base.KeyNode))
	if err != nil {
		t.Fatalf("bitmapToValue: %v", err)
	}
	stored, err := proto.Marshal(val)
	if err != nil {
		t.Fatalf("marshal bitmap: %v", err)
	}
	if err := kvdb.db.Set([]byte(key), stored, kvdb.wo); err != nil {
		t.Fatalf("set pebble bitmap: %v", err)
	}

	resp, err := keys(bitdb, kvdb, []string{"keys", "0-*"})
	if err != nil {
		t.Fatalf("keys: %v", err)
	}
	items, ok := resp.Response.([]string)
	if !ok {
		t.Fatalf("response type %#v", resp.Response)
	}
	count := 0
	for _, item := range items {
		if item == "bm" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("keys returned %d copies of bm, want 1: %#v", count, items)
	}
}
