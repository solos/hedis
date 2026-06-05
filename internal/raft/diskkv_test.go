package raft

import (
	"bytes"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"hedis/internal/base"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/golang/protobuf/proto"
	pb "hedis/internal/proto/types"
)

func TestDiskKV_OpenAndSync(t *testing.T) {
	// 1. 准备临时测试目录
	testDir := "test_data"
	os.Setenv("HEDIS_DATA_DIR", testDir) // 确保代码指向测试目录
	defer os.RemoveAll("data")           // 清理默认生成的 data 目录

	clusterID := uint64(1)
	nodeID := uint64(1)

	// 2. 初始化第一个 DiskKV 实例并写入数据
	dkv1 := NewDiskKV(clusterID, nodeID).(*DiskKV)
	_, err := dkv1.Open(nil)
	if err != nil {
		t.Fatalf("Failed to open dkv1: %v", err)
	}

	// 模拟写入一个 Bitmap
	key := "test_bitmap"
	rb := roaring64.New()
	rb.Add(100)
	rb.Add(200)
	ts := uint64(time.Now().UnixNano())

	dkv1.bitdb.Store(key, &base.KeyNode{
		Key:       key,
		KeyType:   "bitmap",
		Bitmap:    rb,
		UpdatedAt: ts,
		SyncedAt:  0, // 未同步
	})

	// 执行 Sync 持久化到磁盘
	if err := dkv1.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	dkv1.Close()

	// 3. 模拟节点重启：创建新的实例并 Open
	dkv2 := NewDiskKV(clusterID, nodeID).(*DiskKV)
	_, err = dkv2.Open(nil)
	if err != nil {
		t.Fatalf("Failed to open dkv2 (reboot): %v", err)
	}
	defer dkv2.Close()

	// 验证数据是否从磁盘重新加载到了内存 bitdb 中
	val, ok := dkv2.bitdb.Load(key)
	if !ok {
		t.Errorf("Bitmap key '%s' not recovered after reboot", key)
		return
	}

	node := val.(*base.KeyNode)
	if !node.Bitmap.Contains(100) || !node.Bitmap.Contains(200) {
		t.Errorf("Recovered bitmap data mismatch")
	}
}

func TestDiskKV_Snapshot(t *testing.T) {
	clusterID := uint64(1)
	nodeID := uint64(2)
	defer os.RemoveAll("data")

	dkv := NewDiskKV(clusterID, nodeID).(*DiskKV)
	dkv.Open(nil)

	buf := new(bytes.Buffer)
	ctx, _ := dkv.PrepareSnapshot()
	if err := dkv.SaveSnapshot(ctx, buf, nil); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	dkvNew := NewDiskKV(clusterID, nodeID).(*DiskKV)
	dkvNew.Open(nil)
	if err := dkvNew.RecoverFromSnapshot(buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}
	dkv.Close()
	dkvNew.Close()
}

func TestDiskKV_SnapshotBitmapWithoutSync(t *testing.T) {
	clusterID := uint64(1)
	nodeID := uint64(3)
	defer os.RemoveAll("data")

	dkv := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkv.Open(nil); err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	key := "snap_bitmap"
	rb := roaring64.New()
	rb.Add(42)
	rb.Add(99)
	ts := uint64(time.Now().UnixNano())
	dkv.bitdb.Store(key, &base.KeyNode{
		Key:       key,
		KeyType:   "bitmap",
		Bitmap:    rb,
		UpdatedAt: ts,
		SyncedAt:  0,
	})

	buf := new(bytes.Buffer)
	ctx, err := dkv.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot failed: %v", err)
	}
	if err := dkv.SaveSnapshot(ctx, buf, nil); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}
	dkv.Close()

	dkvNew := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkvNew.Open(nil); err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := dkvNew.RecoverFromSnapshot(buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}
	defer dkvNew.Close()

	val, ok := dkvNew.bitdb.Load(key)
	if !ok {
		t.Fatalf("bitmap key %q not restored into bitdb", key)
	}
	node := val.(*base.KeyNode)
	if !node.Bitmap.Contains(42) || !node.Bitmap.Contains(99) {
		t.Fatalf("bitmap contents mismatch after snapshot recover")
	}
}

func TestDiskKV_SnapshotCompositeSubkeys(t *testing.T) {
	clusterID := uint64(1)
	nodeID := uint64(4)
	defer os.RemoveAll("data")

	dkv := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkv.Open(nil); err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	db := (*pebbledb)(atomic.LoadPointer(&dkv.db))
	key := "0-items"
	batch := db.db.NewBatch()
	stringVal, err := proto.Marshal(&pb.Value{Value: []byte("hello"), ExpireAt: 0})
	if err != nil {
		t.Fatalf("marshal string value: %v", err)
	}
	batch.Set([]byte(key), stringVal, nil)
	batch.Set([]byte(key+":h:field"), []byte("hashval"), nil)
	batch.Set([]byte(key+":s:member"), []byte("1"), nil)
	batch.Set([]byte(key+":head"), []byte("-1"), nil)
	batch.Set([]byte(key+":len"), []byte("1"), nil)
	batch.Set([]byte(key+":-1"), []byte("listitem"), nil)
	batch.Set([]byte(key+":x:meta"), []byte("1-0"), nil)
	batch.Set([]byte(key+":x:e:1-0"), []byte("streamdata"), nil)
	if err := db.db.Apply(batch, db.wo); err != nil {
		t.Fatalf("seed composite keys: %v", err)
	}

	buf := new(bytes.Buffer)
	ctx, err := dkv.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot failed: %v", err)
	}
	if err := dkv.SaveSnapshot(ctx, buf, nil); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}
	dkv.Close()

	dkvNew := NewDiskKV(clusterID, nodeID).(*DiskKV)
	if _, err := dkvNew.Open(nil); err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := dkvNew.RecoverFromSnapshot(buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}
	defer dkvNew.Close()

	dbNew := (*pebbledb)(atomic.LoadPointer(&dkvNew.db))
	assertPebbleValue(t, dbNew, key, stringVal)
	assertPebbleValue(t, dbNew, key+":h:field", []byte("hashval"))
	assertPebbleValue(t, dbNew, key+":s:member", []byte("1"))
	assertPebbleValue(t, dbNew, key+":head", []byte("-1"))
	assertPebbleValue(t, dbNew, key+":len", []byte("1"))
	assertPebbleValue(t, dbNew, key+":-1", []byte("listitem"))
	assertPebbleValue(t, dbNew, key+":x:meta", []byte("1-0"))
	assertPebbleValue(t, dbNew, key+":x:e:1-0", []byte("streamdata"))
}

func assertPebbleValue(t *testing.T, db *pebbledb, key string, want []byte) {
	t.Helper()
	got, closer, err := db.db.Get([]byte(key))
	if err != nil {
		t.Fatalf("key %q missing after snapshot recover: %v", key, err)
	}
	defer closer.Close()
	if !bytes.Equal(got, want) {
		t.Fatalf("key %q = %q, want %q", key, got, want)
	}
}
