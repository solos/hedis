package raft

import (
	"bytes"
	"io/ioutil"
	"os"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/roaring64"
	"hedis/internal/base"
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

	// 写入测试数据到 Pebble (通过直接模拟持久化)
	// 这里简化测试，重点测试 SaveSnapshot -> RecoverFromSnapshot 链路
	buf := new(bytes.Buffer)
	
	// 模拟保存快照
	ctx, _ := dkv.PrepareSnapshot()
	if err := dkv.SaveSnapshot(ctx, buf, nil); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	// 创建新实例并恢复
	dkvNew := NewDiskKV(clusterID, nodeID).(*DiskKV)
	dkvNew.Open(nil)
	if err := dkvNew.RecoverFromSnapshot(buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}
	dkv.Close()
	dkvNew.Close()
}
