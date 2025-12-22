package raft

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	sm "github.com/lni/dragonboat/v3/statemachine"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
	"github.com/RoaringBitmap/roaring/roaring64" // 新增导入
)

const (
	appliedIndexKey    string = "disk_kv_applied_index"
	testDBDirName      string = "data"
	currentDBFilename  string = "current"
	updatingDBFilename string = "current.updating"
)

// ... (省略 syncDir, KVData, pebbledb 定义)

// 修改: 辅助函数，用于将磁盘中的 Bitmap 加载到内存
func (d *DiskKV) loadBitmapsFromDisk(db *pebbledb) error {
	iter := db.db.NewIter(db.ro)
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if string(key) == appliedIndexKey {
			continue
		}

		val := &pb.Value{}
		if err := proto.Unmarshal(iter.Value(), val); err != nil {
			continue
		}

		if val.Type == pb.KeyType_Bitmap {
			rb := roaring64.New()
			if _, err := rb.ReadFrom(bytes.NewReader(val.Value)); err != nil {
				continue
			}
			ts := uint64(time.Now().UnixNano())
			node := &base.KeyNode{
				Key:       val.Key,
				KeyType:   "bitmap",
				Bitmap:    rb,
				UpdatedAt: ts,
				SyncedAt:  ts, // 标记为已同步
			}
			d.bitdb.Store(val.Key, node)
		}
	}
	return nil
}

// 修改: createDB 确保 syncwo 开启磁盘同步
func createDB(dbdir string) (*pebbledb, error) {
	ro := &pebble.IterOptions{}
	wo := &pebble.WriteOptions{Sync: false}
	syncwo := &pebble.WriteOptions{Sync: true} // 修改为 true
	cache := pebble.NewCache(0)
	opts := &pebble.Options{
		MaxManifestFileSize: 1024 * 32,
		MemTableSize:        1024 * 32,
		Cache:               cache,
	}
	if err := os.MkdirAll(dbdir, 0755); err != nil {
		return nil, err
	}
	db, err := pebble.Open(dbdir, opts)
	if err != nil {
		return nil, err
	}
	cache.Unref()
	return &pebbledb{
		db:     db,
		ro:     ro,
		wo:     wo,
		syncwo: syncwo,
	}, nil
}

// 修改: Open 增加加载逻辑
func (d *DiskKV) Open(stopc <-chan struct{}) (uint64, error) {
	dir := getNodeDBDirName(d.clusterID, d.nodeID)
	if err := createNodeDataDir(dir); err != nil {
		panic(err)
	}
	var dbdir string
	if !isNewRun(dir) {
		if err := cleanupNodeDataDir(dir); err != nil {
			return 0, err
		}
		var err error
		dbdir, err = getCurrentDBDirName(dir)
		if err != nil {
			return 0, err
		}
	} else {
		dbdir = getNewRandomDBDirName(dir)
		if err := saveCurrentDBDirName(dir, dbdir); err != nil {
			return 0, err
		}
		if err := replaceCurrentDBFile(dir); err != nil {
			return 0, err
		}
	}
	db, err := createDB(dbdir)
	if err != nil {
		return 0, err
	}

	// 新增: 从磁盘加载已有的 Bitmap 到内存
	if err := d.loadBitmapsFromDisk(db); err != nil {
		fmt.Printf("node %d error loading bitmaps: %v\n", d.nodeID, err)
	}

	atomic.SwapPointer(&d.db, unsafe.Pointer(db))
	appliedIndex, err := d.queryAppliedIndex(db)
	if err != nil {
		panic(err)
	}
	d.lastApplied = appliedIndex
	return appliedIndex, nil
}

// 修改: Sync 修复无法持久化的 Bug
func (d *DiskKV) Sync() error {
	db := (*pebbledb)(atomic.LoadPointer(&d.db))
	if db == nil {
		return nil
	}
	wb := db.db.NewBatch()
	defer wb.Close()

	d.bitdb.Range(func(key, value interface{}) bool {
		keyName, _ := key.(string)
		v, ok := value.(*base.KeyNode)
		if !ok || v.KeyType != "bitmap" {
			return true
		}

		if v.SyncedAt >= v.UpdatedAt {
			return true
		}

		buf := new(bytes.Buffer)
		v.Bitmap.WriteTo(buf)
		data := buf.Bytes()
		obj := &pb.Value{
			Key:   keyName,
			Type:  pb.KeyType_Bitmap,
			Value: data,
		}

		s, _ := proto.Marshal(obj)
		wb.Set([]byte(keyName), s, nil)
		v.SyncedAt = v.UpdatedAt
		return true
	})

	// 修复: 必须调用 Apply 才能生效
	return db.db.Apply(wb, db.syncwo)
}

// 修改: RecoverFromSnapshot 修复恢复逻辑并加载内存
func (d *DiskKV) RecoverFromSnapshot(r io.Reader, done <-chan struct{}) error {
	dir := getNodeDBDirName(d.clusterID, d.nodeID)
	dbdir := getNewRandomDBDirName(dir)
	db, err := createDB(dbdir)
	if err != nil {
		return err
	}
	sz := make([]byte, 8)
	if _, err := io.ReadFull(r, sz); err != nil {
		return err
	}
	total := binary.LittleEndian.Uint64(sz)
	wb := db.db.NewBatch()
	defer wb.Close()
	for i := uint64(0); i < total; i++ {
		if _, err := io.ReadFull(r, sz); err != nil {
			return err
		}
		toRead := binary.LittleEndian.Uint64(sz)
		data := make([]byte, toRead)
		if _, err := io.ReadFull(r, data); err != nil {
			return err
		}

		dataKv := &pb.Value{}
		if err := proto.Unmarshal(data, dataKv); err != nil {
			panic(err)
		}
		// 修复: 应该保存整个 proto 数据 'data' 以备后续 loadBitmapsFromDisk 读取
		wb.Set([]byte(dataKv.Key), data, db.wo)
	}
	if err := db.db.Apply(wb, db.syncwo); err != nil {
		return err
	}
	
	// 新增: 清理旧内存数据并加载新数据
	d.bitdb.Range(func(k, v interface{}) bool {
		d.bitdb.Delete(k)
		return true
	})
	if err := d.loadBitmapsFromDisk(db); err != nil {
		return err
	}

	if err := saveCurrentDBDirName(dir, dbdir); err != nil {
		return err
	}
	if err := replaceCurrentDBFile(dir); err != nil {
		return err
	}
	newLastApplied, _ := d.queryAppliedIndex(db)
	d.lastApplied = newLastApplied
	old := (*pebbledb)(atomic.SwapPointer(&d.db, unsafe.Pointer(db)))
	if old != nil {
		old.close()
	}
	return nil
}