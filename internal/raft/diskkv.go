package raft

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	sm "github.com/lni/dragonboat/v3/statemachine"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
)

func encodeBitmapTimestamps(updatedAt, syncedAt uint64) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[0:8], updatedAt)
	binary.LittleEndian.PutUint64(b[8:16], syncedAt)
	return b
}

func decodeBitmapTimestamps(b []byte) (updatedAt, syncedAt uint64) {
	if len(b) >= 16 {
		updatedAt = binary.LittleEndian.Uint64(b[0:8])
		syncedAt = binary.LittleEndian.Uint64(b[8:16])
	}
	return
}

const (
	appliedIndexKey    string = "disk_kv_applied_index"
	snapshotMagic      string = "HEDISKV1"
	currentDBFilename  string = "current"
	updatingDBFilename string = "current.updating"
	ResultCodeSuccess  uint64 = 0
	ResultCodeFailure  uint64 = 1
)

var testDBDirName = "data"

// SetDataDir overrides the on-disk KV root used by DiskKV state machines.
func SetDataDir(dir string) {
	if strings.TrimSpace(dir) != "" {
		testDBDirName = dir
	}
}

// rawPebbleMarker tags snapshot entries whose Value is stored verbatim in Pebble
// (hash/list/zset/stream subkeys and other non-protobuf values).
var rawPebbleMarker = []byte("hedis_raw")

func rawPebbleSnapshotEntry(key string, value []byte) *pb.Value {
	return &pb.Value{
		Key:        key,
		Value:      append([]byte(nil), value...),
		RightValue: rawPebbleMarker,
	}
}

func isRawPebbleSnapshotEntry(v *pb.Value) bool {
	return bytes.Equal(v.RightValue, rawPebbleMarker)
}

func bitmapToValue(keyName string, node *base.KeyNode) (*pb.Value, error) {
	node.Lock.RLock()
	defer node.Lock.RUnlock()
	buf := new(bytes.Buffer)
	if _, err := node.Bitmap.WriteTo(buf); err != nil {
		return nil, err
	}
	return &pb.Value{
		Key:       keyName,
		Type:      pb.KeyType_Bitmap,
		Value:     buf.Bytes(),
		ExpireAt:  0,
		LeftValue: encodeBitmapTimestamps(node.UpdatedAt, node.SyncedAt),
	}, nil
}

func restoreBitmaps(bitdb *sync.Map, db *pebbledb) error {
	iter := db.db.NewIter(db.ro)
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		key := string(iter.Key())
		if key == appliedIndexKey {
			continue
		}
		val := &pb.Value{}
		if err := proto.Unmarshal(iter.Value(), val); err != nil {
			continue
		}
		if val.Type != pb.KeyType_Bitmap {
			continue
		}
		rb := roaring64.New()
		if _, err := rb.ReadFrom(bytes.NewReader(val.Value)); err != nil {
			continue
		}
		updatedAt, syncedAt := decodeBitmapTimestamps(val.LeftValue)
		if updatedAt == 0 {
			updatedAt = uint64(time.Now().UnixNano())
		}
		if syncedAt == 0 {
			syncedAt = updatedAt
		}
		bitdb.Store(key, &base.KeyNode{
			Key:       key,
			KeyType:   "bitmap",
			Bitmap:    rb,
			UpdatedAt: updatedAt,
			SyncedAt:  syncedAt,
		})
	}
	return nil
}

func readSnapshotCount(r io.Reader) (uint64, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, err
	}
	if string(header) == snapshotMagic {
		countBuf := make([]byte, 8)
		if _, err := io.ReadFull(r, countBuf); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint64(countBuf), nil
	}
	return binary.LittleEndian.Uint64(header), nil
}

// Note: this is an example demonstrating how to use the on disk state machine
// feature in Dragonboat. it assumes the underlying db only supports Get, Put
// and TakeSnapshot operations. this is not a demonstration on how to build a
// distributed key-value database.
type RedisCommand struct {
	DB        int
	ClusterID uint64
	Args      []string
}

type RedisResponse struct {
	DB       int
	Code     int
	Type     int
	Error    error
	Array    []int64
	Response interface{}
	// Expired is set by read handlers when a key exists but TTL has elapsed.
	// Clients should issue a Raft write (e.g. DEL) to purge it.
	Expired bool
}

func syncDir(dir string) (err error) {
	if runtime.GOOS == "windows" {
		return nil
	}
	fileInfo, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !fileInfo.IsDir() {
		panic("not a dir")
	}
	df, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := df.Close(); err == nil {
			err = cerr
		}
	}()
	return df.Sync()
}

type KVData struct {
	Key string
	Val string
}

// pebbledb is a wrapper to ensure lookup() and close() can be concurrently
// invoked. IOnDiskStateMachine.Update() and close() will never be concurrently
// invoked.
type pebbledb struct {
	mu     sync.RWMutex
	db     *pebble.DB
	ro     *pebble.IterOptions
	wo     *pebble.WriteOptions
	syncwo *pebble.WriteOptions
	closed bool
}

func (r *pebbledb) lookup(query []byte) ([]byte, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, errors.New("db already closed")
	}
	val, closer, err := r.db.Get(query)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	if len(val) == 0 {
		return []byte(""), nil
	}
	buf := make([]byte, len(val))
	copy(buf, val)
	return buf, nil
}

func (r *pebbledb) delete(key string, option *pebble.WriteOptions) error {

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errors.New("db already closed")
	}

	if err := r.db.Delete([]byte(key), option); err != nil {
		return err
	}
	return nil
}

func (r *pebbledb) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if r.db != nil {
		r.db.Close()
	}
}

// createDB creates a PebbleDB DB in the specified directory.
func createDB(dbdir string) (*pebbledb, error) {
	ro := &pebble.IterOptions{}
	wo := &pebble.WriteOptions{Sync: false}
	syncwo := &pebble.WriteOptions{Sync: true}
	cache := pebble.NewCache(128 << 20) // 128MB block cache for read performance
	opts := &pebble.Options{
		MaxManifestFileSize:   128 << 20, // 128MB
		MemTableSize:          64 << 20,  // 64MB to reduce flush frequency
		Cache:                 cache,
		L0CompactionThreshold: 2,
		L0StopWritesThreshold: 1000,
		LBaseMaxBytes:         64 << 20, // 64MB
		MaxOpenFiles:          1000,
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

// functions below are used to manage the current data directory of Pebble DB.
func isNewRun(dir string) bool {
	fp := filepath.Join(dir, currentDBFilename)
	if _, err := os.Stat(fp); os.IsNotExist(err) {
		return true
	}
	return false
}

func getNodeDBDirName(clusterID uint64, nodeID uint64) string {
	part := fmt.Sprintf("%d_%d", clusterID, nodeID)
	return filepath.Join(testDBDirName, part)
}

func getNewRandomDBDirName(dir string) string {
	part := "%d_%d"
	rn := rand.Uint64()
	ct := time.Now().UnixNano()
	return filepath.Join(dir, fmt.Sprintf(part, rn, ct))
}

func replaceCurrentDBFile(dir string) error {
	fp := filepath.Join(dir, currentDBFilename)
	tmpFp := filepath.Join(dir, updatingDBFilename)
	if err := os.Rename(tmpFp, fp); err != nil {
		return err
	}
	return syncDir(dir)
}

func saveCurrentDBDirName(dir string, dbdir string) error {
	h := md5.New()
	if _, err := h.Write([]byte(dbdir)); err != nil {
		return err
	}
	fp := filepath.Join(dir, updatingDBFilename)
	f, err := os.Create(fp)
	if err != nil {
		return err
	}
	defer func() {
		if err := f.Close(); err != nil {
			panic(err)
		}
		if err := syncDir(dir); err != nil {
			panic(err)
		}
	}()
	if _, err := f.Write(h.Sum(nil)[:8]); err != nil {
		return err
	}
	if _, err := f.Write([]byte(dbdir)); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return nil
}

func getCurrentDBDirName(dir string) (string, error) {
	fp := filepath.Join(dir, currentDBFilename)
	f, err := os.OpenFile(fp, os.O_RDONLY, 0755)
	if err != nil {
		return "", err
	}
	defer func() {
		if err := f.Close(); err != nil {
			panic(err)
		}
	}()
	data, err := io.ReadAll(f)
	if err != nil {
		return "", err
	}
	if len(data) <= 8 {
		panic("corrupted content")
	}
	crc := data[:8]
	content := data[8:]
	h := md5.New()
	if _, err := h.Write(content); err != nil {
		return "", err
	}
	if !bytes.Equal(crc, h.Sum(nil)[:8]) {
		panic("corrupted content with not matched crc")
	}
	return string(content), nil
}

// InternalReadHandler 定义内部读处理函数
type InternalReadHandler func(d *DiskKV, args []string) (RedisResponse, error)

// InternalWriteHandler 定义内部写处理函数
type InternalWriteHandler func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error)

var (
	readHandlers  = make(map[string]InternalReadHandler)
	writeHandlers = make(map[string]InternalWriteHandler)
)

func init() {
	// 注册读处理器
	readHandlers["get"] = handleKVReadCommand
	readHandlers["mget"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		return mget(d.bitdb, db, args)
	}
	readHandlers["dbsize"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		return dbsize(d.bitdb, db, args)
	}
	readHandlers["keys"] = handleKeysCommand
	readHandlers["ttl"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := ttl(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["pttl"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := pttl(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["lrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := lrange(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["llen"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := llen(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["exists"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := exists(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["type"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := keytype(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xlen"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xlen(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xrange(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xread"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xread(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["scard"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := scard(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["sismember"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := sismember(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["smembers"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := smembers(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["sdiff"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := sdiff(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["sinter"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := sinter(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["sunion"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := sunion(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["srandmember"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := srandmember(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hget"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hget(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hlen"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hlen(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hexists"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hexists(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hgetall"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hgetall(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hscan"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hscan(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["sscan"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := sscan(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hkeys"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hkeys(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hvals"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hvals(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zcard"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zcard(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zscore"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zscore(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zcount"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zcount(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zlexcount"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zlexcount(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrange(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrevrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrevrange(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrangebyscore"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrangebyscore(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrevrangebyscore"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrevrangebyscore(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrangebylex"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrangebylex(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrank"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrank(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zrevrank"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zrevrank(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["zscan"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := zscan(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["hmget"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := hmget(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["getbit"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["getbits"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitofindexes"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitindexof"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitindexesof"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitand"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitor"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitnot"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitcount"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitseq"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}
	readHandlers["bitrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		return handleBitReadCommand(d.bitdb, args)
	}

	// 注册写处理器
	writeHandlers["set"] = handleKVWriteCommand
	writeHandlers["mset"] = handleKVWriteCommand
	writeHandlers["del"] = handleKVWriteCommand
	writeHandlers["flushdb"] = handleKVWriteCommand
	writeHandlers["expire"] = handleKVWriteCommand
	writeHandlers["persist"] = handleKVWriteCommand
	writeHandlers["incr"] = handleKVWriteCommand
	writeHandlers["incrby"] = handleKVWriteCommand
	writeHandlers["decr"] = handleKVWriteCommand
	writeHandlers["decrby"] = handleKVWriteCommand
	writeHandlers["lpush"] = handleKVWriteCommand
	writeHandlers["lpop"] = handleKVWriteCommand
	writeHandlers["rpush"] = handleKVWriteCommand
	writeHandlers["rpop"] = handleKVWriteCommand
	writeHandlers["sadd"] = handleKVWriteCommand
	writeHandlers["srem"] = handleKVWriteCommand
	writeHandlers["smove"] = handleKVWriteCommand
	writeHandlers["sdiffstore"] = handleKVWriteCommand
	writeHandlers["sinterstore"] = handleKVWriteCommand
	writeHandlers["sunionstore"] = handleKVWriteCommand
	writeHandlers["spop"] = handleKVWriteCommand
	writeHandlers["hset"] = handleKVWriteCommand
	writeHandlers["hmset"] = handleKVWriteCommand
	writeHandlers["hdel"] = handleKVWriteCommand
	writeHandlers["hincrby"] = handleKVWriteCommand
	writeHandlers["hincrbyfloat"] = handleKVWriteCommand
	writeHandlers["hsetnx"] = handleKVWriteCommand
	writeHandlers["zadd"] = handleKVWriteCommand
	writeHandlers["zrem"] = handleKVWriteCommand
	writeHandlers["zincrby"] = handleKVWriteCommand
	writeHandlers["zremrangebyrank"] = handleKVWriteCommand
	writeHandlers["zremrangebyscore"] = handleKVWriteCommand
	writeHandlers["zremrangebylex"] = handleKVWriteCommand
	writeHandlers["zunionstore"] = handleKVWriteCommand
	writeHandlers["zinterstore"] = handleKVWriteCommand
	writeHandlers["zpopmin"] = handleKVWriteCommand
	writeHandlers["zpopmax"] = handleKVWriteCommand
	writeHandlers["xadd"] = handleKVWriteCommand
	writeHandlers["setbit"] = func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error) {
		prev, err := setbit(bitdb, args)
		return RedisResponse{Response: int64(prev)}, err
	}
	writeHandlers["setbits"] = func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error) {
		err := handleBitWriteCommand(bitdb, args)
		return RedisResponse{}, err
	}
	writeHandlers["delexpired"] = func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error) {
		if len(args) != 2 {
			return RedisResponse{}, errors.New("ERR wrong number of arguments for 'delexpired' command")
		}
		deleted, err := deleteExpiredStringKey(bitdb, db, args[1])
		if err != nil {
			return RedisResponse{}, err
		}
		if deleted {
			return RedisResponse{Response: int64(1)}, nil
		}
		return RedisResponse{Response: int64(0)}, nil
	}
	writeHandlers["_purgeexpired"] = func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error) {
		count, err := purgeExpiredKeys(bitdb, db)
		if err != nil {
			return RedisResponse{}, err
		}
		return RedisResponse{Response: count}, nil
	}
}

func cleanupNodeDataDir(dir string) error {
	os.RemoveAll(filepath.Join(dir, updatingDBFilename))
	dbdir, err := getCurrentDBDirName(dir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		toDelete := filepath.Join(dir, entry.Name())
		if toDelete != dbdir {
			slog.Debug("removing old db directory", "path", toDelete)
			if err := os.RemoveAll(toDelete); err != nil {
				return err
			}
		}
	}
	return nil
}

type DiskKV struct {
	clusterID   uint64
	nodeID      uint64
	lastApplied uint64
	db          unsafe.Pointer
	bitdb       *sync.Map
	closed      atomic.Bool
	aborted     atomic.Bool
}

func NewDiskKV(clusterID uint64, nodeID uint64) sm.IOnDiskStateMachine {
	d := &DiskKV{
		clusterID: clusterID,
		nodeID:    nodeID,
		bitdb:     &sync.Map{},
	}
	return d
}

func (d *DiskKV) queryAppliedIndex(db *pebbledb) (uint64, error) {
	val, closer, err := db.db.Get([]byte(appliedIndexKey))
	if err != nil && err != pebble.ErrNotFound {
		return 0, err
	}
	defer func() {
		if closer != nil {
			closer.Close()
		}
	}()
	if len(val) == 0 {
		return 0, nil
	}
	return binary.LittleEndian.Uint64(val), nil
}

func (d *DiskKV) saveAppliedIndex(db *pebbledb, index uint64) error {
	val := make([]byte, 8)
	binary.LittleEndian.PutUint64(val, index)
	return db.db.Set([]byte(appliedIndexKey), val, db.syncwo)
}

func createNodeDataDir(dir string) error {
	return os.MkdirAll(dir, 0755)
}

// Open opens the state machine and return the index of the last Raft Log entry
// already updated into the state machine.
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
		if _, err := os.Stat(dbdir); err != nil {
			if os.IsNotExist(err) {
				panic("db dir unexpectedly deleted")
			}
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
	atomic.SwapPointer(&d.db, unsafe.Pointer(db))
	appliedIndex, err := d.queryAppliedIndex(db)
	if err != nil {
		panic(err)
	}
	d.lastApplied = appliedIndex

	if err := restoreBitmaps(d.bitdb, db); err != nil {
		return 0, err
	}

	// 注册实例以支持单节点直接写入模式
	RegisterDiskKV(d.clusterID, d)

	return appliedIndex, nil
}

// DirectApply 直接应用写命令，跳过 Raft 共识（仅用于单节点模式）
func (d *DiskKV) DirectApply(args []string, db int) (RedisResponse, error) {
	cmdName := strings.ToLower(args[0])
	kvdb := (*pebbledb)(atomic.LoadPointer(&d.db))
	if kvdb == nil {
		return RedisResponse{}, errors.New("db not open")
	}

	if handler, ok := writeHandlers[cmdName]; ok {
		resp, err := handler(d.bitdb, kvdb, args)
		if err != nil {
			return RedisResponse{}, err
		}
		if cmdName == "zadd" || cmdName == "zincrby" {
			if len(args) >= 2 {
				NotifyBZPopWaiters(args[1])
			}
		}
		return resp, nil
	}
	return RedisResponse{}, fmt.Errorf("ERR unknown write command '%s'", cmdName)
}

// Update 使用注册表分发写指令
func (d *DiskKV) Update(ents []sm.Entry) ([]sm.Entry, error) {
	db := (*pebbledb)(atomic.LoadPointer(&d.db))
	for i := range ents {
		cmd := &pb.RedisCommand{}
		if err := proto.Unmarshal(ents[i].Cmd, cmd); err != nil {
			panic(err)
		}

		cmdName := strings.ToLower(cmd.Args[0])
		result := sm.Result{Value: uint64(ResultCodeFailure)}

		if cmdName == execBatchCommand {
			resp, err := d.execBatch(d.bitdb, db, cmd.Args)
			if err == nil {
				result.Value = uint64(ResultCodeSuccess)
				if data, ok := resp.Response.([]byte); ok {
					result.Data = data
				}
			} else {
				result.Data = []byte(err.Error())
			}
		} else if cmdName == batchProposeCommand {
			data, err := executeBatchPropose(d.bitdb, db, cmd.Args)
			if err == nil {
				result.Value = uint64(ResultCodeSuccess)
				result.Data = data
			} else {
				result.Data = []byte(err.Error())
			}
		} else if handler, ok := writeHandlers[cmdName]; ok {
			resp, err := handler(d.bitdb, db, cmd.Args)
			if err == nil {
				if cmdName == "zadd" || cmdName == "zincrby" {
					if len(cmd.Args) >= 2 {
						NotifyBZPopWaiters(cmd.Args[1])
					}
				}
				result.Value = uint64(ResultCodeSuccess)
				if resp.Response != nil {
					switch v := resp.Response.(type) {
					case []byte:
						result.Data = v
					case int64:
						b := make([]byte, 8)
						binary.BigEndian.PutUint64(b, uint64(v))
						result.Data = b
					case int:
						b := make([]byte, 8)
						binary.BigEndian.PutUint64(b, uint64(v))
						result.Data = b
					case string:
						result.Data = []byte(v)
					case []string:
						b, _ := json.Marshal(v)
						result.Data = b
					}
				}
			} else {
				result.Data = []byte(err.Error())
			}
		} else {
			result.Data = []byte(fmt.Sprintf("ERR unknown write command '%s'", cmdName))
		}

		ents[i].Result = result
		d.lastApplied = ents[i].Index
	}

	// 更新持久化的 Applied Index
	if err := d.saveAppliedIndex(db, d.lastApplied); err != nil {
		return nil, err
	}
	return ents, nil
}

// Sync synchronizes all in-core state of the state machine. Since the Update
// method in this example already does that every time when it is invoked, the
// Sync method here is a NoOP.
func (d *DiskKV) Sync() error {
	db := (*pebbledb)(atomic.LoadPointer(&d.db))
	wb := db.db.NewBatch()

	d.bitdb.Range(func(key, value interface{}) bool {

		keyName, _ := key.(string)
		v, ok := value.(*base.KeyNode)
		if !ok {
			return true
		}

		keyType := v.KeyType
		switch keyType {
		case "bitmap":
			// 持有读锁检查时间戳并序列化，避免竞态
			v.Lock.RLock()
			synced := v.SyncedAt
			updated := v.UpdatedAt

			if synced >= updated {
				v.Lock.RUnlock()
				return true
			}

			buf := new(bytes.Buffer)
			v.Bitmap.WriteTo(buf)
			v.Lock.RUnlock()

			data := buf.Bytes()
			obj := &pb.Value{
				Key:       keyName,
				Type:      pb.KeyType_Bitmap,
				Value:     []byte(data),
				ExpireAt:  uint64(0),
				LeftValue: encodeBitmapTimestamps(updated, updated),
			}

			s, err := proto.Marshal(obj)
			if err != nil {
				slog.Error("failed to marshal value", "key", keyName, "error", err)
				return false
			}

			if err := wb.Set([]byte(keyName), s, nil); err != nil {
				slog.Error("failed to set value", "key", keyName, "error", err)
				return false
			}

			v.Lock.Lock()
			v.SyncedAt = updated
			v.Lock.Unlock()
			return true
		default:
		}
		return true
	})

	option := &pebble.WriteOptions{Sync: true}
	if err := db.db.Apply(wb, option); err != nil {
		return err
	}
	defer wb.Close()
	return nil
}

type diskKVCtx struct {
	db       *pebbledb
	snapshot *pebble.Snapshot
}

// PrepareSnapshot prepares snapshotting. PrepareSnapshot is responsible to
// capture a state identifier that identifies a point in time state of the
// underlying data. In this example, we use Pebble's snapshot feature to
// achieve that.
func (d *DiskKV) PrepareSnapshot() (interface{}, error) {
	if d.closed.Load() {
		panic("prepare snapshot called after Close()")
	}
	if d.aborted.Load() {
		panic("prepare snapshot called after abort")
	}
	db := (*pebbledb)(atomic.LoadPointer(&d.db))

	return &diskKVCtx{
		db:       db,
		snapshot: db.db.NewSnapshot(),
	}, nil
}

func iteratorIsValid(iter *pebble.Iterator) bool {
	return iter.Valid()
}

// saveToWriter saves Pebble state plus in-memory bitmaps to the snapshot stream.
// Bitmap entries in bitdb override any stale bitmap copies in Pebble.
func (d *DiskKV) saveToWriter(db *pebbledb,
	ss *pebble.Snapshot, w io.Writer) error {
	iter := ss.NewIter(db.ro)
	defer iter.Close()

	entries := make(map[string]*pb.Value)
	for iter.First(); iteratorIsValid(iter); iter.Next() {
		key := string(iter.Key())
		if key == appliedIndexKey {
			entries[key] = &pb.Value{
				Key:   key,
				Value: append([]byte(nil), iter.Value()...),
			}
			continue
		}
		kv := &pb.Value{}
		if err := proto.Unmarshal(iter.Value(), kv); err != nil {
			entries[key] = rawPebbleSnapshotEntry(key, iter.Value())
			continue
		}
		kv.Key = key
		if kv.Type == pb.KeyType_Bitmap {
			continue
		}
		entries[key] = kv
	}

	var bitmapErr error
	d.bitdb.Range(func(key, value interface{}) bool {
		keyName, _ := key.(string)
		node, ok := value.(*base.KeyNode)
		if !ok || node.KeyType != "bitmap" {
			return true
		}
		val, err := bitmapToValue(keyName, node)
		if err != nil {
			bitmapErr = err
			return false
		}
		entries[keyName] = val
		return true
	})
	if bitmapErr != nil {
		return bitmapErr
	}

	values := make([]*pb.Value, 0, len(entries))
	for _, kv := range entries {
		values = append(values, kv)
	}

	sz := make([]byte, 8)
	if _, err := w.Write([]byte(snapshotMagic)); err != nil {
		return err
	}
	binary.LittleEndian.PutUint64(sz, uint64(len(values)))
	if _, err := w.Write(sz); err != nil {
		return err
	}
	for _, dataKv := range values {
		data, err := proto.Marshal(dataKv)
		if err != nil {
			panic(err)
		}
		binary.LittleEndian.PutUint64(sz, uint64(len(data)))
		if _, err := w.Write(sz); err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
	}
	return nil
}

// SaveSnapshot saves the state machine state identified by the state
// identifier provided by the input ctx parameter. Note that SaveSnapshot
// is not suppose to save the latest state.
func (d *DiskKV) SaveSnapshot(ctx interface{},
	w io.Writer, done <-chan struct{}) error {
	if d.closed.Load() {
		panic("prepare snapshot called after Close()")
	}
	if d.aborted.Load() {
		panic("prepare snapshot called after abort")
	}
	ctxdata := ctx.(*diskKVCtx)
	db := ctxdata.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	ss := ctxdata.snapshot
	defer ss.Close()
	return d.saveToWriter(db, ss, w)
}

// RecoverFromSnapshot recovers the state machine state from snapshot. The
// snapshot is recovered into a new DB first and then atomically swapped with
// the existing DB to complete the recovery.
func (d *DiskKV) RecoverFromSnapshot(r io.Reader,
	done <-chan struct{}) error {

	slog.Info("recovering state machine from snapshot")
	if d.closed.Load() {
		panic("recover from snapshot called after Close()")
	}
	dir := getNodeDBDirName(d.clusterID, d.nodeID)
	dbdir := getNewRandomDBDirName(dir)
	oldDirName, err := getCurrentDBDirName(dir)
	if err != nil {
		return err
	}
	db, err := createDB(dbdir)
	if err != nil {
		return err
	}
	total, err := readSnapshotCount(r)
	if err != nil {
		return err
	}
	sz := make([]byte, 8)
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
		if dataKv.Key == appliedIndexKey {
			if err := wb.Set([]byte(dataKv.Key), dataKv.Value, db.syncwo); err != nil {
				return err
			}
			continue
		}
		if isRawPebbleSnapshotEntry(dataKv) {
			if err := wb.Set([]byte(dataKv.Key), dataKv.Value, db.wo); err != nil {
				return err
			}
			continue
		}
		pebbleKV := *dataKv
		pebbleKV.Key = ""
		stored, err := proto.Marshal(&pebbleKV)
		if err != nil {
			panic(err)
		}
		if err := wb.Set([]byte(dataKv.Key), stored, db.wo); err != nil {
			return err
		}
	}
	if err := db.db.Apply(wb, db.syncwo); err != nil {
		return err
	}
	if err := saveCurrentDBDirName(dir, dbdir); err != nil {
		return err
	}
	if err := replaceCurrentDBFile(dir); err != nil {
		return err
	}
	newLastApplied, err := d.queryAppliedIndex(db)
	if err != nil {
		panic(err)
	}
	// when d.lastApplied == newLastApplied, it probably means there were some
	// dummy entries or membership change entries as part of the new snapshot
	// that never reached the SM and thus never moved the last applied index
	// in the SM snapshot.
	if d.lastApplied > newLastApplied {
		panic("last applied not moving forward")
	}
	d.lastApplied = newLastApplied
	old := (*pebbledb)(atomic.SwapPointer(&d.db, unsafe.Pointer(db)))
	if old != nil {
		old.close()
	}
	parent := filepath.Dir(oldDirName)
	if err := os.RemoveAll(oldDirName); err != nil {
		return err
	}
	if err := syncDir(parent); err != nil {
		return err
	}

	d.bitdb.Range(func(key, _ interface{}) bool {
		d.bitdb.Delete(key)
		return true
	})
	return restoreBitmaps(d.bitdb, db)
}

// Close closes the state machine.
func (d *DiskKV) Close() error {
	db := (*pebbledb)(atomic.SwapPointer(&d.db, unsafe.Pointer(nil)))
	if db != nil {
		d.closed.Store(true)
		db.close()
	} else {
		if d.closed.Load() {
			panic("close called twice")
		}
	}
	return nil
}

// Lookup 使用注册表分发读指令
func (d *DiskKV) Lookup(query interface{}) (interface{}, error) {
	cmd, ok := query.(RedisCommand)
	if !ok {
		return nil, errors.New("invalid query type")
	}

	cmdName := strings.ToLower(cmd.Args[0])
	if cmdName == "scan" {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := scan(d.bitdb, db, cmd.Args, cmd.DB)
		resp := RedisResponse{DB: cmd.DB, Response: res}
		return resp, err
	}
	if handler, ok := readHandlers[cmdName]; ok {
		resp, err := handler(d, cmd.Args)
		resp.DB = cmd.DB
		return resp, err
	}

	return RedisResponse{DB: cmd.DB}, fmt.Errorf("ERR unknown read command %s", cmdName)
}

func handleKVReadCommand(d *DiskKV, args []string) (RedisResponse, error) {
	db := (*pebbledb)(atomic.LoadPointer(&d.db))
	return getkey(d.bitdb, db, args)
}

func handleKeysCommand(d *DiskKV, args []string) (RedisResponse, error) {
	db := (*pebbledb)(atomic.LoadPointer(&d.db))
	return keys(d.bitdb, db, args)
}

func handleKVWriteCommand(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	command := strings.ToLower(args[0])
	var err error
	switch command {
	case "set":
		var applied bool
		applied, err = setkey(bitdb, kvdb, args)
		if applied {
			resp.Response = []byte("OK")
		}
	case "expire":
		var val int64
		val, err = expire(bitdb, kvdb, args)
		resp.Response = val
	case "persist":
		var val int64
		val, err = persist(bitdb, kvdb, args)
		resp.Response = val
	case "mset":
		err = mset(bitdb, kvdb, args)
	case "lpush":
		var val int64
		val, err = lpush(bitdb, kvdb, args)
		resp.Response = val
	case "lpop":
		var val interface{}
		val, err = lpop(bitdb, kvdb, args)
		resp.Response = val
	case "rpush":
		var val int64
		val, err = rpush(bitdb, kvdb, args)
		resp.Response = val
	case "rpop":
		var val interface{}
		val, err = rpop(bitdb, kvdb, args)
		resp.Response = val
	case "sadd":
		var val int64
		val, err = sadd(bitdb, kvdb, args)
		resp.Response = val
	case "srem":
		var val int64
		val, err = srem(bitdb, kvdb, args)
		resp.Response = val
	case "smove":
		var val int
		val, err = smove(bitdb, kvdb, args)
		resp.Response = val
	case "sdiffstore":
		var val int64
		val, err = sdiffstore(bitdb, kvdb, args)
		resp.Response = val
	case "sinterstore":
		var val int64
		val, err = sinterstore(bitdb, kvdb, args)
		resp.Response = val
	case "sunionstore":
		var val int64
		val, err = sunionstore(bitdb, kvdb, args)
		resp.Response = val
	case "hset", "hmset":
		var val int64
		val, err = hset(bitdb, kvdb, args)
		resp.Response = val
	case "hdel":
		var val int64
		val, err = hdel(bitdb, kvdb, args)
		resp.Response = val
	case "hincrby":
		var val int64
		val, err = hincrby(bitdb, kvdb, args)
		resp.Response = val
	case "hincrbyfloat":
		var val string
		val, err = hincrbyfloat(bitdb, kvdb, args)
		resp.Response = val
	case "hsetnx":
		var val int64
		val, err = hsetnx(bitdb, kvdb, args)
		resp.Response = val
	case "zadd":
		var val interface{}
		val, err = zadd(bitdb, kvdb, args)
		resp.Response = val
	case "zrem":
		var val int64
		val, err = zrem(bitdb, kvdb, args)
		resp.Response = val
	case "zincrby":
		var val string
		val, err = zincrby(bitdb, kvdb, args)
		resp.Response = val
	case "zremrangebyrank":
		var val int64
		val, err = zremrangebyrank(bitdb, kvdb, args)
		resp.Response = val
	case "zremrangebyscore":
		var val int64
		val, err = zremrangebyscore(bitdb, kvdb, args)
		resp.Response = val
	case "zremrangebylex":
		var val int64
		val, err = zremrangebylex(bitdb, kvdb, args)
		resp.Response = val
	case "zpopmin":
		var val []string
		val, err = zpopmin(bitdb, kvdb, args)
		resp.Response = val
	case "zpopmax":
		var val []string
		val, err = zpopmax(bitdb, kvdb, args)
		resp.Response = val
	case "xadd":
		var val string
		val, err = xadd(bitdb, kvdb, args)
		resp.Response = val
	case "zunionstore":
		var val int64
		val, err = zunionstore(bitdb, kvdb, args)
		resp.Response = val
	case "zinterstore":
		var val int64
		val, err = zinterstore(bitdb, kvdb, args)
		resp.Response = val
	case "spop":
		var val interface{}
		val, err = spop(bitdb, kvdb, args)
		resp.Response = val
	case "del":
		var val int64
		val, err = del(bitdb, kvdb, args)
		resp.Response = val
	case "flushdb":
		resp, err = flushdb(bitdb, kvdb, args)
	case "incr":
		var val int64
		val, err = incr(bitdb, kvdb, args)
		resp.Response = val
	case "incrby":
		var val int64
		val, err = incrby(bitdb, kvdb, args)
		resp.Response = val
	case "decr":
		var val int64
		val, err = decr(bitdb, kvdb, args)
		resp.Response = val
	case "decrby":
		var val int64
		val, err = decrby(bitdb, kvdb, args)
		resp.Response = val
	default:
		return resp, fmt.Errorf("ERR unknown write command %s", command)
	}
	return resp, err
}

func handleBitReadCommand(bitmap *sync.Map, args []string) (RedisResponse, error) {

	resp := RedisResponse{}

	command := strings.ToLower(args[0])
	switch command {
	case "getbit":
		exist, err := getbit(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = exist
		return resp, nil
	case "getbits":
		arr, err := getbits(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitofindexes":
		arr, err := bitofindexes(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitindexof":
		bitindex, err := bitindexof(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = bitindex
		return resp, nil
	case "bitindexesof":
		arr, err := bitindexesof(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitand":
		arr, err := bitand(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitor":
		arr, err := bitor(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitnot":
		arr, err := bitnot(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil

	case "bitcount":
		count, err := bitcount(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = count
		return resp, nil
	case "bitseq":
		arr, err := bitseq(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil
	case "bitrange":
		arr, err := bitrange(bitmap, args)
		if err != nil {
			return resp, err
		}
		resp.Response = arr
		return resp, nil

	default:
	}
	return resp, fmt.Errorf("ERR unknown read command %s", command)
}

func handleBitWriteCommand(bitmap *sync.Map, args []string) error {

	command := strings.ToLower(args[0])
	switch command {
	case "setbit":
		_, err := setbit(bitmap, args)
		return err
	case "setbits":
		key := args[1]
		state := args[2]
		status := false
		if state == "1" {
			status = true
		} else {
			status = false
		}

		lefts := args[3:]
		indexes, err := getIndexes(lefts)
		if err != nil {
			msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
			return errors.New(msg)
		}
		err = setbits(bitmap, key, status, indexes)
		if err != nil {
			return err
		}
	default:
	}
	//
	return nil
}

// ... (省略 Open, Close, Sync, Snapshot 等其他生命周期函数，保持不变) ...
