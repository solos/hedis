package raft

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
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
)


const (
       appliedIndexKey    string = "disk_kv_applied_index"
       testDBDirName      string = "data"
       currentDBFilename  string = "current"
       updatingDBFilename string = "current.updating"
       ResultCodeSuccess  uint64 = 0
       ResultCodeFailure  uint64 = 1
)

//
// Note: this is an example demonstrating how to use the on disk state machine
// feature in Dragonboat. it assumes the underlying db only supports Get, Put
// and TakeSnapshot operations. this is not a demonstration on how to build a
// distributed key-value database.
//
type RedisCommand struct {
       DB   int
       Args []string
}

type RedisResponse struct {
       DB       int
       Code     int
       Type     int
       Error    error
       Array    []int64
       Response interface{}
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
       syncwo := &pebble.WriteOptions{Sync: false}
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
       data, err := ioutil.ReadAll(f)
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
	readHandlers["keys"] = handleKeysCommand
	readHandlers["lrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := lrange(d.bitdb, db, args)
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
		if len(args) < 3 {
			return RedisResponse{}, errors.New("ERR wrong number of arguments for 'hmget' command")
		}
		key := args[1]
		fields := args[2:]
		var results []string
		for _, f := range fields {
			val, _ := hget(d.bitdb, db, []string{"hget", key, f})
			if val == nil {
				results = append(results, "") // Redis returns nil for missing fields, we'll use empty string for now or handle in funcs.go
			} else {
				results = append(results, val.(string))
			}
		}
		return RedisResponse{Response: results}, nil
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
	writeHandlers["incr"] = handleKVWriteCommand
	writeHandlers["incrby"] = handleKVWriteCommand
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
		err := handleBitWriteCommand(bitdb, args)
		return RedisResponse{}, err
	}
	writeHandlers["setbits"] = func(bitdb *sync.Map, db *pebbledb, args []string) (RedisResponse, error) {
		err := handleBitWriteCommand(bitdb, args)
		return RedisResponse{}, err
	}
}

func cleanupNodeDataDir(dir string) error {
       os.RemoveAll(filepath.Join(dir, updatingDBFilename))
       dbdir, err := getCurrentDBDirName(dir)
       if err != nil {
               return err
       }
       files, err := ioutil.ReadDir(dir)
       if err != nil {
               return err
       }
       for _, fi := range files {
               if !fi.IsDir() {
                       continue
               }
               fmt.Printf("dbdir %s, fi.name %s, dir %s\n", dbdir, fi.Name(), dir)
               toDelete := filepath.Join(dir, fi.Name())
               if toDelete != dbdir {
                       fmt.Printf("removing %s\n", toDelete)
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
	closed      bool
	aborted     bool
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
	return appliedIndex, nil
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

		if handler, ok := writeHandlers[cmdName]; ok {
			resp, err := handler(d.bitdb, db, cmd.Args)
			if err == nil {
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
			}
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
       fmt.Println("sync")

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

                       synced := v.SyncedAt
                       updated := v.UpdatedAt

                       if synced >= updated {
                               return true
                       }

                       buf := new(bytes.Buffer)
                       //v.Lock.RLock()
                       bit := v.Bitmap
                       bit.WriteTo(buf)
                       //v.Lock.RUnlock()

                       data := buf.Bytes()
                       obj := &pb.Value{
                               Key:      keyName,
                               Type:     pb.KeyType_Bitmap,
                               Value:    []byte(data),
                               ExpireAt: uint64(0),
                       }

                       s, err := proto.Marshal(obj)
                       if err != nil {
                               //glog.Info(err)
                               return false
                       }

                       //if err := wb.Set([]byte(dataKv.Key), []byte(dataKv.Val), db.wo)
                       if err := wb.Set([]byte(keyName), s, nil); err != nil {
                               //glog.Info(err)
                               return false
                       }

                       //v.Lock.Lock()
                       v.SyncedAt = updated
                       //v.Lock.Unlock()
                       return true
               default:
               }
               return true
       })

       option := &pebble.WriteOptions{Sync: true}
       wb.LogData(nil, option) //sync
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
       if d.closed {
               panic("prepare snapshot called after Close()")
       }
       if d.aborted {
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

// saveToWriter saves all existing key-value pairs to the provided writer.
// As an example, we use the most straight forward way to implement this.
func (d *DiskKV) saveToWriter(db *pebbledb,
       ss *pebble.Snapshot, w io.Writer) error {
       iter := ss.NewIter(db.ro)
       defer iter.Close()

       values := make([]*pb.Value, 0)
       for iter.First(); iteratorIsValid(iter); iter.Next() {
               kv := &pb.Value{}
               if err := proto.Unmarshal(iter.Value(), kv); err != nil {
                       //panic(err)
                       continue
               }
               kv.Key = string(iter.Key())
               values = append(values, kv)
       }
       count := uint64(len(values))
       sz := make([]byte, 8)
       binary.LittleEndian.PutUint64(sz, count)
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
       if d.closed {
               panic("prepare snapshot called after Close()")
       }
       if d.aborted {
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

       fmt.Println("recover from snapshot")
       if d.closed {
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
               wb.Set([]byte(dataKv.Key), []byte(dataKv.Value), db.wo)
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
       return syncDir(parent)
}

// Close closes the state machine.
func (d *DiskKV) Close() error {
       db := (*pebbledb)(atomic.SwapPointer(&d.db, unsafe.Pointer(nil)))
       if db != nil {
               d.closed = true
               db.close()
       } else {
               if d.closed {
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
	if command == "set" {
		err = setkey(bitdb, kvdb, args)
	} else if command == "mset" {
		err = mset(bitdb, kvdb, args)
	} else if command == "lpush" {
		var val int64
		val, err = lpush(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "lpop" {
		var val interface{}
		val, err = lpop(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "rpush" {
		var val int64
		val, err = rpush(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "rpop" {
		var val interface{}
		val, err = rpop(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "sadd" {
		var val int64
		val, err = sadd(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "srem" {
		var val int64
		val, err = srem(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "smove" {
		var val int
		val, err = smove(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "sdiffstore" {
		var val int64
		val, err = sdiffstore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "sinterstore" {
		var val int64
		val, err = sinterstore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "sunionstore" {
		var val int64
		val, err = sunionstore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "hset" {
		var val int64
		val, err = hset(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "hdel" {
		var val int64
		val, err = hdel(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "hincrby" {
		var val int64
		val, err = hincrby(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "hincrbyfloat" {
		var val string
		val, err = hincrbyfloat(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "hsetnx" {
		var val int64
		val, err = hsetnx(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zadd" {
		var val interface{}
		val, err = zadd(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zrem" {
		var val int64
		val, err = zrem(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zincrby" {
		var val string
		val, err = zincrby(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zremrangebyrank" {
		var val int64
		val, err = zremrangebyrank(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zremrangebyscore" {
		var val int64
		val, err = zremrangebyscore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zremrangebylex" {
		var val int64
		val, err = zremrangebylex(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zpopmin" {
		var val []string
		val, err = zpopmin(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zpopmax" {
		var val []string
		val, err = zpopmax(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "xadd" {
		var val string
		val, err = xadd(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zunionstore" {
		var val int64
		val, err = zunionstore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "zinterstore" {
		var val int64
		val, err = zinterstore(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "spop" {
		var val interface{}
		val, err = spop(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "del" {
		err = del(bitdb, kvdb, args)
	} else if command == "incr" {
		var val int64
		val, err = incr(bitdb, kvdb, args)
		resp.Response = val
	} else if command == "incrby" {
		var val int64
		val, err = incrby(bitdb, kvdb, args)
		resp.Response = val
	} else {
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
		err := setbit(bitmap, args)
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

