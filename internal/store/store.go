//go:build legacy

// Package store is the pre-Raft local Pebble layer. Build with -tags legacy; not used by cmd/main.
package store

import (
	"bytes"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
)

const DBSIZE = 16

var (
	maps    []*sync.Map
	kvdbs   []*pebble.DB
	bitdbs  []*pebble.DB
	listdbs []*pebble.DB

	storeOnce sync.Once
	storeErr  error
)

func openStore() error {
	maps = make([]*sync.Map, DBSIZE)
	kvdbs = make([]*pebble.DB, DBSIZE)
	bitdbs = make([]*pebble.DB, DBSIZE)
	listdbs = make([]*pebble.DB, DBSIZE)

	dbOptions := &pebble.Options{
		Cache:                    pebble.NewCache(int64(2048 * 1024 * 1024 / 2)),
		MaxOpenFiles:             500000,
		MemTableSize:             4 * 1024 * 1024 / 4,
		MaxConcurrentCompactions: runtime.NumCPU(),
		DisableWAL:               false,
	}
	for i := 0; i < DBSIZE; i++ {
		var mp sync.Map
		maps[i] = &mp

		path := fmt.Sprintf("db/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			slog.Info("failed to open db", "path", path, "error", err)
			return err
		}
		kvdbs[i] = db

		listPath := fmt.Sprintf("listdb/%d", i)
		listDB, err := pebble.Open(listPath, dbOptions)
		if err != nil {
			slog.Info("failed to open listdb", "path", listPath, "error", err)
			return err
		}
		listdbs[i] = listDB

		bitPath := fmt.Sprintf("bitdb/%d", i)
		bitDB, err := pebble.Open(bitPath, dbOptions)
		if err != nil {
			slog.Info("failed to open bitdb", "path", bitPath, "error", err)
			return err
		}
		bitdbs[i] = bitDB
	}
	return nil
}

func ensureStore() error {
	storeOnce.Do(func() {
		storeErr = openStore()
	})
	return storeErr
}

func validIndex(index int) bool {
	return index >= 0 && index < DBSIZE
}

// Init opens legacy Pebble stores and loads bitmap metadata. Not used by the Raft main path.
func Init() error {
	if err := ensureStore(); err != nil {
		return err
	}
	return loadStore(maps, bitdbs)
}

func loadStore(maps []*sync.Map, bitdbs []*pebble.DB) error {
	i := 0
	for i < DBSIZE {
		bt := maps[i]
		db := bitdbs[i]

		iter := db.NewIter(nil)
		for iter.First(); iter.Valid(); iter.Next() {
			key := iter.Key()
			v := iter.Value()
			obj := &pb.Value{}
			err := proto.Unmarshal(v, obj)
			if err != nil {
				slog.Info("failed to unmarshal value", "error", err)
				return err
			}

			expireAt := obj.ExpireAt
			ts := uint64(time.Now().UnixNano())

			_keyType := obj.Type
			keyType := ""
			switch _keyType {
			case pb.KeyType_List:
				keyType = "list"
				leftRb := roaring64.New()
				rightRb := roaring64.New()
				if len(obj.LeftValue) > 0 {
					leftData, err := snappy.Decode(nil, []byte(obj.LeftValue))
					if err != nil {
						slog.Info("failed to decode left value", "error", err)
						return err
					}
					leftRb.ReadFrom(bytes.NewReader(leftData))

				}
				if len(obj.RightValue) > 0 {
					rightData, err := snappy.Decode(nil, []byte(obj.RightValue))
					if err != nil {
						slog.Info("failed to decode right value", "error", err)
						return err
					}
					rightRb.ReadFrom(bytes.NewReader(rightData))
				}

				node := base.KeyNode{Key: string(key), KeyType: keyType, ExpireAt: expireAt, LeftBitmap: leftRb, RightBitmap: rightRb}
				bt.Store(string(key), &node)

			case pb.KeyType_Bitmap:
				keyType = "bitmap"

				originalData, err := snappy.Decode(nil, []byte(obj.Value))
				if err != nil {
					slog.Info("failed to decode value", "error", err)
					return err
				}
				rb := roaring64.New()
				rb.ReadFrom(bytes.NewReader(originalData))
				node := base.KeyNode{Key: string(key), KeyType: keyType, ExpireAt: expireAt, Bitmap: rb, UpdatedAt: ts, SyncedAt: ts}
				bt.Store(string(key), &node)

			default:
			}

		}
		if err := iter.Close(); err != nil {
			slog.Info("failed to close iterator", "error", err)
		}
		i += 1
	}
	return nil
}

func Close() {
	if err := ensureStore(); err != nil {
		return
	}
	i := 0
	for i < DBSIZE {
		syncDB(i)
		db := kvdbs[i]
		db.Close()
		i += 1
	}
}

func Sync(index int) {
	if !validIndex(index) {
		return
	}
	if err := ensureStore(); err != nil {
		return
	}
	syncDB(index)
}

func syncDB(index int) {
	db := kvdbs[index]
	db.LogData(nil, pebble.Sync)
}

func Flush() {
	if err := ensureStore(); err != nil {
		return
	}
	i := 0
	for i < DBSIZE {
		syncDB(i)
		i += 1
	}
}

func Load(index int, key string) (interface{}, bool) {
	if !validIndex(index) {
		return nil, false
	}
	if err := ensureStore(); err != nil {
		return nil, false
	}
	m := maps[index]
	v, ok := m.Load(key)
	return v, ok
}

func Store(index int, key string, value interface{}) {
	if !validIndex(index) {
		return
	}
	if err := ensureStore(); err != nil {
		return
	}
	m := maps[index]
	m.Store(key, value)
}

func Get(index int, key string) ([]byte, error) {
	if !validIndex(index) {
		return nil, fmt.Errorf("store: db index %d out of range", index)
	}
	if err := ensureStore(); err != nil {
		return nil, err
	}
	if kvdbs[index] == nil {
		return nil, fmt.Errorf("store: kv db %d not open", index)
	}
	db := kvdbs[index]

	value, closer, err := db.Get([]byte(key))
	if err != nil {
		return nil, err
	}

	if err := closer.Close(); err != nil {
		fmt.Println(err)
		return nil, err
	}

	return value, nil
}

func Delete(index int, key string, option *pebble.WriteOptions) error {
	if !validIndex(index) {
		return fmt.Errorf("store: db index %d out of range", index)
	}
	if err := ensureStore(); err != nil {
		return err
	}
	db := kvdbs[index]
	if err := db.Delete([]byte(key), option); err != nil {
		return err
	}
	return nil
}

func Set(index int, key string, value []byte, option *pebble.WriteOptions) error {
	if !validIndex(index) {
		return fmt.Errorf("store: db index %d out of range", index)
	}
	if err := ensureStore(); err != nil {
		return err
	}
	db := kvdbs[index]
	if err := db.Set([]byte(key), value, option); err != nil {
		slog.Info("failed to set value", "key", key, "error", err)
		return err
	}
	return nil
}

func BitdbSet(index int, key string, value []byte, option *pebble.WriteOptions) error {
	if !validIndex(index) {
		return fmt.Errorf("store: db index %d out of range", index)
	}
	if err := ensureStore(); err != nil {
		return err
	}
	db := bitdbs[index]
	if err := db.Set([]byte(key), value, option); err != nil {
		slog.Info("failed to set bitdb value", "key", key, "error", err)
		return err
	}
	return nil
}

func BitmapSync() {
	if err := ensureStore(); err != nil {
		return
	}
	for i := range maps {
		bt := maps[i]

		if bt == nil {
			continue
		}

		bt.Range(func(key, value interface{}) bool {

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
				v.Lock.RLock()
				bit := v.Bitmap
				bit.WriteTo(buf)
				v.Lock.RUnlock()

				compressedData := snappy.Encode(nil, buf.Bytes())
				obj := &pb.Value{
					Key:      keyName,
					Type:     pb.KeyType_Bitmap,
					Value:    []byte(compressedData),
					ExpireAt: uint64(0),
				}

				s, err := proto.Marshal(obj)
				if err != nil {
					slog.Info("failed to marshal bitmap object", "error", err)
					return false
				}

				if err := BitdbSet(i, keyName, s, pebble.Sync); err != nil {
					slog.Info("failed to set bitmap to bitdb", "key", keyName, "error", err)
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
	}
}
