package main

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	//"github.com/cockroachdb/pebble"
	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/glog"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	"hedis/internal/bitmap"
	"hedis/internal/funcs"
	"hedis/internal/kv"
	pb "hedis/internal/proto/types"
	"hedis/internal/snowflake"
	//"hedis/internal/kv"
)

var addr = ":6380"

func loadStore(maps []*sync.Map, bitdbs []*pebble.DB) error {
	i := 0
	for i < 16 {
		bt := maps[i]
		db := bitdbs[i]

		iter := db.NewIter(nil)
		for iter.First(); iter.Valid(); iter.Next() {
			key := iter.Key()
			v := iter.Value()
			obj := &pb.Value{}
			err := proto.Unmarshal(v, obj)
			if err != nil {
				glog.Info(err)
				return err
			}

			expireAt := obj.ExpireAt
			ts := uint64(tsc.UnixNano())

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
						glog.Info(err)
						return err
					}
					leftRb.ReadFrom(bytes.NewReader(leftData))

				}
				if len(obj.RightValue) > 0 {
					rightData, err := snappy.Decode(nil, []byte(obj.RightValue))
					if err != nil {
						glog.Info(err)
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
					glog.Info(err)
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
			glog.Info(err)
		}
		i += 1
	}
	return nil
}

func main() {

	snowflake.Init()
	// := make([]sync.Map, 256)
	// map[string]map[string]int{}
	// {"x": {"a": 1, "b": 2}}
	// x.a 1
	// x.b 2
	//
	//

	/*

		kv store normal key value paires.

		maps store meta of special types:
			list
			dict
			zset
			set
			bitmap
	*/
	//expireMaps := make([]sync.Map, 256)

	kvdbs := make([]*pebble.DB, 64)
	maps := make([]*sync.Map, 64)
	//listMaps := make([]sync.Map, 256)
	//dictMaps := make([]sync.Map, 256)
	//setMaps := make([]sync.Map, 256)
	//zsetMaps := make([]sync.Map, 256)

	//info map
	pses := make([]redcon.PubSub, 64)
	bitdbs := make([]*pebble.DB, 64)
	listDBs := make([]*pebble.DB, 64)

	dbOptions := &pebble.Options{
		Cache:                    pebble.NewCache(int64(2048 * 1024 * 1024 / 2)),
		MaxOpenFiles:             50000,
		MemTableSize:             4 * 1024 * 1024 / 4,
		MaxConcurrentCompactions: runtime.NumCPU(),
	}
	i := 0
	for i < 16 {
		var mp sync.Map
		maps[i] = &mp
		path := fmt.Sprintf("db/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			glog.Info(err)
		}
		kvdbs[i] = db
		i += 1
	}

	i = 0
	for i < 16 {
		path := fmt.Sprintf("listdb/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			glog.Info(err)
		}
		listDBs[i] = db
		i += 1
	}

	i = 0
	for i < 16 {
		path := fmt.Sprintf("bitdb/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			glog.Info(err)
		}
		bitdbs[i] = db
		i += 1
	}

	loadStore(maps, bitdbs)

	go func() {
		t1 := time.NewTicker(60 * time.Second)
		for {

			select {
			case <-t1.C:
				for i := range maps {
					bt := maps[i]
					db := bitdbs[i]
					//last_synced
					//if key last_updated > last_synced then sync else continue

					if bt == nil {
						continue
					}

					//db last updated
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
								glog.Info(err)
								return false
							}

							if err := db.Set([]byte(keyName), s, pebble.Sync); err != nil {
								glog.Info(err)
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
		}
	}()

	go log.Printf("started server at %s", addr)

	ch := make(chan os.Signal)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ch

		for _, v := range kvdbs {
			if v != nil {
				v.Flush()
				v.Close()
			}
		}

		for _, v := range listDBs {
			if v != nil {
				v.Flush()
				v.Close()
			}
		}

		for _, v := range bitdbs {
			if v != nil {
				v.Flush()
				v.Close()
			}
		}

		os.Exit(1)
	}()

	go func() {
		defer func() {
			if err := recover(); err != nil {
				//stack := StackTrace(false)
				//sentry.CaptureMessage(stack)
				glog.Info("异常处理, msg:%s ", err)
			}
		}()

		err := redcon.ListenAndServe(addr,
			func(conn redcon.Conn, cmd redcon.Command) {

				index := getDBIndex(conn)
				db := maps[index]
				kvdb := kvdbs[index]

				switch strings.ToLower(string(cmd.Args[0])) {
				default:
					conn.WriteError("ERR unknown command '" + string(cmd.Args[0]) + "'")
				case "ping":
					conn.WriteString("PONG")
				case "quit":
					conn.WriteString("OK")
					conn.Close()
				case "select":
					funcs.SelectDB(conn, cmd)
				case "getbit":
					bitmap.Getbit(conn, cmd, db)
				case "bitofindexes":
					bitmap.BitOfIndexes(conn, cmd, db)
				case "bitindexof":
					bitmap.BitIndexOf(conn, cmd, db)
				case "bitindexesof":
					bitmap.BitIndexesOf(conn, cmd, db)
				case "bitand":
					bitmap.BitAnd(conn, cmd, db)
				case "bitor":
					bitmap.BitOr(conn, cmd, db)
				case "bitnot":
					bitmap.BitNot(conn, cmd, db)
				case "bitcount":
					bitmap.Bitcount(conn, cmd, db)
				case "bitseq":
					bitmap.Bitseq(conn, cmd, db)
				case "getbits":
					bitmap.Getbits(conn, cmd, db)
				case "setbits":
					bitmap.Setbits(conn, cmd, db)
				case "setbit":
					bitmap.Setbit(conn, cmd, db)
				case "bitrange":
					bitmap.Bitrange(conn, cmd, db)
				case "set":
					kv.Set(conn, cmd, db, kvdb)
				case "get":
					kv.Get(conn, cmd, db, kvdb)
				case "incr":
					kv.Incr(conn, cmd, db, kvdb)
				case "incrby":
					kv.Incr(conn, cmd, db, kvdb)
				case "del":
					kv.Del(conn, cmd, db, kvdb)
				case "publish":
					index := getDBIndex(conn)
					ps := &pses[index]
					funcs.Publish(conn, cmd, ps)
				case "subscribe", "psubscribe":
					index := getDBIndex(conn)
					ps := &pses[index]
					funcs.Subscribe(conn, cmd, ps)
				case "lpush":
					kv.LPush(conn, cmd, db, kvdb)
				case "lpop":
					kv.LPop(conn, cmd, db, kvdb)
				case "rpush":
					kv.RPush(conn, cmd, db, kvdb)
				case "rpop":
					kv.RPop(conn, cmd, db, kvdb)
				}
			},
			func(conn redcon.Conn) bool {
				// Use this function to accept or deny the connection.
				// log.Printf("accept: %s", conn.RemoteAddr())
				return true
			},
			func(conn redcon.Conn, err error) {
				// This is called when the connection has been closed
				if err != nil {
					glog.Info(err)
				}
			},
		)
		if err != nil {
			glog.Info(err)
		}

	}()

	select {}

}

func StackTrace(all bool) string {
	buf := make([]byte, 20480)
	number := runtime.Stack(buf, all)
	stack := string(buf[:number])
	return string(stack)
}

func getDBIndex(conn redcon.Conn) uint32 {
	ctx := conn.Context()
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		index := uint32(0)
		return index
	}
	index, ok := ct["db"].(uint32)
	if !ok {
		index = uint32(0)
	}
	return index
}

func cleanup() {
	fmt.Println("clean up")
}
