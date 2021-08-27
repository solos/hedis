package main

import (
	"bytes"
	"fmt"
	"log"
	"runtime"
	"strings"
	"sync"
	"time"

	//"github.com/cockroachdb/pebble"
	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/tidwall/redcon"

	"hedis/internal/bitmap"
	"hedis/internal/funcs"
	"hedis/internal/kv"
	pb "hedis/internal/proto/types"
	"hedis/internal/snowflake"
	//"hedis/internal/kv"
)

var addr = ":6380"

func loadStore(bitmaps []sync.Map, bitdbs []*pebble.DB) error {
	i := 0
	for i < 16 {
		fmt.Println(i)
		bt := bitmaps[i]
		db := bitdbs[i]

		fmt.Println("load db %d", i)
		iter := db.NewIter(nil)
		for iter.First(); iter.Valid(); iter.Next() {
			fmt.Printf("%s\n", iter.Key())
			key := iter.Key()
			v := iter.Value()
			obj := &pb.Value{}
			err := proto.Unmarshal(v, obj)
			if err != nil {
				fmt.Println(err)
				return err
			}

			originalData, err := snappy.Decode(nil, []byte(obj.Value))
			if err != nil {
				fmt.Println(err)
				return err
			}

			fmt.Println("OK")

			rb := roaring64.New()
			rb.ReadFrom(bytes.NewReader(originalData))
			node := bitmap.BitmapNode{Key: string(key), ExpireAt: 0, Bitmap: rb}
			bt.Store(string(key), &node)
		}
		if err := iter.Close(); err != nil {
			log.Fatal(err)
		}
		i += 1
	}
	return nil
}

func main() {

	snowflake.Init()
	maps := make([]sync.Map, 256)
	// := make([]sync.Map, 256)
	// map[string]map[string]int{}
	// {"x": {"a": 1, "b": 2}}
	// x.a 1
	// x.b 2
	//
	//

	//expireMaps := make([]sync.Map, 256)
	bitmaps := make([]sync.Map, 16)

	pses := make([]redcon.PubSub, 256)
	kvdbs := make([]*pebble.DB, 256)
	bitdbs := make([]*pebble.DB, 256)
	listDBs := make([]*pebble.DB, 256)
	listPositiveBitmaps := make([]sync.Map, 256)
	listNegativeBitmaps := make([]sync.Map, 256)

	dbOptions := &pebble.Options{
		Cache:                    pebble.NewCache(int64(2048 * 1024 * 1024 / 2)),
		MaxOpenFiles:             50000,
		MemTableSize:             4 * 1024 * 1024 / 4,
		MaxConcurrentCompactions: runtime.NumCPU(),
	}
	i := 0
	for i < 16 {
		path := fmt.Sprintf("db/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			log.Fatal(err)
		}
		kvdbs[i] = db
		i += 1
		fmt.Println(i)
	}

	i = 0
	for i < 16 {
		path := fmt.Sprintf("listdb/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			fmt.Println("list")
			log.Fatal(err)
		}
		listDBs[i] = db
		i += 1
		fmt.Println(i)
	}

	i = 0
	for i < 16 {
		path := fmt.Sprintf("bitdb/%d", i)
		db, err := pebble.Open(path, dbOptions)
		if err != nil {
			log.Fatal(err)
		}
		bitdbs[i] = db
		i += 1
		fmt.Println(i)
	}

	loadStore(bitmaps, bitdbs)

	go func() {
		t1 := time.NewTicker(5 * time.Second)
		for {

			select {
			case <-t1.C:
				for i := range bitmaps {
					bt := bitmaps[i]
					db := bitdbs[i]

					bt.Range(func(key, value interface{}) bool {

						keyName, _ := key.(string)
						v, ok := value.(*bitmap.BitmapNode)
						if !ok {
							fmt.Println("not ok")
							return true
						}

						buf := new(bytes.Buffer)
						v.Lock.RLock()
						bit := v.Bitmap
						bit.WriteTo(buf)
						v.Lock.RUnlock()

						compressedData := snappy.Encode(nil, buf.Bytes())
						obj := &pb.Value{
							Key:      "",
							Type:     int32(0),
							Value:    []byte(compressedData),
							ExpireAt: uint64(0),
						}

						s, err := proto.Marshal(obj)
						if err != nil {
						}

						fmt.Println("save s %s", keyName)
						if err := db.Set([]byte(keyName), s, pebble.Sync); err != nil {
							log.Fatal(err)
							fmt.Println(err)
						}

						//m[fmt.Sprint(key)] = value
						return true
					})
				}
			}
		}
	}()

	go log.Printf("started server at %s", addr)
	err := redcon.ListenAndServe(addr,
		func(conn redcon.Conn, cmd redcon.Command) {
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
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Getbit(conn, cmd, bitmapDB)
			case "bitofindexes":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitOfIndexes(conn, cmd, bitmapDB)
			case "bitindexof":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitIndexOf(conn, cmd, bitmapDB)
			case "bitindexesof":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitIndexesOf(conn, cmd, bitmapDB)
			case "bitand":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitAnd(conn, cmd, bitmapDB)
			case "bitor":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitOr(conn, cmd, bitmapDB)
			case "bitnot":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.BitNot(conn, cmd, bitmapDB)
			case "bitcount":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Bitcount(conn, cmd, bitmapDB)
			case "bitseq":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Bitseq(conn, cmd, bitmapDB)
			case "getbits":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Getbits(conn, cmd, bitmapDB)
			case "setbits":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Setbits(conn, cmd, bitmapDB)
			case "setbit":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Setbit(conn, cmd, bitmapDB)
			case "bitrange":
				index := getDBIndex(conn)
				bitmapDB := &bitmaps[index]
				bitmap.Bitrange(conn, cmd, bitmapDB)
			case "set":
				index := getDBIndex(conn)
				//m := &maps[index]
				//em := &expireMaps[index]
				//funcs.Set(conn, cmd, m, em)
				db := kvdbs[index]
				kv.Set(conn, cmd, db)
			case "get":
				index := getDBIndex(conn)
				//m := &maps[index]
				//funcs.Get(conn, cmd, m, em)
				db := kvdbs[index]
				kv.Get(conn, cmd, db)
			case "del":
				index := getDBIndex(conn)
				m := &maps[index]
				funcs.Del(conn, cmd, m)
			case "publish":
				index := getDBIndex(conn)
				ps := &pses[index]
				funcs.Publish(conn, cmd, ps)
			case "subscribe", "psubscribe":
				index := getDBIndex(conn)
				ps := &pses[index]
				funcs.Subscribe(conn, cmd, ps)
			case "lpush":
				index := getDBIndex(conn)
				//m := &maps[index]
				//em := &expireMaps[index]
				//funcs.Get(conn, cmd, m, em)
				// +bitmap -bitmap
				// kvdb  uint64 -> value

				db := listDBs[index]
				bitmap := &listNegativeBitmaps[index]
				kv.LPush(conn, cmd, db, bitmap)

				/*
					{
						"list-a": {"lock": rwlock, "first": 123, "last": 456, "expire_at": 1111},
						"list-b": {"first": 123, "last": 456, "expire_at": 1111},
						"list-c": {"first": 123, "last": 456, "expire_at": 1111},
					}
				*/

			case "lpop":
				index := getDBIndex(conn)
				//m := &maps[index]
				//em := &expireMaps[index]
				//funcs.Get(conn, cmd, m, em)
				// +bitmap -bitmap
				// kvdb  uint64 -> value
				db := listDBs[index]
				positiveBitmap := &listNegativeBitmaps[index]
				negativeBitmap := &listNegativeBitmaps[index]
				kv.LPop(conn, cmd, db, positiveBitmap, negativeBitmap)

			case "rpush":
				index := getDBIndex(conn)
				//m := &maps[index]
				//em := &expireMaps[index]
				//funcs.Get(conn, cmd, m, em)
				// +bitmap -bitmap
				// kvdb  uint64 -> value
				db := listDBs[index]
				bitmap := &listPositiveBitmaps[index]
				kv.RPush(conn, cmd, db, bitmap)
			}
		},
		func(conn redcon.Conn) bool {
			// Use this function to accept or deny the connection.
			// log.Printf("accept: %s", conn.RemoteAddr())
			return true
		},
		func(conn redcon.Conn, err error) {
			// This is called when the connection has been closed
			// log.Printf("closed: %s, err: %v", conn.RemoteAddr(), err)
		},
	)
	if err != nil {
		log.Fatal(err)
	}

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
