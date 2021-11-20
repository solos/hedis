package main

import (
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
	//"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	//"github.com/cockroachdb/pebble/vfs"
	"github.com/golang/glog"
	//"github.com/golang/protobuf/proto"
	//"github.com/golang/snappy"
	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	"hedis/internal/bitmap"
	"hedis/internal/funcs"
	"hedis/internal/kv"
	"hedis/internal/store"
	//pb "hedis/internal/proto/types"
	//"hedis/internal/kv"
)

var addr = ":6380"

const DBSIZE = 16

func main() {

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

	kvdbCh := make(chan int, 10)
	go func() {
		t1 := time.NewTicker(10 * time.Second)
		for {
			select {
			case <-t1.C:
				fmt.Println("flush")
				store.Flush()

			/*
				for i := range kvdbs {
					kvdb := kvdbs[i]
					syncdb(kvdb)
				}
			*/
			/*
				info.Range(func(key, value interface{}) bool {

					dbInfo, ok := value.(*base.KeyNode)
					if !ok {
						return false
					}
					if dbInfo.SyncedAt >= dbInfo.UpdatedAt {
						return true
					}
					index, ok := key.(int)
					if !ok {
						return false
					}
					kvdb := kvdbs[index]
					info_key := "______"
					if kvdb != nil {
						if err := kvdb.Set([]byte(info_key), []byte(info_key), pebble.Sync); err != nil {
							fmt.Println(err)
							return false
						}
					}
					dbInfo.Lock.Lock()
					dbInfo.SyncedAt = dbInfo.UpdatedAt
					dbInfo.Lock.Unlock()
					info.Store(index, &dbInfo)
					return true
				})
			*/
			case <-kvdbCh:
				fmt.Println("exit")
				break
			}

		}
	}()

	bitmapCh := make(chan int, 10)
	go func() {
		t1 := time.NewTicker(60 * time.Second)
		for {

			select {
			case <-t1.C:
				//bitmap.Sync()
				fmt.Println("bit map sync")
			case <-bitmapCh:
				fmt.Println("exit")
				break

			}
		}
	}()

	go log.Printf("started server at %s", addr)

	ch := make(chan os.Signal)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ch

		bitmapCh <- 1
		kvdbCh <- 1

		store.Close()

		/*
			for _, v := range kvdbs {
				v.LogData(nil, pebble.Sync)
				v.Close()
			}

			for _, v := range listDBs {
				v.LogData(nil, pebble.Sync)
				v.Close()
			}

			for _, v := range bitdbs {
				v.LogData(nil, pebble.Sync)
				v.Close()
			}

		*/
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
				if index > DBSIZE {
					conn.WriteError("ERR db index > maxsize")
					return
				}
				//db := maps[index]
				//kvdb := kvdbs[index]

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
					bitmap.Getbit(index, conn, cmd)
				case "bitofindexes":
					bitmap.BitOfIndexes(index, conn, cmd)
				case "bitindexof":
					bitmap.BitIndexOf(index, conn, cmd)
				case "bitindexesof":
					bitmap.BitIndexesOf(index, conn, cmd)
				case "bitand":
					bitmap.BitAnd(index, conn, cmd)
				case "bitor":
					bitmap.BitOr(index, conn, cmd)
				case "bitnot":
					bitmap.BitNot(index, conn, cmd)
				case "bitcount":
					bitmap.Bitcount(index, conn, cmd)
				case "bitseq":
					bitmap.Bitseq(index, conn, cmd)
				case "getbits":
					bitmap.Getbits(index, conn, cmd)
				case "setbits":
					bitmap.Setbits(index, conn, cmd)
				case "setbit":
					bitmap.Setbit(index, conn, cmd)
				case "bitrange":
					bitmap.Bitrange(index, conn, cmd)
				case "set":
					//touch(&info, int(index))
					kv.Set(index, conn, cmd)
				case "get":
					kv.Get(index, conn, cmd)
				case "incr":
					//touch(&info, int(index))
					kv.Incr(index, conn, cmd)
				case "incrby":
					//touch(&info, int(index))
					kv.Incr(index, conn, cmd)
				case "del":
					//touch(&info, int(index))
					kv.Del(index, conn, cmd)
				case "publish":
					//index := getDBIndex(conn)
					//ps := &pses[index]
					//funcs.Publish(conn, cmd, ps)
					fmt.Println("publish")
				case "subscribe", "psubscribe":
					/*
						index := getDBIndex(conn)
						ps := &pses[index]
						funcs.Subscribe(conn, cmd, ps)
					*/
					fmt.Println("sub psub")
				case "lpush":
					kv.LPush(index, conn, cmd)
				case "lpop":
					kv.LPop(index, conn, cmd)
				case "rpush":
					kv.RPush(index, conn, cmd)
				case "rpop":
					kv.RPop(index, conn, cmd)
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

func getDBIndex(conn redcon.Conn) int {
	ctx := conn.Context()
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		index := 0
		return index
	}
	index, ok := ct["db"].(uint32)
	if !ok {
		index = 0
	}
	return int(index)
}

func cleanup() {
	fmt.Println("clean up")
}

func touch(info *sync.Map, index int) {
	ts := uint64(tsc.UnixNano())
	v, ok := info.Load(index)
	if !ok {
		db := base.KeyNode{Key: "", KeyType: "", SyncedAt: 0, UpdatedAt: ts}
		info.Store(index, &db)
	} else {
		dbInfo, ok := v.(*base.KeyNode)
		if !ok {
			return
		}
		dbInfo.Lock.Lock()
		dbInfo.UpdatedAt = ts
		dbInfo.Lock.Unlock()
		info.Store(index, &dbInfo)
	}
}

func syncdb(kvdb *pebble.DB) {
	kvdb.LogData(nil, pebble.Sync)

	fmt.Println("log data")
	/*
		defer func() {
			if err := recover(); err != nil {
				//stack := StackTrace(false)
				//sentry.CaptureMessage(stack)
				glog.Info("异常处理, msg:%s ", err)
				fmt.Println(err)
			}
		}()

		ts := uint64(tsc.UnixNano())
		touch_key := "______"
		value := fmt.Sprintf("%d", ts)
		if err := kvdb.Set([]byte(touch_key), []byte(value), pebble.Sync); err != nil {
			fmt.Println(err)
		}
	*/
}
