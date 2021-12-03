package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	//"github.com/cockroachdb/pebble"
	//"github.com/RoaringBitmap/roaring/roaring64"
	//"github.com/cockroachdb/pebble"
	//"github.com/cockroachdb/pebble/vfs"
	"github.com/golang/glog"
	//"github.com/golang/protobuf/proto"
	//"github.com/golang/snappy"
	//"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	//"hedis/internal/base"
	"hedis/internal/auth"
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

	//defaultPort := os.Getenv("HEDIS_PORT")

	auth.Init()
	store.Init()

	eventCh := make(chan int, 10)
	go func() {
		t1 := time.NewTicker(10 * time.Second)

		t2 := time.NewTicker(60 * time.Second)
		for {
			select {
			case <-t1.C:
				store.Flush()
			case <-t2.C:
				store.BitmapSync()
			case <-eventCh:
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

		eventCh <- 1

		store.Close()
		store.BitmapSync()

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

				first := ""
				if len(cmd.Args) > 0 {
					first = strings.ToLower(string(cmd.Args[0]))
				}

				index, authed := getContext(conn)
				if index > DBSIZE {
					conn.WriteError("ERR db index > maxsize")
					return
				}

				if !authed {

					switch first {
					case "auth", "select", "ping":
					default:
						fmt.Println(first)
						fmt.Println("not authed")
						conn.WriteError("ERR not authed")
						return

					}
				}

				switch first {
				default:
					conn.WriteError("ERR unknown command '" + string(cmd.Args[0]) + "'")
				case "ping":
					conn.WriteString("PONG")
				case "quit":
					conn.WriteString("OK")
					conn.Close()
				case "auth":
					auth.Auth(conn, cmd)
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
					kv.Set(index, conn, cmd)
				case "get":
					kv.Get(index, conn, cmd)
				case "incr":
					kv.Incr(index, conn, cmd)
				case "incrby":
					kv.Incr(index, conn, cmd)
				case "del":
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

func getContext(conn redcon.Conn) (int, bool) {
	authed := false
	ctx := conn.Context()
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		index := 0
		return index, authed
	}
	index, ok := ct["db"].(uint32)
	if !ok {
		index = 0
	}

	if auth.NeedAuth {
		_authed, ok := ct["authed"].(bool)
		if ok {
			authed = _authed
		}
	} else {
		authed = true
	}

	return int(index), authed
}

func cleanup() {
	fmt.Println("clean up")
}
