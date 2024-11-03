package main

import (
	"flag"
	"fmt"
	"log"
	"log/slog"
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
	//"github.com/golang/glog"
	//"github.com/golang/protobuf/proto"
	//"github.com/golang/snappy"
	//"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"
	"gopkg.in/natefinch/lumberjack.v2"

	//"hedis/internal/base"
	"hedis/internal/auth"
	//"hedis/internal/bitmap"
	//"hedis/internal/funcs"
	//"hedis/internal/kv"
	"hedis/internal/service"
	//"hedis/internal/store"
	//pb "hedis/internal/proto/types"
	//"hedis/internal/kv"
)

var addr = ":6380"

const DBSIZE = 16

func main() {

	//defaultPort := os.Getenv("HEDIS_PORT")

	loggerR := &lumberjack.Logger{
		Filename:   "logs/log.txt",
		MaxSize:    10, // megabytes
		MaxBackups: 3,
		MaxAge:     30,   //days
		Compress:   true, // disabled by default
	}

	logger := slog.New(slog.NewJSONHandler(loggerR, nil))
	slog.SetDefault(logger)

	auth.Init()
	//store.Init()

	eventCh := make(chan int, 10)
	writeCh := make(chan int, 10)
	go func() {
		//t1 := time.NewTicker(1000 * time.Second)

		t2 := time.NewTicker(600 * time.Second)
		for {
			select {
			case _ = <-writeCh:
				//store.Flush()
				//store.Sync(index)
			case <-t2.C:
				//store.BitmapSync()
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

		//store.Close()
		//store.BitmapSync()

		os.Exit(1)
	}()

	const clusterId uint64 = 128

	nodeId := flag.Int("nodeid", 1, "NodeID to use")
	addr := flag.String("addr", "", "Nodehost address")
	redisAddr := flag.String("redis-addr", "", "redis address")
	join := flag.Bool("join", false, "Joining a new node")
	flag.Parse()

	/*
		var (
		// initial nodes count is fixed to three, their addresses are also fixed
		addresses = []string{
			"172.16.0.51:63001",
			"172.16.0.52:63002",
			"172.16.0.53:63003",
		}
		)
	*/
	addresses := strings.Split(*addr, ",")

	service.Init(uint64(*nodeId), uint64(clusterId), *join, addresses, *redisAddr)

	/*
		go func() {
			defer func() {
				if err := recover(); err != nil {
					//stack := StackTrace(false)
					//sentry.CaptureMessage(stack)
					glog.Info("异常处理, msg:%s ", err)
				}
			}()

			mux := redcon.NewServeMux()

			handler := funcs.NewHandler()

			mux.HandleFunc("detach", handler.Detach)
			mux.HandleFunc("ping", handler.Ping)
			mux.HandleFunc("quit", handler.Quit)
			mux.HandleFunc("auth", handler.Auth)
			//mux.HandleFunc("select", handler.SelectDB)

			mux.HandleFunc("bitofindexes", bitmap.BitOfIndexes)
			mux.HandleFunc("bitindexof", bitmap.BitIndexOf)
			mux.HandleFunc("bitindexesof", bitmap.BitIndexesOf)
			mux.HandleFunc("bitand", bitmap.BitAnd)
			mux.HandleFunc("bitor", bitmap.BitOr)
			mux.HandleFunc("bitnot", bitmap.BitNot)
			mux.HandleFunc("bitcount", bitmap.Bitcount)
			mux.HandleFunc("bitseq", bitmap.Bitseq)
			mux.HandleFunc("getbits", bitmap.Getbits)
			mux.HandleFunc("setbits", bitmap.Setbits)
			mux.HandleFunc("getbit", bitmap.Getbit)
			mux.HandleFunc("setbit", bitmap.Setbit)
			mux.HandleFunc("bitrange", bitmap.Bitrange)

			mux.HandleFunc("set", kv.Set)
			mux.HandleFunc("get", kv.Get)
			mux.HandleFunc("incr", kv.Incr)
			mux.HandleFunc("incrby", kv.Incr)
			mux.HandleFunc("del", kv.Del)
			//mux.HandleFunc("publish", kv.Publish)
			//mux.HandleFunc("subscribe", kv.Subscribe)
			//mux.HandleFunc("psubscribe", kv.Psubscribe)
			//mux.HandleFunc("lpush", kv.LPush)
			//mux.HandleFunc("lpop", kv.LPop)
			//mux.HandleFunc("rpush", kv.RPush)
			//mux.HandleFunc("rpop", kv.RPop)

				//default:
				//conn.WriteError("ERR unknown command '" + string(cmd.Args[0]) + "'")

			_addr :=
			err := redcon.ListenAndServe(_addr,
				mux.ServeRESP,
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

	*/
	select {}

}

func handler(conn redcon.Conn, cmd redcon.Command) bool {

	first := ""
	if len(cmd.Args) > 0 {
		first = strings.ToLower(string(cmd.Args[0]))
	}
	fmt.Println(first)

	/*
		index, _ := getContext(conn)
		if index > DBSIZE {
			conn.WriteError("ERR db index > maxsize")
			return
		}
	*/

	/*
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
	*/

	return true
}

func StackTrace(all bool) string {
	buf := make([]byte, 20480)
	number := runtime.Stack(buf, all)
	stack := string(buf[:number])
	return string(stack)
}

func cleanup() {
	fmt.Println("clean up")
}
