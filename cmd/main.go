package main

import (
	"log"
	"strings"
	"sync"

	//"github.com/cockroachdb/pebble"
	"github.com/tidwall/redcon"

	"hedis/internal/funcs"
	//"hedis/internal/kv"
)

var addr = ":6380"

func main() {
	maps := make([]sync.Map, 256)
	expireMaps := make([]sync.Map, 256)
	bitmaps := make([]sync.Map, 256)

	pses := make([]redcon.PubSub, 256)
	//kvdbs := make([]*pebble.DB, 256)

	/*
		i := 0
		for i < 16 {
			path := fmt.Sprintf("db/%d", i)
			db, err := pebble.Open(path, &pebble.Options{})
			if err != nil {
				log.Fatal(err)
			}
			kvdbs[i] = db
			i += 1
			fmt.Println(i)
		}
	*/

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
				bitmap := &bitmaps[index]
				funcs.Getbit(conn, cmd, bitmap)
			case "bitofindexes":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitOfIndexes(conn, cmd, bitmap)
			case "bitindexof":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitIndexOf(conn, cmd, bitmap)
			case "bitindexesof":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitIndexesOf(conn, cmd, bitmap)
			case "bitand":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitAnd(conn, cmd, bitmap)
			case "bitor":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitOr(conn, cmd, bitmap)
			case "bitnot":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.BitNot(conn, cmd, bitmap)
			case "bitcount":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Bitcount(conn, cmd, bitmap)
			case "bitseq":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Bitseq(conn, cmd, bitmap)
			case "getbits":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Getbits(conn, cmd, bitmap)
			case "setbits":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Setbits(conn, cmd, bitmap)
			case "setbit":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Setbit(conn, cmd, bitmap)
			case "bitrange":
				index := getDBIndex(conn)
				bitmap := &bitmaps[index]
				funcs.Bitrange(conn, cmd, bitmap)
			case "set":
				index := getDBIndex(conn)
				m := &maps[index]
				em := &expireMaps[index]
				funcs.Set(conn, cmd, m, em)
				//db := kvdbs[index]
				//kv.Set(conn, cmd, db)
			case "get":
				index := getDBIndex(conn)
				m := &maps[index]
				em := &expireMaps[index]
				funcs.Get(conn, cmd, m, em)
				//db := kvdbs[index]
				//kv.Get(conn, cmd, db)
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
