package main

import (
	//"fmt"
	"log"
	"strconv"
	"strings"
	"sync"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/tidwall/redcon"
)

var addr = ":6380"

func main() {
	var mu sync.RWMutex
	var ma sync.Map
	var mb sync.Map
	var bitmap sync.Map

	var items = make(map[string][]byte)
	var ps redcon.PubSub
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
			case "getbit":
				if len(cmd.Args) != 3 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				exist := 0
				key := string(cmd.Args[1])
				bitIndex := string(cmd.Args[2])
				number, err := strconv.ParseUint(bitIndex, 10, 64)
				if err != nil {
					conn.WriteError("ERR wrong bit index")
					return
				}

				v, ok := bitmap.Load(key)
				if !ok {
					//todo
					conn.WriteError("not exist")
					return
				} else {
					rb, ok := v.(*roaring64.Bitmap)
					if !ok {
						conn.WriteError("not ok")
						return
					}
					ok = rb.Contains(number)
					if ok {
						exist = 1
					}
				}
				conn.WriteInt(exist)
			case "bitindexes":
				if len(cmd.Args) <= 3 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				key := string(cmd.Args[1])
				args := cmd.Args[2:]

				results := []int64{}

				indexes, err := getIndexes(args)
				if err != nil {
					conn.WriteError("not ok")
					return
				}

				v, ok := bitmap.Load(key)
				if !ok {
					conn.WriteInt64(int64(1))
					return
				} else {

					rb, ok := v.(*roaring64.Bitmap)
					if !ok {
						conn.WriteError("not ok")
						return
					}

					indexRB := roaring64.BitmapOf(indexes...)

					index := int64(0)
					i := rb.Iterator()
					for i.HasNext() {
						v := i.Next()
						if indexRB.Contains(uint64(index)) {
							results = append(results, int64(v))
						} else {
							results = append(results, -1)
						}
						index += 1
					}
				}

				length := len(results)
				conn.WriteArray(length)
				for _, number := range results {
					conn.WriteInt64(int64(number))
				}
			case "getbits":
				if len(cmd.Args) <= 3 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				key := string(cmd.Args[1])
				args := cmd.Args[2:]

				results := []int64{}

				indexes, err := getIndexes(args)
				if err != nil {
					conn.WriteError("not ok")
					return
				}

				v, ok := bitmap.Load(key)
				if !ok {
					conn.WriteInt64(int64(1))
					return
				} else {

					rb, ok := v.(*roaring64.Bitmap)
					if !ok {
						conn.WriteError("not ok")
						return
					}
					for _, number := range indexes {
						exist := int64(0)
						if rb.Contains(number) {
							exist = 1
						}
						results = append(results, exist)
					}
				}

				length := len(results)
				conn.WriteArray(length)
				for _, number := range results {
					conn.WriteInt64(int64(number))
				}
			case "setbits":
				if len(cmd.Args) <= 4 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				key := string(cmd.Args[1])
				value := string(cmd.Args[2])
				args := cmd.Args[3:]

				switch value {
				case "0":
					indexes, err := getIndexes(args)
					if err != nil {
						conn.WriteError("not ok")
						return
					}

					v, ok := bitmap.Load(key)
					if !ok {
						conn.WriteInt64(int64(1))
						return
					} else {

						rb, ok := v.(*roaring64.Bitmap)
						if !ok {
							conn.WriteError("not ok")
							return
						}
						for _, number := range indexes {
							rb.Remove(number)
						}
					}

				default:
					indexes, err := getIndexes(args)
					if err != nil {
						conn.WriteError("not ok")
						return
					}

					v, ok := bitmap.Load(key)
					if !ok {
						rb := roaring64.BitmapOf(indexes...)
						bitmap.Store(key, rb)
					} else {

						rb, ok := v.(*roaring64.Bitmap)
						if !ok {
							conn.WriteError("not ok")
							return
						}
						for _, number := range indexes {
							rb.Add(number)
						}
						//bitmap.Store(key, &rb)
					}
				}

				//rb.Set()
				//if not exist create
				/*
				 */
				//setbit key number bit

				//r := fmt.Sprintf("%s", i)
				//conn.WriteString("%sOK", i)
				number := 1
				conn.WriteInt64(int64(number))
			case "setbit":
				if len(cmd.Args) != 4 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				key := string(cmd.Args[1])
				bitIndex := string(cmd.Args[2])
				number, err := strconv.ParseUint(bitIndex, 10, 64)
				if err != nil {
					conn.WriteError("ERR wrong bit index")
					return
				}

				v, ok := bitmap.Load(key)
				if !ok {
					rb := roaring64.New()
					rb.Add(number)
					bitmap.Store(key, rb)
				} else {

					rb, ok := v.(*roaring64.Bitmap)
					if !ok {
						conn.WriteError("not ok")
						return
					}
					rb.Add(number)
					//bitmap.Store(key, &rb)
				}
				//rb.Set()
				//if not exist create
				/*

				 */
				//setbit key number bit

				//r := fmt.Sprintf("%s", i)
				//conn.WriteString("%sOK", i)
				conn.WriteInt64(int64(number))
			case "bitrange":
				if len(cmd.Args) != 4 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}

				key := string(cmd.Args[1])
				start := string(cmd.Args[2])
				end := string(cmd.Args[3])

				startInt, err := strconv.ParseInt(start, 10, 64)
				if err != nil {
					conn.WriteError("ERR wrong type of start index for '" + string(cmd.Args[0]) + "' command")
					return
				}

				endInt, err := strconv.ParseInt(end, 10, 64)
				if err != nil {
					conn.WriteError("ERR wrong type of end index for '" + string(cmd.Args[0]) + "' command")
					return
				}

				results := []int64{}

				v, ok := bitmap.Load(key)
				if !ok {
					//rb := roaring64.BitmapOf(indexes...)
					//bitmap.Store(key, rb)
					conn.WriteInt64(int64(1))
					return
				} else {
					rb, ok := v.(*roaring64.Bitmap)
					if !ok {
						conn.WriteError("not ok")
						return
					}

					index := int64(0)
					i := rb.Iterator()
					for i.HasNext() {
						v := i.Next()
						index += 1
						if index > startInt && index < endInt {
							results = append(results, int64(v))
						}
					}
				}

				length := len(results)
				conn.WriteArray(length)
				for _, number := range results {
					conn.WriteInt64(int64(number))
				}
			case "set":
				if len(cmd.Args) != 5 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}
				//mu.Lock()
				//items[string(cmd.Args[1])] = cmd.Args[2]
				firstLetter := string(cmd.Args[1])[0]
				switch firstLetter {
				case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n':
					ma.Store(string(cmd.Args[1]), string(cmd.Args[2]))
				default:
					mb.Store(string(cmd.Args[1]), string(cmd.Args[2]))
				}
				//mu.Unlock()
				conn.WriteString("OK")
			case "get":
				if len(cmd.Args) != 2 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}
				//mu.RLock()
				//val, ok := items[string(cmd.Args[1])]
				firstLetter := string(cmd.Args[1])[0]
				switch firstLetter {
				case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n':
					val, ok := ma.Load(string(cmd.Args[1]))
					if !ok {
						conn.WriteNull()
					} else {
						v, _ := val.(string)
						conn.WriteBulk([]byte(v))
					}

				default:
					val, ok := mb.Load(string(cmd.Args[1]))
					if !ok {
						conn.WriteNull()
					} else {
						v, _ := val.(string)
						conn.WriteBulk([]byte(v))
					}
				}

				//mu.RUnlock()

			case "del":
				if len(cmd.Args) != 2 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}
				mu.Lock()
				_, ok := items[string(cmd.Args[1])]
				delete(items, string(cmd.Args[1]))
				mu.Unlock()
				if !ok {
					conn.WriteInt(0)
				} else {
					conn.WriteInt(1)
				}
			case "publish":
				if len(cmd.Args) != 3 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}
				conn.WriteInt(ps.Publish(string(cmd.Args[1]), string(cmd.Args[2])))
			case "subscribe", "psubscribe":
				if len(cmd.Args) < 2 {
					conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
					return
				}
				command := strings.ToLower(string(cmd.Args[0]))
				for i := 1; i < len(cmd.Args); i++ {
					if command == "psubscribe" {
						ps.Psubscribe(conn, string(cmd.Args[i]))
					} else {
						ps.Subscribe(conn, string(cmd.Args[i]))
					}
				}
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

func getIndexes(args [][]byte) ([]uint64, error) {
	indexes := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(string(args[i]))
		if arg == "" {
			continue
		}
		number, err := strconv.ParseUint(arg, 10, 64)
		if err != nil {
			//conn.WriteError("ERR wrong type of arguments for setbits '" + arg + "' command")
			return indexes, err
		}
		indexes = append(indexes, number)
	}
	return indexes, nil
}
