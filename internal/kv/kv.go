package kv

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/golang/glog"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
)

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

func getValues(args [][]byte) ([]uint64, error) {
	values := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(string(args[i]))
		if arg == "" {
			continue
		}
		number, err := strconv.ParseUint(arg, 10, 64)
		if err != nil {
			//conn.WriteError("ERR wrong type of arguments for setbits '" + arg + "' command")
			return values, err
		}
		values = append(values, number)
	}
	return values, nil
}

func getStringValues(args [][]byte) ([]string, error) {
	values := []string{}
	for i := range args {
		arg := string(args[i])
		values = append(values, arg)
	}
	return values, nil
}

func SelectDB(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	index := string(cmd.Args[1])
	db, err := strconv.Atoi(index)
	if err != nil {
		conn.WriteError("ERR wrong arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	if db > 256 {
		conn.WriteError("ERR wrong index of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	v := map[string]interface{}{"db": uint32(db)}
	conn.SetContext(v)
	conn.WriteString("OK")
}

func Set(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	value := string(cmd.Args[2])

	_, ok := db.Load(key)
	if ok {
		msg := "wrong type"
		conn.WriteError(msg)
		return
	}

	compressedData := snappy.Encode(nil, []byte(value))
	obj := &pb.Value{Value: []byte(compressedData), ExpireAt: uint64(0)}

	if len(cmd.Args) == 5 {
		expire := string(cmd.Args[4]) // expire time seconds
		expireTs, err := strconv.ParseInt(expire, 10, 64)
		if err != nil {
			conn.WriteError("ERR wrong expire time  argument for '" + string(cmd.Args[0]) + "' command")
			return
		}
		ts := tsc.UnixNano()
		expireTo := uint64(ts + expireTs*1000000000)
		obj.ExpireAt = expireTo
		//em.Store(key, expireTo)
	}

	s, err := proto.Marshal(obj)
	if err != nil {
		conn.WriteError("Set value error")
		return
	}

	if err := kvdb.Set([]byte(key), s, pebble.NoSync); err != nil {
		glog.Info(err)
		conn.WriteError("Set value error")
		return
	}
	conn.WriteString("OK")
}

func Incr(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	_, ok := db.Load(key)
	if ok {
		msg := "wrong type"
		conn.WriteError(msg)
		return
	}

	value, closer, err := kvdb.Get([]byte(key))
	if err != nil {

		if err == pebble.ErrNotFound {

			newValue := strconv.FormatUint(1, 10)
			compressedData := snappy.Encode(nil, []byte(newValue))
			newObj := &pb.Value{Value: []byte(compressedData), ExpireAt: uint64(0)}

			s, err := proto.Marshal(newObj)
			if err != nil {
				conn.WriteError("Set value error")
				return
			}

			if err := kvdb.Set([]byte(key), s, pebble.NoSync); err != nil {
				glog.Info(err)
				conn.WriteError("Set value error")
				return
			}

			conn.WriteInt(1)
			return
		}

		glog.Info(err)
		fmt.Println(key)
		conn.WriteError("get key error")
		return
	}

	if err := closer.Close(); err != nil {
		glog.Info(err)
		conn.WriteError("get key error")
		return
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(tsc.UnixNano())
		if ts > obj.ExpireAt {
			err = kvdb.Delete([]byte(key), nil)
			if err != nil {
				fmt.Println(err)
			}
			conn.WriteNull()
			return
		}
	}

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		conn.WriteError("decode error")
		return
	}

	x, err := strconv.ParseUint(string(originalData), 10, 64)
	if err != nil {
		conn.WriteError("not integer")
		return
	}

	x += 1
	newValue := strconv.FormatUint(x, 10)

	compressedData := snappy.Encode(nil, []byte(newValue))
	newObj := &pb.Value{Value: []byte(compressedData), ExpireAt: uint64(0)}

	s, err := proto.Marshal(newObj)
	if err != nil {
		conn.WriteError("Set value error")
		return
	}

	if err := kvdb.Set([]byte(key), s, pebble.NoSync); err != nil {
		glog.Info(err)
		conn.WriteError("Set value error")
		return
	}
	conn.WriteInt(int(x))
}

func IncrBy(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	_amount := cmd.Args[2]

	amount, err := strconv.ParseUint(string(_amount), 10, 64)
	if err != nil {
		conn.WriteError("amount is not number")
		return
	}

	_, ok := db.Load(key)
	if ok {
		msg := "wrong type"
		conn.WriteError(msg)
		return
	}

	value, closer, err := kvdb.Get([]byte(key))
	if err != nil {
		//if not exist
		//write
		if err == pebble.ErrNotFound {

			newValue := strconv.FormatUint(amount, 10)
			compressedData := snappy.Encode(nil, []byte(newValue))
			newObj := &pb.Value{Value: []byte(compressedData), ExpireAt: uint64(0)}

			s, err := proto.Marshal(newObj)
			if err != nil {
				conn.WriteError("Set value error")
				return
			}

			if err := kvdb.Set([]byte(key), s, pebble.NoSync); err != nil {
				glog.Info(err)
				conn.WriteError("Set value error")
				return
			}
			conn.WriteInt(int(amount))
			return
		}
		glog.Info(err)
		fmt.Println(key)
		conn.WriteError("get key error")
		return
	}

	if err := closer.Close(); err != nil {
		glog.Info(err)
		conn.WriteError("get key error")
		return
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(tsc.UnixNano())
		if ts > obj.ExpireAt {
			err = kvdb.Delete([]byte(key), nil)
			if err != nil {
				fmt.Println(err)
			}
			conn.WriteNull()
			return
		}
	}

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		conn.WriteError("decode error")
		return
	}

	x, err := strconv.ParseUint(string(originalData), 10, 64)
	if err != nil {
		conn.WriteError("not integer")
		return
	}

	x += amount
	newValue := strconv.FormatUint(x, 10)

	compressedData := snappy.Encode(nil, []byte(newValue))
	newObj := &pb.Value{Value: []byte(compressedData), ExpireAt: uint64(0)}

	s, err := proto.Marshal(newObj)
	if err != nil {
		conn.WriteError("Set value error")
		return
	}

	if err := kvdb.Set([]byte(key), s, pebble.NoSync); err != nil {
		glog.Info(err)
		conn.WriteError("Set value error")
		return
	}
	conn.WriteInt(int(x))
}

func Get(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	_, ok := db.Load(key)
	if ok {
		msg := "wrong type"
		conn.WriteError(msg)
		return
	}

	value, closer, err := kvdb.Get([]byte(key))
	if err != nil {
		//glog.Info(err)
		conn.WriteError("get key error")
		return
	}

	if err := closer.Close(); err != nil {
		conn.WriteError("get key error")
		return
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(tsc.UnixNano())
		if ts > obj.ExpireAt {
			err = kvdb.Delete([]byte(key), nil)
			if err != nil {
				glog.Error(err)
			}
			conn.WriteNull()
			return
		}
	}

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		conn.WriteError("decode error")
		return
	}
	conn.WriteBulk([]byte(originalData))
}

func Del(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := db.Load(key)
	if ok {
		//db.Delete(key)
		//todo clear kv db
		node, ok := v.(*base.KeyNode)
		if !ok {
			err := errors.New("item not key node")
			glog.Error(err)
			msg := err.Error()
			conn.WriteError(msg)
			return
		}
		node.Lock.Lock()
		node.ExpireAt = 1
		node.Lock.Unlock()
		conn.WriteString("OK")
		return
	}

	err := kvdb.Delete([]byte(key), nil)
	if err != nil {
		glog.Error(err)
		msg := err.Error()
		conn.WriteError(msg)
		return
	}
	conn.WriteString("OK")
}
