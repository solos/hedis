package raft

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"

	//"github.com/hashicorp/go-hclog"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
)

func getkey(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {

	resp := RedisResponse{}

	if len(args) != 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return resp, err
	}

	key := args[1]

	_, ok := bitdb.Load(key)
	if ok {
		msg := "wrong type"
		err := errors.New(msg)
		return resp, err
	}

	v, err := kvdb.lookup([]byte(key))
	if err == nil && kvdb.closed {
		panic("lookup returned valid result when DiskKV is already closed")
	}
	if err == pebble.ErrNotFound {

		resp = RedisResponse{
			DB:       0,
			Code:     0,
			Type:     0,
			Error:    nil,
			Response: nil,
		}
		return resp, nil
	}

	obj := &pb.Value{}
	proto.Unmarshal(v, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(time.Now().UnixNano())
		if ts > obj.ExpireAt {
			err = kvdb.delete(key, nil)
			if err != nil {
				//glog.Error(err)
				fmt.Println(err)
			}
			//conn.WriteNull()
			resp.Response = nil
			return resp, nil
		}
	}

	value := obj.Value
	//conn.WriteBulk([]byte(value))
	resp.Response = value
	return resp, nil

}

func setkey(bitdb *sync.Map, kvdb *pebbledb, args []string) error {

	key := args[1]
	value := args[2]

	//kvdb.db.Set([]byte(key), []byte(value), kvdb.wo)

	_, ok := bitdb.Load(key)
	if ok {
		msg := "wrong type"
		err := errors.New(msg)
		return err
	}

	obj := &pb.Value{Value: []byte(value), ExpireAt: uint64(0)}

	if len(args) == 5 {
		expire := string(args[4]) // expire time seconds
		expireTs, err := strconv.ParseInt(expire, 10, 64)
		if err != nil {
			//
			msg := "ERR wrong expire time  argument for '" + string(args[0]) + "' command"
			err = errors.New(msg)
			return err
		}
		ts := time.Now().UnixNano()
		expireTo := uint64(ts + expireTs*1000000000)
		obj.ExpireAt = expireTo
		//em.Store(key, expireTo)
	}

	s, err := proto.Marshal(obj)
	if err != nil {
		msg := "set value error"
		err = errors.New(msg)
		return err
	}

	err = kvdb.db.Set([]byte(key), s, pebble.NoSync)
	if err != nil {
		//glog.Info(err)
		msg := "Set value error"
		err = errors.New(msg)
		return err
	}
	return nil
}

func incr(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {

	result := int64(1)

	if len(args) < 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return result, err
	}

	key := string(args[1])

	_, ok := bitdb.Load(key)
	if ok {
		msg := "wrong type"
		err := errors.New(msg)
		return result, err
	}

	value, err := kvdb.lookup([]byte(key))
	if err != nil {

		if err == pebble.ErrNotFound {

			newValue := strconv.FormatUint(1, 10)
			newObj := &pb.Value{Value: []byte(newValue), ExpireAt: uint64(0)}

			s, err := proto.Marshal(newObj)
			if err != nil {
				msg := "marshal new value error"
				err := errors.New(msg)
				return result, err
			}

			if err := kvdb.db.Set([]byte(key), s, pebble.NoSync); err != nil {
				//glog.Info(err)
				msg := "set new value error"
				err := errors.New(msg)
				return result, err
			}

			return result, nil
		}

		//glog.Info(err)
		msg := "get key error"
		err = errors.New(msg)
		return result, err
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	originalData := obj.Value

	x, err := strconv.ParseUint(string(originalData), 10, 64)
	if err != nil {
		msg := "not integer"
		err := errors.New(msg)
		return result, err
	}

	x += 1
	newValue := strconv.FormatUint(x, 10)
	newObj := &pb.Value{Value: []byte(newValue), ExpireAt: uint64(0)}

	s, err := proto.Marshal(newObj)
	if err != nil {
		msg := "set new value error"
		err := errors.New(msg)
		return result, err
	}

	if err := kvdb.db.Set([]byte(key), s, pebble.NoSync); err != nil {
		//glog.Info(err)
		msg := "set value error"
		err := errors.New(msg)
		return result, err
	}

	result = int64(x)
	return result, nil
}

func incrby(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {

	result := int64(1)

	if len(args) < 3 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return result, err
	}

	key := string(args[1])
	_amount := args[2]
	amount, err := strconv.ParseUint(string(_amount), 10, 64)
	if err != nil {
		msg := "amount is not number"
		err := errors.New(msg)
		return result, err
	}

	_, ok := bitdb.Load(key)
	if ok {
		msg := "wrong type"
		err := errors.New(msg)
		return result, err
	}

	value, err := kvdb.lookup([]byte(key))
	if err != nil {

		if err == pebble.ErrNotFound {

			newValue := _amount
			newObj := &pb.Value{Value: []byte(newValue), ExpireAt: uint64(0)}

			s, err := proto.Marshal(newObj)
			if err != nil {
				msg := "marshal new value error"
				err := errors.New(msg)
				return result, err
			}

			if err := kvdb.db.Set([]byte(key), s, pebble.NoSync); err != nil {
				//glog.Info(err)
				msg := "set new value error"
				err := errors.New(msg)
				return result, err
			}

			return result, nil
		}

		//glog.Info(err)
		msg := "get key error"
		err = errors.New(msg)
		return result, err
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	originalData := obj.Value

	x, err := strconv.ParseUint(string(originalData), 10, 64)
	if err != nil {
		msg := "not integer"
		err := errors.New(msg)
		return result, err
	}

	x += amount
	newValue := strconv.FormatUint(x, 10)
	newObj := &pb.Value{Value: []byte(newValue), ExpireAt: uint64(0)}

	s, err := proto.Marshal(newObj)
	if err != nil {
		msg := "set new value error"
		err := errors.New(msg)
		return result, err
	}

	if err := kvdb.db.Set([]byte(key), s, pebble.NoSync); err != nil {
		//glog.Info(err)
		msg := "set value error"
		err := errors.New(msg)
		return result, err
	}

	result = int64(x)
	return result, nil

}

func delete(bitdb *sync.Map, kvdb *pebbledb, args []string) error {

	if len(args) < 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return err
	}

	key := string(args[1])

	v, ok := bitdb.Load(key)
	if ok {
		//db.Delete(key)
		//todo clear kv db
		_, ok := v.(*base.KeyNode)
		if !ok {
			err := errors.New("item not key node")
			//glog.Error(err)
			//msg := err.Error()
			fmt.Println("not key node")
			return err
		}
		//node.ExpireAt = 1
		//conn.WriteString("OK")
		bitdb.Delete(key)
		return nil
	}

	err := kvdb.delete(key, nil)
	if err != nil {
		fmt.Println(err)
		//glog.Error(err)
		return err
	}
	//conn.WriteString("OK")
	return nil
}

func keys(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) != 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return resp, err
	}

	pattern := args[1]
	prefix := ""
	dashIndex := strings.Index(pattern, "-")
	if dashIndex != -1 {
		prefix = pattern[:dashIndex+1]
	}

	results := []string{}

	// Iterate over kvdb
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE([]byte(prefix)); iter.Valid() && strings.HasPrefix(string(iter.Key()), prefix); iter.Next() {
		key := string(iter.Key())
		matched, _ := filepath.Match(pattern, key)
		if matched {
			results = append(results, key[len(prefix):])
		}
	}

	// Iterate over bitdb
	bitdb.Range(func(k, v interface{}) bool {
		key := k.(string)
		if strings.HasPrefix(key, prefix) {
			matched, _ := filepath.Match(pattern, key)
			if matched {
				results = append(results, key[len(prefix):])
			}
		}
		return true
	})

	resp.Response = results
	return resp, nil
}

func lpush(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'lpush' command")
	}
	key := args[1]
	values := args[2:]

	headKey := []byte(key + ":head")
	lenKey := []byte(key + ":len")

	var currentHead int64 = 0
	var currentLen int64 = 0

	if data, err := kvdb.lookup(headKey); err == nil {
		currentHead, _ = strconv.ParseInt(string(data), 10, 64)
	}
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	newLen := currentLen + int64(len(values))

	// 每个 value 分配一个递减的 index
	for _, val := range values {
		currentHead -= 1
		elemKey := []byte(fmt.Sprintf("%s:%d", key, currentHead))
		batch.Set(elemKey, []byte(val), nil)
	}

	batch.Set(headKey, []byte(strconv.FormatInt(currentHead, 10)), nil)
	batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}

	return newLen, nil
}

func lpop(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'lpop' command")
	}
	key := args[1]

	headKey := []byte(key + ":head")
	lenKey := []byte(key + ":len")

	headBytes, err := kvdb.lookup(headKey)
	if err != nil {
		return nil, nil // List doesn't exist
	}
	head, _ := strconv.ParseInt(string(headBytes), 10, 64)

	lenBytes, err := kvdb.lookup(lenKey)
	if err != nil {
		return nil, nil
	}
	listLen, _ := strconv.ParseInt(string(lenBytes), 10, 64)

	if listLen == 0 {
		return nil, nil
	}

	elemKey := []byte(fmt.Sprintf("%s:%d", key, head))
	val, err := kvdb.lookup(elemKey)
	if err != nil {
		return nil, nil
	}

	batch := kvdb.db.NewBatch()
	batch.Delete(elemKey, nil)

	if listLen == 1 {
		batch.Delete(headKey, nil)
		batch.Delete(lenKey, nil)
	} else {
		batch.Set(headKey, []byte(strconv.FormatInt(head+1, 10)), nil)
		batch.Set(lenKey, []byte(strconv.FormatInt(listLen-1, 10)), nil)
	}

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return nil, err
	}

	return string(val), nil
}

func rpush(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'rpush' command")
	}
	key := args[1]
	values := args[2:]

	headKey := []byte(key + ":head")
	lenKey := []byte(key + ":len")

	var currentHead int64 = 0
	var currentLen int64 = 0

	if data, err := kvdb.lookup(headKey); err == nil {
		currentHead, _ = strconv.ParseInt(string(data), 10, 64)
	}
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	tail := currentHead + currentLen

	for _, val := range values {
		elemKey := []byte(fmt.Sprintf("%s:%d", key, tail))
		batch.Set(elemKey, []byte(val), nil)
		tail++
	}

	newLen := currentLen + int64(len(values))
	batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
	// headKey stays the same

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}

	return newLen, nil
}

func rpop(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'rpop' command")
	}
	key := args[1]

	headKey := []byte(key + ":head")
	lenKey := []byte(key + ":len")

	headBytes, err := kvdb.lookup(headKey)
	if err != nil {
		return nil, nil
	}
	head, _ := strconv.ParseInt(string(headBytes), 10, 64)

	lenBytes, err := kvdb.lookup(lenKey)
	if err != nil {
		return nil, nil
	}
	listLen, _ := strconv.ParseInt(string(lenBytes), 10, 64)

	if listLen == 0 {
		return nil, nil
	}

	tailIndex := head + listLen - 1
	elemKey := []byte(fmt.Sprintf("%s:%d", key, tailIndex))
	val, err := kvdb.lookup(elemKey)
	if err != nil {
		return nil, nil
	}

	batch := kvdb.db.NewBatch()
	batch.Delete(elemKey, nil)

	if listLen == 1 {
		batch.Delete(headKey, nil)
		batch.Delete(lenKey, nil)
	} else {
		batch.Set(lenKey, []byte(strconv.FormatInt(listLen-1, 10)), nil)
	}

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return nil, err
	}

	return string(val), nil
}

func lrange(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) != 4 {
		return nil, errors.New("ERR wrong number of arguments for 'lrange' command")
	}
	key := args[1]
	start, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return nil, errors.New("ERR value is not an integer or out of range")
	}
	stop, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil {
		return nil, errors.New("ERR value is not an integer or out of range")
	}

	headKey := []byte(key + ":head")
	lenKey := []byte(key + ":len")

	headBytes, err := kvdb.lookup(headKey)
	if err != nil {
		return []string{}, nil // List doesn't exist
	}
	head, _ := strconv.ParseInt(string(headBytes), 10, 64)

	lenBytes, err := kvdb.lookup(lenKey)
	if err != nil {
		return []string{}, nil
	}
	listLen, _ := strconv.ParseInt(string(lenBytes), 10, 64)

	// 处理负数索引
	if start < 0 {
		start = listLen + start
	}
	if stop < 0 {
		stop = listLen + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= listLen {
		stop = listLen - 1
	}
	if start > stop || listLen == 0 {
		return []string{}, nil
	}

	result := make([]string, 0, int(stop-start+1))
	for i := start; i <= stop; i++ {
		index := head + i
		elemKey := []byte(fmt.Sprintf("%s:%d", key, index))
		val, err := kvdb.lookup(elemKey)
		if err != nil {
			break
		}
		result = append(result, string(val))
	}

	return result, nil
}
