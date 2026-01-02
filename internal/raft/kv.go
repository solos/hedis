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
