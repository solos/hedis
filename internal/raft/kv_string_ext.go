package raft

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func getset(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]byte, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'getset' command")
	}
	key := args[1]
	oldResp, err := getkey(bitdb, kvdb, []string{"get", key})
	if err != nil {
		return nil, err
	}
	if _, err := setkey(bitdb, kvdb, []string{"set", key, args[2]}); err != nil {
		return nil, err
	}
	if b, ok := oldResp.Response.([]byte); ok {
		return b, nil
	}
	return nil, nil
}

func appendString(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'append' command")
	}
	key := args[1]
	if isBitmapKey(bitdb, key) {
		return 0, wrongTypeError()
	}
	if hasCompositeSubkeys(kvdb, key) {
		return 0, wrongTypeError()
	}
	var current []byte
	var expireAt uint64
	if v, err := kvdb.lookup([]byte(key)); err == nil {
		obj, err := unmarshalValue(v)
		if err != nil {
			return 0, err
		}
		if isValueExpired(obj) {
			current = nil
		} else {
			current = obj.Value
			expireAt = obj.ExpireAt
		}
	}
	newVal := append(append([]byte(nil), current...), args[2]...)
	if err := writeStringKey(bitdb, kvdb, key, string(newVal), expireAt); err != nil {
		return 0, err
	}
	return int64(len(newVal)), nil
}

func strlen(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'strlen' command")
	}
	resp, err := getkey(bitdb, kvdb, args)
	if err != nil {
		return 0, err
	}
	if resp.Response == nil {
		return 0, nil
	}
	if b, ok := resp.Response.([]byte); ok {
		return int64(len(b)), nil
	}
	return 0, wrongTypeError()
}

func setex(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) != 4 {
		return errors.New("ERR wrong number of arguments for 'setex' command")
	}
	seconds, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || seconds < 1 {
		return errors.New("ERR invalid expire time in setex")
	}
	expireAt := uint64(time.Now().UnixNano()) + uint64(seconds)*1_000_000_000
	_, err = setkeyWithExpire(bitdb, kvdb, args[1], args[3], expireAt, false, false)
	return err
}

func setnx(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'setnx' command")
	}
	ok, err := setkeyWithExpire(bitdb, kvdb, args[1], args[2], 0, true, false)
	if err != nil {
		return 0, err
	}
	if ok {
		return 1, nil
	}
	return 0, nil
}

func setkeyWithExpire(bitdb *sync.Map, kvdb *pebbledb, key, value string, expireAt uint64, nx, xx bool) (bool, error) {
	canApply, isExistingString, err := setkeyCanApply(bitdb, kvdb, key, nx, xx)
	if err != nil || !canApply {
		return false, err
	}
	obj := &pb.Value{Value: []byte(value), ExpireAt: expireAt}
	s, err := proto.Marshal(obj)
	if err != nil {
		return false, errors.New("set value error")
	}
	batch := kvdb.db.NewBatch()
	if !isExistingString {
		deleteCompositeSubkeys(batch, key)
	}
	batch.Set([]byte(key), s, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return false, err
	}
	return true, nil
}

func getdel(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]byte, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'getdel' command")
	}
	key := args[1]
	resp, err := getkey(bitdb, kvdb, args)
	if err != nil {
		return nil, err
	}
	if resp.Response == nil {
		return nil, nil
	}
	if _, ok := resp.Response.([]byte); !ok {
		return nil, wrongTypeError()
	}
	if err := deleteOneKey(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	return resp.Response.([]byte), nil
}

func getex(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]byte, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'getex' command")
	}
	key := args[1]
	resp, err := getkey(bitdb, kvdb, []string{"get", key})
	if err != nil {
		return nil, err
	}
	if resp.Response == nil {
		return nil, nil
	}
	val, ok := resp.Response.([]byte)
	if !ok {
		return nil, wrongTypeError()
	}
	if len(args) == 2 {
		return val, nil
	}
	expireAt, nx, xx, _, err := parseSetModifiers(append([]string{"set", key, string(val)}, args[2:]...))
	if err != nil {
		return nil, err
	}
	if _, err := setkeyWithExpire(bitdb, kvdb, key, string(val), expireAt, nx, xx); err != nil {
		return nil, err
	}
	return val, nil
}

func msetnx(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 || len(args)%2 != 1 {
		return 0, errors.New("ERR wrong number of arguments for 'msetnx' command")
	}
	for i := 1; i < len(args); i += 2 {
		ok, err := activeKeyExists(bitdb, kvdb, args[i])
		if err != nil {
			return 0, err
		}
		if ok {
			return 0, nil
		}
	}
	if err := mset(bitdb, kvdb, append([]string{"mset"}, args[1:]...)); err != nil {
		return 0, err
	}
	return 1, nil
}
