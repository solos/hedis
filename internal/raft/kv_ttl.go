package raft

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"

	pb "hedis/internal/proto/types"
)

func loadStringValue(kvdb *pebbledb, key string) (*pb.Value, bool, error) {
	v, err := kvdb.lookup([]byte(key))
	if err == pebble.ErrNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	obj, err := unmarshalValue(v)
	if err != nil {
		return nil, false, err
	}
	return obj, true, nil
}

func expire(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'expire' command")
	}
	key := args[1]
	seconds, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	if seconds < 1 {
		return 0, errors.New("ERR invalid expire time in set")
	}
	if isBitmapKey(bitdb, key) {
		return 0, wrongTypeError()
	}
	obj, exists, err := loadStringValue(kvdb, key)
	if err != nil {
		return 0, err
	}
	if !exists {
		if hasCompositeSubkeys(kvdb, key) {
			return 0, wrongTypeError()
		}
		return 0, nil
	}
	if isValueExpired(obj) {
		return 0, nil
	}
	obj.ExpireAt = uint64(time.Now().UnixNano()) + uint64(seconds)*1_000_000_000
	s, err := proto.Marshal(obj)
	if err != nil {
		return 0, err
	}
	if err := kvdb.db.Set([]byte(key), s, kvdb.wo); err != nil {
		return 0, err
	}
	return 1, nil
}

func ttl(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'ttl' command")
	}
	return keyTTLSeconds(bitdb, kvdb, args[1])
}

func pttl(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'pttl' command")
	}
	seconds, err := keyTTLSeconds(bitdb, kvdb, args[1])
	if err != nil {
		return 0, err
	}
	if seconds == -2 || seconds == -1 {
		return seconds, nil
	}
	return seconds * 1000, nil
}

func keyTTLSeconds(bitdb *sync.Map, kvdb *pebbledb, key string) (int64, error) {
	if isBitmapKey(bitdb, key) {
		return 0, wrongTypeError()
	}
	obj, exists, err := loadStringValue(kvdb, key)
	if err != nil {
		return 0, err
	}
	if exists {
		if isValueExpired(obj) {
			return -2, nil
		}
		if obj.ExpireAt == 0 {
			return -1, nil
		}
		remaining := int64(obj.ExpireAt) - time.Now().UnixNano()
		if remaining <= 0 {
			return -2, nil
		}
		return remaining / 1_000_000_000, nil
	}
	if hasCompositeSubkeys(kvdb, key) {
		return 0, wrongTypeError()
	}
	return -2, nil
}

func persist(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'persist' command")
	}
	key := args[1]
	if isBitmapKey(bitdb, key) {
		return 0, wrongTypeError()
	}
	obj, exists, err := loadStringValue(kvdb, key)
	if err != nil {
		return 0, err
	}
	if !exists {
		if hasCompositeSubkeys(kvdb, key) {
			return 0, wrongTypeError()
		}
		return 0, nil
	}
	if isValueExpired(obj) {
		return 0, nil
	}
	if obj.ExpireAt == 0 {
		return 0, nil
	}
	obj.ExpireAt = 0
	s, err := proto.Marshal(obj)
	if err != nil {
		return 0, err
	}
	if err := kvdb.db.Set([]byte(key), s, kvdb.wo); err != nil {
		return 0, err
	}
	return 1, nil
}
