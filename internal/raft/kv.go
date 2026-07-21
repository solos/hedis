package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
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

func incrInt64String(original []byte, delta int64) (int64, error) {
	var x int64
	if len(original) > 0 {
		var err error
		x, err = strconv.ParseInt(string(original), 10, 64)
		if err != nil {
			return 0, errors.New("not integer")
		}
	}
	if delta > 0 && x > math.MaxInt64-delta {
		return 0, errors.New("increment or decrement would overflow")
	}
	if delta < 0 && x < math.MinInt64-delta {
		return 0, errors.New("increment or decrement would overflow")
	}
	return x + delta, nil
}

func unmarshalValue(data []byte) (*pb.Value, error) {
	obj := &pb.Value{}
	if err := proto.Unmarshal(data, obj); err != nil {
		return nil, errors.New("ERR corrupted value")
	}
	return obj, nil
}

const (
	raftAppliedIndexKey = "disk_kv_applied_index"
	wrongTypeErr        = "WRONGTYPE Operation against a key holding the wrong kind of value"
)

func wrongTypeError() error {
	return errors.New(wrongTypeErr)
}

func isValueExpired(obj *pb.Value) bool {
	if obj.ExpireAt == 0 {
		return false
	}
	return uint64(time.Now().UnixNano()) > obj.ExpireAt
}

func isBitmapKey(bitdb *sync.Map, key string) bool {
	_, ok := bitdb.Load(key)
	return ok
}

func hasCompositeSubkeys(kvdb *pebbledb, key string) bool {
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	keyBytes := []byte(key)
	prefix := make([]byte, len(keyBytes)+1)
	copy(prefix, keyBytes)
	prefix[len(keyBytes)] = ':'
	iter.SeekGE(prefix)
	return iter.Valid() && bytes.HasPrefix(iter.Key(), prefix)
}

func hashKeyExists(kvdb *pebbledb, key string) bool {
	if _, err := kvdb.lookup([]byte(key + ":hlen")); err == nil {
		return true
	}
	prefix := []byte(key + ":h:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	iter.SeekGE(prefix)
	return iter.Valid() && bytes.HasPrefix(iter.Key(), prefix)
}

func lookupActiveString(kvdb *pebbledb, key string) (*pb.Value, bool, error) {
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
	if isValueExpired(obj) {
		return nil, false, nil
	}
	return obj, true, nil
}

func checkHashKeyType(bitdb *sync.Map, kvdb *pebbledb, key string) error {
	if isBitmapKey(bitdb, key) {
		return wrongTypeError()
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return err
	} else if active {
		return wrongTypeError()
	}
	if hashKeyExists(kvdb, key) {
		return nil
	}
	if hasCompositeSubkeys(kvdb, key) {
		return wrongTypeError()
	}
	return nil
}

func writeStringKey(bitdb *sync.Map, kvdb *pebbledb, key string, value string, expireAt uint64) error {
	if isBitmapKey(bitdb, key) {
		return wrongTypeError()
	}
	obj := &pb.Value{Value: []byte(value), ExpireAt: expireAt}
	s, err := proto.Marshal(obj)
	if err != nil {
		return errors.New("set new value error")
	}
	batch := kvdb.db.NewBatch()
	deleteCompositeSubkeys(batch, key)
	batch.Set([]byte(key), s, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		slog.Error("failed to set value", "key", key, "error", err)
		return errors.New("set value error")
	}
	return nil
}

func incrStringKey(bitdb *sync.Map, kvdb *pebbledb, key string, delta int64) (int64, error) {
	if isBitmapKey(bitdb, key) {
		return 0, wrongTypeError()
	}

	value, err := kvdb.lookup([]byte(key))
	if err == pebble.ErrNotFound {
		if hasCompositeSubkeys(kvdb, key) {
			return 0, wrongTypeError()
		}
		newValue := strconv.FormatInt(delta, 10)
		if err := writeStringKey(bitdb, kvdb, key, newValue, 0); err != nil {
			return 0, err
		}
		return delta, nil
	}
	if err != nil {
		slog.Error("failed to get value", "key", key, "error", err)
		return 0, errors.New("get key error")
	}

	obj, err := unmarshalValue(value)
	if err != nil {
		return 0, err
	}
	if isValueExpired(obj) {
		newValue := strconv.FormatInt(delta, 10)
		if err := writeStringKey(bitdb, kvdb, key, newValue, 0); err != nil {
			return 0, err
		}
		return delta, nil
	}

	x, err := incrInt64String(obj.Value, delta)
	if err != nil {
		return 0, err
	}
	newValue := strconv.FormatInt(x, 10)
	return x, writeStringKey(bitdb, kvdb, key, newValue, obj.ExpireAt)
}

func compositeOwnerKey(raw string) (owner string, ok bool) {
	if raw == raftAppliedIndexKey {
		return "", false
	}
	for _, marker := range []string{":z:s:", ":z:m:", ":h:", ":x:", ":s:"} {
		if idx := strings.Index(raw, marker); idx >= 0 {
			return raw[:idx], true
		}
	}
	for _, suffix := range []string{":hlen", ":zlen", ":head", ":len"} {
		if strings.HasSuffix(raw, suffix) {
			return raw[:len(raw)-len(suffix)], true
		}
	}
	return "", false
}

func isIntegerListIndex(s string) bool {
	if s == "" {
		return false
	}
	start := 0
	if s[0] == '-' {
		if len(s) == 1 {
			return false
		}
		start = 1
	}
	for i := start; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func hasListMeta(kvdb *pebbledb, key string) bool {
	if _, err := kvdb.lookup([]byte(key + ":head")); err == nil {
		return true
	}
	if _, err := kvdb.lookup([]byte(key + ":len")); err == nil {
		return true
	}
	return false
}

func setKeyExists(kvdb *pebbledb, key string) bool {
	if _, err := kvdb.lookup([]byte(key + ":slen")); err == nil {
		return true
	}
	prefix := []byte(key + ":s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	iter.SeekGE(prefix)
	return iter.Valid() && bytes.HasPrefix(iter.Key(), prefix)
}

func zsetKeyExists(kvdb *pebbledb, key string) bool {
	if _, err := kvdb.lookup([]byte(key + ":zlen")); err == nil {
		return true
	}
	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	iter.SeekGE(prefix)
	return iter.Valid() && bytes.HasPrefix(iter.Key(), prefix)
}

func streamKeyExists(kvdb *pebbledb, key string) bool {
	_, err := kvdb.lookup([]byte(key + ":x:meta"))
	return err == nil
}

func activeKeyExists(bitdb *sync.Map, kvdb *pebbledb, key string) (bool, error) {
	if isBitmapKey(bitdb, key) {
		return true, nil
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return false, err
	} else if active {
		return true, nil
	}
	if hashKeyExists(kvdb, key) {
		return true, nil
	}
	if hasListMeta(kvdb, key) {
		return true, nil
	}
	if setKeyExists(kvdb, key) {
		return true, nil
	}
	if zsetKeyExists(kvdb, key) {
		return true, nil
	}
	if streamKeyExists(kvdb, key) {
		return true, nil
	}
	return false, nil
}

func detectKeyType(bitdb *sync.Map, kvdb *pebbledb, key string) (string, error) {
	if isBitmapKey(bitdb, key) {
		return "string", nil
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return "", err
	} else if active {
		return "string", nil
	}
	if hashKeyExists(kvdb, key) {
		return "hash", nil
	}
	if hasListMeta(kvdb, key) {
		return "list", nil
	}
	if setKeyExists(kvdb, key) {
		return "set", nil
	}
	if zsetKeyExists(kvdb, key) {
		return "zset", nil
	}
	if streamKeyExists(kvdb, key) {
		return "stream", nil
	}
	return "none", nil
}

func checkListKeyType(bitdb *sync.Map, kvdb *pebbledb, key string) error {
	if isBitmapKey(bitdb, key) {
		return wrongTypeError()
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return err
	} else if active {
		return wrongTypeError()
	}
	if hasListMeta(kvdb, key) {
		return nil
	}
	if hashKeyExists(kvdb, key) || setKeyExists(kvdb, key) || zsetKeyExists(kvdb, key) || streamKeyExists(kvdb, key) {
		return wrongTypeError()
	}
	if hasCompositeSubkeys(kvdb, key) {
		return wrongTypeError()
	}
	return nil
}

func internalKeyOwner(raw string, kvdb *pebbledb) string {
	if owner, ok := compositeOwnerKey(raw); ok {
		return owner
	}
	if strings.Contains(raw, ":") {
		idx := strings.LastIndex(raw, ":")
		if idx >= 0 && isIntegerListIndex(raw[idx+1:]) {
			candidate := raw[:idx]
			if hasListMeta(kvdb, candidate) {
				return candidate
			}
		}
	}
	return raw
}

func isExpiredOwnerKey(bitdb *sync.Map, kvdb *pebbledb, owner string) bool {
	if v, err := kvdb.lookup([]byte(owner)); err == nil {
		if obj, err := unmarshalValue(v); err == nil && isValueExpired(obj) {
			return true
		}
	}
	return false
}

func keyExists(bitdb *sync.Map, kvdb *pebbledb, key string) (bool, error) {
	if _, ok := bitdb.Load(key); ok {
		return true, nil
	}
	if _, err := kvdb.lookup([]byte(key)); err == nil {
		return true, nil
	} else if err != pebble.ErrNotFound {
		return false, err
	}
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	keyBytes := []byte(key)
	prefix := make([]byte, len(keyBytes)+1)
	copy(prefix, keyBytes)
	prefix[len(keyBytes)] = ':'
	iter.SeekGE(prefix)
	return iter.Valid() && bytes.HasPrefix(iter.Key(), prefix), nil
}

func deleteCompositeSubkeys(batch *pebble.Batch, key string) {
	keyBytes := []byte(key)
	prefix := make([]byte, len(keyBytes)+1)
	copy(prefix, keyBytes)
	prefix[len(keyBytes)] = ':'
	// Always delete typed subkey ranges; do not probe the iterator first.
	// A key like "0-foobar" sorts between "0-foo:" and "0-foo:h:*" and would
	// make a seek-based check skip cleanup for "0-foo".
	//
	// List elements use key:<int> (e.g. key:-1) and sort in [key:, key:h).
	// Streams use key:x:meta and key:x:e:* in [key:x, key:y).
	batch.DeleteRange(prefix, append(prefix, 'h'), nil)
	batch.DeleteRange(append(prefix, 'h'), append(prefix, 'i'), nil)
	batch.DeleteRange(append(prefix, 'x'), append(prefix, 'y'), nil)
	batch.DeleteRange(append(prefix, 'z'), append(prefix, '{'), nil)
	batch.DeleteRange(append(prefix, 's'), append(prefix, 't'), nil)
	batch.DeleteRange(append(prefix, 'l'), append(prefix, 'm'), nil)
}

func getkey(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {

	resp := RedisResponse{}

	if len(args) != 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return resp, err
	}

	key := args[1]

	if isBitmapKey(bitdb, key) {
		return resp, wrongTypeError()
	}

	v, err := kvdb.lookup([]byte(key))
	if err == nil && kvdb.closed {
		panic("lookup returned valid result when DiskKV is already closed")
	}
	if err == pebble.ErrNotFound {
		if hasCompositeSubkeys(kvdb, key) {
			return resp, wrongTypeError()
		}
		resp = RedisResponse{
			DB:       0,
			Code:     0,
			Type:     0,
			Error:    nil,
			Response: nil,
		}
		return resp, nil
	}
	if err != nil {
		return resp, err
	}

	obj, err := unmarshalValue(v)
	if err != nil {
		return resp, err
	}

	if isValueExpired(obj) {
		resp.Expired = true
		resp.Response = nil
		return resp, nil
	}

	value := obj.Value
	//conn.WriteBulk([]byte(value))
	resp.Response = value
	return resp, nil

}

func parseSetModifiers(args []string) (expireAt uint64, nx, xx, keepTTL bool, err error) {
	now := uint64(time.Now().UnixNano())
	i := 3
	for i < len(args) {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "NX":
			if nx || xx {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			nx = true
			i++
		case "XX":
			if nx || xx {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			xx = true
			i++
		case "EX":
			if i+1 >= len(args) {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			sec, parseErr := strconv.ParseInt(args[i+1], 10, 64)
			if parseErr != nil || sec < 1 {
				return 0, false, false, false, errors.New("ERR value is not an integer or out of range")
			}
			expireAt = now + uint64(sec)*1_000_000_000
			i += 2
		case "PX":
			if i+1 >= len(args) {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			ms, parseErr := strconv.ParseInt(args[i+1], 10, 64)
			if parseErr != nil || ms < 1 {
				return 0, false, false, false, errors.New("ERR value is not an integer or out of range")
			}
			expireAt = now + uint64(ms)*1_000_000
			i += 2
		case "EXAT":
			if i+1 >= len(args) {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			sec, parseErr := strconv.ParseInt(args[i+1], 10, 64)
			if parseErr != nil || sec < 1 {
				return 0, false, false, false, errors.New("ERR value is not an integer or out of range")
			}
			expireAt = uint64(sec) * 1_000_000_000
			i += 2
		case "PXAT":
			if i+1 >= len(args) {
				return 0, false, false, false, errors.New("ERR syntax error")
			}
			ms, parseErr := strconv.ParseInt(args[i+1], 10, 64)
			if parseErr != nil || ms < 1 {
				return 0, false, false, false, errors.New("ERR value is not an integer or out of range")
			}
			expireAt = uint64(ms) * 1_000_000
			i += 2
		case "KEEPTTL":
			keepTTL = true
			i++
		default:
			return 0, false, false, false, errors.New("ERR syntax error")
		}
	}
	if nx && xx {
		return 0, false, false, false, errors.New("ERR syntax error")
	}
	return expireAt, nx, xx, keepTTL, nil
}

func setkeyCanApply(bitdb *sync.Map, kvdb *pebbledb, key string, nx, xx bool) (canApply bool, isExistingString bool, err error) {
	if isBitmapKey(bitdb, key) {
		return false, false, wrongTypeError()
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return false, false, err
	} else if active {
		if nx {
			return false, true, nil
		}
		return true, true, nil
	}
	if hasCompositeSubkeys(kvdb, key) {
		return false, false, wrongTypeError()
	}
	if xx {
		return false, false, nil
	}
	return true, false, nil
}

func setkey(bitdb *sync.Map, kvdb *pebbledb, args []string) (bool, error) {
	if len(args) < 3 {
		return false, errors.New("ERR wrong number of arguments for '" + args[0] + "' command")
	}

	key := args[1]
	value := args[2]
	expireAt, nx, xx, keepTTL, err := parseSetModifiers(args)
	if err != nil {
		return false, err
	}

	canApply, isExistingString, err := setkeyCanApply(bitdb, kvdb, key, nx, xx)
	if err != nil || !canApply {
		return false, err
	}

	// KEEPTTL: preserve existing TTL
	if keepTTL && expireAt == 0 {
		if existing, err := kvdb.lookup([]byte(key)); err == nil {
			var oldVal pb.Value
			if proto.Unmarshal(existing, &oldVal) == nil {
				expireAt = oldVal.ExpireAt
			}
		}
	}

	obj := &pb.Value{Value: []byte(value), ExpireAt: expireAt}
	s, err := proto.Marshal(obj)
	if err != nil {
		return false, errors.New("set value error")
	}

	batch := kvdb.db.NewBatch()
	// Only delete composite subkeys if the key is NOT an existing string.
	// This avoids 6 expensive DeleteRange operations for the common case
	// of overwriting a string key or setting a new key.
	if !isExistingString {
		deleteCompositeSubkeys(batch, key)
	}
	batch.Set([]byte(key), s, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		slog.Error("failed to set value", "key", key, "error", err)
		return false, errors.New("Set value error")
	}
	return true, nil
}

func mset(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) < 3 || len(args)%2 != 1 {
		return errors.New("ERR wrong number of arguments for 'mset' command")
	}

	batch := kvdb.db.NewBatch()

	for i := 1; i < len(args); i += 2 {
		key := args[i]
		value := args[i+1]

		// 清理 bitdb (Bitmap) - MSET 覆盖任何类型的键
		bitdb.Delete(key)

		keyBytes := []byte(key)
		deleteCompositeSubkeys(batch, key)

		// 写入新的 String 值 (直接覆盖旧的 String/Bitmap 元数据)
		obj := &pb.Value{Value: []byte(value), ExpireAt: uint64(0)}
		s, err := proto.Marshal(obj)
		if err != nil {
			return err
		}
		batch.Set(keyBytes, s, nil)
	}

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return err
	}
	return nil
}

func incr(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 2 {
		return 0, errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
	}
	return incrStringKey(bitdb, kvdb, args[1], 1)
}

func incrby(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
	}
	amount, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return 0, errors.New("amount is not number")
	}
	return incrStringKey(bitdb, kvdb, args[1], amount)
}

func decr(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 2 {
		return 0, errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
	}
	return incrStringKey(bitdb, kvdb, args[1], -1)
}

func decrby(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
	}
	amount, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return 0, errors.New("amount is not number")
	}
	return incrStringKey(bitdb, kvdb, args[1], -amount)
}

func exists(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 2 {
		return 0, errors.New("ERR wrong number of arguments for 'exists' command")
	}
	var count int64
	for i := 1; i < len(args); i++ {
		ok, err := activeKeyExists(bitdb, kvdb, args[i])
		if err != nil {
			return count, err
		}
		if ok {
			count++
		}
	}
	return count, nil
}

func keytype(bitdb *sync.Map, kvdb *pebbledb, args []string) (string, error) {
	if len(args) != 2 {
		return "", errors.New("ERR wrong number of arguments for 'type' command")
	}
	return detectKeyType(bitdb, kvdb, args[1])
}

func llen(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'llen' command")
	}
	key := args[1]
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return 0, err
	}
	lenKey := []byte(key + ":len")
	if data, err := kvdb.lookup(lenKey); err == nil {
		val, _ := strconv.ParseInt(string(data), 10, 64)
		return val, nil
	}
	return 0, nil
}

func deleteOneKey(bitdb *sync.Map, kvdb *pebbledb, key string) error {
	if v, ok := bitdb.Load(key); ok {
		if _, ok := v.(*base.KeyNode); !ok {
			err := errors.New("item not key node")
			slog.Error("item not key node", "key", key, "error", err)
			return err
		}
		bitdb.Delete(key)
	}

	batch := kvdb.db.NewBatch()
	deleteCompositeSubkeys(batch, key)
	batch.Delete([]byte(key), nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		slog.Error("failed to delete value", "key", key, "error", err)
		return err
	}
	return nil
}

func del(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		return 0, errors.New(msg)
	}

	var count int64
	for i := 1; i < len(args); i++ {
		key := args[i]
		exists, err := keyExists(bitdb, kvdb, key)
		if err != nil {
			return count, err
		}
		if !exists {
			continue
		}
		if err := deleteOneKey(bitdb, kvdb, key); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func foreachDBKey(bitdb *sync.Map, kvdb *pebbledb, db int, fn func(internalKey string) bool) {
	seen := make(map[string]struct{})
	emit := func(owner string) bool {
		if owner == "" || owner == raftAppliedIndexKey {
			return true
		}
		if _, ok := seen[owner]; ok {
			return true
		}
		if isExpiredOwnerKey(bitdb, kvdb, owner) {
			return true
		}
		seen[owner] = struct{}{}
		return fn(owner)
	}

	for _, prefix := range dbPrefixes(db) {
		iter := kvdb.db.NewIter(kvdb.ro)
		for iter.SeekGE([]byte(prefix)); iter.Valid() && strings.HasPrefix(string(iter.Key()), prefix); iter.Next() {
			raw := string(iter.Key())
			if !emit(internalKeyOwner(raw, kvdb)) {
				iter.Close()
				return
			}
		}
		iter.Close()
	}

	bitdb.Range(func(k, v interface{}) bool {
		key := k.(string)
		for _, prefix := range dbPrefixes(db) {
			if strings.HasPrefix(key, prefix) {
				return emit(key)
			}
		}
		return true
	})
}

func keys(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) != 2 {
		msg := "ERR wrong number of arguments for '" + string(args[0]) + "' command"
		err := errors.New(msg)
		return resp, err
	}

	pattern := args[1]
	prefix, logicalPattern := splitInternalPattern(pattern)
	if prefix == "" {
		return resp, errors.New("ERR invalid keys pattern")
	}

	results := []string{}
	seen := make(map[string]struct{})
	addKey := func(logicalKey string) {
		if _, ok := seen[logicalKey]; ok {
			return
		}
		seen[logicalKey] = struct{}{}
		results = append(results, logicalKey)
	}

	db, hasDB := dbFromInternalPrefix(prefix)

	visit := func(key string) bool {
		if !strings.HasPrefix(key, prefix) {
			return true
		}
		logical := key[len(prefix):]
		matched, _ := filepath.Match(logicalPattern, logical)
		if matched {
			addKey(logical)
		}
		return true
	}

	if hasDB {
		foreachDBKey(bitdb, kvdb, db, visit)
	} else {
		iter := kvdb.db.NewIter(kvdb.ro)
		defer iter.Close()
		seenRaw := make(map[string]struct{})
		emit := func(raw string) {
			owner := internalKeyOwner(raw, kvdb)
			if isExpiredOwnerKey(bitdb, kvdb, owner) {
				return
			}
			logical := owner[len(prefix):]
			matched, _ := filepath.Match(logicalPattern, logical)
			if matched {
				addKey(logical)
			}
		}
		for iter.SeekGE([]byte(prefix)); iter.Valid() && strings.HasPrefix(string(iter.Key()), prefix); iter.Next() {
			raw := string(iter.Key())
			if raw == raftAppliedIndexKey {
				continue
			}
			if _, ok := seenRaw[raw]; ok {
				continue
			}
			seenRaw[raw] = struct{}{}
			emit(raw)
		}
		bitdb.Range(func(k, v interface{}) bool {
			key := k.(string)
			if !strings.HasPrefix(key, prefix) {
				return true
			}
			if _, ok := seenRaw[key]; ok {
				return true
			}
			seenRaw[key] = struct{}{}
			emit(key)
			return true
		})
	}

	resp.Response = results
	return resp, nil
}

func mget(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) < 2 {
		return resp, errors.New("ERR wrong number of arguments for 'mget' command")
	}
	results := make([]interface{}, len(args)-1)
	for i, key := range args[1:] {
		item, err := getkey(bitdb, kvdb, []string{"get", key})
		if err != nil {
			return resp, err
		}
		results[i] = item.Response
	}
	resp.Response = results
	return resp, nil
}

func dbsize(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) != 2 {
		return resp, errors.New("ERR wrong number of arguments for 'dbsize' command")
	}
	db, err := strconv.Atoi(args[1])
	if err != nil || !validDBIndex(db) {
		return resp, errors.New("ERR invalid DB index")
	}
	var count int64
	foreachDBKey(bitdb, kvdb, db, func(string) bool {
		count++
		return true
	})
	resp.Response = count
	return resp, nil
}

func flushdb(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) < 2 {
		return resp, errors.New("ERR wrong number of arguments for 'flushdb' command")
	}
	db, err := strconv.Atoi(args[1])
	if err != nil || !validDBIndex(db) {
		return resp, errors.New("ERR invalid DB index")
	}
	var keysToDelete []string
	foreachDBKey(bitdb, kvdb, db, func(key string) bool {
		keysToDelete = append(keysToDelete, key)
		return true
	})
	if len(keysToDelete) == 0 {
		resp.Response = int64(0)
		return resp, nil
	}

	batch := kvdb.db.NewBatch()
	for _, key := range keysToDelete {
		if v, ok := bitdb.Load(key); ok {
			if _, ok := v.(*base.KeyNode); !ok {
				return resp, errors.New("item not key node")
			}
			bitdb.Delete(key)
		}
		deleteCompositeSubkeys(batch, key)
		batch.Delete([]byte(key), nil)
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return resp, err
	}
	resp.Response = int64(len(keysToDelete))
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
	NotifyListWaiters(key)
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

func sadd(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'sadd' command")
	}
	key := args[1]
	members := args[2:]

	lenKey := []byte(key + ":slen")
	var currentLen int64 = 0
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	addedCount := int64(0)
	seen := make(map[string]struct{}, len(members))
	for _, member := range members {
		if _, ok := seen[member]; ok {
			continue
		}
		seen[member] = struct{}{}
		memberKey := []byte(fmt.Sprintf("%s:s:%s", key, member))
		if _, err := kvdb.lookup(memberKey); err == pebble.ErrNotFound {
			batch.Set(memberKey, []byte{1}, nil)
			addedCount++
		}
	}

	if addedCount > 0 {
		newLen := currentLen + addedCount
		batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return 0, err
		}
	}

	return addedCount, nil
}

func srem(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'srem' command")
	}
	key := args[1]
	members := args[2:]

	lenKey := []byte(key + ":slen")
	var currentLen int64 = 0
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	removedCount := int64(0)

	for _, member := range members {
		memberKey := []byte(fmt.Sprintf("%s:s:%s", key, member))
		if _, err := kvdb.lookup(memberKey); err == nil {
			batch.Delete(memberKey, nil)
			removedCount++
		}
	}

	if removedCount > 0 {
		newLen := currentLen - removedCount
		if newLen <= 0 {
			batch.Delete(lenKey, nil)
		} else {
			batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
		}
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return 0, err
		}
	}

	return removedCount, nil
}

func smembers(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'smembers' command")
	}
	key := args[1]
	prefix := []byte(key + ":s:")
	var members []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		member := string(iter.Key()[len(prefix):])
		members = append(members, member)
	}

	return members, nil
}

func smove(bitdb *sync.Map, kvdb *pebbledb, args []string) (int, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'smove' command")
	}
	srcKey := args[1]
	dstKey := args[2]
	member := args[3]
	if srcKey == dstKey {
		return 0, nil
	}

	srcMemberKey := []byte(fmt.Sprintf("%s:s:%s", srcKey, member))
	if _, err := kvdb.lookup(srcMemberKey); err != nil {
		return 0, nil
	}

	srcLenKey := []byte(srcKey + ":slen")
	dstLenKey := []byte(dstKey + ":slen")
	var srcLen, dstLen int64
	if data, err := kvdb.lookup(srcLenKey); err == nil {
		srcLen, _ = strconv.ParseInt(string(data), 10, 64)
	}
	if data, err := kvdb.lookup(dstLenKey); err == nil {
		dstLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	dstMemberKey := []byte(fmt.Sprintf("%s:s:%s", dstKey, member))

	batch := kvdb.db.NewBatch()
	batch.Delete(srcMemberKey, nil)
	newSrcLen := srcLen - 1
	if newSrcLen <= 0 {
		batch.Delete(srcLenKey, nil)
	} else {
		batch.Set(srcLenKey, []byte(strconv.FormatInt(newSrcLen, 10)), nil)
	}
	if _, err := kvdb.lookup(dstMemberKey); err == pebble.ErrNotFound {
		batch.Set(dstMemberKey, []byte{1}, nil)
		newDstLen := dstLen + 1
		batch.Set(dstLenKey, []byte(strconv.FormatInt(newDstLen, 10)), nil)
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return 1, nil
}

func sdiff(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'sdiff' command")
	}

	res, err := smembers(bitdb, kvdb, []string{"smembers", args[1]})
	if err != nil {
		return nil, err
	}

	diffMap := make(map[string]struct{})
	for _, m := range res {
		diffMap[m] = struct{}{}
	}

	for i := 2; i < len(args); i++ {
		other, err := smembers(bitdb, kvdb, []string{"smembers", args[i]})
		if err != nil {
			continue
		}
		for _, m := range other {
			delete(diffMap, m)
		}
	}

	var result []string
	for m := range diffMap {
		result = append(result, m)
	}
	return result, nil
}

func sinter(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'sinter' command")
	}

	res, err := smembers(bitdb, kvdb, []string{"smembers", args[1]})
	if err != nil {
		return nil, err
	}

	interMap := make(map[string]struct{})
	for _, m := range res {
		interMap[m] = struct{}{}
	}

	for i := 2; i < len(args); i++ {
		other, err := smembers(bitdb, kvdb, []string{"smembers", args[i]})
		if err != nil {
			return []string{}, nil
		}
		newInterMap := make(map[string]struct{})
		for _, m := range other {
			if _, ok := interMap[m]; ok {
				newInterMap[m] = struct{}{}
			}
		}
		interMap = newInterMap
		if len(interMap) == 0 {
			break
		}
	}

	var result []string
	for m := range interMap {
		result = append(result, m)
	}
	return result, nil
}

func sunion(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'sunion' command")
	}

	unionMap := make(map[string]struct{})
	for i := 1; i < len(args); i++ {
		members, err := smembers(bitdb, kvdb, []string{"smembers", args[i]})
		if err != nil {
			continue
		}
		for _, m := range members {
			unionMap[m] = struct{}{}
		}
	}

	var result []string
	for m := range unionMap {
		result = append(result, m)
	}
	return result, nil
}

func parseSetStoreKeys(args []string, cmd string) (dstKey string, keys []string, err error) {
	if len(args) < 4 {
		return "", nil, errors.New("ERR wrong number of arguments for '" + cmd + "' command")
	}
	dstKey = args[1]
	numKeys, err := strconv.Atoi(args[2])
	if err != nil || numKeys <= 0 {
		return "", nil, errors.New("ERR syntax error")
	}
	if len(args) != 3+numKeys {
		return "", nil, errors.New("ERR syntax error")
	}
	return dstKey, args[3 : 3+numKeys], nil
}

func parseZSetStoreKeys(args []string, cmd string) (dstKey string, numKeys int, keys []string, err error) {
	if len(args) < 4 {
		return "", 0, nil, errors.New("ERR wrong number of arguments for '" + cmd + "' command")
	}
	dstKey = args[1]
	numKeys, err = strconv.Atoi(args[2])
	if err != nil || numKeys <= 0 {
		return "", 0, nil, errors.New("ERR syntax error")
	}
	if len(args) < 3+numKeys {
		return "", 0, nil, errors.New("ERR syntax error")
	}
	return dstKey, numKeys, args[3 : 3+numKeys], nil
}

func sdiffstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	dstKey, keys, err := parseSetStoreKeys(args, "sdiffstore")
	if err != nil {
		return 0, err
	}
	diffArgs := append([]string{"sdiff"}, keys...)
	res, err := sdiff(bitdb, kvdb, diffArgs)
	if err != nil {
		return 0, err
	}

	if _, err := del(bitdb, kvdb, []string{"del", dstKey}); err != nil {
		return 0, err
	}

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func sinterstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	dstKey, keys, err := parseSetStoreKeys(args, "sinterstore")
	if err != nil {
		return 0, err
	}
	interArgs := append([]string{"sinter"}, keys...)
	res, err := sinter(bitdb, kvdb, interArgs)
	if err != nil {
		return 0, err
	}

	if _, err := del(bitdb, kvdb, []string{"del", dstKey}); err != nil {
		return 0, err
	}

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func sunionstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	dstKey, keys, err := parseSetStoreKeys(args, "sunionstore")
	if err != nil {
		return 0, err
	}
	unionArgs := append([]string{"sunion"}, keys...)
	res, err := sunion(bitdb, kvdb, unionArgs)
	if err != nil {
		return 0, err
	}

	if _, err := del(bitdb, kvdb, []string{"del", dstKey}); err != nil {
		return 0, err
	}

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func pickRandomDistinct(members []string, count int) []string {
	n := len(members)
	if n == 0 || count <= 0 {
		return nil
	}
	if count >= n {
		out := append([]string(nil), members...)
		rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		return out
	}
	perm := rand.Perm(n)
	out := make([]string, count)
	for i := 0; i < count; i++ {
		out[i] = members[perm[i]]
	}
	return out
}

func pickRandomWithReplacement(members []string, count int) []string {
	if len(members) == 0 || count <= 0 {
		return nil
	}
	out := make([]string, count)
	for i := 0; i < count; i++ {
		out[i] = members[rand.Intn(len(members))]
	}
	return out
}

func spop(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, errors.New("ERR wrong number of arguments for 'spop' command")
	}
	key := args[1]
	count := 1
	if len(args) == 3 {
		c, err := strconv.Atoi(args[2])
		if err != nil {
			return nil, errors.New("ERR value is not an integer or out of range")
		}
		count = c
	}

	members, err := smembers(bitdb, kvdb, []string{"smembers", key})
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return []string{}, nil
	}
	if len(members) == 0 {
		if count == 1 {
			return nil, nil
		}
		return []string{}, nil
	}
	if count < 0 {
		return nil, errors.New("ERR value is not an integer or out of range")
	}

	toPop := count
	if toPop > len(members) {
		toPop = len(members)
	}
	picked := pickRandomDistinct(members, toPop)
	lenKey := []byte(key + ":slen")
	var currentLen int64
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	for _, member := range picked {
		memberKey := []byte(fmt.Sprintf("%s:s:%s", key, member))
		batch.Delete(memberKey, nil)
	}
	newLen := currentLen - int64(len(picked))
	if newLen <= 0 {
		batch.Delete(lenKey, nil)
	} else {
		batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return nil, err
	}
	if count == 1 {
		return picked[0], nil
	}
	return picked, nil
}

func srandmember(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, errors.New("ERR wrong number of arguments for 'srandmember' command")
	}
	key := args[1]
	members, err := smembers(bitdb, kvdb, []string{"smembers", key})
	if err != nil || len(members) == 0 {
		return nil, nil
	}

	count := 1
	if len(args) == 3 {
		c, err := strconv.Atoi(args[2])
		if err != nil {
			return nil, errors.New("ERR value is not an integer or out of range")
		}
		count = c
	}

	if count == 0 {
		return []string{}, nil
	}
	if count == 1 {
		return members[rand.Intn(len(members))], nil
	}
	if count > 0 {
		return pickRandomDistinct(members, count), nil
	}
	return pickRandomWithReplacement(members, -count), nil
}

func hset(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 4 || len(args)%2 != 0 {
		return 0, errors.New("ERR wrong number of arguments for '" + args[0] + "' command")
	}
	key := args[1]

	lenKey := []byte(key + ":hlen")
	var currentLen int64 = 0
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	addedCount := int64(0)

	for i := 2; i < len(args); i += 2 {
		field := args[i]
		value := args[i+1]
		fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))

		if _, err := kvdb.lookup(fieldKey); err == pebble.ErrNotFound {
			addedCount++
		}
		batch.Set(fieldKey, []byte(value), nil)
	}

	if addedCount > 0 || len(args) > 2 {
		newLen := currentLen + addedCount
		batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return 0, err
		}
	}

	return addedCount, nil
}

func hmget(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'hmget' command")
	}
	key := args[1]
	if err := checkHashKeyType(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	results := make([]interface{}, 0, len(args)-2)
	for _, field := range args[2:] {
		val, err := hget(bitdb, kvdb, []string{"hget", key, field})
		if err != nil {
			return nil, err
		}
		if val == nil {
			results = append(results, nil)
		} else {
			results = append(results, val)
		}
	}
	return results, nil
}

func hget(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'hget' command")
	}
	key := args[1]
	field := args[2]
	fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))

	val, err := kvdb.lookup(fieldKey)
	if err == pebble.ErrNotFound {
		return nil, nil
	}
	return string(val), err
}

func hdel(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'hdel' command")
	}
	key := args[1]
	fields := args[2:]

	lenKey := []byte(key + ":hlen")
	var currentLen int64 = 0
	if data, err := kvdb.lookup(lenKey); err == nil {
		currentLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	batch := kvdb.db.NewBatch()
	removedCount := int64(0)

	for _, field := range fields {
		fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))
		if _, err := kvdb.lookup(fieldKey); err == nil {
			batch.Delete(fieldKey, nil)
			removedCount++
		}
	}

	if removedCount > 0 {
		newLen := currentLen - removedCount
		if newLen <= 0 {
			batch.Delete(lenKey, nil)
		} else {
			batch.Set(lenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
		}
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return 0, err
		}
	}

	return removedCount, nil
}

func hlen(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'hlen' command")
	}
	key := args[1]
	lenKey := []byte(key + ":hlen")
	if data, err := kvdb.lookup(lenKey); err == nil {
		val, _ := strconv.ParseInt(string(data), 10, 64)
		return val, nil
	}
	return 0, nil
}

func hexists(bitdb *sync.Map, kvdb *pebbledb, args []string) (int, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'hexists' command")
	}
	key := args[1]
	field := args[2]
	fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))
	if _, err := kvdb.lookup(fieldKey); err == nil {
		return 1, nil
	}
	return 0, nil
}

func hgetall(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'hgetall' command")
	}
	key := args[1]
	prefix := []byte(key + ":h:")
	var results []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		field := string(iter.Key()[len(prefix):])
		value := string(iter.Value())
		results = append(results, field, value)
	}

	return results, nil
}

func hscan(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'hscan' command")
	}
	key := args[1]
	cursorBytes, err := parseKeyCursor(args[2])
	if err != nil {
		return nil, err
	}
	match, count, _, err := parseScanModifiers(args, 3)
	if err != nil {
		return nil, err
	}

	prefix := []byte(key + ":h:")
	nextCursor, items := scanWithPrefix(kvdb.db, kvdb.ro, prefix, cursorBytes, match, count, func(k, v []byte) []string {
		field := string(k[len(prefix):])
		return []string{field, string(v)}
	})
	return []interface{}{nextCursor, items}, nil
}

func sscan(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'sscan' command")
	}
	key := args[1]
	cursorBytes, err := parseKeyCursor(args[2])
	if err != nil {
		return nil, err
	}
	match, count, _, err := parseScanModifiers(args, 3)
	if err != nil {
		return nil, err
	}

	prefix := []byte(key + ":s:")
	nextCursor, items := scanWithPrefix(kvdb.db, kvdb.ro, prefix, cursorBytes, match, count, func(k, v []byte) []string {
		member := string(k[len(prefix):])
		return []string{member}
	})
	return []interface{}{nextCursor, items}, nil
}

func hkeys(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'hkeys' command")
	}
	key := args[1]
	prefix := []byte(key + ":h:")
	var results []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		field := string(iter.Key()[len(prefix):])
		results = append(results, field)
	}
	return results, nil
}

func hvals(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'hvals' command")
	}
	key := args[1]
	prefix := []byte(key + ":h:")
	var results []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		value := string(iter.Value())
		results = append(results, value)
	}
	return results, nil
}

func encodeScore(f float64) []byte {
	u := math.Float64bits(f)
	if f >= 0 {
		u ^= 0x8000000000000000
	} else {
		u = ^u
	}
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, u)
	return b
}

func decodeScore(b []byte) float64 {
	if len(b) < 8 {
		return 0
	}
	u := binary.BigEndian.Uint64(b)
	if u&0x8000000000000000 != 0 {
		u ^= 0x8000000000000000
	} else {
		u = ^u
	}
	return math.Float64frombits(u)
}

func parseScoreBound(s string) (float64, bool, error) {
	exclusive := false
	if len(s) > 0 && s[0] == '(' {
		exclusive = true
		s = s[1:]
	}
	if strings.ToLower(s) == "+inf" {
		return math.MaxFloat64, exclusive, nil
	}
	if strings.ToLower(s) == "-inf" {
		return -math.MaxFloat64, exclusive, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	return f, exclusive, err
}

func getRangeStartStop(start, stop, length int64) (int64, int64) {
	if start < 0 {
		start = length + start
	}
	if stop < 0 {
		stop = length + stop
	}
	if start < 0 {
		start = 0
	}
	if stop < 0 {
		stop = -1
	}
	if start >= length {
		start = length
	}
	if stop >= length {
		stop = length - 1
	}
	return start, stop
}

func makeZSetScoreKey(key string, score float64, member string) []byte {
	prefix := []byte(key + ":z:s:")
	encodedScore := encodeScore(score)
	res := make([]byte, len(prefix)+len(encodedScore)+1+len(member))
	copy(res, prefix)
	copy(res[len(prefix):], encodedScore)
	res[len(prefix)+len(encodedScore)] = ':'
	copy(res[len(prefix)+len(encodedScore)+1:], []byte(member))
	return res
}

func zadd(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zadd' command")
	}
	key := args[1]

	var nx, xx, ch, incr bool
	idx := 2
	for idx < len(args) {
		arg := strings.ToUpper(args[idx])
		if arg == "NX" {
			nx = true
			idx++
		} else if arg == "XX" {
			xx = true
			idx++
		} else if arg == "CH" {
			ch = true
			idx++
		} else if arg == "INCR" {
			incr = true
			idx++
		} else {
			break
		}
	}

	if nx && xx {
		return nil, errors.New("ERR XX and NX options at the same time are not compatible")
	}

	pairs := args[idx:]
	if len(pairs) == 0 || len(pairs)%2 != 0 {
		return nil, errors.New("ERR wrong number of arguments for 'zadd' command")
	}

	if incr && len(pairs) > 2 {
		return nil, errors.New("ERR INCR option supports a single score-member pair")
	}

	batch := kvdb.db.NewBatch()
	addedCount := int64(0)
	changedCount := int64(0)

	zlenKey := []byte(key + ":zlen")
	var currentZLen int64 = 0
	if data, err := kvdb.lookup(zlenKey); err == nil {
		currentZLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	var lastIncrScore float64

	for i := 0; i < len(pairs); i += 2 {
		scoreStr := pairs[i]
		member := pairs[i+1]
		score, err := strconv.ParseFloat(scoreStr, 64)
		if err != nil {
			return nil, errors.New("ERR value is not a valid float")
		}

		memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
		oldScoreData, err := kvdb.lookup(memberKey)
		exists := err == nil

		if nx && exists {
			continue
		}
		if xx && !exists {
			continue
		}

		var oldScore float64
		if exists {
			oldScore = decodeScore(oldScoreData)
		}

		newScore := score
		if incr && exists {
			newScore = oldScore + score
		}
		lastIncrScore = newScore

		if exists && oldScore == newScore {
			continue
		}

		// Update indexes
		if exists {
			// Delete old score index
			oldScoreKey := makeZSetScoreKey(key, oldScore, member)
			batch.Delete(oldScoreKey, nil)
		} else {
			addedCount++
		}

		// Add new score index
		newScoreKey := makeZSetScoreKey(key, newScore, member)
		batch.Set(newScoreKey, []byte{}, nil)

		// Update member index
		batch.Set(memberKey, encodeScore(newScore), nil)
		changedCount++
	}

	if changedCount > 0 {
		if addedCount > 0 {
			batch.Set(zlenKey, []byte(strconv.FormatInt(currentZLen+addedCount, 10)), nil)
		}
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return nil, err
		}
	}

	if incr {
		return strconv.FormatFloat(lastIncrScore, 'f', -1, 64), nil
	}

	if ch {
		return changedCount, nil
	}
	return addedCount, nil
}

func zcard(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'zcard' command")
	}
	key := args[1]
	zlenKey := []byte(key + ":zlen")
	if data, err := kvdb.lookup(zlenKey); err == nil {
		val, _ := strconv.ParseInt(string(data), 10, 64)
		return val, nil
	}
	return 0, nil
}

func zscore(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zscore' command")
	}
	key := args[1]
	member := args[2]
	memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
	if data, err := kvdb.lookup(memberKey); err == nil {
		score := decodeScore(data)
		return strconv.FormatFloat(score, 'f', -1, 64), nil
	}
	return nil, nil
}

func zincrby(bitdb *sync.Map, kvdb *pebbledb, args []string) (string, error) {
	if len(args) != 4 {
		return "", errors.New("ERR wrong number of arguments for 'zincrby' command")
	}
	key := args[1]
	increment := args[2]
	member := args[3]
	res, err := zadd(bitdb, kvdb, []string{"zadd", key, "INCR", increment, member})
	if err != nil {
		return "", err
	}
	return res.(string), nil
}

func zcount(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'zcount' command")
	}
	key := args[1]
	minScore, minEx, err := parseScoreBound(args[2])
	if err != nil {
		return 0, err
	}
	maxScore, maxEx, err := parseScoreBound(args[3])
	if err != nil {
		return 0, err
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	count := int64(0)
	startKey := makeZSetScoreKey(key, minScore, "")
	for iter.SeekGE(startKey); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		if score > maxScore || (maxEx && score == maxScore) {
			break
		}
		if minEx && score == minScore {
			continue
		}
		count++
	}
	return count, nil
}

func zrange(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zrange' command")
	}
	key := args[1]
	start, _ := strconv.ParseInt(args[2], 10, 64)
	stop, _ := strconv.ParseInt(args[3], 10, 64)
	withScores := false
	if len(args) > 4 && strings.ToUpper(args[4]) == "WITHSCORES" {
		withScores = true
	}

	zlen, _ := zcard(bitdb, kvdb, []string{"zcard", key})
	start, stop = getRangeStartStop(start, stop, zlen)
	if start > stop {
		return []string{}, nil
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	count := int64(0)
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		if count >= start && count <= stop {
			score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
			member := string(iter.Key()[len(prefix)+9:])
			results = append(results, member)
			if withScores {
				results = append(results, strconv.FormatFloat(score, 'f', -1, 64))
			}
		}
		count++
		if count > stop {
			break
		}
	}
	return results, nil
}

func zrevrange(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zrevrange' command")
	}
	key := args[1]
	start, _ := strconv.ParseInt(args[2], 10, 64)
	stop, _ := strconv.ParseInt(args[3], 10, 64)
	withScores := false
	if len(args) > 4 && strings.ToUpper(args[4]) == "WITHSCORES" {
		withScores = true
	}

	zlen, _ := zcard(bitdb, kvdb, []string{"zcard", key})
	start, stop = getRangeStartStop(start, stop, zlen)
	if start > stop {
		return []string{}, nil
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	count := int64(0)
	// To go backwards, we need to find the end of the prefix
	upperBound := []byte(key + ":z:s;") // ';' is after ':'
	for iter.SeekLT(upperBound); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Prev() {
		if count >= start && count <= stop {
			score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
			member := string(iter.Key()[len(prefix)+9:])
			results = append(results, member)
			if withScores {
				results = append(results, strconv.FormatFloat(score, 'f', -1, 64))
			}
		}
		count++
		if count > stop {
			break
		}
	}
	return results, nil
}

func zrangebyscore(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zrangebyscore' command")
	}
	key := args[1]
	minScore, minEx, err := parseScoreBound(args[2])
	if err != nil {
		return nil, err
	}
	maxScore, maxEx, err := parseScoreBound(args[3])
	if err != nil {
		return nil, err
	}

	withScores := false
	offset := int64(0)
	count := int64(-1)

	for i := 4; i < len(args); i++ {
		arg := strings.ToUpper(args[i])
		if arg == "WITHSCORES" {
			withScores = true
		} else if arg == "LIMIT" && i+2 < len(args) {
			offset, _ = strconv.ParseInt(args[i+1], 10, 64)
			count, _ = strconv.ParseInt(args[i+2], 10, 64)
			i += 2
		}
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	skipped := int64(0)
	found := int64(0)

	startKey := makeZSetScoreKey(key, minScore, "")
	for iter.SeekGE(startKey); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		if score > maxScore || (maxEx && score == maxScore) {
			break
		}
		if minEx && score == minScore {
			continue
		}

		if skipped < offset {
			skipped++
			continue
		}

		member := string(iter.Key()[len(prefix)+9:])
		results = append(results, member)
		if withScores {
			results = append(results, strconv.FormatFloat(score, 'f', -1, 64))
		}
		found++
		if count != -1 && found >= count {
			break
		}
	}
	return results, nil
}

func zrevrangebyscore(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zrevrangebyscore' command")
	}
	key := args[1]
	maxScore, maxEx, err := parseScoreBound(args[2])
	if err != nil {
		return nil, err
	}
	minScore, minEx, err := parseScoreBound(args[3])
	if err != nil {
		return nil, err
	}

	withScores := false
	offset := int64(0)
	count := int64(-1)

	for i := 4; i < len(args); i++ {
		arg := strings.ToUpper(args[i])
		if arg == "WITHSCORES" {
			withScores = true
		} else if arg == "LIMIT" && i+2 < len(args) {
			offset, _ = strconv.ParseInt(args[i+1], 10, 64)
			count, _ = strconv.ParseInt(args[i+2], 10, 64)
			i += 2
		}
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	skipped := int64(0)
	found := int64(0)

	// For reverse, we start from maxScore
	startKey := makeZSetScoreKey(key, maxScore, "\xff")
	for iter.SeekLT(startKey); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Prev() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		if score < minScore || (minEx && score == minScore) {
			break
		}
		if maxEx && score == maxScore {
			continue
		}

		if skipped < offset {
			skipped++
			continue
		}

		member := string(iter.Key()[len(prefix)+9:])
		results = append(results, member)
		if withScores {
			results = append(results, strconv.FormatFloat(score, 'f', -1, 64))
		}
		found++
		if count != -1 && found >= count {
			break
		}
	}
	return results, nil
}

func zrank(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zrank' command")
	}
	key := args[1]
	member := args[2]

	memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
	if _, err := kvdb.lookup(memberKey); err != nil {
		return nil, nil // Not found
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	rank := int64(0)
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		m := string(iter.Key()[len(prefix)+9:])
		if m == member {
			return rank, nil
		}
		rank++
	}
	return nil, nil
}

func zrevrank(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zrevrank' command")
	}
	key := args[1]
	member := args[2]

	memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
	if _, err := kvdb.lookup(memberKey); err != nil {
		return nil, nil // Not found
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	rank := int64(0)
	upperBound := []byte(key + ":z:s;")
	for iter.SeekLT(upperBound); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Prev() {
		m := string(iter.Key()[len(prefix)+9:])
		if m == member {
			return rank, nil
		}
		rank++
	}
	return nil, nil
}

func zremrangebyrank(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'zremrangebyrank' command")
	}
	key := args[1]
	start, _ := strconv.ParseInt(args[2], 10, 64)
	stop, _ := strconv.ParseInt(args[3], 10, 64)

	zlen, _ := zcard(bitdb, kvdb, []string{"zcard", key})
	start, stop = getRangeStartStop(start, stop, zlen)
	if start > stop {
		return 0, nil
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var toRemove []string
	count := int64(0)
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		if count >= start && count <= stop {
			member := string(iter.Key()[len(prefix)+9:])
			toRemove = append(toRemove, member)
		}
		count++
		if count > stop {
			break
		}
	}

	if len(toRemove) > 0 {
		return zrem(bitdb, kvdb, append([]string{"zrem", key}, toRemove...))
	}
	return 0, nil
}

func zremrangebyscore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'zremrangebyscore' command")
	}
	key := args[1]
	minScore, minEx, err := parseScoreBound(args[2])
	if err != nil {
		return 0, err
	}
	maxScore, maxEx, err := parseScoreBound(args[3])
	if err != nil {
		return 0, err
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var toRemove []string
	startKey := makeZSetScoreKey(key, minScore, "")
	for iter.SeekGE(startKey); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		if score > maxScore || (maxEx && score == maxScore) {
			break
		}
		if minEx && score == minScore {
			continue
		}
		member := string(iter.Key()[len(prefix)+9:])
		toRemove = append(toRemove, member)
	}

	if len(toRemove) > 0 {
		return zrem(bitdb, kvdb, append([]string{"zrem", key}, toRemove...))
	}
	return 0, nil
}

func zremrangebylex(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'zremrangebylex' command")
	}
	key := args[1]
	minLex := args[2]
	maxLex := args[3]

	// ZREMRANGEBYLEX only works if all scores are the same.
	// We'll just iterate and check.
	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var toRemove []string
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		member := string(iter.Key()[len(prefix)+9:])

		// Lex comparison
		if compareLexMin(member, minLex) && compareLexMax(member, maxLex) {
			toRemove = append(toRemove, member)
		}
	}

	if len(toRemove) > 0 {
		return zrem(bitdb, kvdb, append([]string{"zrem", key}, toRemove...))
	}
	return 0, nil
}

func compareLexMin(member, bound string) bool {
	return lexCompare(member, bound, true) >= 0
}

func compareLexMax(member, bound string) bool {
	return lexCompare(member, bound, false) <= 0
}

func lexCompare(member, bound string, forMin bool) int {
	if bound == "-" {
		if forMin {
			return 1
		}
		return strings.Compare(member, bound)
	}
	if bound == "+" {
		if forMin {
			return -1
		}
		return -1
	}

	exclusive := false
	if len(bound) > 0 && (bound[0] == '(' || bound[0] == '[') {
		exclusive = bound[0] == '('
		bound = bound[1:]
	}

	res := strings.Compare(member, bound)
	if res == 0 && exclusive {
		if forMin {
			return -1
		}
		return 1
	}
	return res
}

func zlexcount(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'zlexcount' command")
	}
	key := args[1]
	minLex := args[2]
	maxLex := args[3]

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	count := int64(0)
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		member := string(iter.Key()[len(prefix)+9:])
		if compareLexMin(member, minLex) && compareLexMax(member, maxLex) {
			count++
		}
	}
	return count, nil
}

func zrangebylex(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'zrangebylex' command")
	}
	key := args[1]
	minLex := args[2]
	maxLex := args[3]

	offset := int64(0)
	count := int64(-1)
	if len(args) > 4 && strings.ToUpper(args[4]) == "LIMIT" && len(args) == 7 {
		offset, _ = strconv.ParseInt(args[5], 10, 64)
		count, _ = strconv.ParseInt(args[6], 10, 64)
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	skipped := int64(0)
	found := int64(0)

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		member := string(iter.Key()[len(prefix)+9:])
		if compareLexMin(member, minLex) && compareLexMax(member, maxLex) {
			if skipped < offset {
				skipped++
				continue
			}
			results = append(results, member)
			found++
			if count != -1 && found >= count {
				break
			}
		}
	}
	return results, nil
}

func zunionstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	dstKey, numKeys, keys, err := parseZSetStoreKeys(args, "zunionstore")
	if err != nil {
		return 0, err
	}
	weights := make([]float64, numKeys)
	for i := range weights {
		weights[i] = 1.0
	}
	aggregate := "SUM"

	idx := 3 + numKeys
	for idx < len(args) {
		arg := strings.ToUpper(args[idx])
		if arg == "WEIGHTS" && idx+numKeys < len(args) {
			for i := 0; i < numKeys; i++ {
				weights[i], _ = strconv.ParseFloat(args[idx+1+i], 64)
			}
			idx += 1 + numKeys
		} else if arg == "AGGREGATE" && idx+1 < len(args) {
			aggregate = strings.ToUpper(args[idx+1])
			idx += 2
		} else {
			break
		}
	}

	unionMap := make(map[string]float64)
	for i, key := range keys {
		prefix := []byte(key + ":z:s:")
		iter := kvdb.db.NewIter(kvdb.ro)
		for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
			score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
			member := string(iter.Key()[len(prefix)+9:])
			val := score * weights[i]

			if current, ok := unionMap[member]; ok {
				if aggregate == "SUM" {
					unionMap[member] = current + val
				} else if aggregate == "MIN" {
					if val < current {
						unionMap[member] = val
					}
				} else if aggregate == "MAX" {
					if val > current {
						unionMap[member] = val
					}
				}
			} else {
				unionMap[member] = val
			}
		}
		iter.Close()
	}

	if _, err := del(bitdb, kvdb, []string{"del", dstKey}); err != nil {
		return 0, err
	}
	if len(unionMap) > 0 {
		zaddArgs := []string{"zadd", dstKey}
		for m, s := range unionMap {
			zaddArgs = append(zaddArgs, strconv.FormatFloat(s, 'f', -1, 64), m)
		}
		res, err := zadd(bitdb, kvdb, zaddArgs)
		if err != nil {
			return 0, err
		}
		return res.(int64), nil
	}
	return 0, nil
}

func zinterstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	dstKey, numKeys, keys, err := parseZSetStoreKeys(args, "zinterstore")
	if err != nil {
		return 0, err
	}
	weights := make([]float64, numKeys)
	for i := range weights {
		weights[i] = 1.0
	}
	aggregate := "SUM"

	idx := 3 + numKeys
	for idx < len(args) {
		arg := strings.ToUpper(args[idx])
		if arg == "WEIGHTS" && idx+numKeys < len(args) {
			for i := 0; i < numKeys; i++ {
				weights[i], _ = strconv.ParseFloat(args[idx+1+i], 64)
			}
			idx += 1 + numKeys
		} else if arg == "AGGREGATE" && idx+1 < len(args) {
			aggregate = strings.ToUpper(args[idx+1])
			idx += 2
		} else {
			break
		}
	}

	interMap := make(map[string]float64)
	// Initialize with first key
	prefix0 := []byte(keys[0] + ":z:s:")
	iter0 := kvdb.db.NewIter(kvdb.ro)
	for iter0.SeekGE(prefix0); iter0.Valid() && bytes.HasPrefix(iter0.Key(), prefix0); iter0.Next() {
		score := decodeScore(iter0.Key()[len(prefix0) : len(prefix0)+8])
		member := string(iter0.Key()[len(prefix0)+9:])
		interMap[member] = score * weights[0]
	}
	iter0.Close()

	for i := 1; i < numKeys; i++ {
		newInterMap := make(map[string]float64)
		key := keys[i]
		for member, current := range interMap {
			memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
			if data, err := kvdb.lookup(memberKey); err == nil {
				score := decodeScore(data)
				val := score * weights[i]
				if aggregate == "SUM" {
					newInterMap[member] = current + val
				} else if aggregate == "MIN" {
					if val < current {
						newInterMap[member] = val
					} else {
						newInterMap[member] = current
					}
				} else if aggregate == "MAX" {
					if val > current {
						newInterMap[member] = val
					} else {
						newInterMap[member] = current
					}
				}
			}
		}
		interMap = newInterMap
		if len(interMap) == 0 {
			break
		}
	}

	if _, err := del(bitdb, kvdb, []string{"del", dstKey}); err != nil {
		return 0, err
	}
	if len(interMap) > 0 {
		zaddArgs := []string{"zadd", dstKey}
		for m, s := range interMap {
			zaddArgs = append(zaddArgs, strconv.FormatFloat(s, 'f', -1, 64), m)
		}
		res, err := zadd(bitdb, kvdb, zaddArgs)
		if err != nil {
			return 0, err
		}
		return res.(int64), nil
	}
	return 0, nil
}

func zscan(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zscan' command")
	}
	key := args[1]
	cursorBytes, err := parseKeyCursor(args[2])
	if err != nil {
		return nil, err
	}
	match, count, _, err := parseScanModifiers(args, 3)
	if err != nil {
		return nil, err
	}

	prefix := []byte(key + ":z:s:")
	nextCursor, items := scanWithPrefix(kvdb.db, kvdb.ro, prefix, cursorBytes, match, count, func(k, v []byte) []string {
		score := decodeScore(k[len(prefix) : len(prefix)+8])
		member := string(k[len(prefix)+9:])
		return []string{member, strconv.FormatFloat(score, 'f', -1, 64)}
	})
	return []interface{}{nextCursor, items}, nil
}

func zpopmin(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zpopmin' command")
	}
	key := args[1]
	count := 1
	if len(args) == 3 {
		var err error
		count, err = strconv.Atoi(args[2])
		if err != nil {
			return nil, errors.New("ERR value is not an integer or out of range")
		}
	}
	if count <= 0 {
		return []string{}, nil
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	var toRemove []string
	found := 0
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix) && found < count; iter.Next() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		member := string(iter.Key()[len(prefix)+9:])
		results = append(results, member, strconv.FormatFloat(score, 'f', -1, 64))
		toRemove = append(toRemove, member)
		found++
	}

	if len(toRemove) > 0 {
		_, err := zrem(bitdb, kvdb, append([]string{"zrem", key}, toRemove...))
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}

func zpopmax(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]string, error) {
	if len(args) < 2 || len(args) > 3 {
		return nil, errors.New("ERR wrong number of arguments for 'zpopmax' command")
	}
	key := args[1]
	count := 1
	if len(args) == 3 {
		var err error
		count, err = strconv.Atoi(args[2])
		if err != nil {
			return nil, errors.New("ERR value is not an integer or out of range")
		}
	}
	if count <= 0 {
		return []string{}, nil
	}

	prefix := []byte(key + ":z:s:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var results []string
	var toRemove []string
	found := 0
	upperBound := []byte(key + ":z:s;")
	for iter.SeekLT(upperBound); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix) && found < count; iter.Prev() {
		score := decodeScore(iter.Key()[len(prefix) : len(prefix)+8])
		member := string(iter.Key()[len(prefix)+9:])
		results = append(results, member, strconv.FormatFloat(score, 'f', -1, 64))
		toRemove = append(toRemove, member)
		found++
	}

	if len(toRemove) > 0 {
		_, err := zrem(bitdb, kvdb, append([]string{"zrem", key}, toRemove...))
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}

func zrem(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'zrem' command")
	}
	key := args[1]
	members := args[2:]

	batch := kvdb.db.NewBatch()
	removedCount := int64(0)

	zlenKey := []byte(key + ":zlen")
	var currentZLen int64 = 0
	if data, err := kvdb.lookup(zlenKey); err == nil {
		currentZLen, _ = strconv.ParseInt(string(data), 10, 64)
	}

	for _, member := range members {
		memberKey := []byte(fmt.Sprintf("%s:z:m:%s", key, member))
		if data, err := kvdb.lookup(memberKey); err == nil {
			score := decodeScore(data)
			scoreKey := makeZSetScoreKey(key, score, member)
			batch.Delete(scoreKey, nil)
			batch.Delete(memberKey, nil)
			removedCount++
		}
	}

	if removedCount > 0 {
		newLen := currentZLen - removedCount
		if newLen <= 0 {
			batch.Delete(zlenKey, nil)
		} else {
			batch.Set(zlenKey, []byte(strconv.FormatInt(newLen, 10)), nil)
		}
		if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
			return 0, err
		}
	}

	return removedCount, nil
}

func hsetnx(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'hsetnx' command")
	}
	key := args[1]
	field := args[2]
	value := args[3]
	fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))

	if _, err := kvdb.lookup(fieldKey); err == nil {
		return 0, nil // Already exists
	}

	return hset(bitdb, kvdb, []string{"hset", key, field, value})
}

func hincrby(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'hincrby' command")
	}
	key := args[1]
	field := args[2]
	increment, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}

	fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))
	var orig []byte
	if val, err := kvdb.lookup(fieldKey); err == nil {
		orig = val
	}

	newVal, err := incrInt64String(orig, increment)
	if err != nil {
		return 0, err
	}
	_, err = hset(bitdb, kvdb, []string{"hset", key, field, strconv.FormatInt(newVal, 10)})
	return newVal, err
}

func hincrbyfloat(bitdb *sync.Map, kvdb *pebbledb, args []string) (string, error) {
	if len(args) != 4 {
		return "", errors.New("ERR wrong number of arguments for 'hincrbyfloat' command")
	}
	key := args[1]
	field := args[2]
	increment, err := strconv.ParseFloat(args[3], 64)
	if err != nil {
		return "", errors.New("ERR value is not a valid float")
	}

	fieldKey := []byte(fmt.Sprintf("%s:h:%s", key, field))
	var currentVal float64 = 0
	if val, err := kvdb.lookup(fieldKey); err == nil {
		currentVal, _ = strconv.ParseFloat(string(val), 64)
	}

	newVal := currentVal + increment
	resStr := strconv.FormatFloat(newVal, 'f', -1, 64)
	_, err = hset(bitdb, kvdb, []string{"hset", key, field, resStr})
	return resStr, err
}

func scard(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'scard' command")
	}
	key := args[1]
	lenKey := []byte(key + ":slen")
	if data, err := kvdb.lookup(lenKey); err == nil {
		val, _ := strconv.ParseInt(string(data), 10, 64)
		return val, nil
	}
	return 0, nil
}

func sismember(bitdb *sync.Map, kvdb *pebbledb, args []string) (int, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'sismember' command")
	}
	key := args[1]
	member := args[2]
	memberKey := []byte(fmt.Sprintf("%s:s:%s", key, member))
	if _, err := kvdb.lookup(memberKey); err == nil {
		return 1, nil
	}
	return 0, nil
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

	if currentLen == 0 {
		batch.Set(headKey, []byte("0"), nil)
	}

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
	NotifyListWaiters(key)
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

type StreamID struct {
	Ms  uint64 `json:"ms"`
	Seq uint64 `json:"seq"`
}

func (id StreamID) String() string {
	return fmt.Sprintf("%d-%d", id.Ms, id.Seq)
}

func (id StreamID) GreaterThan(other StreamID) bool {
	if id.Ms > other.Ms {
		return true
	}
	if id.Ms == other.Ms && id.Seq > other.Seq {
		return true
	}
	return false
}

type StreamMeta struct {
	Length uint64   `json:"length"`
	LastID StreamID `json:"last_id"`
}

func xadd(bitdb *sync.Map, kvdb *pebbledb, args []string) (string, error) {
	if len(args) < 4 {
		return "", errors.New("ERR wrong number of arguments for 'xadd' command")
	}

	key := args[1]
	idx := 2

	var maxLen int64 = -1
	approximate := false
	nomkstream := false

	// 解析选项
	for idx < len(args) {
		arg := strings.ToUpper(args[idx])
		if arg == "MAXLEN" {
			idx++
			if idx >= len(args) {
				return "", errors.New("ERR syntax error")
			}
			if args[idx] == "~" || args[idx] == "=" {
				if args[idx] == "~" {
					approximate = true
				}
				idx++
			}
			var err error
			maxLen, err = strconv.ParseInt(args[idx], 10, 64)
			if err != nil {
				return "", errors.New("ERR value is not an integer or out of range")
			}
			idx++
		} else if arg == "NOMKSTREAM" {
			nomkstream = true
			idx++
		} else {
			break
		}
	}

	if idx >= len(args) {
		return "", errors.New("ERR syntax error")
	}

	idStr := args[idx]
	idx++

	fields := args[idx:]
	if len(fields) == 0 || len(fields)%2 != 0 {
		return "", errors.New("ERR wrong number of arguments for 'xadd' command")
	}

	// 读取元数据
	metaKey := []byte(key + ":x:meta")
	var meta StreamMeta
	data, err := kvdb.lookup(metaKey)
	if err != nil {
		if nomkstream {
			return "", nil // NOMKSTREAM specified and stream doesn't exist
		}
		meta = StreamMeta{Length: 0, LastID: StreamID{Ms: 0, Seq: 0}}
	} else {
		if err := json.Unmarshal(data, &meta); err != nil {
			return "", err
		}
	}

	// 生成 ID
	var newID StreamID
	if idStr == "*" {
		now := uint64(time.Now().UnixNano() / 1000000)
		if now > meta.LastID.Ms {
			newID = StreamID{Ms: now, Seq: 0}
		} else {
			newID = StreamID{Ms: meta.LastID.Ms, Seq: meta.LastID.Seq + 1}
		}
	} else {
		newID, err = parseStreamID(idStr)
		if err != nil {
			return "", err
		}
		if !newID.GreaterThan(meta.LastID) {
			return "", errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
	}

	// 编码消息
	msgMap := make(map[string]string)
	for i := 0; i < len(fields); i += 2 {
		msgMap[fields[i]] = fields[i+1]
	}
	msgData, _ := json.Marshal(msgMap)

	batch := kvdb.db.NewBatch()

	// 写入消息
	entryKey := makeStreamEntryKey(key, newID)
	batch.Set(entryKey, msgData, nil)

	// 更新元数据
	meta.Length++
	meta.LastID = newID

	// 处理 Trimming
	if maxLen >= 0 && int64(meta.Length) > maxLen {
		if !approximate || int64(meta.Length) > maxLen+100 { // 近似模式下超过一定阈值才清理
			diff := int64(meta.Length) - maxLen
			prefix := []byte(key + ":x:e:")
			iter := kvdb.db.NewIter(kvdb.ro)
			found := int64(0)
			var lastKey []byte
			for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix) && found < diff; iter.Next() {
				lastKey = append([]byte(nil), iter.Key()...)
				found++
			}
			iter.Close()
			if lastKey != nil {
				batch.DeleteRange(prefix, append(lastKey, 0), nil)
				meta.Length -= uint64(found)
			}
		}
	}

	metaData, _ := json.Marshal(meta)
	batch.Set(metaKey, metaData, nil)

	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return "", err
	}

	return newID.String(), nil
}

func parseStreamID(s string) (StreamID, error) {
	parts := strings.Split(s, "-")
	if len(parts) != 2 {
		return StreamID{}, errors.New("ERR Invalid stream ID")
	}
	ms, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return StreamID{}, err
	}
	seq, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return StreamID{}, err
	}
	return StreamID{Ms: ms, Seq: seq}, nil
}

func makeStreamEntryKey(key string, id StreamID) []byte {
	buf := make([]byte, len(key)+5+16)
	copy(buf, key)
	copy(buf[len(key):], ":x:e:")
	binary.BigEndian.PutUint64(buf[len(key)+5:len(key)+5+8], id.Ms)
	binary.BigEndian.PutUint64(buf[len(key)+5+8:], id.Seq)
	return buf
}
