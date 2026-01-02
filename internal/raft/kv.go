package raft

import (
	"bytes"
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

func del(bitdb *sync.Map, kvdb *pebbledb, args []string) error {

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

	for _, member := range members {
		memberKey := []byte(fmt.Sprintf("%s:s:%s", key, member))
		// Check if member already exists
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

	srcMemberKey := []byte(fmt.Sprintf("%s:s:%s", srcKey, member))
	if _, err := kvdb.lookup(srcMemberKey); err != nil {
		return 0, nil // Member not in source
	}

	// Remove from source
	_, err := srem(bitdb, kvdb, []string{"srem", srcKey, member})
	if err != nil {
		return 0, err
	}

	// Add to destination
	_, err = sadd(bitdb, kvdb, []string{"sadd", dstKey, member})
	if err != nil {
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

func sdiffstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'sdiffstore' command")
	}
	dstKey := args[1]
	diffArgs := append([]string{"sdiff"}, args[2:]...)
	res, err := sdiff(bitdb, kvdb, diffArgs)
	if err != nil {
		return 0, err
	}

	// Clear destination
	del(bitdb, kvdb, []string{"del", dstKey})

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func sinterstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'sinterstore' command")
	}
	dstKey := args[1]
	interArgs := append([]string{"sinter"}, args[2:]...)
	res, err := sinter(bitdb, kvdb, interArgs)
	if err != nil {
		return 0, err
	}

	del(bitdb, kvdb, []string{"del", dstKey})

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func sunionstore(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'sunionstore' command")
	}
	dstKey := args[1]
	unionArgs := append([]string{"sunion"}, args[2:]...)
	res, err := sunion(bitdb, kvdb, unionArgs)
	if err != nil {
		return 0, err
	}

	del(bitdb, kvdb, []string{"del", dstKey})

	if len(res) > 0 {
		saddArgs := append([]string{"sadd", dstKey}, res...)
		return sadd(bitdb, kvdb, saddArgs)
	}
	return 0, nil
}

func spop(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, errors.New("ERR wrong number of arguments for 'spop' command")
	}
	key := args[1]
	members, err := smembers(bitdb, kvdb, []string{"smembers", key})
	if err != nil || len(members) == 0 {
		return nil, nil
	}

	// For simplicity, pop the first one. In a real system, we'd use a deterministic random.
	member := members[0]
	_, err = srem(bitdb, kvdb, []string{"srem", key, member})
	if err != nil {
		return nil, err
	}
	return member, nil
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

	if count == 1 {
		return members[0], nil
	}

	if count > len(members) {
		count = len(members)
	}
	if count < 0 {
		// Redis behavior for negative count: allow duplicates, but we'll just return all for now
		count = -count
		if count > len(members) {
			count = len(members)
		}
	}

	return members[:count], nil
}

func hset(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 4 || len(args)%2 != 0 {
		return 0, errors.New("ERR wrong number of arguments for 'hset' command")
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
	prefix := []byte(key + ":h:")
	var items []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		field := string(iter.Key()[len(prefix):])
		value := string(iter.Value())
		items = append(items, field, value)
	}

	return []interface{}{"0", items}, nil
}

func sscan(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'sscan' command")
	}
	key := args[1]
	prefix := []byte(key + ":s:")
	var items []string

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		member := string(iter.Key()[len(prefix):])
		items = append(items, member)
	}

	return []interface{}{"0", items}, nil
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
	var currentVal int64 = 0
	if val, err := kvdb.lookup(fieldKey); err == nil {
		currentVal, _ = strconv.ParseInt(string(val), 10, 64)
	}

	newVal := currentVal + increment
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
