package raft

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lni/dragonboat/v3"
	"github.com/tidwall/redcon"
)

func init() {
	registerExtendedHandlers()
}

func registerExtendedHandlers() {
	readHandlers["randomkey"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := randomKey(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["strlen"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := strlen(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["lindex"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := lindex(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["lpos"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := lpos(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xrevrange"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xrevrange(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xreadgroup"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xreadgroup(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["xinfo"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		db := (*pebbledb)(atomic.LoadPointer(&d.db))
		res, err := xinfoDispatch(d.bitdb, db, args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["eval"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		res, err := evalCommand(args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["evalsha"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		res, err := evalshaCommand(args)
		return RedisResponse{Response: res}, err
	}
	readHandlers["script"] = func(d *DiskKV, args []string) (RedisResponse, error) {
		res, err := scriptCommand(args)
		return RedisResponse{Response: res}, err
	}

	writeHandlers["rename"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		return RedisResponse{}, renameKey(bitdb, kvdb, args)
	}
	writeHandlers["renamenx"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := renamenxKey(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["copy"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := copyKey(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["unlink"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := unlinkKeys(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["touch"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := touchKeys(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["getset"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := getset(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["getdel"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := getdel(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["getex"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := getex(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["append"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := appendString(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["setex"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		return RedisResponse{}, setex(bitdb, kvdb, args)
	}
	writeHandlers["setnx"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := setnx(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["msetnx"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := msetnx(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["lset"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		return RedisResponse{}, lset(bitdb, kvdb, args)
	}
	writeHandlers["linsert"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := linsert(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["ltrim"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		return RedisResponse{}, ltrim(bitdb, kvdb, args)
	}
	writeHandlers["lrem"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := lrem(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["xdel"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := xdel(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["xtrim"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := xtrim(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["xgroup"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := xgroupDispatch(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["xack"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := xack(bitdb, kvdb, args)
		return RedisResponse{Response: res}, err
	}
	writeHandlers["brpoplpush"] = func(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
		res, err := brpoplpush(bitdb, kvdb, args[1], args[2])
		return RedisResponse{Response: res}, err
	}
}

func writeBulkOrNull(conn redcon.Conn, data []byte) {
	if data == nil {
		conn.WriteNull()
		return
	}
	conn.WriteBulk(data)
}

func Rename(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if _, err := raftWrite(nh, cmd); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Renamenx(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Copy(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Unlink(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Touch(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Randomkey(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkStringOrNull(conn, result)
}

func Getset(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if b, ok := result.Response.([]byte); ok {
		writeBulkOrNull(conn, b)
		return
	}
	conn.WriteError(invalidResponseErr)
}

func Append(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Strlen(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Setex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if _, err := raftWrite(nh, cmd); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Setnx(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Getdel(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if b, ok := result.Response.([]byte); ok {
		writeBulkOrNull(conn, b)
		return
	}
	conn.WriteError(invalidResponseErr)
}

func Getex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if b, ok := result.Response.([]byte); ok {
		writeBulkOrNull(conn, b)
		return
	}
	conn.WriteError(invalidResponseErr)
}

func Msetnx(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Lindex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	conn.WriteBulkString(result.Response.(string))
}

func Lset(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if _, err := raftWrite(nh, cmd); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Linsert(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Ltrim(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if _, err := raftWrite(nh, cmd); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Lrem(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Lpos(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	switch v := result.Response.(type) {
	case nil:
		conn.WriteNull()
	case int64:
		conn.WriteInt64(v)
	case []int64:
		conn.WriteArray(len(v))
		for _, n := range v {
			conn.WriteInt64(n)
		}
	default:
		conn.WriteError(invalidResponseErr)
	}
}

func Xrevrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeXRangeResult(conn, result)
}

func Xdel(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Xtrim(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func writeXInfoResult(conn redcon.Conn, result RedisResponse) {
	switch v := result.Response.(type) {
	case []interface{}:
		if len(v) > 0 {
			if _, ok := v[0].([]interface{}); ok {
				conn.WriteArray(len(v))
				for _, item := range v {
					writeFlatPairs(conn, item.([]interface{}))
				}
				return
			}
			writeFlatPairs(conn, v)
			return
		}
		conn.WriteArray(0)
	default:
		conn.WriteError(invalidResponseErr)
	}
}

func writeFlatPairs(conn redcon.Conn, pairs []interface{}) {
	conn.WriteArray(len(pairs))
	for _, item := range pairs {
		switch x := item.(type) {
		case string:
			conn.WriteBulkString(x)
		case int64:
			conn.WriteInt64(x)
		default:
			conn.WriteBulkString(fmt.Sprint(x))
		}
	}
}

func Xinfo(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeXInfoResult(conn, result)
}

func Xgroup(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteString("OK")
		return
	}
	writeResponseInt64(conn, result)
}

func Xreadgroup(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeXReadResult(conn, db, result)
}

func Xack(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Eval(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteAny(result.Response)
}

func Evalsha(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteAny(result.Response)
}

func Script(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if len(cmd.Args) >= 2 && strings.EqualFold(cmd.Args[1], "EXISTS") {
		if n, ok := result.Response.(int64); ok {
			conn.WriteArray(1)
			conn.WriteInt64(n)
			return
		}
	}
	switch v := result.Response.(type) {
	case string:
		conn.WriteBulkString(v)
	case int64:
		conn.WriteInt64(v)
	case nil:
		conn.WriteString("OK")
	default:
		conn.WriteAny(v)
	}
}

func tryListPopOnce(nh *dragonboat.NodeHost, conn redcon.Conn, db int, clusterID uint64, keys []string, left bool, clientAddr string) bool {
	popCmd := "rpop"
	if left {
		popCmd = "lpop"
	}
	for _, key := range keys {
		result, err := raftWrite(nh, RedisCommand{DB: db, ClusterID: clusterID, Args: []string{popCmd, key}})
		if err != nil {
			conn.WriteError(err.Error())
			return true
		}
		if result.Response == nil {
			continue
		}
		data, err := raftValueBytes(result)
		if err != nil || len(data) == 0 {
			continue
		}
		conn.WriteArray(2)
		conn.WriteBulkString(DisplayKey(key, db))
		conn.WriteBulkString(string(data))
		return true
	}
	return false
}

func blockingListPop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, clusterID uint64, keys []string, timeout float64, left bool) {
	var deadline time.Time
	hasTimeout := timeout > 0
	if hasTimeout {
		deadline = time.Now().Add(time.Duration(timeout * float64(time.Second)))
	}
	for {
		if tryListPopOnce(nh, conn, db, clusterID, keys, left, conn.RemoteAddr()) {
			return
		}
		if hasTimeout && time.Now().After(deadline) {
			conn.WriteNull()
			return
		}
		waitCh, unregister := listWaiters.register(keys)
		var waitTimer <-chan time.Time
		if hasTimeout {
			waitTimer = time.After(time.Until(deadline))
		}
		select {
		case <-waitCh:
		case <-waitTimer:
			unregister()
			conn.WriteNull()
			return
		}
		unregister()
	}
}

func Blpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'blpop' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeout, err := parseFloatTimeout(cmd.Args[len(cmd.Args)-1])
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	blockingListPop(nh, conn, db, cmd.ClusterID, keys, timeout, true)
}

func Brpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'brpop' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeout, err := parseFloatTimeout(cmd.Args[len(cmd.Args)-1])
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	blockingListPop(nh, conn, db, cmd.ClusterID, keys, timeout, false)
}

func Brpoplpush(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'brpoplpush' command")
		return
	}
	timeout, err := parseFloatTimeout(cmd.Args[3])
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	src, dst := cmd.Args[1], cmd.Args[2]
	deadline := time.Now().Add(time.Duration(timeout * float64(time.Second)))
	for {
		result, err := raftWrite(nh, RedisCommand{DB: db, ClusterID: cmd.ClusterID, Args: []string{"brpoplpush", src, dst}})
		if err != nil {
			conn.WriteError(err.Error())
			return
		}
		if s, err := raftValueBytes(result); err == nil && len(s) > 0 {
			conn.WriteBulkString(string(s))
			return
		}
		if timeout >= 0 && time.Now().After(deadline) {
			conn.WriteNull()
			return
		}
		waitCh, unregister := listWaiters.register([]string{src})
		waitTimer := time.After(time.Until(deadline))
		select {
		case <-waitCh:
		case <-waitTimer:
			unregister()
			conn.WriteNull()
			return
		}
		unregister()
	}
}

func parseFloatTimeout(s string) (float64, error) {
	timeout, err := strconvParseFloat(s)
	if err != nil {
		return 0, errors.New("ERR timeout is not a float or out of range")
	}
	return timeout, nil
}

func strconvParseFloat(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 {
		return 0, err
	}
	return v, nil
}
