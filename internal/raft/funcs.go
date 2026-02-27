package raft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/lni/dragonboat/v3"
	"github.com/tidwall/redcon"
)

func getIndexes(args []string) ([]uint64, error) {
	indexes := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(args[i])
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

func GetSeqFromRB(rb *roaring64.Bitmap, seqRb *roaring64.Bitmap) []int64 {

	results := []int64{}
	index := int64(1) //begin from 1
	i := rb.Iterator()
	for i.HasNext() {
		v := i.Next()

		if seqRb.Contains(uint64(index)) {
			results = append(results, index)
			results = append(results, int64(v))
		}
		index += 1
	}
	return results
}

func getArray(nh *dragonboat.NodeHost, conn redcon.Conn, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	arr := result.Response.([]int64)
	length := len(arr)
	if length == 0 {
		conn.WriteArray(length)
		return
	}

	conn.WriteArray(length)
	for i := range arr {
		item := arr[i]
		conn.WriteInt64(item)
	}
	return
}

func Get(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	//data := network.Bytes()

	//raft.raftRead()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)

	clusterId := uint64(128)

	result, err := nh.SyncRead(ctx, clusterId, cmd)
	cancel()

	if err != nil {
		//return Response(nil, 0, err)
		conn.WriteError(err.Error())
		return
	}

	r, ok := result.(RedisResponse)
	if !ok {
		err := errors.New("invalid response")
		conn.WriteError(err.Error())
		return
	}

	if r.Response == nil {
		conn.WriteError("not found")
		return
	}
	//res := r.Response.(string)
	conn.WriteAny(r.Response)
}

func Keys(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	conn.WriteAny(result.Response)
}

func Ping(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'ping' command")
		return
	}
	if len(cmd.Args) == 2 {
		conn.WriteString(cmd.Args[1])
		return
	}
	conn.WriteString("PONG")
}

func Nodes(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	clusterID := uint64(128)
	membership, err := nh.GetClusterMembership(context.Background(), clusterID)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	leaderID, _, _ := nh.GetLeaderID(clusterID)

	conn.WriteArray(len(membership.Nodes))
	for nodeID, addr := range membership.Nodes {
		role := "slave"
		if nodeID == leaderID {
			role = "master"
		}
		conn.WriteArray(3)
		conn.WriteInt64(int64(nodeID))
		conn.WriteString(addr)
		conn.WriteString(role)
	}
}

func Cluster(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'cluster' command")
		return
	}
	subCommand := strings.ToLower(cmd.Args[1])
	switch subCommand {
	case "nodes":
		Nodes(nh, conn, db, cmd)
	default:
		conn.WriteError(fmt.Sprintf("ERR unknown cluster subcommand '%s'", subCommand))
	}
}

func Set(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	_, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Mset(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	_, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func Lpush(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Lpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if data, ok := result.Response.([]byte); ok {
		conn.WriteBulk(data)
	} else {
		conn.WriteNull()
	}
}

func Rpush(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Rpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if data, ok := result.Response.([]byte); ok {
		conn.WriteBulk(data)
	} else {
		conn.WriteNull()
	}
}

func Sadd(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Scard(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result.Response.(int64))
}

func Sismember(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt(result.Response.(int))
}

func Smembers(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	members := result.Response.([]string)
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m)
	}
}

func Srem(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Smove(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt(int(val))
	} else {
		conn.WriteInt(0)
	}
}

func Sdiff(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	members := result.Response.([]string)
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m)
	}
}

func Sdiffstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Sinter(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	members := result.Response.([]string)
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m)
	}
}

func Sinterstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Sunion(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	members := result.Response.([]string)
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m)
	}
}

func Sunionstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Spop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	if data, ok := result.Response.([]byte); ok {
		conn.WriteBulk(data)
	} else {
		conn.WriteNull()
	}
}

func Srandmember(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	switch v := result.Response.(type) {
	case string:
		conn.WriteBulkString(v)
	case []string:
		conn.WriteArray(len(v))
		for _, m := range v {
			conn.WriteBulkString(m)
		}
	default:
		conn.WriteNull()
	}
}

func Hset(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Hget(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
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

func Hdel(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Hlen(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result.Response.(int64))
}

func Hexists(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt(result.Response.(int))
}

func Hgetall(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Hscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	res := result.Response.([]interface{})
	conn.WriteArray(2)
	conn.WriteBulkString(res[0].(string))
	items := res[1].([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Sscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	res := result.Response.([]interface{})
	conn.WriteArray(2)
	conn.WriteBulkString(res[0].(string))
	items := res[1].([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Hkeys(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Hvals(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Hmget(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		if item == "" {
			conn.WriteNull()
		} else {
			conn.WriteBulkString(item)
		}
	}
}

func Hincrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Hincrbyfloat(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteBulk(result.Response.([]byte))
}

func Hsetnx(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Lrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Getbit(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	exist := result.Response.(int)
	conn.WriteInt(exist)
	return

}

func Getbits(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	_, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
		conn.WriteError(msg)
		return
	}

	getArray(nh, conn, cmd)

}

func Bitofindexes(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	_, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	getArray(nh, conn, cmd)

}

func Bitindexof(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	//key := string(cmd.Args[1])
	numberStr := string(cmd.Args[2])

	_, err := strconv.ParseInt(numberStr, 10, 64)
	if err != nil {
		conn.WriteError("bitindexof: invalid number")
		return
	}

	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	bitindex, ok := result.Response.(int64)
	if !ok {
		err := errors.New("bitindexof: invalid response type")
		conn.WriteError(err.Error())
		return

	}

	conn.WriteInt64(bitindex)

}

func Bitindexesof(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	//key := string(cmd.Args[1])
	args := cmd.Args[2:]

	_, err := getValues(args)
	if err != nil {
		msg := fmt.Sprintf("bitindexesof: get values error")
		conn.WriteError(msg)
		return
	}

	getArray(nh, conn, cmd)

}

func Bitand(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	getArray(nh, conn, cmd)

}

func Bitor(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	getArray(nh, conn, cmd)

}

func Bitnot(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	getArray(nh, conn, cmd)

}

func Bitseq(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	getArray(nh, conn, cmd)

}

func Bitrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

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

	if endInt < startInt {
		msg := fmt.Sprintf("ERR wrong range: end %d < start %d", endInt, startInt)
		conn.WriteError(msg)
		return
	}

	getArray(nh, conn, cmd)

}

func Bitcount(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	count := result.Response.(int64)
	conn.WriteInt64(count)
	return
}

func Setbit(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	_number := cmd.Args[2]
	number, err := strconv.ParseInt(_number, 10, 64)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	_, err = raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(number)
	return
}

func Setbits(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	args := cmd.Args
	if len(args) < 4 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}

	key := string(args[1])
	lefts := args[3:]

	_, err := getIndexes(lefts)
	if err != nil {
		msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
		conn.WriteError(msg)
		return
	}

	_, err = raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	number := 1
	conn.WriteInt64(int64(number))
}

func Incr(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	args := cmd.Args
	if len(args) < 2 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}

	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Incrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	args := cmd.Args
	if len(args) < 3 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}

	_amount := args[2]
	_, err := strconv.ParseUint(string(_amount), 10, 64)
	if err != nil {
		conn.WriteError("amount is not number")
		return
	}

	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zadd(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	data, ok := result.Response.([]byte)
	if !ok || data == nil {
		conn.WriteInt64(0)
		return
	}

	isIncr := false
	for _, arg := range cmd.Args {
		if strings.ToUpper(arg) == "INCR" {
			isIncr = true
			break
		}
	}

	if isIncr {
		conn.WriteBulk(data)
	} else {
		if len(data) == 8 {
			val := binary.BigEndian.Uint64(data)
			conn.WriteInt64(int64(val))
		} else {
			conn.WriteInt64(0)
		}
	}
}

func Zcard(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result.Response.(int64))
}

func Zscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
	} else {
		conn.WriteBulkString(result.Response.(string))
	}
}

func Zincrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteBulk(result.Response.([]byte))
}

func Zcount(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result.Response.(int64))
}

func Zlexcount(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result.Response.(int64))
}

func Zrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zrevrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zrevrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zrangebylex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items := result.Response.([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
	} else {
		conn.WriteInt64(result.Response.(int64))
	}
}

func Zrevrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
	} else {
		conn.WriteInt64(result.Response.(int64))
	}
}

func Zremrangebyrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zremrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zremrangebylex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zunionstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zinterstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Zscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	res := result.Response.([]interface{})
	conn.WriteArray(2)
	conn.WriteBulkString(res[0].(string))
	items := res[1].([]string)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zpopmin(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteArray(0)
		return
	}
	var items []string
	if err := json.Unmarshal(result.Response.([]byte), &items); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Zpopmax(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteArray(0)
		return
	}
	var items []string
	if err := json.Unmarshal(result.Response.([]byte), &items); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func Bzpopmin(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'bzpopmin' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeoutStr := cmd.Args[len(cmd.Args)-1]
	timeout, err := strconv.ParseFloat(timeoutStr, 64)
	if err != nil {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(time.Duration(timeout * float64(time.Second)))
	}

	for {
		for _, key := range keys {
			cardCmd := RedisCommand{
				DB:   db,
				Args: []string{"zcard", key},
			}
			cardRes, err := raftRead(nh, cardCmd)
			if err == nil && cardRes.Response != nil {
				card := cardRes.Response.(int64)
				if card > 0 {
					popCmd := RedisCommand{
						DB:   db,
						Args: []string{"zpopmin", key, "1"},
					}
					popRes, err := raftWrite(nh, popCmd)
					if err == nil && popRes.Response != nil {
						var items []string
						if err := json.Unmarshal(popRes.Response.([]byte), &items); err == nil && len(items) >= 2 {
							conn.WriteArray(3)
							conn.WriteBulkString(key)
							conn.WriteBulkString(items[0])
							conn.WriteBulkString(items[1])
							return
						}
					}
				}
			}
		}

		if timeout > 0 && time.Now().After(deadline) {
			conn.WriteNull()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func Bzpopmax(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'bzpopmax' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeoutStr := cmd.Args[len(cmd.Args)-1]
	timeout, err := strconv.ParseFloat(timeoutStr, 64)
	if err != nil {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(time.Duration(timeout * float64(time.Second)))
	}

	for {
		for _, key := range keys {
			cardCmd := RedisCommand{
				DB:   db,
				Args: []string{"zcard", key},
			}
			cardRes, err := raftRead(nh, cardCmd)
			if err == nil && cardRes.Response != nil {
				card := cardRes.Response.(int64)
				if card > 0 {
					popCmd := RedisCommand{
						DB:   db,
						Args: []string{"zpopmax", key, "1"},
					}
					popRes, err := raftWrite(nh, popCmd)
					if err == nil && popRes.Response != nil {
						var items []string
						if err := json.Unmarshal(popRes.Response.([]byte), &items); err == nil && len(items) >= 2 {
							conn.WriteArray(3)
							conn.WriteBulkString(key)
							conn.WriteBulkString(items[0])
							conn.WriteBulkString(items[1])
							return
						}
					}
				}
			}
		}

		if timeout > 0 && time.Now().After(deadline) {
			conn.WriteNull()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func Zrem(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if data, ok := result.Response.([]byte); ok && len(data) == 8 {
		val := binary.BigEndian.Uint64(data)
		conn.WriteInt64(int64(val))
	} else {
		conn.WriteInt64(0)
	}
}

func Xadd(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if result.Response == nil {
		conn.WriteNull()
	} else {
		conn.WriteBulk(result.Response.([]byte))
	}
}

func Del(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	args := cmd.Args
	if len(args) < 2 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}

	_, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	number := 1
	conn.WriteInt64(int64(number))
}
