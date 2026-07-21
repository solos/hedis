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

const invalidResponseErr = "ERR invalid response"

func raftInt64Response(result RedisResponse) (int64, error) {
	data, ok := result.Response.([]byte)
	if !ok || len(data) != 8 {
		return 0, errors.New("ERR invalid integer response")
	}
	return int64(binary.BigEndian.Uint64(data)), nil
}

func writeRaftInt64(conn redcon.Conn, result RedisResponse) {
	val, err := raftInt64Response(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(val)
}

func raftValueInt64(result RedisResponse) (int64, error) {
	switch v := result.Response.(type) {
	case int64:
		return v, nil
	case []byte:
		if len(v) != 8 {
			return 0, errors.New(invalidResponseErr)
		}
		return int64(binary.BigEndian.Uint64(v)), nil
	default:
		return 0, errors.New(invalidResponseErr)
	}
}

func writeResponseInt64(conn redcon.Conn, result RedisResponse) {
	val, err := raftValueInt64(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(val)
}

func raftValueInt(result RedisResponse) (int, error) {
	v, ok := result.Response.(int)
	if !ok {
		return 0, errors.New(invalidResponseErr)
	}
	return v, nil
}

func writeResponseInt(conn redcon.Conn, result RedisResponse) {
	val, err := raftValueInt(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt(val)
}

func raftValueInt64Slice(result RedisResponse) ([]int64, error) {
	arr, ok := result.Response.([]int64)
	if !ok {
		return nil, errors.New(invalidResponseErr)
	}
	return arr, nil
}

func writeResponseInt64Slice(conn redcon.Conn, result RedisResponse) {
	arr, err := raftValueInt64Slice(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(len(arr))
	for _, item := range arr {
		conn.WriteInt64(item)
	}
}

func raftValueStringSlice(result RedisResponse) ([]string, error) {
	items, ok := result.Response.([]string)
	if !ok {
		return nil, errors.New(invalidResponseErr)
	}
	return items, nil
}

func writeResponseStringSlice(conn redcon.Conn, result RedisResponse) {
	items, err := raftValueStringSlice(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func writeRaftInt64OrZero(conn redcon.Conn, result RedisResponse) {
	val, err := raftValueInt64(result)
	if err != nil {
		conn.WriteInt64(0)
		return
	}
	conn.WriteInt64(val)
}

func writeRaftIntOrZero(conn redcon.Conn, result RedisResponse) {
	val, err := raftInt64Response(result)
	if err != nil {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(int(val))
}

func raftValueBytes(result RedisResponse) ([]byte, error) {
	data, ok := result.Response.([]byte)
	if !ok {
		return nil, errors.New(invalidResponseErr)
	}
	return data, nil
}

func writeResponseBulk(conn redcon.Conn, result RedisResponse) {
	data, err := raftValueBytes(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteBulk(data)
}

func writeResponseBulkOrNull(conn redcon.Conn, result RedisResponse) {
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	data, err := raftValueBytes(result)
	if err != nil {
		conn.WriteNull()
		return
	}
	conn.WriteBulk(data)
}

func raftValueString(result RedisResponse) (string, error) {
	s, ok := result.Response.(string)
	if !ok {
		return "", errors.New(invalidResponseErr)
	}
	return s, nil
}

func writeResponseBulkStringOrNull(conn redcon.Conn, result RedisResponse) {
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	s, err := raftValueString(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteBulkString(s)
}

func writeResponseString(conn redcon.Conn, result RedisResponse) {
	s, err := raftValueString(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteBulkString(s)
}

func writeNullableInt64(conn redcon.Conn, result RedisResponse) {
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	writeResponseInt64(conn, result)
}

func raftScanResult(result RedisResponse) (cursor string, items []string, err error) {
	res, ok := result.Response.([]interface{})
	if !ok || len(res) != 2 {
		return "", nil, errors.New(invalidResponseErr)
	}
	cursor, ok = res[0].(string)
	if !ok {
		return "", nil, errors.New(invalidResponseErr)
	}
	items, ok = res[1].([]string)
	if !ok {
		return "", nil, errors.New(invalidResponseErr)
	}
	return cursor, items, nil
}

func writeScanResult(conn redcon.Conn, result RedisResponse) {
	cursor, items, err := raftScanResult(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(2)
	conn.WriteBulkString(cursor)
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func writeHmgetResult(conn redcon.Conn, result RedisResponse) {
	items, ok := result.Response.([]interface{})
	if !ok {
		conn.WriteError(invalidResponseErr)
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		if item == nil {
			conn.WriteNull()
			continue
		}
		s, ok := item.(string)
		if !ok {
			conn.WriteError(invalidResponseErr)
			return
		}
		conn.WriteBulkString(s)
	}
}

func unmarshalJSONStringSlice(result RedisResponse) ([]string, error) {
	data, ok := result.Response.([]byte)
	if !ok {
		return nil, errors.New(invalidResponseErr)
	}
	var items []string
	if err := json.Unmarshal(data, &items); err != nil {
		return nil, err
	}
	return items, nil
}

func writeJSONStringSliceArray(conn redcon.Conn, result RedisResponse) {
	if result.Response == nil {
		conn.WriteArray(0)
		return
	}
	items, err := unmarshalJSONStringSlice(result)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func writeSpopResponse(conn redcon.Conn, result RedisResponse) {
	if result.Response == nil {
		conn.WriteNull()
		return
	}
	data, ok := result.Response.([]byte)
	if !ok {
		conn.WriteError(invalidResponseErr)
		return
	}
	var items []string
	if err := json.Unmarshal(data, &items); err == nil {
		conn.WriteArray(len(items))
		for _, m := range items {
			conn.WriteBulkString(m)
		}
		return
	}
	conn.WriteBulk(data)
}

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

	writeResponseInt64Slice(conn, result)
}

func Get(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if result.Expired && len(cmd.Args) >= 2 {
		deleteExpiredAfterGet(nh, db, cmd.Args[1], cmd.ClusterID)
	}

	if result.Response == nil {
		conn.WriteNull()
		return
	}
	conn.WriteAny(result.Response)
}

func Keys(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if !AllowKeysCommand {
		conn.WriteError("ERR KEYS is disabled; use SCAN")
		return
	}
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	conn.WriteAny(result.Response)
}

func Mget(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	items, ok := result.Response.([]interface{})
	if !ok {
		conn.WriteError(invalidResponseErr)
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		if item == nil {
			conn.WriteNull()
			continue
		}
		conn.WriteAny(item)
	}
}

func Dbsize(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Flushdb(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	_, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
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

func Select(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'select' command")
		return
	}
	index, err := strconv.Atoi(cmd.Args[1])
	if err != nil || !validDBIndex(index) {
		conn.WriteError("ERR DB index is out of range")
		return
	}
	ct, ok := conn.Context().(map[string]interface{})
	if !ok {
		conn.SetContext(map[string]interface{}{"db": uint32(index)})
	} else {
		ct["db"] = uint32(index)
		conn.SetContext(ct)
	}
	conn.WriteString("OK")
}

func Nodes(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	shards := ActiveShardAdvertises()
	if len(shards) <= 1 {
		clusterID := shards[0].ClusterID
		if cmd.ClusterID != 0 {
			clusterID = cmd.ClusterID
		}
		writeClusterNodeEntries(conn, nh, clusterID)
		return
	}

	conn.WriteArray(len(shards))
	for _, shard := range shards {
		writeClusterNodeEntries(conn, nh, shard.ClusterID)
	}
}

func writeClusterNodeEntries(conn redcon.Conn, nh *dragonboat.NodeHost, clusterID uint64) {
	membership, err := nh.GetClusterMembership(context.Background(), clusterID)
	if err != nil {
		conn.WriteArray(0)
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
	case "slots":
		ClusterSlots(nh, conn, db, cmd)
	case "keyslot":
		ClusterKeyslot(nh, conn, db, cmd)
	case "info":
		ClusterInfo(nh, conn, db, cmd)
	case "myid":
		ClusterMyID(nh, conn, db, cmd)
	default:
		conn.WriteError(fmt.Sprintf("ERR unknown cluster subcommand '%s'", subCommand))
	}
}

func ClusterInfo(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	numShards := len(ActiveShardAdvertises())
	info := fmt.Sprintf("cluster_enabled:1\r\ncluster_state:ok\r\ncluster_slots_assigned:%d\r\ncluster_slots_ok:%d\r\ncluster_known_nodes:1\r\ncluster_size:%d\r\n",
		ClusterSlotCount(), ClusterSlotCount(), numShards)
	conn.WriteBulkString(info)
}

func ClusterMyID(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	conn.WriteBulkString(redisAdvertiseAddr)
}

func ClusterSlots(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	slots := BuildClusterSlots()
	conn.WriteArray(len(slots))
	for _, slot := range slots {
		fields, ok := slot.([]interface{})
		if !ok {
			conn.WriteError(invalidResponseErr)
			return
		}
		conn.WriteArray(len(fields))
		for _, field := range fields {
			switch v := field.(type) {
			case int64:
				conn.WriteInt64(v)
			case []interface{}:
				conn.WriteArray(len(v))
				for _, nodeField := range v {
					switch nf := nodeField.(type) {
					case string:
						conn.WriteBulkString(nf)
					case int64:
						conn.WriteInt64(nf)
					default:
						conn.WriteAny(nf)
					}
				}
			default:
				conn.WriteAny(v)
			}
		}
	}
}

func ClusterKeyslot(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'cluster keyslot' command")
		return
	}
	conn.WriteInt(KeySlot(cmd.Args[2]))
}

func Set(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	data, ok := result.Response.([]byte)
	if !ok || len(data) == 0 {
		conn.WriteNull()
		return
	}
	conn.WriteString("OK")
}

func Expire(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Persist(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Ttl(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Pttl(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Scan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeScanResult(conn, result)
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
	writeRaftInt64OrZero(conn, result)
}

func Lpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkOrNull(conn, result)
}

func Rpush(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Rpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkOrNull(conn, result)
}

func Sadd(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Scard(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Sismember(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt(conn, result)
}

func Smembers(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Srem(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Smove(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftIntOrZero(conn, result)
}

func Sdiff(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Sdiffstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Sinter(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Sinterstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Sunion(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Sunionstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Spop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeSpopResponse(conn, result)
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
	writeRaftInt64OrZero(conn, result)
}

func Hget(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkStringOrNull(conn, result)
}

func Hdel(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Hlen(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Hexists(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt(conn, result)
}

func Hgetall(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Hscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeScanResult(conn, result)
}

func Sscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeScanResult(conn, result)
}

func Hkeys(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Hvals(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Hmget(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeHmgetResult(conn, result)
}

func Hincrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64(conn, result)
}

func Hincrbyfloat(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulk(conn, result)
}

func Hsetnx(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64(conn, result)
}

func Lrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	writeResponseStringSlice(conn, result)
}

func Getbit(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	writeResponseInt(conn, result)
}

func Getbits(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	getArray(nh, conn, cmd)
}

func Bitofindexes(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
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

	writeResponseInt64(conn, result)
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
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	writeResponseInt64(conn, result)
}

func Setbit(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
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
	writeRaftInt64(conn, result)
}

func Incrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

	args := cmd.Args
	if len(args) < 3 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}

	_amount := args[2]
	_, err := strconv.ParseInt(_amount, 10, 64)
	if err != nil {
		conn.WriteError("amount is not number")
		return
	}

	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64(conn, result)
}

func Decr(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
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
	writeRaftInt64(conn, result)
}

func Decrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	args := cmd.Args
	if len(args) < 3 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		conn.WriteError(err.Error())
		return
	}
	if _, err := strconv.ParseInt(args[2], 10, 64); err != nil {
		conn.WriteError("amount is not number")
		return
	}

	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64(conn, result)
}

func Exists(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Type(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseString(conn, result)
}

func Llen(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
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
	writeResponseInt64(conn, result)
}

func Zscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkStringOrNull(conn, result)
}

func Zincrby(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulk(conn, result)
}

func Zcount(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Zlexcount(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Zrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Zrevrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Zrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Zrevrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Zrangebylex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseStringSlice(conn, result)
}

func Zrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeNullableInt64(conn, result)
}

func Zrevrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeNullableInt64(conn, result)
}

func Zremrangebyrank(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Zremrangebyscore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Zremrangebylex(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Zunionstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Zinterstore(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func Zscan(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeScanResult(conn, result)
}

func Zpopmin(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeJSONStringSliceArray(conn, result)
}

func Zpopmax(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeJSONStringSliceArray(conn, result)
}

func tryBZPopOnce(nh *dragonboat.NodeHost, conn redcon.Conn, db int, clusterID uint64, keys []string, popCmd, clientAddr string) bool {
	for _, key := range keys {
		popArgs := []string{popCmd, key, "1"}
		start := time.Now()
		popRes, err := raftWrite(nh, RedisCommand{
			DB:        db,
			ClusterID: clusterID,
			Args:      popArgs,
		})
		if CommandObserver != nil {
			CommandObserver(popArgs, time.Since(start), clientAddr)
		}
		if err != nil || popRes.Response == nil {
			continue
		}
		data, ok := popRes.Response.([]byte)
		if !ok {
			continue
		}
		var items []string
		if err := json.Unmarshal(data, &items); err != nil || len(items) < 2 {
			continue
		}
		conn.WriteArray(3)
		conn.WriteBulkString(DisplayKey(key, db))
		conn.WriteBulkString(items[0])
		conn.WriteBulkString(items[1])
		return true
	}
	return false
}

func bzpop(nh *dragonboat.NodeHost, conn redcon.Conn, db int, clusterID uint64, keys []string, timeout float64, popCmd, clientAddr string) {
	var deadline time.Time
	hasTimeout := timeout > 0
	if hasTimeout {
		deadline = time.Now().Add(time.Duration(timeout * float64(time.Second)))
	}

	for {
		if tryBZPopOnce(nh, conn, db, clusterID, keys, popCmd, clientAddr) {
			return
		}

		if hasTimeout && time.Now().After(deadline) {
			conn.WriteNull()
			return
		}

		waitCh, unregister := bzpopWaiters.register(keys)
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

func Bzpopmin(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'bzpopmin' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeout, err := strconv.ParseFloat(cmd.Args[len(cmd.Args)-1], 64)
	if err != nil {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}
	bzpop(nh, conn, db, cmd.ClusterID, keys, timeout, "zpopmin", conn.RemoteAddr())
}

func Bzpopmax(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'bzpopmax' command")
		return
	}
	keys := cmd.Args[1 : len(cmd.Args)-1]
	timeout, err := strconv.ParseFloat(cmd.Args[len(cmd.Args)-1], 64)
	if err != nil {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}
	bzpop(nh, conn, db, cmd.ClusterID, keys, timeout, "zpopmax", conn.RemoteAddr())
}

func Zrem(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeRaftInt64OrZero(conn, result)
}

func writeStreamMessages(conn redcon.Conn, msgs []StreamMessage) {
	conn.WriteArray(len(msgs))
	for _, msg := range msgs {
		conn.WriteArray(2)
		conn.WriteBulkString(msg.ID)
		conn.WriteArray(len(msg.Fields))
		for _, field := range msg.Fields {
			conn.WriteBulkString(field)
		}
	}
}

func writeXRangeResult(conn redcon.Conn, result RedisResponse) {
	msgs, ok := result.Response.([]StreamMessage)
	if !ok {
		if result.Response == nil {
			conn.WriteArray(0)
			return
		}
		conn.WriteError(invalidResponseErr)
		return
	}
	writeStreamMessages(conn, msgs)
}

func writeXReadResult(conn redcon.Conn, db int, result RedisResponse) {
	reply, ok := result.Response.(StreamReadReply)
	if !ok {
		if result.Response == nil {
			conn.WriteArray(0)
			return
		}
		conn.WriteError(invalidResponseErr)
		return
	}
	conn.WriteArray(len(reply))
	for _, sk := range reply {
		conn.WriteArray(2)
		conn.WriteBulkString(DisplayKey(sk.Key, db))
		writeStreamMessages(conn, sk.Messages)
	}
}

func Xlen(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseInt64(conn, result)
}

func Xrange(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeXRangeResult(conn, result)
}

func Xread(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftRead(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeXReadResult(conn, db, result)
}

func Xadd(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {
	result, err := raftWrite(nh, cmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	writeResponseBulkOrNull(conn, result)
}

func Del(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd RedisCommand) {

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

	writeRaftInt64OrZero(conn, result)
}
