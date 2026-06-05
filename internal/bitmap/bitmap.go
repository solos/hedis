//go:build legacy

package bitmap

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lni/dragonboat/v3"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	"github.com/tidwall/redcon"
	"log/slog"

	"hedis/internal/base"
	"hedis/internal/connection"
	pb "hedis/internal/proto/types"
	"hedis/internal/raft"
	"hedis/internal/seqset"
	"hedis/internal/store"
)

const bitmapType = "bitmap"

type redisResponse struct {
	DB       int
	Code     int
	Type     int
	Error    error
	Response interface{}
}

func raftWrite(nh *dragonboat.NodeHost, pbcmd *pb.RedisCommand) (redisResponse, error) {
	data, err := proto.Marshal(pbcmd)
	if err != nil {
		return redisResponse{}, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	session := nh.GetNoOPSession(raft.GetClusterID())

	result, err := nh.SyncPropose(ctx, session, data)
	cancel()

	if err != nil {
		return redisResponse{}, err
	}

	state := result.Value
	if state == base.ResultCodeSuccess {
		value := result.Data
		resp := redisResponse{
			DB:       0,
			Code:     0,
			Type:     0,
			Error:    nil,
			Response: value,
		}
		return resp, nil
	} else {
		return redisResponse{}, fmt.Errorf("raft propose failed with state %d", state)
	}
}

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
		if arg == "" {
			continue
		}
		values = append(values, arg)
	}
	return values, nil
}

func Bitseq(conn redcon.Conn, cmd redcon.Command) {
	index, _ := connection.GetContext(conn)
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	seqsets := string(cmd.Args[2])

	results, err := bitseq(index, seqsets, key)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	if length == 0 {
		conn.WriteArray(0)
		return
	}
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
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

func GetSeqBitmap(seqSet *seqset.SeqSet, max int64) (*roaring64.Bitmap, error) {

	sets := seqSet.Set

	rb := roaring64.New()

	for _, seq := range sets {
		start := int64(seq.Start)
		stop := int64(seq.Stop)
		if start == stop {
			rb.Add(uint64(start))
			continue
		}

		if stop == 0 {
			stop = max
		}
		if start > stop {
			err := errors.New("start bigger than stop")
			return nil, err
		}
		if stop == -1 {
			stop = max
		}
		stop += 1
		rb.AddRange(uint64(start), uint64(stop))
	}
	return rb, nil
}

func Setbits(conn redcon.Conn, cmd redcon.Command) {
	index, _ := connection.GetContext(conn)
	if len(cmd.Args) < 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	state := string(cmd.Args[2])
	args := cmd.Args[3:]
	status := false
	if state == "1" {
		status = true
	} else {
		status = false
	}

	indexes, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
		conn.WriteError(msg)
		return
	}

	err = setbits(index, key, status, indexes)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	number := 1
	conn.WriteInt64(int64(number))
}

func Getbits(conn redcon.Conn, cmd redcon.Command) {
	index, _ := connection.GetContext(conn)

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	indexes, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
		conn.WriteError(msg)
		return
	}

	results, err := getbits(index, key, indexes)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	length := len(results)
	if length == 0 {
		conn.WriteArray(0)
		return
	}

	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}

}

func Bitcount(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	hasRange := false
	start := int64(0)
	end := int64(-1)

	if len(cmd.Args) == 4 {
		startV := string(cmd.Args[2])
		endV := string(cmd.Args[3])
		sv, err := strconv.ParseInt(startV, 10, 64)
		if err == nil {
			start = sv
		}
		ev, err := strconv.ParseInt(endV, 10, 64)
		if err == nil {
			end = ev
		}
		hasRange = true
	}

	count, err := bitcount(index, key, hasRange, start, end)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(count)
}

func Getbit(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	exist := 0
	key := string(cmd.Args[1])
	bitIndex := string(cmd.Args[2])
	number, err := strconv.ParseUint(bitIndex, 10, 64)
	if err != nil {
		conn.WriteError("ERR wrong bit index")
		return
	}

	//load key from db
	// if value.type != bit
	// 		return
	// value = db.get(key)
	// if value.expire
	//

	v, ok := store.Load(index, key)
	if !ok {
		//todo
		msg := fmt.Sprintf("key %s not exist", key)
		conn.WriteError(msg)
		return
	} else {
		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		ok = rb.Contains(number)
		bt.Lock.RUnlock()
		if ok {
			exist = 1
		}
	}
	conn.WriteInt(exist)
}

func Setbit(nh *dragonboat.NodeHost, conn redcon.Conn, db int, pbcmd *pb.RedisCommand) {

	args := pbcmd.Args
	if len(args) != 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		return
	}

	bitIndex := string(args[2])
	number, err := strconv.ParseInt(bitIndex, 10, 64)
	if err != nil {
		conn.WriteError("ERR wrong bit index")
		return
	}

	_, err = raftWrite(nh, pbcmd)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	conn.WriteInt64(int64(number))
}

func Bitrange(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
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

	results, err := bitrange(index, key, startInt, endInt)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	if length == 0 {
		conn.WriteArray(0)
		return
	}

	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
}

func BitOfIndexes(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	indexes, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	results, err := bitofindexes(index, key, indexes)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
}

func Bitindexof(rb *roaring64.Bitmap, number int64) int64 {

	i := rb.Iterator()
	index := int64(1) //begin from 1
	for i.HasNext() {
		value := int64(i.Next())
		if value == number {
			return index
		}
		index += 1
	}
	return -1
}

func BitIndexOf(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	numberStr := string(cmd.Args[2])

	number, err := strconv.ParseInt(numberStr, 10, 64)
	if err != nil {
		conn.WriteError("invalid number")
		return
	}

	result, err := bitindexof(index, key, number)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteInt64(result)

}

func BitIndexesOf(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	numbers, err := getValues(args)
	if err != nil {
		msg := fmt.Sprintf("get values error")
		conn.WriteError(msg)
		return
	}

	results, err := bitindexesof(index, key, numbers)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
}

func BitAnd(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	andKey := string(cmd.Args[2])

	count := int64(-1)
	if len(cmd.Args) > 3 {
		numberStr := string(cmd.Args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results, err := bitand(index, key, andKey, count)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	if length == 0 {
		conn.WriteArray(0)
		return
	}
	conn.WriteArray(length)
	for i := range results {
		item := results[i]
		conn.WriteInt64(item)
	}
}

func BitOr(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	orKey := string(cmd.Args[2])

	count := int64(-1)
	if len(cmd.Args) > 3 {
		numberStr := string(cmd.Args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results, err := bitor(index, key, orKey, count)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	if length == 0 {
		conn.WriteArray(length)
		return
	}

	conn.WriteArray(length)
	for i := range results {
		item := results[i]
		conn.WriteInt64(item)
	}
	return
}

func BitNot(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	notKey := string(cmd.Args[2])

	count := int64(-1)
	if len(cmd.Args) > 3 {
		numberStr := string(cmd.Args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results, err := bitnot(index, key, notKey, count)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	length := len(results)
	if length == 0 {
		conn.WriteArray(0)
		return
	}
	conn.WriteArray(length)
	for i := range results {
		item := results[i]
		conn.WriteInt64(item)
	}
	return
}

func check(kvdb *pebble.DB, key string) (string, error) {
	msg := ""
	metaInfo, closer, err := kvdb.Get([]byte(key))
	if err != nil {
		slog.Info("failed to get key", "key", key, "error", err)
		//conn.WriteError("get key error")
		//conn.WriteError("get key error")
		msg = "get key error"
		return msg, err
	}

	if err := closer.Close(); err != nil {
		slog.Info("failed to close closer", "key", key, "error", err)
		msg = "close error"
		return msg, err
	}

	obj := &pb.Value{}
	proto.Unmarshal(metaInfo, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(time.Now().UnixNano())
		if ts > obj.ExpireAt {
			//err = kvdb.Delete([]byte(key), nil)
			err = errors.New("key expired")
			//conn.WriteNull()
			return msg, err
		}
	}

	if obj.Type != pb.KeyType_Bitmap {
		msg = "wrong key type"
		err = errors.New("wrong key type")
		return msg, err
	}
	return msg, nil
}

func Del(conn redcon.Conn, cmd redcon.Command) {

	index, _ := connection.GetContext(conn)
	fmt.Println(index)

	/*
		if len(cmd.Args) != 2 {
			conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
			return
		}
		mu.Lock()
		_, ok := items[string(cmd.Args[1])]
		delete(items, string(cmd.Args[1]))
		mu.Unlock()
		if !ok {
			conn.WriteInt(0)
		} else {
			conn.WriteInt(1)
		}
	*/
}
