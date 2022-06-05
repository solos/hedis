package raft

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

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
