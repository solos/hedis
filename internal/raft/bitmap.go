package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/golang/protobuf/proto"
	"github.com/lni/dragonboat/v3"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
	"hedis/internal/seqset"
)

const bitmapType = "bitmap"

const InvalidResponseErr = "ERR invalid response"

func clusterIDFor(cmd RedisCommand) uint64 {
	if cmd.ClusterID != 0 {
		return cmd.ClusterID
	}
	return GetClusterID()
}

// ExecuteRead runs a linearizable (or stale) Raft read for the target shard.
func ExecuteRead(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	return raftRead(nh, cmd)
}

// ExecuteWrite proposes a write to the target shard's Raft group.
func ExecuteWrite(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	return raftWrite(nh, cmd)
}

func raftRead(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	// 默认使用 StaleRead（本地直接读取），避免 Raft ReadIndex 开销
	if resp, err := tryStaleRead(nh, cmd); err == nil {
		return resp, nil
	}
	return syncRaftRead(nh, cmd)
}

func tryStaleRead(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	result, err := nh.StaleRead(clusterIDFor(cmd), cmd)
	if err != nil {
		return RedisResponse{}, err
	}
	r, ok := result.(RedisResponse)
	if !ok {
		return RedisResponse{}, fmt.Errorf("invalid stale read response for cmd %s", cmd.Args[0])
	}
	return r, nil
}

func syncRaftRead(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	result, err := nh.SyncRead(ctx, clusterIDFor(cmd), cmd)
	cancel()
	if err != nil {
		return RedisResponse{}, err
	}
	r, ok := result.(RedisResponse)
	if !ok {
		cmdName := cmd.Args[0]
		msg := fmt.Sprintf("invalid response for cmd %s", cmdName)
		return RedisResponse{}, errors.New(msg)
	}
	return r, nil
}

func raftWrite(nh *dragonboat.NodeHost, cmd RedisCommand) (RedisResponse, error) {
	// 单节点模式：直接应用命令，跳过 Raft 共识
	if singleNodeMode {
		cid := clusterIDFor(cmd)
		if d := getDiskKV(cid); d != nil {
			return d.DirectApply(cmd.Args, cmd.DB)
		}
	}

	// 多节点模式：使用批量提案器合并并发写入
	if bp := getBatchProposer(); bp != nil {
		return bp.Submit(cmd.DB, cmd.Args)
	}

	// Fallback: 直接 SyncPropose
	pbcmd := &pb.RedisCommand{
		Db:   int32(cmd.DB),
		Args: cmd.Args,
	}
	data, err := proto.Marshal(pbcmd)
	if err != nil {
		return RedisResponse{}, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	session := nh.GetNoOPSession(clusterIDFor(cmd))

	result, err := nh.SyncPropose(ctx, session, data)
	cancel()

	if err != nil {
		return RedisResponse{}, err
	}

	state := result.Value
	if state == ResultCodeSuccess {
		value := result.Data
		var response interface{}
		if len(value) > 0 {
			response = value
		}
		resp := RedisResponse{
			DB:       0,
			Code:     0,
			Type:     0,
			Error:    nil,
			Response: response,
		}
		return resp, nil
	}

	msg := string(result.Data)
	if msg == "" {
		msg = "command failed"
	}
	return RedisResponse{}, errors.New(msg)
}

func getbit(bitmap *sync.Map, args []string) (int, error) {

	key := args[1]

	exist := 0
	bitIndex := string(args[2])
	number, err := strconv.ParseUint(bitIndex, 10, 64)
	if err != nil {
		err = errors.New("ERR wrong bit index")
		return exist, err
	}

	v, ok := bitmap.Load(key)
	if !ok {
		return 0, nil
	} else {
		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			//conn.WriteError(msg)
			err := errors.New(msg)
			return exist, err
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		ok = rb.Contains(number)
		bt.Lock.RUnlock()
		if ok {
			exist = 1
		}
	}
	//conn.WriteInt(exist)
	return exist, err
}

func setbit(bm *sync.Map, args []string) (int, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for '" + args[0] + "' command")
	}

	key := args[1]
	number, err := strconv.ParseUint(args[2], 10, 64)
	if err != nil {
		return 0, errors.New("ERR wrong bit index")
	}

	state := args[3]
	var status bool
	switch state {
	case "1":
		status = true
	case "0":
		status = false
	default:
		return 0, errors.New("ERR bit is not an integer or out of range")
	}

	previous := 0
	v, ok := bm.Load(key)
	if !ok {
		rb := roaring64.New()
		if status {
			rb.Add(number)
		}
		ts := uint64(time.Now().UnixNano())
		bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
		bm.Store(key, &bt)
		return previous, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		return 0, errors.New(fmt.Sprintf("key %s not ok", key))
	}

	bt.Lock.Lock()
	rb := bt.Bitmap
	if rb.Contains(number) {
		previous = 1
	}
	if status {
		rb.Add(number)
	} else {
		rb.Remove(number)
	}
	bt.UpdatedAt = uint64(time.Now().UnixNano())
	bt.Lock.Unlock()
	return previous, nil
}

func setbits(bm *sync.Map, key string, status bool, numbers []uint64) error {

	if !status {

		v, ok := bm.Load(key)
		if !ok {
			rb := roaring64.New()
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			bm.Store(key, &bt)
		} else {

			bt, ok := v.(*base.KeyNode)
			if !ok {
				msg := fmt.Sprintf("key %s is not key node", key)
				err := errors.New(msg)
				return err
			}

			bt.Lock.Lock()
			rb := bt.Bitmap
			for _, number := range numbers {
				rb.Remove(number)
			}
			ts := uint64(time.Now().UnixNano())
			bt.UpdatedAt = ts
			bt.Lock.Unlock()
		}
	} else {

		v, ok := bm.Load(key)
		if !ok {
			rb := roaring64.BitmapOf(numbers...)
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			bm.Store(key, &bt)
		} else {

			bt, ok := v.(*base.KeyNode)
			if !ok {
				msg := fmt.Sprintf("key %s is not keynode", key)
				err := errors.New(msg)
				return err
			}

			rb := bt.Bitmap
			bt.Lock.Lock()
			for _, number := range numbers {
				rb.Add(number)
			}
			ts := uint64(time.Now().UnixNano())
			bt.UpdatedAt = ts
			bt.Lock.Unlock()
		}
	}
	return nil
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

func getbits(bm *sync.Map, args []string) ([]int64, error) {

	key := args[1]
	indexes := args[2:]
	results := []int64{}

	numbers, err := getIndexes(indexes)
	if err != nil {
		return results, errors.New("ERR wrong bit index")
	}

	v, ok := bm.Load(key)
	if !ok {
		for range numbers {
			results = append(results, 0)
		}
		return results, nil
	} else {
		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("getbits: key %s is not key node", key)
			err := errors.New(msg)
			return results, err
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		for _, number := range numbers {
			exist := int64(0)
			if rb.Contains(number) {
				exist = 1
			}
			results = append(results, exist)
		}
		bt.Lock.RUnlock()
	}
	return results, nil
}

func bitofindexes(bm *sync.Map, args []string) ([]int64, error) {

	key := string(args[1])
	numbers := args[2:]

	indexes, err := getIndexes(numbers)
	if err != nil {
		return nil, errors.New("ERR wrong bit index")
	}

	results := make([]int64, len(indexes))
	for i := range results {
		results[i] = -1
	}

	values := map[int64]int64{}

	v, ok := bm.Load(key)
	if !ok {
		return results, nil
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			//conn.WriteError(msg)
			err := errors.New(msg)
			return results, err
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		indexRB := roaring64.BitmapOf(indexes...)

		index := int64(0)
		i := rb.Iterator()
		for i.HasNext() {
			v := i.Next()
			if indexRB.Contains(uint64(index)) {
				//results = append(results, int64(v))
				values[index] = int64(v)
			}
			index += 1
		}
		bt.Lock.RUnlock()
	}

	for k, v := range indexes {
		index := int64(v)
		if value, ok := values[index]; ok {
			results[k] = value
		} else {
			results[k] = -1
		}
	}
	return results, nil
}

func bitindexof(bm *sync.Map, args []string) (int64, error) {

	result := int64(-1)

	key := args[1]
	numberStr := args[2]
	number, err := strconv.ParseInt(numberStr, 10, 64)
	if err != nil {
		err = errors.New("bitindexof: invalid number")
		return result, err
	}

	v, ok := bm.Load(key)
	if !ok {
		return result, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return result, err
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	bindex := _bitindexof(rb, number)
	bt.Lock.RUnlock()
	return bindex, nil
}

func _bitindexof(rb *roaring64.Bitmap, number int64) int64 {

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

func bitindexesof(bm *sync.Map, args []string) ([]int64, error) {

	results := []int64{}

	if len(args) < 3 {
		err := errors.New("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		return results, err
	}

	key := string(args[1])
	filterArgs := args[2:]

	numbers, err := getValues(filterArgs)
	if err != nil {
		msg := fmt.Sprintf("bitindexesof: get values error")
		err = errors.New(msg)
		return results, err
	}

	numberRB := roaring64.BitmapOf(numbers...)
	values := map[int64]int64{}

	v, ok := bm.Load(key)
	if !ok {
		for range numbers {
			results = append(results, -1)
		}
		return results, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	indexNumber := int64(1) //begin from 1
	i := rb.Iterator()
	for i.HasNext() {
		v := i.Next()
		if numberRB.Contains(uint64(v)) {
			values[int64(v)] = indexNumber
		}
		indexNumber += 1
	}

	for _, v := range numbers {
		number := int64(v)
		if rank, ok := values[number]; ok {
			results = append(results, rank)
		} else {
			results = append(results, -1)
		}
	}
	bt.Lock.RUnlock()
	return results, nil
}

func bitand(bm *sync.Map, args []string) ([]int64, error) {

	key := string(args[1])
	andKey := string(args[2])

	count := int64(-1)
	if len(args) > 3 {
		numberStr := string(args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results := []int64{}
	v, ok := bm.Load(key)
	if !ok {
		return results, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	andv, ok := bm.Load(andKey)
	if !ok {
		return results, nil
	}

	andBt, ok := andv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", andKey)
		err := errors.New(msg)
		return results, err
	}

	bt.Lock.RLock()
	andBt.Lock.RLock()
	rb := bt.Bitmap
	andRb := andBt.Bitmap
	results = bitAnd(rb, andRb, count)
	bt.Lock.RUnlock()
	andBt.Lock.RUnlock()

	return results, nil
}

func bitor(bm *sync.Map, args []string) ([]int64, error) {

	key := string(args[1])
	orKey := string(args[2])

	count := int64(-1)
	if len(args) > 3 {
		numberStr := string(args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results := []int64{}

	v, ok := bm.Load(key)
	if !ok {
		rb := roaring64.New()
		ts := uint64(time.Now().UnixNano())
		v = &base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		err := errors.New(msg)
		return results, err
	}

	orv, ok := bm.Load(orKey)
	if !ok {
		rb := roaring64.New()
		ts := uint64(time.Now().UnixNano())
		orv = &base.KeyNode{Key: orKey, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
	}

	orBt, ok := orv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", orKey)
		err := errors.New(msg)
		return results, err
	}

	bt.Lock.RLock()
	orBt.Lock.RLock()
	rb := bt.Bitmap
	orRb := orBt.Bitmap
	results = bitOr(rb, orRb, count)
	bt.Lock.RUnlock()
	orBt.Lock.RUnlock()

	return results, nil
}

func bitnot(bm *sync.Map, args []string) ([]int64, error) {

	key := string(args[1])
	notKey := string(args[2])

	count := int64(-1)
	if len(args) > 3 {
		numberStr := string(args[3])
		number, err := strconv.ParseInt(numberStr, 10, 64)
		if err == nil {
			count = number
		}
	}

	results := []int64{}

	v, ok := bm.Load(key)
	if !ok {
		return results, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	notv, ok := bm.Load(notKey)
	if !ok {
		rb := roaring64.New()
		ts := uint64(time.Now().UnixNano())
		notv = &base.KeyNode{Key: notKey, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
	}

	notBt, ok := notv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	bt.Lock.RLock()
	notBt.Lock.RLock()
	rb := bt.Bitmap
	notRb := notBt.Bitmap
	results = bitNot(rb, notRb, count)
	bt.Lock.RUnlock()
	notBt.Lock.RUnlock()
	return results, nil

}

func bitseq(bm *sync.Map, args []string) ([]int64, error) {

	key := string(args[1])
	seqsets := string(args[2])

	results := []int64{}
	sets, err := seqset.ParseSeqSet(seqsets)
	if err != nil {
		//conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		msg := fmt.Sprintf("Invalid seqset %s", seqsets)
		err = errors.New(msg)
		return results, err
	}

	v, ok := bm.Load(key)
	if !ok {
		//conn.WriteArray(0)
		return results, nil
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s is not keynode", key)
			err = errors.New(msg)
			return results, err
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		length := int64(rb.GetCardinality())
		bt.Lock.RUnlock()

		seqBitmap, err := GetSeqBitmap(sets, length)
		if err != nil {
			return results, nil
		}
		bt.Lock.RLock()
		results = GetSeqFromRB(rb, seqBitmap)
		bt.Lock.RUnlock()
	}

	return results, nil
}

func bitrange(bm *sync.Map, args []string) ([]int64, error) {

	results := []int64{}

	key := string(args[1])
	start := string(args[2])
	end := string(args[3])

	startInt, err := strconv.ParseInt(start, 10, 64)
	if err != nil {
		msg := "ERR wrong type of start index for '" + string(args[0]) + "' command"
		err = errors.New(msg)
		return results, err
	}

	endInt, err := strconv.ParseInt(end, 10, 64)
	if err != nil {
		err = errors.New("ERR wrong type of end index for '" + string(args[0]) + "' command")
		return results, err
	}

	if endInt < startInt {
		msg := fmt.Sprintf("ERR wrong range: end %d < start %d", endInt, startInt)
		err = errors.New(msg)
		return results, err
	}

	v, ok := bm.Load(key)
	if !ok {
		return results, nil
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			err := errors.New(msg)
			return results, err
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		index := int64(0)
		i := rb.Iterator()
		for i.HasNext() {
			v := i.Next()
			index += 1
			if index >= startInt && index <= endInt {
				results = append(results, int64(v))
			}
		}
		bt.Lock.RUnlock()
	}
	return results, nil

}

func bitcount(bm *sync.Map, args []string) (int64, error) {

	count := int64(0)

	key := string(args[1])

	hasRange := false
	start := int64(0)
	end := int64(-1)

	if len(args) == 4 {
		startV := string(args[2])
		endV := string(args[3])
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

	var err error
	v, ok := bm.Load(key)
	if !ok {
		return count, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not keynode", key)
		err = errors.New(msg)
		return count, err
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	length := int64(rb.GetCardinality())
	if end < 0 {
		if start == (length + end) {
			bt.Lock.RUnlock()
			return start + 1, err
		}
	}

	if hasRange {
		if end < 0 {
			end = length + end
		}
		if start < 0 {
			start = start + length
		}

		i := rb.Iterator()
		index := int64(0)
		for i.HasNext() {
			_ = int64(i.Next())
			if index >= start && index <= end {
				count += 1
			}
			index += 1
		}
	} else {
		count = length
	}
	bt.Lock.RUnlock()
	return count, err
}

func clear(bm *sync.Map, index int, key string) error {

	v, ok := bm.Load(key)
	if !ok {
		return nil
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s is not key node", key)
			err := errors.New(msg)
			return err
		}

		bt.Lock.Lock()
		rb := bt.Bitmap
		rb.Clear()
		ts := uint64(time.Now().UnixNano())
		bt.UpdatedAt = ts
		bt.Lock.Unlock()
	}
	return nil
}

func bitAnd(rb *roaring64.Bitmap, andRb *roaring64.Bitmap, count int64) []int64 {

	buf := new(bytes.Buffer)
	rb.WriteTo(buf) // we omit error handling
	newrb := roaring64.New()
	newrb.ReadFrom(buf)
	newrb.And(andRb)

	results := []int64{}
	if count == -1 {
		length := newrb.GetCardinality()
		results = append(results, int64(length))
		return results
	}

	n := int64(1)
	i := newrb.Iterator()
	for i.HasNext() {
		value := int64(i.Next())
		results = append(results, value)
		if n == count {
			return results
		}
		n += 1
	}
	return results
}

func bitOr(rb *roaring64.Bitmap, orRb *roaring64.Bitmap, count int64) []int64 {

	buf := new(bytes.Buffer)
	rb.WriteTo(buf) // we omit error handling
	newrb := roaring64.New()
	newrb.ReadFrom(buf)
	newrb.Or(orRb)

	results := []int64{}
	if count == -1 {
		length := newrb.GetCardinality()
		results = append(results, int64(length))
		return results
	}

	n := int64(1)
	i := newrb.Iterator()
	for i.HasNext() {
		value := int64(i.Next())
		results = append(results, value)
		if n == count {
			return results
		}
		n += 1
	}
	return results
}

func bitNot(rb *roaring64.Bitmap, notRb *roaring64.Bitmap, count int64) []int64 {

	buf := new(bytes.Buffer)
	rb.WriteTo(buf) // we omit error handling
	newrb := roaring64.New()
	newrb.ReadFrom(buf)
	newrb.And(notRb)

	nbuf := new(bytes.Buffer)
	rb.WriteTo(nbuf) // we omit error handling
	nnrb := roaring64.New()
	nnrb.ReadFrom(nbuf)
	nnrb.Xor(newrb)

	results := []int64{}
	if count == -1 {
		length := nnrb.GetCardinality()
		results = append(results, int64(length))
		return results
	}

	n := int64(1)
	i := nnrb.Iterator()
	for i.HasNext() {
		value := int64(i.Next())
		results = append(results, value)
		if n == count {
			return results
		}
		n += 1
	}
	return results
}

func getValues(args []string) ([]uint64, error) {
	values := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(args[i])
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
