package bitmap

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/glog"
	"github.com/golang/protobuf/proto"
	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
	"hedis/internal/seqset"
	"hedis/internal/store"
)

const bitmapType = "bitmap"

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

func SelectDB(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	index := string(cmd.Args[1])
	db, err := strconv.Atoi(index)
	if err != nil {
		conn.WriteError("ERR wrong arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	if db > 256 {
		conn.WriteError("ERR wrong index of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	v := map[string]interface{}{"db": uint32(db)}
	conn.SetContext(v)
	conn.WriteString("OK")
}

func Bitseq(index int, conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	seqsets := string(cmd.Args[2])

	sets, err := seqset.ParseSeqSet(seqsets)
	if err != nil {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	results := []int64{}

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteArray(0)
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
		length := int64(rb.GetCardinality())
		bt.Lock.RUnlock()

		seqBitmap, err := GetSeqBitmap(sets, length)
		if err != nil {
			//msg := fmt.Sprintf("get seq bitmap not ok seqset: %s, length: %d", seqsets, length)
			//conn.WriteError(msg)
			conn.WriteArray(0)
			return
		}
		bt.Lock.RLock()
		results = GetSeqFromRB(rb, seqBitmap)
		bt.Lock.RUnlock()
	}

	length := len(results)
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

func Setbits(index int, conn redcon.Conn, cmd redcon.Command) {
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

	if !status {
		indexes, err := getIndexes(args)
		if err != nil {
			//msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
			//conn.WriteError(msg)
			number := 1
			conn.WriteInt64(int64(number))
			return
		}

		v, ok := store.Load(index, key)
		if !ok {
			msg := fmt.Sprintf("setbits: key %s not exist", key)
			conn.WriteError(msg)
			return
		} else {

			bt, ok := v.(*base.KeyNode)
			if !ok {
				msg := fmt.Sprintf("key %s is not key node", key)
				conn.WriteError(msg)
				return
			}

			bt.Lock.Lock()
			rb := bt.Bitmap
			for _, number := range indexes {
				rb.Remove(number)
			}
			ts := uint64(tsc.UnixNano())
			bt.UpdatedAt = ts
			bt.Lock.Unlock()
		}
	} else {

		indexes, err := getIndexes(args)
		if err != nil {
			msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
			conn.WriteError(msg)
			return
		}

		v, ok := store.Load(index, key)
		if !ok {
			rb := roaring64.BitmapOf(indexes...)
			ts := uint64(tsc.UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			store.Store(index, key, &bt)
		} else {

			bt, ok := v.(*base.KeyNode)
			if !ok {
				msg := fmt.Sprintf("key %s is not keynode", key)
				conn.WriteError(msg)
				return
			}

			rb := bt.Bitmap
			bt.Lock.Lock()
			for _, number := range indexes {
				rb.Add(number)
			}
			ts := uint64(tsc.UnixNano())
			bt.UpdatedAt = ts
			bt.Lock.Unlock()
		}
	}

	//rb.Set()
	//if not exist create
	/*
	 */
	//setbit key number bit

	//r := fmt.Sprintf("%s", i)
	//conn.WriteString("%sOK", i)
	number := 1
	conn.WriteInt64(int64(number))
}

func Getbits(index int, conn redcon.Conn, cmd redcon.Command) {

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	results := []int64{}

	indexes, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s get indexes error %s", key, err.Error())
		conn.WriteError(msg)
		return
	}

	v, ok := store.Load(index, key)
	if !ok {
		msg := fmt.Sprintf("getbits: key %s not exist", key)
		conn.WriteError(msg)
		return
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("getbits: key %s is not key node", key)
			conn.WriteError(msg)
			return
		}

		bt.Lock.RLock()
		rb := bt.Bitmap
		for _, number := range indexes {
			exist := int64(0)
			if rb.Contains(number) {
				exist = 1
			}
			results = append(results, exist)
		}
		bt.Lock.RUnlock()
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}

}

func Bitcount(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteError("key not exist")
		return
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	count := BitCount(rb, hasRange, start, end)
	bt.Lock.RUnlock()
	conn.WriteInt64(count)
	return
}

func Setbit(index int, conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	bitIndex := string(cmd.Args[2])
	number, err := strconv.ParseUint(bitIndex, 10, 64)
	if err != nil {
		conn.WriteError("ERR wrong bit index")
		return
	}

	v, ok := store.Load(index, key)
	if !ok {
		rb := roaring64.New()
		rb.Add(number)
		ts := uint64(tsc.UnixNano())
		bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
		store.Store(index, key, &bt)
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		bt.Lock.Lock()
		rb := bt.Bitmap
		rb.Add(number)
		ts := uint64(tsc.UnixNano())
		bt.UpdatedAt = ts
		bt.Lock.Unlock()
	}
	//rb.Set()
	//if not exist create
	/*

	 */
	//setbit key number bit

	//r := fmt.Sprintf("%s", i)
	//conn.WriteString("%sOK", i)
	conn.WriteInt64(int64(number))
}

func Bitrange(index int, conn redcon.Conn, cmd redcon.Command) {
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

	results := []int64{}

	v, ok := store.Load(index, key)
	if !ok {
		//rb := roaring64.BitmapOf(indexes...)
		//bitmap.Store(key, rb)
		conn.WriteInt64(int64(1))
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
		index := int64(0)
		i := rb.Iterator()
		for i.HasNext() {
			v := i.Next()
			index += 1
			if index > startInt && index < endInt {
				results = append(results, int64(v))
			}
		}
		bt.Lock.RUnlock()
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
}

func BitOfIndexes(index int, conn redcon.Conn, cmd redcon.Command) {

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

	results := make([]int64, len(indexes))
	values := map[int64]int64{}

	v, ok := store.Load(index, key)
	if !ok {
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

func BitIndexOf(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteInt64(int64(-1))
		return
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	bindex := Bitindexof(rb, number)
	bt.Lock.RUnlock()
	conn.WriteInt64(bindex)
	return
}

func BitIndexesOf(index int, conn redcon.Conn, cmd redcon.Command) {

	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	numbers, err := getValues(args)
	if err != nil {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	values := []int64{}

	v, ok := store.Load(index, key)
	if !ok {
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
		values = Bitindexesof(rb, numbers)
		bt.Lock.RUnlock()
	}

	length := len(values)
	conn.WriteArray(length)
	for _, number := range values {
		conn.WriteInt64(int64(number))
	}
}

func Bitindexesof(rb *roaring64.Bitmap, numbers []uint64) []int64 {

	results := []int64{}
	if len(numbers) == 0 {
		return results
	}

	numberRB := roaring64.BitmapOf(numbers...)
	values := map[int64]int64{}

	index := int64(1)
	i := rb.Iterator()
	for i.HasNext() {
		v := i.Next()
		if numberRB.Contains(uint64(v)) {
			values[int64(v)] = index
		}
		index += 1
	}

	for _, v := range numbers {
		number := int64(v)
		if rank, ok := values[number]; ok {
			results = append(results, rank)
		} else {
			results = append(results, -1)
		}
	}

	return results
}

func BitAnd(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	andv, ok := store.Load(index, andKey)
	if !ok {
		conn.WriteArray(0)
		return
	}

	andBt, ok := andv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	bt.Lock.RLock()
	andBt.Lock.RLock()
	rb := bt.Bitmap
	andRb := andBt.Bitmap
	list := Bitand(rb, andRb, count)
	bt.Lock.RUnlock()
	andBt.Lock.RUnlock()

	length := len(list)
	if length == 0 {
		conn.WriteArray(0)
		return
	}

	conn.WriteArray(length)
	for i := range list {
		item := list[i]
		conn.WriteInt64(item)
	}
	return
}

func Bitand(rb *roaring64.Bitmap, andRb *roaring64.Bitmap, count int64) []int64 {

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

func BitOr(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	orv, ok := store.Load(index, orKey)
	if !ok {
		//conn.WriteArray(0)
		rb := roaring64.New()
		ts := uint64(tsc.UnixNano())
		orv = &base.KeyNode{Key: orKey, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
	}

	orBt, ok := orv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	bt.Lock.RLock()
	rb := bt.Bitmap
	orBt.Lock.RLock()
	orRb := orBt.Bitmap

	list := Bitor(rb, orRb, count)
	bt.Lock.RUnlock()
	orBt.Lock.RUnlock()

	length := len(list)
	if length == 0 {
		conn.WriteArray(0)
		return
	}
	conn.WriteArray(length)
	for i := range list {
		item := list[i]
		conn.WriteInt64(item)
	}
	return
}

func Bitor(rb *roaring64.Bitmap, orRb *roaring64.Bitmap, count int64) []int64 {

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

func BitNot(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	notv, ok := store.Load(index, notKey)
	if !ok {
		//conn.WriteArray(0)
		rb := roaring64.New()
		ts := uint64(tsc.UnixNano())
		notv = &base.KeyNode{Key: notKey, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
	}

	notBt, ok := notv.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	bt.Lock.RLock()
	notBt.Lock.RLock()
	rb := bt.Bitmap
	notRb := notBt.Bitmap
	list := Bitnot(rb, notRb, count)
	bt.Lock.RUnlock()
	notBt.Lock.RUnlock()

	length := len(list)
	if length == 0 {
		conn.WriteArray(0)
		return
	}
	conn.WriteArray(length)
	for i := range list {
		item := list[i]
		conn.WriteInt64(item)
	}
	return
}

func Bitnot(rb *roaring64.Bitmap, notRb *roaring64.Bitmap, count int64) []int64 {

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
		length := newrb.GetCardinality()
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

func check(kvdb *pebble.DB, key string) (string, error) {
	msg := ""
	metaInfo, closer, err := kvdb.Get([]byte(key))
	if err != nil {
		glog.Info(err)
		//conn.WriteError("get key error")
		//conn.WriteError("get key error")
		msg = "get key error"
		return msg, err
	}

	if err := closer.Close(); err != nil {
		glog.Info(err)
		msg = "close error"
		return msg, err
	}

	obj := &pb.Value{}
	proto.Unmarshal(metaInfo, obj)

	if obj.ExpireAt > 0 {
		ts := uint64(tsc.UnixNano())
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

func Getbit(index int, conn redcon.Conn, cmd redcon.Command) {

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

func Del(index int, conn redcon.Conn, cmd redcon.Command) {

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

func BitCount(rb *roaring64.Bitmap, hasRange bool, start int64, end int64) int64 {

	count := int64(0)
	length := int64(rb.GetCardinality())
	if end < 0 {
		if start == (length + end) {
			return 0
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
	return count
}
