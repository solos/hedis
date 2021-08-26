package funcs

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"

	"hedis/internal/seqset"
)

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

func Bitseq(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {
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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteArray(0)
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		length := int64(rb.GetCardinality())

		seqBitmap, err := GetSeqBitmap(sets, length)
		if err != nil {
			//msg := fmt.Sprintf("get seq bitmap not ok seqset: %s, length: %d", seqsets, length)
			//conn.WriteError(msg)
			conn.WriteArray(0)
			return
		}
		results = GetSeqFromRB(rb, seqBitmap)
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

func Setbits(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {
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
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		v, ok := bitmap.Load(key)
		if !ok {
			conn.WriteInt64(int64(1))
			return
		} else {

			rb, ok := v.(*roaring64.Bitmap)
			if !ok {
				msg := fmt.Sprintf("key %s not ok", key)
				conn.WriteError(msg)
				return
			}
			for _, number := range indexes {
				rb.Remove(number)
			}
		}
	} else {

		indexes, err := getIndexes(args)
		if err != nil {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		v, ok := bitmap.Load(key)
		if !ok {
			rb := roaring64.BitmapOf(indexes...)
			bitmap.Store(key, rb)
		} else {

			rb, ok := v.(*roaring64.Bitmap)
			if !ok {
				msg := fmt.Sprintf("key %s not ok", key)
				conn.WriteError(msg)
				return
			}
			for _, number := range indexes {
				rb.Add(number)
			}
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

func Getbits(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	results := []int64{}

	indexes, err := getIndexes(args)
	if err != nil {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteInt64(int64(1))
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}
		for _, number := range indexes {
			exist := int64(0)
			if rb.Contains(number) {
				exist = 1
			}
			results = append(results, exist)
		}
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}

}

func Bitcount(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteInt64(int64(1))
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	count := BitCount(rb, hasRange, start, end)
	conn.WriteInt64(count)
	return
}

func Setbit(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {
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

	v, ok := bitmap.Load(key)
	if !ok {
		rb := roaring64.New()
		rb.Add(number)
		bitmap.Store(key, rb)
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}
		rb.Add(number)
		//bitmap.Store(key, &rb)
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

func Bitrange(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {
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

	v, ok := bitmap.Load(key)
	if !ok {
		//rb := roaring64.BitmapOf(indexes...)
		//bitmap.Store(key, rb)
		conn.WriteInt64(int64(1))
		return
	} else {
		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		index := int64(0)
		i := rb.Iterator()
		for i.HasNext() {
			v := i.Next()
			index += 1
			if index > startInt && index < endInt {
				results = append(results, int64(v))
			}
		}
	}

	length := len(results)
	conn.WriteArray(length)
	for _, number := range results {
		conn.WriteInt64(int64(number))
	}
}

func Set(conn redcon.Conn, cmd redcon.Command, m *sync.Map, em *sync.Map) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	value := string(cmd.Args[2])
	if len(cmd.Args) == 5 {
		expire := string(cmd.Args[4]) // expire time seconds
		expireTs, err := strconv.ParseInt(expire, 10, 64)
		if err != nil {
			conn.WriteError("ERR wrong expire time  argument for '" + string(cmd.Args[0]) + "' command")
			return
		}
		ts := tsc.UnixNano()
		expireTo := ts + expireTs*1000000000
		em.Store(key, expireTo)
	}
	m.Store(key, value)
	conn.WriteString("OK")
}

func Get(conn redcon.Conn, cmd redcon.Command, m *sync.Map, em *sync.Map) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	expireTime, ok := em.Load(key)
	if ok {
		ts := tsc.UnixNano()
		expireTs, ok := expireTime.(int64)
		if ok {
			if ts > expireTs {
				//todo delete
				em.Delete(key)
				m.Delete(key)
				conn.WriteNull()
				return
			}
		}

	}

	val, ok := m.Load(key)
	if !ok {
		conn.WriteNull()
	} else {
		v, _ := val.(string)
		conn.WriteBulk([]byte(v))
	}
}

func BitOfIndexes(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		msg := fmt.Sprintf("key %s not exist", key)
		conn.WriteError(msg)
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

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

func BitIndexOf(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteInt64(int64(-1))
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	index := Bitindexof(rb, number)
	conn.WriteInt64(index)
	return
}

func BitIndexesOf(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		msg := fmt.Sprintf("key %s not exist", key)
		conn.WriteError(msg)
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		values = Bitindexesof(rb, numbers)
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

func BitAnd(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	andv, ok := bitmap.Load(andKey)
	if !ok {
		conn.WriteArray(0)
		return
	}

	andRb, ok := andv.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	list := Bitand(rb, andRb, count)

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

func BitOr(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	orv, ok := bitmap.Load(orKey)
	if !ok {
		conn.WriteArray(0)
		return
	}

	orRb, ok := orv.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	list := Bitor(rb, orRb, count)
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

func BitNot(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteArray(0)
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	notv, ok := bitmap.Load(notKey)
	if !ok {
		conn.WriteArray(0)
		return
	}

	notRb, ok := notv.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	list := Bitnot(rb, notRb, count)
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

func Getbit(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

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

	v, ok := bitmap.Load(key)
	if !ok {
		//todo
		msg := fmt.Sprintf("key %s not exist", key)
		conn.WriteError(msg)
		return
	} else {
		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}
		ok = rb.Contains(number)
		if ok {
			exist = 1
		}
	}
	conn.WriteInt(exist)
}

func Del(conn redcon.Conn, cmd redcon.Command, m *sync.Map) {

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

func Subscribe(conn redcon.Conn, cmd redcon.Command, ps *redcon.PubSub) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	command := strings.ToLower(string(cmd.Args[0]))
	for i := 1; i < len(cmd.Args); i++ {
		if command == "psubscribe" {
			ps.Psubscribe(conn, string(cmd.Args[i]))
		} else {
			ps.Subscribe(conn, string(cmd.Args[i]))
		}
	}
}

func Publish(conn redcon.Conn, cmd redcon.Command, ps *redcon.PubSub) {

	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	conn.WriteInt(ps.Publish(string(cmd.Args[1]), string(cmd.Args[2])))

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
