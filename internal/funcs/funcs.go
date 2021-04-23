package funcs

import (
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
		conn.WriteInt64(int64(1))
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			conn.WriteError("not ok")
			return
		}

		length := int64(rb.GetCardinality())
		fmt.Println("length")
		fmt.Println(length)

		seqBitmap, err := GetSeqBitmap(sets, length+1)
		if err != nil {
			conn.WriteError("get seq bitmap not ok")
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
		fmt.Println("start")
		fmt.Println(start)
		fmt.Println("stop")
		fmt.Println(stop)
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
	if len(cmd.Args) <= 4 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	value := string(cmd.Args[2])
	args := cmd.Args[3:]

	switch value {
	case "0":
		indexes, err := getIndexes(args)
		if err != nil {
			conn.WriteError("not ok")
			return
		}

		v, ok := bitmap.Load(key)
		if !ok {
			conn.WriteInt64(int64(1))
			return
		} else {

			rb, ok := v.(*roaring64.Bitmap)
			if !ok {
				conn.WriteError("not ok")
				return
			}
			for _, number := range indexes {
				rb.Remove(number)
			}
		}

	default:
		indexes, err := getIndexes(args)
		if err != nil {
			conn.WriteError("not ok")
			return
		}

		v, ok := bitmap.Load(key)
		if !ok {
			rb := roaring64.BitmapOf(indexes...)
			bitmap.Store(key, rb)
		} else {

			rb, ok := v.(*roaring64.Bitmap)
			if !ok {
				conn.WriteError("not ok")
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
		conn.WriteError("not ok")
		return
	}

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteInt64(int64(1))
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			conn.WriteError("not ok")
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
			conn.WriteError("not ok")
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
			conn.WriteError("not ok")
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

func Bitindexes(conn redcon.Conn, cmd redcon.Command, bitmap *sync.Map) {

	if len(cmd.Args) <= 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	indexes, err := getIndexes(args)
	if err != nil {
		conn.WriteError("not ok")
		return
	}

	results := make([]int64, len(indexes))
	values := map[int64]int64{}

	v, ok := bitmap.Load(key)
	if !ok {
		conn.WriteInt64(int64(1))
		return
	} else {

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			conn.WriteError("not ok")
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
		conn.WriteError("not exist")
		return
	} else {
		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			conn.WriteError("not ok")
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
