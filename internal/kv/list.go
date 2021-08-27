package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"
	"strconv"
	"sync"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/tidwall/redcon"

	pb "hedis/internal/proto/types"
	"hedis/internal/snowflake"
)

type ListNode struct {
	lock     sync.RWMutex
	expireAt uint64
	key      string
	bitmap   *roaring64.Bitmap
}

func getValue(key string, db *pebble.DB) (string, error) {
	value, closer, err := db.Get([]byte(key))
	if err != nil {
		//log.Fatal(err)
		return "", err
	}

	if err := closer.Close(); err != nil {
		log.Fatal(err)
		return "", err
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		return "", err
	}

	return string(originalData), nil
}

/*
func delValue(key string, db *pebble.DB) (string, error) {
	value, closer, err := db.Get([]byte(key))
	if err != nil {
		//log.Fatal(err)
		return "", err
	}

	if err := closer.Close(); err != nil {
		log.Fatal(err)
		return "", err
	}

	proto.Unmarshal(value, obj)

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		return "", err
	}

	//todo delete
	return string(originalData), nil
}
*/

func uint64ToBytes(n uint64) []byte {
	bytesBuffer := bytes.NewBuffer([]byte{})
	binary.Write(bytesBuffer, binary.BigEndian, n)
	return bytesBuffer.Bytes()
}

func bytesToInt(b []byte) uint64 {
	bytesBuffer := bytes.NewBuffer(b)

	var x uint64
	binary.Read(bytesBuffer, binary.BigEndian, &x)
	return x
}

func addToList(key string, values []string, db *pebble.DB) []uint64 {
	seqIds := []uint64{}
	batch := pebble.Batch{}
	for _, item := range values {

		id, err := snowflake.Sf.NextID()
		if err != nil {
			fmt.Println(err)
			continue
		}

		seqIds = append(seqIds, id)
		//itemKey := strconv.FormatUint(id, 36)
		itemKey := uint64ToBytes(id)

		//compressedData := snappy.Encode(nil, []byte(item))
		compressedData := []byte(item)
		obj := &pb.Value{Key: key, Value: compressedData, Type: 0}
		s, err := proto.Marshal(obj)
		if err != nil {
			//conn.WriteError("Set value error")
			fmt.Println(err)
			//return
		}

		batch.Set([]byte(itemKey), s, nil)
		/*
			 err != nil {
				log.Fatal(err)
				fmt.Println(err)
			}
		*/
	}
	//batch.Commit(pebble.NoSync)
	batch.Close()
	return seqIds
}

func LPush(conn redcon.Conn, cmd redcon.Command, db *pebble.DB, negativeBitmap *sync.Map) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	values, err := getStringValues(args)
	if err != nil {
		msg := fmt.Sprintf("get values of %s not ok", key)
		conn.WriteError(msg)
		return
	}

	keysBitmap, closer, err := db.Get([]byte(key))
	if err != nil {
		//log.Fatal(err)
		seqIds := addToList(key, values, db)
		rb := roaring64.BitmapOf(seqIds...)

		db.Set([]byte(key), []byte(rb.String()), nil)
		//negativeBitmap.Store(key, &li)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	if err := closer.Close(); err != nil {
		log.Fatal(err)
		//todo
		return
	}

	//obj := &pb.Value{}
	//proto.Unmarshal(value, obj)

	buf := bytes.NewBuffer(keysBitmap)

	rb := roaring64.New()
	rb.ReadFrom(buf)

	seqIds := addToList(key, values, db)
	rb.AddMany(seqIds)
	db.Set([]byte(key), []byte(rb.String()), nil)

	//newRb := rb.Clone()
	//li.lock.Lock()
	//rb := li.bitmap
	//for _, seqId := range seqIds {
	//li.bitmap.AddMany(seqIds)
	//}
	//li.lock.Unlock()

	/*
		v, ok := negativeBitmap.Load(key)
		if !ok {
			//conn.WriteArray(0)
			//set key
			fmt.Println("not exist")
			seqIds := addToList(key, values, db)

			rb := roaring64.BitmapOf(seqIds...)

			li := ListNode{
				bitmap: rb,
			}
			negativeBitmap.Store(key, &li)

			length := len(values)
			conn.WriteInt64(int64(length))
			return
		}

		//rb, ok := v.(*roaring64.Bitmap)
		_, ok = v.(*ListNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		seqIds := addToList(key, values, db)
	*/
	//newRb := rb.Clone()
	//li.lock.Lock()
	//rb := li.bitmap
	//for _, seqId := range seqIds {
	//li.bitmap.AddMany(seqIds)
	//}
	//li.lock.Unlock()
	/*
		str := li.bitmap.String()

		compressedData := snappy.Encode(nil, []byte(str))
		obj := &pb.Value{Value: compressedData, ExpireAt: uint64(0)}
		s, err := proto.Marshal(obj)
		if err != nil {
			//conn.WriteError("Set value error")
			fmt.Println(err)
			//return
		}
		fmt.Println(len(s))

		if err := db.Set([]byte(key), s, pebble.NoSync); err != nil {
			log.Fatal(err)
			fmt.Println(err)
		}
	*/

	//negativeBitmap.Store(key, newRb)

	length := len(seqIds)
	conn.WriteInt64(int64(length))
}

func LPop(conn redcon.Conn, cmd redcon.Command, db *pebble.DB, positiveBitmap *sync.Map, negativeBitmap *sync.Map) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := negativeBitmap.Load(key)
	if !ok {

		v, ok := positiveBitmap.Load(key)
		if !ok {
			conn.WriteNull()
			return
		}

		rb, ok := v.(*roaring64.Bitmap)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			conn.WriteError(msg)
			return
		}

		minNumber := rb.Minimum()
		fmt.Println("minNumber")
		fmt.Println(minNumber)
		rb.Remove(minNumber)

		itemKey := strconv.FormatUint(minNumber, 36)
		value, err := getValue(itemKey, db)
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		conn.WriteString(value)
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	minNumber := rb.Minimum()
	rb.Remove(minNumber)

	fmt.Println("lpop minNumber")
	fmt.Println(minNumber)

	itemKey := strconv.FormatUint(minNumber, 36)
	value, err := getValue(itemKey, db)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	conn.WriteString(value)
}

func RPush(conn redcon.Conn, cmd redcon.Command, db *pebble.DB, positiveBitmap *sync.Map) {

	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	args := cmd.Args[2:]

	values, err := getStringValues(args)
	if err != nil {
		msg := fmt.Sprintf("get values of %s not ok", key)
		conn.WriteError(msg)
		return
	}

	v, ok := positiveBitmap.Load(key)
	if !ok {
		//conn.WriteArray(0)
		//set key
		seqIds := addToList(key, values, db)

		rb := roaring64.BitmapOf(seqIds...)
		positiveBitmap.Store(key, rb)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	rb, ok := v.(*roaring64.Bitmap)
	if !ok {
		msg := fmt.Sprintf("key %s not ok", key)
		conn.WriteError(msg)
		return
	}

	seqIds := addToList(key, values, db)

	for _, seqId := range seqIds {
		rb.Add(seqId)
	}
	positiveBitmap.Store(key, rb)

	length := len(values)
	conn.WriteInt64(int64(length))

}
