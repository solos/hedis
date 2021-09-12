package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"sync"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/glog"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
	"hedis/internal/snowflake"
)

const keyType = "list"

func getValue(key []byte, kvdb *pebble.DB) (string, error) {
	value, closer, err := kvdb.Get(key)
	if err != nil {
		//glog.Info(err)
		fmt.Println(string(key))
		fmt.Println(err)
		return "", err
	}

	if err := closer.Close(); err != nil {
		glog.Info(err)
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
		//glog.Info(err)
		return "", err
	}

	if err := closer.Close(); err != nil {
		glog.Info(err)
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

func addToList(key string, values []string, kvdb *pebble.DB) ([]uint64, error) {
	seqIds := []uint64{}
	//batch := pebble.Batch{}
	for _, item := range values {

		id, err := snowflake.Sf.NextID()
		if err != nil {

			return seqIds, err
		}

		seqIds = append(seqIds, id)
		itemKey := strconv.FormatUint(id, 36)

		//itemKey := uint64ToBytes(id)

		compressedData := snappy.Encode(nil, []byte(item))
		//compressedData := []byte(item)
		obj := &pb.Value{Value: compressedData, Type: 0}
		s, err := proto.Marshal(obj)
		if err != nil {
			//conn.WriteError("Set value error")
			//return
			return seqIds, err
		}

		kvdb.Set([]byte(itemKey), s, pebble.NoSync)
		/*
			 err != nil {
				glog.Info(err)
			}
		*/
	}
	//batch.Commit(pebble.NoSync)
	//batch.Close()
	return seqIds, nil
}

func LPush(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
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

	v, ok := db.Load(key)
	if !ok {
		//glog.Info(err)

		seqIds, err := addToList(key, values, kvdb)
		if err != nil {
			msg := fmt.Sprintf("%s add to list not ok", key)
			conn.WriteError(msg)
			return
		}
		leftRb := roaring64.BitmapOf(seqIds...)
		rightRb := roaring64.New()

		//db.Set([]byte(key), []byte(rb.String()), nil)
		listItem := base.KeyNode{
			ExpireAt:    0,
			Key:         key,
			KeyType:     keyType,
			LeftBitmap:  leftRb,
			RightBitmap: rightRb,
			UpdatedAt:   0,
		}
		db.Store(key, &listItem)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	seqIds, err := addToList(key, values, kvdb)

	if err != nil {
		msg := fmt.Sprintf("%s add to list not ok", key)
		conn.WriteError(msg)
		return
	}

	li, ok := v.(*base.KeyNode)
	if !ok {
		msg := "not list item"
		conn.WriteError(msg)
		return
	}

	li.Lock.Lock()
	//seqIds.reverse()
	li.LeftBitmap.AddMany(seqIds)
	li.Lock.Unlock()

	length := len(seqIds)
	conn.WriteInt64(int64(length))
}

func LPop(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := db.Load(key)
	if !ok {
		//glog.Info(err)
		conn.WriteNull()
		return
	}

	li, ok := v.(*base.KeyNode)
	if !ok {
		msg := "not list item"
		conn.WriteError(msg)
		return
	}

	itemKey := []byte("")

	li.Lock.Lock()
	if !li.LeftBitmap.IsEmpty() {
		maxNumber := li.LeftBitmap.Maximum()
		li.LeftBitmap.Remove(maxNumber)
		li.Lock.Unlock()
		//itemKey = uint64ToBytes(maxNumber)
		itemKey = []byte(strconv.FormatUint(maxNumber, 36))
	} else {
		if !li.RightBitmap.IsEmpty() {
			minNumber := li.RightBitmap.Minimum()
			li.RightBitmap.Remove(minNumber)
			li.Lock.Unlock()
			//itemKey = uint64ToBytes(minNumber)
			itemKey = []byte(strconv.FormatUint(minNumber, 36))
		} else {
			li.Lock.Unlock()
			conn.WriteNull()
			return
		}
	}

	if len(itemKey) > 0 {

		value, err := getValue(itemKey, kvdb)
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		conn.WriteString(value)

	} else {
		conn.WriteNull()
	}
}

func RPush(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {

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

	v, ok := db.Load(key)
	if !ok {
		//glog.Info(err)

		seqIds, err := addToList(key, values, kvdb)
		if err != nil {
			msg := fmt.Sprintf("%s add to list not ok", key)
			conn.WriteError(msg)
			return
		}

		leftRb := roaring64.New()
		rightRb := roaring64.BitmapOf(seqIds...)

		//db.Set([]byte(key), []byte(rb.String()), nil)
		listItem := base.KeyNode{
			ExpireAt:    0,
			Key:         key,
			KeyType:     keyType,
			LeftBitmap:  leftRb,
			RightBitmap: rightRb,
			UpdatedAt:   0,
		}
		db.Store(key, &listItem)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	seqIds, err := addToList(key, values, kvdb)
	if err != nil {
		msg := fmt.Sprintf("%s add to list not ok", key)
		conn.WriteError(msg)
		return
	}

	li, ok := v.(*base.KeyNode)
	if !ok {
		msg := "not list item"
		conn.WriteError(msg)
		return
	}

	li.Lock.Lock()
	li.RightBitmap.AddMany(seqIds)
	li.Lock.Unlock()

	length := len(seqIds)
	conn.WriteInt64(int64(length))
}

func RPop(conn redcon.Conn, cmd redcon.Command, db *sync.Map, kvdb *pebble.DB) {

	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := db.Load(key)
	if !ok {
		//glog.Info(err)
		conn.WriteNull()
		return
	}

	li, ok := v.(*base.KeyNode)
	if !ok {
		msg := "not list item"
		conn.WriteError(msg)
		return
	}

	itemKey := []byte("")
	li.Lock.Lock()
	if !li.RightBitmap.IsEmpty() {
		maxNumber := li.RightBitmap.Maximum()
		li.RightBitmap.Remove(maxNumber)
		li.Lock.Unlock()
		//itemKey = strconv.FormatUint(minNumber, 36)
		//itemKey = uint64ToBytes(minNumber)
		itemKey = []byte(strconv.FormatUint(maxNumber, 36))
	} else {
		if !li.LeftBitmap.IsEmpty() {
			minNumber := li.LeftBitmap.Minimum()
			li.LeftBitmap.Remove(minNumber)
			li.Lock.Unlock()
			itemKey = []byte(strconv.FormatUint(minNumber, 36))
		} else {
			li.Lock.Unlock()
			conn.WriteNull()
			return
		}
	}

	if len(itemKey) > 0 {

		value, err := getValue(itemKey, kvdb)
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		conn.WriteString(value)

	} else {
		conn.WriteNull()
	}
}
