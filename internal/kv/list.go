//go:build legacy

package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/cockroachdb/pebble"
	"github.com/golang/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/tidwall/redcon"

	"hedis/internal/base"
	pb "hedis/internal/proto/types"
	"hedis/internal/snowflake"
	"hedis/internal/store"
)

const keyType = "list"

func getValue(index int, key string) (string, error) {

	value, err := store.Get(index, key)
	if err != nil {
		slog.Error("failed to get value", "key", key, "error", err)
		return "", err
	}

	obj := &pb.Value{}
	proto.Unmarshal(value, obj)

	originalData, err := snappy.Decode(nil, []byte(obj.Value))
	if err != nil {
		slog.Error("failed to decode value", "key", key, "error", err)
		return "", err
	}

	return string(originalData), nil
}

/*
func delValue(key string, db *pebble.DB) (string, error) {
	value, closer, err := db.Get([]byte(key))
	if err != nil {
		slog.Error("failed to get value", "key", key, "error", err)
		return "", err
	}

	if err := closer.Close(); err != nil {
		slog.Info("failed to close closer", "error", err)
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

func addToList(index int, key string, values []string) ([]uint64, error) {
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

		store.Set(index, itemKey, s, pebble.NoSync)
		/*
			 err != nil {
				slog.Info("failed to set value", "key", itemKey, "error", err)
			}
		*/
	}
	//batch.Commit(pebble.NoSync)
	//batch.Close()
	return seqIds, nil
}

func LPush(index int, conn redcon.Conn, cmd redcon.Command) {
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

	v, ok := store.Load(index, key)
	if !ok {

		seqIds, err := addToList(index, key, values)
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
		store.Store(index, key, &listItem)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	seqIds, err := addToList(index, key, values)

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

func LPop(index int, conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := store.Load(index, key)
	if !ok {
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

		value, err := getValue(index, string(itemKey))
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		conn.WriteString(value)

	} else {
		conn.WriteNull()
	}
}

func RPush(index int, conn redcon.Conn, cmd redcon.Command) {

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

	v, ok := store.Load(index, key)
	if !ok {
		slog.Error("failed to load value", "key", key, "error", err)

		seqIds, err := addToList(index, key, values)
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
		store.Store(index, key, &listItem)
		length := len(values)
		conn.WriteInt64(int64(length))
		return
	}

	seqIds, err := addToList(index, key, values)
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

func RPop(index int, conn redcon.Conn, cmd redcon.Command) {

	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])

	v, ok := store.Load(index, key)
	if !ok {
		slog.Error("failed to load value", "key", key)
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

		value, err := getValue(index, string(itemKey))
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		conn.WriteString(value)

	} else {
		conn.WriteNull()
	}
}
