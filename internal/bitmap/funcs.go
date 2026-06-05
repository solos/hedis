//go:build legacy

package bitmap

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/roaring64"

	"hedis/internal/base"
	"hedis/internal/seqset"
	"hedis/internal/store"
)

func bitseq(index int, seqsets string, key string) ([]int64, error) {
	results := []int64{}
	sets, err := seqset.ParseSeqSet(seqsets)
	if err != nil {
		//conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		msg := fmt.Sprintf("Invalid seqset %s", seqsets)
		err = errors.New(msg)
		return results, err
	}

	v, ok := store.Load(index, key)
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

func setbit(bm *sync.Map, key string, number uint64, status bool) error {
	v, ok := bm.Load(key)
	if !ok {
		if status {
			rb := roaring64.New()
			rb.Add(number)
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			bm.Store(key, &bt)

		} else {
			rb := roaring64.New()
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			bm.Store(key, &bt)
		}
	} else {

		bt, ok := v.(*base.KeyNode)
		if !ok {
			msg := fmt.Sprintf("key %s not ok", key)
			err := errors.New(msg)
			return err
		}

		bt.Lock.Lock()
		rb := bt.Bitmap
		if status {
			rb.Add(number)
		} else {
			rb.Remove(number)
		}
		ts := uint64(time.Now().UnixNano())
		bt.UpdatedAt = ts
		bt.Lock.Unlock()
	}
	return nil
}

func setbits(index int, key string, status bool, numbers []uint64) error {

	if !status {

		v, ok := store.Load(index, key)
		if !ok {
			rb := roaring64.New()
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			store.Store(index, key, &bt)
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

		v, ok := store.Load(index, key)
		if !ok {
			rb := roaring64.BitmapOf(numbers...)
			ts := uint64(time.Now().UnixNano())
			bt := base.KeyNode{Key: key, KeyType: bitmapType, ExpireAt: 0, Bitmap: rb, UpdatedAt: ts}
			store.Store(index, key, &bt)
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

func getbits(index int, key string, numbers []uint64) ([]int64, error) {

	results := []int64{}
	v, ok := store.Load(index, key)
	if !ok {
		msg := fmt.Sprintf("getbits: key %s not exist", key)
		err := errors.New(msg)
		return results, err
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

func clear(index int, key string) error {

	v, ok := store.Load(index, key)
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

func bitcount(index int, key string, hasRange bool, start int64, end int64) (int64, error) {

	count := int64(0)
	var err error
	v, ok := store.Load(index, key)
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
			return count, err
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

func bitrange(index int, key string, start int64, end int64) ([]int64, error) {
	results := []int64{}
	v, ok := store.Load(index, key)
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
			if index >= start && index <= end {
				results = append(results, int64(v))
			}
		}
		bt.Lock.RUnlock()
	}
	return results, nil
}

func bitofindexes(index int, key string, indexes []uint64) ([]int64, error) {

	results := make([]int64, len(indexes))
	values := map[int64]int64{}

	v, ok := store.Load(index, key)
	if !ok {
		//msg := fmt.Sprintf("key %s not exist", key)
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

func bitindexof(index int, key string, number int64) (int64, error) {
	result := int64(-1)
	v, ok := store.Load(index, key)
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
	bindex := Bitindexof(rb, number)
	bt.Lock.RUnlock()
	return bindex, nil
}

func bitindexesof(index int, key string, numbers []uint64) ([]int64, error) {
	numberRB := roaring64.BitmapOf(numbers...)
	values := map[int64]int64{}
	results := []int64{}

	v, ok := store.Load(index, key)
	if !ok {
		//msg := fmt.Sprintf("key %s not exist", key)
		//conn.WriteError(msg)
		return results, nil
	} else {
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
	}
	return results, nil
}

func bitand(index int, key string, andKey string, count int64) ([]int64, error) {
	results := []int64{}
	v, ok := store.Load(index, key)
	if !ok {
		return results, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	andv, ok := store.Load(index, andKey)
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

func bitor(index int, key string, orKey string, count int64) ([]int64, error) {

	results := []int64{}

	v, ok := store.Load(index, key)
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

	orv, ok := store.Load(index, orKey)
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
	rb := bt.Bitmap
	orBt.Lock.RLock()
	orRb := orBt.Bitmap
	results = bitOr(rb, orRb, count)
	bt.Lock.RUnlock()
	orBt.Lock.RUnlock()

	return results, nil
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

func bitnot(index int, key string, notKey string, count int64) ([]int64, error) {
	results := []int64{}

	v, ok := store.Load(index, key)
	if !ok {
		return results, nil
	}

	bt, ok := v.(*base.KeyNode)
	if !ok {
		msg := fmt.Sprintf("key %s is not key node", key)
		err := errors.New(msg)
		return results, err
	}

	notv, ok := store.Load(index, notKey)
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
