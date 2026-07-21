package raft

import (
	"errors"
	"math/rand"
	"strconv"
	"strings"
	"sync"

	"hedis/internal/base"
)

func collectOwnerKeyPairs(bitdb *sync.Map, kvdb *pebbledb, owner string) ([][2][]byte, error) {
	var pairs [][2][]byte
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		raw := string(iter.Key())
		if internalKeyOwner(raw, kvdb) != owner {
			continue
		}
		pairs = append(pairs, [2][]byte{
			append([]byte(nil), iter.Key()...),
			append([]byte(nil), iter.Value()...),
		})
	}
	if _, ok := bitdb.Load(owner); ok && len(pairs) == 0 {
		if v, err := kvdb.lookup([]byte(owner)); err == nil {
			pairs = append(pairs, [2][]byte{[]byte(owner), append([]byte(nil), v...)})
		}
	}
	return pairs, nil
}

func mapKeyToDest(owner, dst, oldKey string) string {
	if oldKey == owner {
		return dst
	}
	return dst + oldKey[len(owner):]
}

func relocateKey(bitdb *sync.Map, kvdb *pebbledb, src, dst string, nx bool) (bool, error) {
	if src == dst {
		return true, nil
	}
	srcActive, err := activeKeyExists(bitdb, kvdb, src)
	if err != nil {
		return false, err
	}
	if !srcActive {
		return false, errors.New("ERR no such key")
	}
	dstActive, err := activeKeyExists(bitdb, kvdb, dst)
	if err != nil {
		return false, err
	}
	if dstActive {
		if nx {
			return false, nil
		}
		if err := deleteOneKey(bitdb, kvdb, dst); err != nil {
			return false, err
		}
	}

	pairs, err := collectOwnerKeyPairs(bitdb, kvdb, src)
	if err != nil {
		return false, err
	}
	batch := kvdb.db.NewBatch()
	for _, p := range pairs {
		newKey := mapKeyToDest(src, dst, string(p[0]))
		batch.Set([]byte(newKey), p[1], nil)
	}
	if v, ok := bitdb.Load(src); ok {
		if node, ok := v.(*base.KeyNode); ok {
			clone := cloneBitmapNode(node, dst)
			bitdb.Store(dst, clone)
		}
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return false, err
	}
	if err := deleteOneKey(bitdb, kvdb, src); err != nil {
		return false, err
	}
	return true, nil
}

func cloneBitmapNode(src *base.KeyNode, dstKey string) *base.KeyNode {
	dst := &base.KeyNode{
		Key:       dstKey,
		KeyType:   src.KeyType,
		ExpireAt:  src.ExpireAt,
		UpdatedAt: src.UpdatedAt,
		SyncedAt:  src.SyncedAt,
	}
	if src.Bitmap != nil {
		dst.Bitmap = src.Bitmap.Clone()
	}
	if src.LeftBitmap != nil {
		dst.LeftBitmap = src.LeftBitmap.Clone()
	}
	if src.RightBitmap != nil {
		dst.RightBitmap = src.RightBitmap.Clone()
	}
	return dst
}

func renameKey(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) != 3 {
		return errors.New("ERR wrong number of arguments for 'rename' command")
	}
	ok, err := relocateKey(bitdb, kvdb, args[1], args[2], false)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("ERR no such key")
	}
	return nil
}

func renamenxKey(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 3 {
		return 0, errors.New("ERR wrong number of arguments for 'renamenx' command")
	}
	ok, err := relocateKey(bitdb, kvdb, args[1], args[2], true)
	if err != nil {
		return 0, err
	}
	if ok {
		return 1, nil
	}
	return 0, nil
}

func copyKey(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'copy' command")
	}
	dst := args[2]
	src := args[1]
	replace := false
	if len(args) == 4 {
		if strings.ToUpper(args[3]) != "REPLACE" {
			return 0, errors.New("ERR syntax error")
		}
		replace = true
	}
	srcActive, err := activeKeyExists(bitdb, kvdb, src)
	if err != nil {
		return 0, err
	}
	if !srcActive {
		return 0, errors.New("ERR no such key")
	}
	dstActive, err := activeKeyExists(bitdb, kvdb, dst)
	if err != nil {
		return 0, err
	}
	if dstActive && !replace {
		return 0, errors.New("ERR destination key already exists")
	}
	if dstActive {
		if err := deleteOneKey(bitdb, kvdb, dst); err != nil {
			return 0, err
		}
	}
	pairs, err := collectOwnerKeyPairs(bitdb, kvdb, src)
	if err != nil {
		return 0, err
	}
	batch := kvdb.db.NewBatch()
	for _, p := range pairs {
		newKey := mapKeyToDest(src, dst, string(p[0]))
		batch.Set([]byte(newKey), p[1], nil)
	}
	if v, ok := bitdb.Load(src); ok {
		if node, ok := v.(*base.KeyNode); ok {
			bitdb.Store(dst, cloneBitmapNode(node, dst))
		}
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return 1, nil
}

func unlinkKeys(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	return del(bitdb, kvdb, append([]string{"del"}, args[1:]...))
}

func touchKeys(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 2 {
		return 0, errors.New("ERR wrong number of arguments for 'touch' command")
	}
	var count int64
	for i := 1; i < len(args); i++ {
		ok, err := activeKeyExists(bitdb, kvdb, args[i])
		if err != nil {
			return count, err
		}
		if ok {
			count++
		}
	}
	return count, nil
}

func randomKey(bitdb *sync.Map, kvdb *pebbledb, args []string) (string, error) {
	if len(args) != 2 {
		return "", errors.New("ERR wrong number of arguments for 'randomkey' command")
	}
	db, err := strconv.Atoi(args[1])
	if err != nil || !validDBIndex(db) {
		return "", errors.New("ERR invalid DB index")
	}
	var keys []string
	foreachDBKey(bitdb, kvdb, db, func(key string) bool {
		keys = append(keys, key)
		return true
	})
	if len(keys) == 0 {
		return "", nil
	}
	return keys[rand.Intn(len(keys))], nil
}
