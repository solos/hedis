package raft

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

type listState struct {
	head int64
	len  int64
	ok   bool
}

func loadListState(kvdb *pebbledb, key string) (listState, error) {
	st := listState{}
	headBytes, errHead := kvdb.lookup([]byte(key + ":head"))
	lenBytes, errLen := kvdb.lookup([]byte(key + ":len"))
	if errLen != nil {
		return st, nil
	}
	st.len, _ = strconv.ParseInt(string(lenBytes), 10, 64)
	if errHead == nil {
		st.head, _ = strconv.ParseInt(string(headBytes), 10, 64)
	}
	st.ok = true
	return st, nil
}

func normalizeListIndex(index, length int64) int64 {
	if index < 0 {
		index = length + index
	}
	return index
}

func listElementKey(key string, index int64) []byte {
	return []byte(fmt.Sprintf("%s:%d", key, index))
}

func lindex(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, errors.New("ERR wrong number of arguments for 'lindex' command")
	}
	key := args[1]
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	idx, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return nil, errors.New("ERR value is not an integer or out of range")
	}
	st, err := loadListState(kvdb, key)
	if err != nil || !st.ok {
		return nil, nil
	}
	pos := normalizeListIndex(idx, st.len)
	if pos < 0 || pos >= st.len {
		return nil, nil
	}
	val, err := kvdb.lookup(listElementKey(key, st.head+pos))
	if err != nil {
		return nil, nil
	}
	return string(val), nil
}

func lset(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) != 4 {
		return errors.New("ERR wrong number of arguments for 'lset' command")
	}
	key := args[1]
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return err
	}
	idx, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return errors.New("ERR value is not an integer or out of range")
	}
	st, err := loadListState(kvdb, key)
	if err != nil {
		return err
	}
	if !st.ok {
		return errors.New("ERR no such key")
	}
	pos := normalizeListIndex(idx, st.len)
	if pos < 0 || pos >= st.len {
		return errors.New("ERR index out of range")
	}
	batch := kvdb.db.NewBatch()
	batch.Set(listElementKey(key, st.head+pos), []byte(args[3]), nil)
	return kvdb.db.Apply(batch, kvdb.wo)
}

func linsert(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 5 {
		return 0, errors.New("ERR wrong number of arguments for 'linsert' command")
	}
	key := args[1]
	where := strings.ToUpper(args[2])
	if where != "BEFORE" && where != "AFTER" {
		return 0, errors.New("ERR syntax error")
	}
	pivot := args[3]
	value := args[4]
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return 0, err
	}
	st, err := loadListState(kvdb, key)
	if err != nil || !st.ok {
		return -1, nil
	}
	insertAt := int64(-1)
	for i := int64(0); i < st.len; i++ {
		elemKey := listElementKey(key, st.head+i)
		val, err := kvdb.lookup(elemKey)
		if err != nil {
			continue
		}
		if string(val) == pivot {
			insertAt = i
			if where == "AFTER" {
				insertAt++
			}
			break
		}
	}
	if insertAt < 0 {
		return -1, nil
	}
	items, err := lrange(bitdb, kvdb, []string{"lrange", key, "0", "-1"})
	if err != nil {
		return 0, err
	}
	newItems := make([]string, 0, len(items)+1)
	newItems = append(newItems, items[:insertAt]...)
	newItems = append(newItems, value)
	newItems = append(newItems, items[insertAt:]...)
	if err := rewriteList(bitdb, kvdb, key, newItems); err != nil {
		return 0, err
	}
	return int64(len(newItems)), nil
}

func rewriteList(bitdb *sync.Map, kvdb *pebbledb, key string, items []string) error {
	if err := deleteOneKey(bitdb, kvdb, key); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	args := make([]string, 0, len(items)+2)
	args = append(args, "rpush", key)
	args = append(args, items...)
	_, err := rpush(bitdb, kvdb, args)
	return err
}

func ltrim(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) != 4 {
		return errors.New("ERR wrong number of arguments for 'ltrim' command")
	}
	key := args[1]
	start, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return errors.New("ERR value is not an integer or out of range")
	}
	stop, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil {
		return errors.New("ERR value is not an integer or out of range")
	}
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return err
	}
	items, err := lrange(bitdb, kvdb, []string{"lrange", key, "0", "-1"})
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	st, _ := loadListState(kvdb, key)
	start = normalizeListIndex(start, st.len)
	stop = normalizeListIndex(stop, st.len)
	if start < 0 {
		start = 0
	}
	if stop >= st.len {
		stop = st.len - 1
	}
	if start > stop {
		return rewriteList(bitdb, kvdb, key, nil)
	}
	return rewriteList(bitdb, kvdb, key, items[start:stop+1])
}

func lrem(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 {
		return 0, errors.New("ERR wrong number of arguments for 'lrem' command")
	}
	key := args[1]
	count, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	value := args[3]
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return 0, err
	}
	items, err := lrange(bitdb, kvdb, []string{"lrange", key, "0", "-1"})
	if err != nil {
		return 0, err
	}
	removed := int64(0)
	out := make([]string, 0, len(items))
	if count == 0 {
		for _, item := range items {
			if item == value {
				removed++
				continue
			}
			out = append(out, item)
		}
	} else if count > 0 {
		for _, item := range items {
			if item == value && removed < count {
				removed++
				continue
			}
			out = append(out, item)
		}
	} else {
		limit := -count
		for i := len(items) - 1; i >= 0; i-- {
			if items[i] == value && removed < limit {
				removed++
				items[i] = ""
			}
		}
		for _, item := range items {
			if item != "" {
				out = append(out, item)
			}
		}
	}
	if removed == 0 {
		return 0, nil
	}
	if err := rewriteList(bitdb, kvdb, key, out); err != nil {
		return 0, err
	}
	return removed, nil
}

func lpos(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 3 {
		return nil, errors.New("ERR wrong number of arguments for 'lpos' command")
	}
	key := args[1]
	needle := args[2]
	rank := int64(1)
	count := int64(1)
	countAll := false
	idx := 3
	for idx < len(args) {
		switch strings.ToUpper(args[idx]) {
		case "RANK":
			idx++
			if idx >= len(args) {
				return nil, errors.New("ERR syntax error")
			}
			v, err := strconv.ParseInt(args[idx], 10, 64)
			if err != nil || v == 0 {
				return nil, errors.New("ERR rank can't be zero")
			}
			rank = v
			idx++
		case "COUNT":
			idx++
			if idx >= len(args) {
				return nil, errors.New("ERR syntax error")
			}
			if strings.ToUpper(args[idx]) == "0" {
				countAll = true
			} else {
				v, err := strconv.ParseInt(args[idx], 10, 64)
				if err != nil || v < 0 {
					return nil, errors.New("ERR value is not an integer or out of range")
				}
				count = v
			}
			idx++
		default:
			return nil, errors.New("ERR syntax error")
		}
	}
	if err := checkListKeyType(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	items, err := lrange(bitdb, kvdb, []string{"lrange", key, "0", "-1"})
	if err != nil {
		return nil, err
	}
	var positions []int64
	if rank > 0 {
		seen := int64(0)
		for i, item := range items {
			if item != needle {
				continue
			}
			seen++
			if seen == rank {
				positions = append(positions, int64(i))
				if !countAll && int64(len(positions)) >= count {
					break
				}
				rank++
			}
		}
	} else {
		seen := int64(0)
		target := -rank
		for i := len(items) - 1; i >= 0; i-- {
			if items[i] != needle {
				continue
			}
			seen++
			if seen == target {
				positions = append(positions, int64(i))
				if !countAll && int64(len(positions)) >= count {
					break
				}
				target++
			}
		}
	}
	if len(positions) == 0 {
		return nil, nil
	}
	if countAll || count > 1 {
		return positions, nil
	}
	return positions[0], nil
}

func blpopKeys(bitdb *sync.Map, kvdb *pebbledb, keys []string) (string, string, bool, error) {
	for _, key := range keys {
		val, err := lpop(bitdb, kvdb, []string{"lpop", key})
		if err != nil {
			return "", "", false, err
		}
		if val != nil {
			if s, ok := val.(string); ok {
				return key, s, true, nil
			}
		}
	}
	return "", "", false, nil
}

func brpoplpush(bitdb *sync.Map, kvdb *pebbledb, src, dst string) (string, error) {
	val, err := rpop(bitdb, kvdb, []string{"rpop", src})
	if err != nil || val == nil {
		return "", err
	}
	s, ok := val.(string)
	if !ok {
		return "", nil
	}
	if _, err := lpush(bitdb, kvdb, []string{"lpush", dst, s}); err != nil {
		return "", err
	}
	NotifyListWaiters(src)
	NotifyListWaiters(dst)
	return s, nil
}

func NotifyListWaiters(key string) {
	if key != "" {
		listWaiters.notify(key)
	}
}

var listWaiters = &listWaitTable{}

type listWaitTable struct {
	mu    sync.Mutex
	byKey map[string]map[chan struct{}]struct{}
}

func (t *listWaitTable) register(keys []string) (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	t.mu.Lock()
	if t.byKey == nil {
		t.byKey = make(map[string]map[chan struct{}]struct{})
	}
	for _, key := range keys {
		if t.byKey[key] == nil {
			t.byKey[key] = make(map[chan struct{}]struct{})
		}
		t.byKey[key][ch] = struct{}{}
	}
	t.mu.Unlock()
	return ch, func() {
		t.mu.Lock()
		for _, key := range keys {
			if waiters, ok := t.byKey[key]; ok {
				delete(waiters, ch)
				if len(waiters) == 0 {
					delete(t.byKey, key)
				}
			}
		}
		t.mu.Unlock()
	}
}

func (t *listWaitTable) notify(key string) {
	t.mu.Lock()
	waiters := t.byKey[key]
	chans := make([]chan struct{}, 0, len(waiters))
	for ch := range waiters {
		chans = append(chans, ch)
	}
	t.mu.Unlock()
	for _, ch := range chans {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
