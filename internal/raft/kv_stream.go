package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type StreamMessage struct {
	ID     string
	Fields []string
}

type StreamKeyMessages struct {
	Key      string
	Messages []StreamMessage
}

type StreamReadReply []StreamKeyMessages

type streamBound struct {
	id  StreamID
	min bool
	max bool
}

func loadStreamMeta(kvdb *pebbledb, key string) (StreamMeta, bool, error) {
	data, err := kvdb.lookup([]byte(key + ":x:meta"))
	if err != nil {
		return StreamMeta{}, false, nil
	}
	var meta StreamMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return StreamMeta{}, false, err
	}
	return meta, true, nil
}

func checkStreamKeyType(bitdb *sync.Map, kvdb *pebbledb, key string) error {
	if isBitmapKey(bitdb, key) {
		return wrongTypeError()
	}
	if _, active, err := lookupActiveString(kvdb, key); err != nil {
		return err
	} else if active {
		return wrongTypeError()
	}
	if streamKeyExists(kvdb, key) {
		return nil
	}
	if hashKeyExists(kvdb, key) || hasListMeta(kvdb, key) || setKeyExists(kvdb, key) || zsetKeyExists(kvdb, key) {
		return wrongTypeError()
	}
	if hasCompositeSubkeys(kvdb, key) {
		return wrongTypeError()
	}
	return nil
}

func compareStreamID(a, b StreamID) int {
	if a.Ms != b.Ms {
		if a.Ms < b.Ms {
			return -1
		}
		return 1
	}
	if a.Seq != b.Seq {
		if a.Seq < b.Seq {
			return -1
		}
		return 1
	}
	return 0
}

func parseStreamBound(s string) (streamBound, error) {
	switch s {
	case "-":
		return streamBound{min: true}, nil
	case "+":
		return streamBound{max: true}, nil
	}
	id, err := parseStreamID(s)
	if err != nil {
		return streamBound{}, err
	}
	return streamBound{id: id}, nil
}

func streamIDFromEntryKey(streamKey string, entryKey []byte) (StreamID, bool) {
	prefix := streamKey + ":x:e:"
	if !bytes.HasPrefix(entryKey, []byte(prefix)) {
		return StreamID{}, false
	}
	rest := entryKey[len(prefix):]
	if len(rest) != 16 {
		return StreamID{}, false
	}
	return StreamID{
		Ms:  binary.BigEndian.Uint64(rest[:8]),
		Seq: binary.BigEndian.Uint64(rest[8:]),
	}, true
}

func decodeStreamFields(data []byte) ([]string, error) {
	var msgMap map[string]string
	if err := json.Unmarshal(data, &msgMap); err != nil {
		return nil, errors.New("ERR corrupted stream entry")
	}
	keys := make([]string, 0, len(msgMap))
	for k := range msgMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fields := make([]string, 0, len(keys)*2)
	for _, k := range keys {
		fields = append(fields, k, msgMap[k])
	}
	return fields, nil
}

func collectStreamMessagesRange(kvdb *pebbledb, streamKey string, start, end streamBound, count int64) ([]StreamMessage, error) {
	prefix := []byte(streamKey + ":x:e:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var out []StreamMessage
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		id, ok := streamIDFromEntryKey(streamKey, iter.Key())
		if !ok {
			continue
		}
		if !start.min && compareStreamID(id, start.id) < 0 {
			continue
		}
		if !end.max && compareStreamID(id, end.id) > 0 {
			break
		}
		fields, err := decodeStreamFields(iter.Value())
		if err != nil {
			return nil, err
		}
		out = append(out, StreamMessage{ID: id.String(), Fields: fields})
		if count >= 0 && int64(len(out)) >= count {
			break
		}
	}
	return out, nil
}

func collectStreamMessagesAfter(kvdb *pebbledb, streamKey string, after StreamID, exclusive bool, count int64) ([]StreamMessage, error) {
	prefix := []byte(streamKey + ":x:e:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var out []StreamMessage
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		id, ok := streamIDFromEntryKey(streamKey, iter.Key())
		if !ok {
			continue
		}
		if exclusive {
			if compareStreamID(id, after) <= 0 {
				continue
			}
		} else if compareStreamID(id, after) < 0 {
			continue
		}
		fields, err := decodeStreamFields(iter.Value())
		if err != nil {
			return nil, err
		}
		out = append(out, StreamMessage{ID: id.String(), Fields: fields})
		if count >= 0 && int64(len(out)) >= count {
			break
		}
	}
	return out, nil
}

func xlen(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 2 {
		return 0, errors.New("ERR wrong number of arguments for 'xlen' command")
	}
	key := args[1]
	if err := checkStreamKeyType(bitdb, kvdb, key); err != nil {
		return 0, err
	}
	meta, ok, err := loadStreamMeta(kvdb, key)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	return int64(meta.Length), nil
}

func xrange(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]StreamMessage, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'xrange' command")
	}
	key := args[1]
	if err := checkStreamKeyType(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	start, err := parseStreamBound(args[2])
	if err != nil {
		return nil, err
	}
	end, err := parseStreamBound(args[3])
	if err != nil {
		return nil, err
	}
	count := int64(-1)
	idx := 4
	if idx < len(args) {
		if !strings.EqualFold(args[idx], "COUNT") {
			return nil, errors.New("ERR syntax error")
		}
		idx++
		if idx >= len(args) {
			return nil, errors.New("ERR syntax error")
		}
		count, err = strconvParseInt(args[idx], "COUNT")
		if err != nil {
			return nil, err
		}
	}
	if !start.min && !end.max && compareStreamID(start.id, end.id) > 0 {
		return []StreamMessage{}, nil
	}
	return collectStreamMessagesRange(kvdb, key, start, end, count)
}

func findStreamsKeywordIndex(args []string) int {
	for i, arg := range args {
		if strings.EqualFold(arg, "STREAMS") {
			return i
		}
	}
	return -1
}

func parseXReadArgs(args []string) (count int64, blockMs int64, keys []string, ids []string, err error) {
	count = -1
	blockMs = 0
	idx := 1
	for idx < len(args) {
		switch strings.ToUpper(args[idx]) {
		case "COUNT":
			idx++
			if idx >= len(args) {
				return 0, 0, nil, nil, errors.New("ERR syntax error")
			}
			count, err = strconvParseInt(args[idx], "COUNT")
			if err != nil {
				return 0, 0, nil, nil, err
			}
			idx++
		case "BLOCK":
			idx++
			if idx >= len(args) {
				return 0, 0, nil, nil, errors.New("ERR syntax error")
			}
			blockMs, err = strconvParseInt(args[idx], "BLOCK")
			if err != nil {
				return 0, 0, nil, nil, err
			}
			idx++
		case "STREAMS":
			rest := args[idx+1:]
			if len(rest) == 0 || len(rest)%2 != 0 {
				return 0, 0, nil, nil, errors.New("ERR Unbalanced 'xread' list of streams: for each stream key an ID must be specified")
			}
			n := len(rest) / 2
			keys = append([]string(nil), rest[:n]...)
			ids = append([]string(nil), rest[n:]...)
			return count, blockMs, keys, ids, nil
		default:
			return 0, 0, nil, nil, errors.New("ERR syntax error")
		}
	}
	return 0, 0, nil, nil, errors.New("ERR syntax error")
}

func parseXReadStartID(idStr string, meta StreamMeta, exists bool) (StreamID, bool, error) {
	switch idStr {
	case "$":
		if !exists {
			return StreamID{}, true, nil
		}
		return meta.LastID, true, nil
	case ">":
		return meta.LastID, true, nil
	case "0":
		return StreamID{Ms: 0, Seq: 0}, true, nil
	}
	id, err := parseStreamID(idStr)
	if err != nil {
		return StreamID{}, false, err
	}
	return id, true, nil
}

func xread(bitdb *sync.Map, kvdb *pebbledb, args []string) (StreamReadReply, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'xread' command")
	}
	count, blockMs, keys, ids, err := parseXReadArgs(args)
	if err != nil {
		return nil, err
	}
	if blockMs > 0 {
		return nil, errors.New("ERR BLOCK is not supported yet")
	}

	var reply StreamReadReply
	for i, key := range keys {
		if err := checkStreamKeyType(bitdb, kvdb, key); err != nil {
			return nil, err
		}
		meta, exists, err := loadStreamMeta(kvdb, key)
		if err != nil {
			return nil, err
		}
		start, exclusive, err := parseXReadStartID(ids[i], meta, exists)
		if err != nil {
			return nil, err
		}
		msgs, err := collectStreamMessagesAfter(kvdb, key, start, exclusive, count)
		if err != nil {
			return nil, err
		}
		if len(msgs) == 0 {
			continue
		}
		reply = append(reply, StreamKeyMessages{Key: key, Messages: msgs})
	}
	return reply, nil
}

func strconvParseInt(s, field string) (int64, error) {
	_ = field
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	return v, nil
}

func logicalKeysForXRead(args []string) ([]string, error) {
	_, _, keys, _, err := parseXReadArgs(args)
	return keys, err
}

func prefixXReadKeys(args []string, db int) error {
	idx := findStreamsKeywordIndex(args)
	if idx < 0 {
		return errors.New("ERR syntax error")
	}
	rest := args[idx+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		return errors.New("ERR syntax error")
	}
	n := len(rest) / 2
	for i := 0; i < n; i++ {
		args[idx+1+i] = GenKey(args[idx+1+i], db)
	}
	return nil
}
