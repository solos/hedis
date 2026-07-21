package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

func collectStreamMessagesRevRange(kvdb *pebbledb, streamKey string, start, end streamBound, count int64) ([]StreamMessage, error) {
	prefix := []byte(streamKey + ":x:e:")
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	upper := append(append([]byte(nil), prefix...), 0xff)
	var out []StreamMessage
	for iter.SeekLT(upper); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Prev() {
		id, ok := streamIDFromEntryKey(streamKey, iter.Key())
		if !ok {
			continue
		}
		if !start.max && compareStreamID(id, start.id) > 0 {
			continue
		}
		if !end.min && compareStreamID(id, end.id) < 0 {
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

func xrevrange(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]StreamMessage, error) {
	if len(args) < 4 {
		return nil, errors.New("ERR wrong number of arguments for 'xrevrange' command")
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
		count, err = strconvParseInt(args[idx], "COUNT")
		if err != nil {
			return nil, err
		}
	}
	return collectStreamMessagesRevRange(kvdb, key, start, end, count)
}

func xdel(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'xdel' command")
	}
	key := args[1]
	if err := checkStreamKeyType(bitdb, kvdb, key); err != nil {
		return 0, err
	}
	meta, ok, err := loadStreamMeta(kvdb, key)
	if err != nil || !ok {
		return 0, nil
	}
	batch := kvdb.db.NewBatch()
	var removed int64
	for _, idStr := range args[2:] {
		id, err := parseStreamID(idStr)
		if err != nil {
			return removed, err
		}
		entryKey := makeStreamEntryKey(key, id)
		if _, err := kvdb.lookup(entryKey); err != nil {
			continue
		}
		batch.Delete(entryKey, nil)
		removed++
		if meta.Length > 0 {
			meta.Length--
		}
	}
	if removed == 0 {
		return 0, nil
	}
	metaData, _ := json.Marshal(meta)
	batch.Set([]byte(key+":x:meta"), metaData, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return removed, nil
}

func xtrim(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 3 {
		return 0, errors.New("ERR wrong number of arguments for 'xtrim' command")
	}
	key := args[1]
	if !strings.EqualFold(args[2], "MAXLEN") {
		return 0, errors.New("ERR syntax error")
	}
	idx := 3
	approx := false
	if idx < len(args) && args[idx] == "~" {
		approx = true
		idx++
	}
	if idx >= len(args) {
		return 0, errors.New("ERR syntax error")
	}
	if args[idx] == "=" {
		idx++
		if idx >= len(args) {
			return 0, errors.New("ERR syntax error")
		}
	}
	maxLen, err := strconvParseInt(args[idx], "MAXLEN")
	if err != nil {
		return 0, err
	}
	meta, ok, err := loadStreamMeta(kvdb, key)
	if err != nil || !ok {
		return 0, nil
	}
	if int64(meta.Length) <= maxLen {
		return 0, nil
	}
	diff := int64(meta.Length) - maxLen
	if approx && diff < 100 {
		return 0, nil
	}
	prefix := []byte(key + ":x:e:")
	iter := kvdb.db.NewIter(kvdb.ro)
	found := int64(0)
	var lastKey []byte
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix) && found < diff; iter.Next() {
		lastKey = append([]byte(nil), iter.Key()...)
		found++
	}
	iter.Close()
	if lastKey == nil {
		return 0, nil
	}
	batch := kvdb.db.NewBatch()
	batch.DeleteRange(prefix, append(lastKey, 0), nil)
	meta.Length -= uint64(found)
	metaData, _ := json.Marshal(meta)
	batch.Set([]byte(key+":x:meta"), metaData, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return found, nil
}

func xinfoStream(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]interface{}, error) {
	if len(args) != 3 || !strings.EqualFold(args[1], "STREAM") {
		return nil, errors.New("ERR syntax error")
	}
	key := args[2]
	if err := checkStreamKeyType(bitdb, kvdb, key); err != nil {
		return nil, err
	}
	meta, ok, err := loadStreamMeta(kvdb, key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("ERR no such key")
	}
	groups, _ := listStreamGroups(kvdb, key)
	return []interface{}{
		"length", int64(meta.Length),
		"radix-tree-keys", int64(1),
		"radix-tree-nodes", int64(meta.Length),
		"last-generated-id", meta.LastID.String(),
		"groups", int64(len(groups)),
	}, nil
}

type streamGroupMeta struct {
	Name   string   `json:"name"`
	LastID StreamID `json:"last_id"`
}

func streamGroupMetaKey(key, group string) []byte {
	return []byte(fmt.Sprintf("%s:x:g:%s:meta", key, group))
}

func listStreamGroups(kvdb *pebbledb, key string) ([]string, error) {
	prefix := key + ":x:g:"
	suffix := ":meta"
	var groups []string
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	for iter.SeekGE([]byte(prefix)); iter.Valid() && strings.HasPrefix(string(iter.Key()), prefix); iter.Next() {
		raw := string(iter.Key())
		if !strings.HasSuffix(raw, suffix) {
			continue
		}
		body := raw[len(prefix) : len(raw)-len(suffix)]
		if body != "" {
			groups = append(groups, body)
		}
	}
	return groups, nil
}

func xgroupCreate(bitdb *sync.Map, kvdb *pebbledb, args []string) error {
	if len(args) < 4 || !strings.EqualFold(args[1], "CREATE") {
		return errors.New("ERR syntax error")
	}
	key := args[2]
	group := args[3]
	idStr := "0-0"
	idx := 4
	mkstream := false
	if idx < len(args) {
		switch strings.ToUpper(args[idx]) {
		case "0", "$":
			idStr = "0-0"
		default:
			idStr = args[idx]
		}
		idx++
	}
	if idx < len(args) && strings.EqualFold(args[idx], "MKSTREAM") {
		mkstream = true
	}
	meta, exists, err := loadStreamMeta(kvdb, key)
	if err != nil {
		return err
	}
	if !exists {
		if !mkstream {
			return errors.New("ERR The XGROUP subcommand requires the key to exist")
		}
		meta = StreamMeta{Length: 0, LastID: StreamID{Ms: 0, Seq: 0}}
	}
	gkey := streamGroupMetaKey(key, group)
	if _, err := kvdb.lookup(gkey); err == nil {
		return errors.New("BUSYGROUP Consumer Group name already exists")
	}
	startID, err := parseStreamID(idStr)
	if err != nil {
		return err
	}
	gmeta := streamGroupMeta{Name: group, LastID: startID}
	data, _ := json.Marshal(gmeta)
	batch := kvdb.db.NewBatch()
	if !exists && mkstream {
		smeta, _ := json.Marshal(meta)
		batch.Set([]byte(key+":x:meta"), smeta, nil)
	}
	batch.Set(gkey, data, nil)
	return kvdb.db.Apply(batch, kvdb.wo)
}

func xgroupDestroy(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) != 4 || !strings.EqualFold(args[1], "DESTROY") {
		return 0, errors.New("ERR syntax error")
	}
	key := args[2]
	group := args[3]
	gkey := streamGroupMetaKey(key, group)
	if _, err := kvdb.lookup(gkey); err != nil {
		return 0, nil
	}
	batch := kvdb.db.NewBatch()
	prefix := []byte(fmt.Sprintf("%s:x:g:%s:", key, group))
	upper := append(append([]byte(nil), prefix...), 0xff)
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()
	for iter.SeekGE(prefix); iter.Valid() && bytes.HasPrefix(iter.Key(), prefix); iter.Next() {
		batch.Delete(iter.Key(), nil)
	}
	batch.DeleteRange(prefix, upper, nil)
	batch.Delete(gkey, nil)
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return 1, nil
}

func xreadgroup(bitdb *sync.Map, kvdb *pebbledb, args []string) (StreamReadReply, error) {
	if len(args) < 6 || !strings.EqualFold(args[1], "GROUP") {
		return nil, errors.New("ERR syntax error")
	}
	group := args[2]
	consumer := args[3]
	_ = consumer
	streamsIdx := findStreamsKeywordIndex(args)
	if streamsIdx < 0 {
		return nil, errors.New("ERR syntax error")
	}
	rest := args[streamsIdx+1:]
	if len(rest)%2 != 0 {
		return nil, errors.New("ERR Unbalanced 'xreadgroup' list of streams")
	}
	n := len(rest) / 2
	keys := rest[:n]
	ids := rest[n:]
	var reply StreamReadReply
	for i, key := range keys {
		gkey := streamGroupMetaKey(key, group)
		data, err := kvdb.lookup(gkey)
		if err != nil {
			return nil, errors.New("NOGROUP No such consumer group '" + group + "' for key name '" + key + "'")
		}
		var gmeta streamGroupMeta
		if err := json.Unmarshal(data, &gmeta); err != nil {
			return nil, err
		}
		start, exclusive, err := parseXReadStartID(ids[i], StreamMeta{LastID: gmeta.LastID}, true)
		if err != nil {
			return nil, err
		}
		msgs, err := collectStreamMessagesAfter(kvdb, key, start, exclusive, -1)
		if err != nil {
			return nil, err
		}
		if len(msgs) == 0 {
			continue
		}
		last, err := parseStreamID(msgs[len(msgs)-1].ID)
		if err == nil {
			gmeta.LastID = last
			updated, _ := json.Marshal(gmeta)
			_ = kvdb.db.Set(gkey, updated, kvdb.wo)
		}
		reply = append(reply, StreamKeyMessages{Key: key, Messages: msgs})
	}
	return reply, nil
}

func xack(bitdb *sync.Map, kvdb *pebbledb, args []string) (int64, error) {
	if len(args) < 4 {
		return 0, errors.New("ERR wrong number of arguments for 'xack' command")
	}
	key := args[1]
	group := args[2]
	gkey := streamGroupMetaKey(key, group)
	if _, err := kvdb.lookup(gkey); err != nil {
		return 0, errors.New("NOGROUP No such consumer group '" + group + "' for key name '" + key + "'")
	}
	return int64(len(args) - 3), nil
}

func xinfoGroups(bitdb *sync.Map, kvdb *pebbledb, key string) ([]interface{}, error) {
	groups, err := listStreamGroups(kvdb, key)
	if err != nil {
		return nil, err
	}
	var out []interface{}
	for _, group := range groups {
		data, err := kvdb.lookup(streamGroupMetaKey(key, group))
		if err != nil {
			continue
		}
		var gmeta streamGroupMeta
		if err := json.Unmarshal(data, &gmeta); err != nil {
			continue
		}
		out = append(out, []interface{}{
			"name", group,
			"consumers", int64(0),
			"pending", int64(0),
			"last-delivered-id", gmeta.LastID.String(),
		})
	}
	return out, nil
}

func xgroupDispatch(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'xgroup' command")
	}
	switch strings.ToUpper(args[1]) {
	case "CREATE":
		return nil, xgroupCreate(bitdb, kvdb, args)
	case "DESTROY":
		return xgroupDestroy(bitdb, kvdb, args)
	default:
		return nil, errors.New("ERR unknown subcommand '" + args[1] + "'. Try XGROUP HELP.")
	}
}

func xinfoDispatch(bitdb *sync.Map, kvdb *pebbledb, args []string) (interface{}, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'xinfo' command")
	}
	switch strings.ToUpper(args[1]) {
	case "STREAM":
		return xinfoStream(bitdb, kvdb, args)
	case "GROUPS":
		if len(args) != 3 {
			return nil, errors.New("ERR syntax error")
		}
		return xinfoGroups(bitdb, kvdb, args[2])
	default:
		return nil, errors.New("ERR unknown subcommand '" + args[1] + "'")
	}
}

func prefixXReadGroupKeys(args []string, db int) error {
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

func logicalKeysForXReadGroup(args []string) ([]string, error) {
	idx := findStreamsKeywordIndex(args)
	if idx < 0 {
		return nil, errors.New("ERR syntax error")
	}
	rest := args[idx+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		return nil, errors.New("ERR syntax error")
	}
	n := len(rest) / 2
	return append([]string(nil), rest[:n]...), nil
}
