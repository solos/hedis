package raft

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const defaultScanCount = 10

func parseScanCursor(cursor string) (int, error) {
	if cursor == "0" {
		return 0, nil
	}
	n, err := strconv.Atoi(cursor)
	if err != nil || n < 0 {
		return 0, errors.New("ERR invalid cursor")
	}
	return n, nil
}

func parseScanModifiers(args []string, start int) (match string, count int, next int, err error) {
	count = defaultScanCount
	next = start
	for next < len(args) {
		switch strings.ToUpper(args[next]) {
		case "MATCH":
			if next+1 >= len(args) {
				return "", 0, next, errors.New("ERR syntax error")
			}
			match = args[next+1]
			next += 2
		case "COUNT":
			if next+1 >= len(args) {
				return "", 0, next, errors.New("ERR syntax error")
			}
			count, err = strconv.Atoi(args[next+1])
			if err != nil || count < 1 {
				return "", 0, next, errors.New("ERR value is not an integer or out of range")
			}
			next += 2
		default:
			return "", 0, next, errors.New("ERR syntax error")
		}
	}
	return match, count, next, nil
}

func paginateStringItems(items []string, cursor, count int) (string, []string) {
	if cursor >= len(items) {
		return "0", nil
	}
	end := cursor + count
	if end >= len(items) {
		return "0", items[cursor:]
	}
	return strconv.Itoa(end), items[cursor:end]
}

func collectScanKeys(bitdb *sync.Map, kvdb *pebbledb, db int, match string) ([]string, error) {
	prefix := strconv.Itoa(db) + "-"

	var all []string
	seen := make(map[string]struct{})

	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	for iter.SeekGE([]byte(prefix)); iter.Valid() && strings.HasPrefix(string(iter.Key()), prefix); iter.Next() {
		key := string(iter.Key())
		if !isKeysCandidate(key) {
			continue
		}
		if v, err := kvdb.lookup(iter.Key()); err == nil {
			if obj, err := unmarshalValue(v); err == nil && isValueExpired(obj) {
				continue
			}
		}
		logical := key[len(prefix):]
		if match != "" {
			matched, _ := filepath.Match(match, logical)
			if !matched {
				continue
			}
		}
		if _, ok := seen[logical]; ok {
			continue
		}
		seen[logical] = struct{}{}
		all = append(all, logical)
	}

	bitdb.Range(func(k, v interface{}) bool {
		key := k.(string)
		if !isKeysCandidate(key) || !strings.HasPrefix(key, prefix) {
			return true
		}
		logical := key[len(prefix):]
		if match != "" {
			matched, _ := filepath.Match(match, logical)
			if !matched {
				return true
			}
		}
		if _, ok := seen[logical]; ok {
			return true
		}
		seen[logical] = struct{}{}
		all = append(all, logical)
		return true
	})

	return all, nil
}

func scan(bitdb *sync.Map, kvdb *pebbledb, args []string, db int) ([]interface{}, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'scan' command")
	}
	cursor, err := parseScanCursor(args[1])
	if err != nil {
		return nil, err
	}
	match, count, _, err := parseScanModifiers(args, 2)
	if err != nil {
		return nil, err
	}

	all, err := collectScanKeys(bitdb, kvdb, db, match)
	if err != nil {
		return nil, err
	}

	nextCursor, chunk := paginateStringItems(all, cursor, count)
	return []interface{}{nextCursor, chunk}, nil
}
