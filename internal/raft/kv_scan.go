package raft

import (
	"encoding/base64"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble"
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

// parseKeyCursor parses a base64-encoded key cursor.
// Returns nil for cursor "0" (start from beginning).
func parseKeyCursor(cursor string) ([]byte, error) {
	if cursor == "0" {
		return nil, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(cursor)
	if err != nil {
		return nil, errors.New("ERR invalid cursor")
	}
	return decoded, nil
}

// encodeKeyCursor encodes a key as a base64 cursor string.
func encodeKeyCursor(key []byte) string {
	if len(key) == 0 {
		return "0"
	}
	return base64.StdEncoding.EncodeToString(key)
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

// scanWithPrefix performs incremental iteration over keys with a given prefix.
// Returns the next cursor and collected items.
func scanWithPrefix(db *pebble.DB, ro *pebble.IterOptions, prefix []byte, cursor []byte, match string, count int, extractItem func(key, value []byte) []string) (string, []string) {
	iter := db.NewIter(ro)
	defer iter.Close()

	var items []string
	var lastKey []byte

	// Seek to cursor position or prefix start
	if cursor != nil {
		iter.SeekGE(cursor)
		// Skip the cursor key itself if it matches prefix
		if iter.Valid() && hasPrefix(iter.Key(), prefix) {
			iter.Next()
		}
	} else {
		iter.SeekGE(prefix)
	}

	for iter.Valid() && hasPrefix(iter.Key(), prefix) && len(items) < count*2 {
		key := iter.Key()
		lastKey = append([]byte(nil), key...)

		item := extractItem(key, iter.Value())
		if item != nil {
			// Apply MATCH filter to the first element (field/member)
			if match == "" || matchPattern(match, item[0]) {
				items = append(items, item...)
			}
		}
		iter.Next()
	}

	// Determine next cursor
	if !iter.Valid() || !hasPrefix(iter.Key(), prefix) {
		return "0", items
	}
	return encodeKeyCursor(lastKey), items
}

func hasPrefix(key, prefix []byte) bool {
	return len(key) >= len(prefix) && string(key[:len(prefix)]) == string(prefix)
}

func matchPattern(pattern, s string) bool {
	matched, _ := filepath.Match(pattern, s)
	return matched
}

func collectScanKeys(bitdb *sync.Map, kvdb *pebbledb, db int, match string) ([]string, error) {
	var all []string
	seen := make(map[string]struct{})

	foreachDBKey(bitdb, kvdb, db, func(key string) bool {
		logical := DisplayKey(key, db)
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
