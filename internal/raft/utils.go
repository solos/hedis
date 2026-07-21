package raft

import (
	"strconv"
	"strings"
)

// MaxDBCount is the number of logical Redis databases (valid indices: 0..MaxDBCount-1).
const MaxDBCount = 16

// keyDBSep separates the logical DB index from the user key in internal storage.
// Legacy keys used '-' which is ambiguous when user keys contain dashes.
const keyDBSep = '\x1e'

func validDBIndex(index int) bool {
	return index >= 0 && index < MaxDBCount
}

func GenKey(key string, dbindex int) string {
	return strconv.Itoa(dbindex) + string(keyDBSep) + key
}

func dbKeyPrefix(db int) string {
	return strconv.Itoa(db) + string(keyDBSep)
}

func dbKeyPrefixLegacy(db int) string {
	return strconv.Itoa(db) + "-"
}

func dbPrefixes(db int) []string {
	return []string{dbKeyPrefix(db), dbKeyPrefixLegacy(db)}
}

// ParseInternalKey splits an internal key into db index and logical key.
// Supports both v2 (0x1e) and legacy (-) encodings.
func ParseInternalKey(internal string) (db int, logical string, ok bool) {
	for i := 0; i < len(internal); i++ {
		if internal[i] == keyDBSep {
			db, err := strconv.Atoi(internal[:i])
			if err != nil || !validDBIndex(db) {
				return 0, internal, false
			}
			return db, internal[i+1:], true
		}
	}
	if idx := strings.Index(internal, "-"); idx != -1 {
		db, err := strconv.Atoi(internal[:idx])
		if err == nil && validDBIndex(db) {
			return db, internal[idx+1:], true
		}
	}
	return 0, internal, false
}

// DisplayKey strips the logical DB prefix added by GenKey for client responses.
func DisplayKey(internalKey string, db int) string {
	if d, logical, ok := ParseInternalKey(internalKey); ok && d == db {
		return logical
	}
	return internalKey
}

func dbFromInternalPrefix(prefix string) (int, bool) {
	if len(prefix) == 0 {
		return 0, false
	}
	db, err := strconv.Atoi(prefix[:len(prefix)-1])
	if err != nil || !validDBIndex(db) {
		return 0, false
	}
	return db, true
}

func splitInternalPattern(pattern string) (prefix string, logicalPattern string) {
	for i := 0; i < len(pattern); i++ {
		if pattern[i] == keyDBSep {
			if _, err := strconv.Atoi(pattern[:i]); err == nil {
				return pattern[:i+1], pattern[i+1:]
			}
			break
		}
	}
	if idx := strings.Index(pattern, "-"); idx != -1 {
		if _, err := strconv.Atoi(pattern[:idx]); err == nil {
			return pattern[:idx+1], pattern[idx+1:]
		}
	}
	return "", pattern
}

// AllowKeysCommand gates the KEYS command; prefer SCAN in production.
var AllowKeysCommand bool

func SetAllowKeysCommand(allow bool) {
	AllowKeysCommand = allow
}

// PrefixCommandKeys applies the logical DB prefix to key arguments in a Redis command.
func PrefixCommandKeys(cmdName string, args []string, db int) {
	if len(args) < 2 {
		return
	}
	switch cmdName {
	case "mset":
		for i := 1; i < len(args); i += 2 {
			args[i] = GenKey(args[i], db)
		}
	case "mget":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
	case "exists":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
	case "touch", "unlink":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
	case "rename", "renamenx":
		if len(args) >= 3 {
			args[1] = GenKey(args[1], db)
			args[2] = GenKey(args[2], db)
		}
	case "copy":
		if len(args) >= 3 {
			args[1] = GenKey(args[1], db)
			args[2] = GenKey(args[2], db)
		}
	case "brpoplpush":
		if len(args) >= 3 {
			args[1] = GenKey(args[1], db)
			args[2] = GenKey(args[2], db)
		}
	case "blpop", "brpop":
		for i := 1; i < len(args)-1; i++ {
			args[i] = GenKey(args[i], db)
		}
	case "xreadgroup":
		_ = prefixXReadGroupKeys(args, db)
	case "xgroup":
		if len(args) >= 3 {
			args[2] = GenKey(args[2], db)
		}
	case "xinfo":
		if len(args) >= 3 {
			args[len(args)-1] = GenKey(args[len(args)-1], db)
		}
	case "xdel", "xtrim", "xack":
		if len(args) >= 2 {
			args[1] = GenKey(args[1], db)
		}
	case "del":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
	case "xread":
		_ = prefixXReadKeys(args, db)
	case "sdiff", "sinter", "sunion":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
	case "sdiffstore", "sinterstore", "sunionstore":
		args[1] = GenKey(args[1], db)
		if len(args) >= 3 {
			numKeys, err := strconv.Atoi(args[2])
			if err == nil && numKeys > 0 && len(args) >= 3+numKeys {
				for i := 3; i < 3+numKeys; i++ {
					args[i] = GenKey(args[i], db)
				}
			}
		}
	case "zunionstore", "zinterstore":
		args[1] = GenKey(args[1], db)
		if len(args) >= 3 {
			numKeys, err := strconv.Atoi(args[2])
			if err == nil && numKeys > 0 && len(args) >= 3+numKeys {
				for i := 3; i < 3+numKeys; i++ {
					args[i] = GenKey(args[i], db)
				}
			}
		}
	case "scan", "flushdb", "dbsize", "eval", "evalsha", "script", "randomkey":
		return
	case "bzpopmin", "bzpopmax":
		for i := 1; i < len(args)-1; i++ {
			args[i] = GenKey(args[i], db)
		}
	case "expire", "ttl", "pttl", "persist":
		args[1] = GenKey(args[1], db)
	case "smove":
		if len(args) >= 3 {
			args[1] = GenKey(args[1], db)
			args[2] = GenKey(args[2], db)
		}
	case "bitand", "bitor", "bitnot":
		if len(args) >= 3 {
			args[1] = GenKey(args[1], db)
			args[2] = GenKey(args[2], db)
		}
	default:
		args[1] = GenKey(args[1], db)
	}
}
