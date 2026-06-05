package raft

import (
	"fmt"
	"strconv"
	"strings"
)

// MaxDBCount is the number of logical Redis databases (valid indices: 0..MaxDBCount-1).
const MaxDBCount = 16

func validDBIndex(index int) bool {
	return index >= 0 && index < MaxDBCount
}

func GenKey(key string, dbindex int) string {
	dbIndex := strconv.Itoa(dbindex)
	dbKey := fmt.Sprintf("%s-%s", dbIndex, key)
	return dbKey
}

// DisplayKey strips the logical DB prefix added by GenKey for client responses.
func DisplayKey(internalKey string, db int) string {
	prefix := fmt.Sprintf("%d-", db)
	if strings.HasPrefix(internalKey, prefix) {
		return internalKey[len(prefix):]
	}
	return internalKey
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
	case "del":
		for i := 1; i < len(args); i++ {
			args[i] = GenKey(args[i], db)
		}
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
	case "scan":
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
