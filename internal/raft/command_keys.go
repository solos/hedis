package raft

import (
	"errors"
	"strconv"
)

// LogicalKeysForCommand returns client-facing key arguments before DB prefixing.
func LogicalKeysForCommand(cmdName string, args []string) ([]string, error) {
	if len(args) < 2 {
		return nil, nil
	}
	switch cmdName {
	case "mset":
		if (len(args)-1)%2 != 0 {
			return nil, errors.New("ERR syntax error")
		}
		keys := make([]string, 0, (len(args)-1)/2)
		for i := 1; i < len(args); i += 2 {
			keys = append(keys, args[i])
		}
		return keys, nil
	case "mget", "del", "exists", "touch", "unlink", "sdiff", "sinter", "sunion":
		return append([]string(nil), args[1:]...), nil
	case "rename", "renamenx", "copy", "smove", "brpoplpush":
		if len(args) < 3 {
			return nil, nil
		}
		if cmdName == "copy" {
			return []string{args[1], args[2]}, nil
		}
		return []string{args[1], args[2]}, nil
	case "blpop", "brpop":
		if len(args) < 3 {
			return nil, nil
		}
		return append([]string(nil), args[1:len(args)-1]...), nil
	case "xreadgroup":
		return logicalKeysForXReadGroup(args)
	case "xgroup", "xinfo":
		if len(args) >= 3 {
			return []string{args[2]}, nil
		}
		return nil, nil
	case "sdiffstore", "sinterstore", "sunionstore":
		if len(args) < 3 {
			return nil, nil
		}
		numKeys, err := strconv.Atoi(args[2])
		if err != nil || numKeys <= 0 || len(args) < 3+numKeys {
			return nil, errors.New("ERR syntax error")
		}
		keys := []string{args[1]}
		keys = append(keys, args[3:3+numKeys]...)
		return keys, nil
	case "zunionstore", "zinterstore":
		if len(args) < 3 {
			return nil, nil
		}
		numKeys, err := strconv.Atoi(args[2])
		if err != nil || numKeys <= 0 || len(args) < 3+numKeys {
			return nil, errors.New("ERR syntax error")
		}
		keys := []string{args[1]}
		keys = append(keys, args[3:3+numKeys]...)
		return keys, nil
	case "bzpopmin", "bzpopmax":
		if len(args) < 3 {
			return nil, nil
		}
		return append([]string(nil), args[1:len(args)-1]...), nil
	case "bitand", "bitor", "bitnot":
		if len(args) < 3 {
			return nil, nil
		}
		return []string{args[1], args[2]}, nil
	case "xread":
		return logicalKeysForXRead(args)
	case "scan", "flushdb", "dbsize", "keys":
		return nil, nil
	case "expire", "ttl", "pttl", "persist":
		return []string{args[1]}, nil
	default:
		return []string{args[1]}, nil
	}
}

// IsDBFanoutCommand is true when the command must aggregate all local shards.
func IsDBFanoutCommand(cmdName string) bool {
	switch cmdName {
	case "scan", "keys", "dbsize", "flushdb", "flushall":
		return true
	default:
		return false
	}
}

// IsGlobalCommand is true when no shard routing is required.
func IsGlobalCommand(cmdName string) bool {
	switch cmdName {
	case "ping", "auth", "select", "nodes", "cluster", "info", "slowlog",
		"publish", "subscribe", "unsubscribe", "psubscribe", "punsubscribe",
		"monitor", "multi", "exec", "discard", "quit",
		"config", "time", "client", "shutdown",
		"eval", "evalsha", "script":
		return true
	default:
		return false
	}
}
