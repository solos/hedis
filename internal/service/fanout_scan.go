package service

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"

	raft "hedis/internal/raft"
)

func encodeFanoutScanCursor(shardIdx int, innerCursor string) string {
	return fmt.Sprintf("%d:%s", shardIdx, innerCursor)
}

func decodeFanoutScanCursor(cursor string, numShards int) (shardIdx int, innerCursor string, err error) {
	if cursor == "0" {
		return 0, "0", nil
	}
	if numShards == 0 {
		return 0, "", fmt.Errorf("ERR invalid cursor")
	}
	parts := strings.SplitN(cursor, ":", 2)
	if len(parts) != 2 {
		return 0, "", fmt.Errorf("ERR invalid cursor")
	}
	shardIdx, err = strconv.Atoi(parts[0])
	if err != nil || shardIdx < 0 || shardIdx >= numShards {
		return 0, "", fmt.Errorf("ERR invalid cursor")
	}
	innerCursor = parts[1]
	if innerCursor == "" {
		return 0, "", fmt.Errorf("ERR invalid cursor")
	}
	if _, err := strconv.Atoi(innerCursor); err != nil {
		return 0, "", fmt.Errorf("ERR invalid cursor")
	}
	return shardIdx, innerCursor, nil
}

func parseFanoutScanCount(args []string) (count int, err error) {
	count = 10
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("ERR syntax error")
			}
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return 0, fmt.Errorf("ERR syntax error")
			}
			count, err = strconv.Atoi(args[i+1])
			if err != nil || count < 1 {
				return 0, fmt.Errorf("ERR value is not an integer or out of range")
			}
			i++
		default:
			return 0, fmt.Errorf("ERR syntax error")
		}
	}
	return count, nil
}

func buildShardScanArgs(orig []string, cursor string, count int) []string {
	scanArgs := append([]string(nil), orig...)
	scanArgs[1] = cursor
	found := false
	for i := 2; i < len(scanArgs); i++ {
		if strings.ToUpper(scanArgs[i]) == "COUNT" && i+1 < len(scanArgs) {
			scanArgs[i+1] = strconv.Itoa(count)
			found = true
			break
		}
	}
	if !found {
		scanArgs = append(scanArgs, "COUNT", strconv.Itoa(count))
	}
	return scanArgs
}

func writeScanPage(conn redcon.Conn, cursor string, keys []string) {
	conn.WriteArray(2)
	conn.WriteBulkString(cursor)
	conn.WriteArray(len(keys))
	for _, key := range keys {
		conn.WriteBulkString(key)
	}
}

func (s *service) fanoutScan(conn redcon.Conn, db int, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'scan' command")
		return
	}

	count, err := parseFanoutScanCount(args)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	numShards := len(s.router.Shards)
	if numShards == 0 {
		writeScanPage(conn, "0", nil)
		return
	}

	shardIdx, innerCursor, err := decodeFanoutScanCursor(args[1], numShards)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	keys := make([]string, 0, count)
	remaining := count

	for shardIdx < numShards {
		shard := &s.router.Shards[shardIdx]
		scanArgs := buildShardScanArgs(args, innerCursor, remaining)
		resp, err := raft.ExecuteRead(s.nh, s.buildRedisCommand(db, shard.ClusterID, scanArgs))
		if err != nil {
			conn.WriteError(err.Error())
			return
		}
		page, ok := resp.Response.([]interface{})
		if !ok || len(page) != 2 {
			conn.WriteError(raft.InvalidResponseErr)
			return
		}
		nextInner, _ := page[0].(string)
		chunk, _ := page[1].([]string)

		if len(chunk) > 0 {
			keys = append(keys, chunk...)
			remaining -= len(chunk)
		}

		if remaining == 0 {
			if nextInner != "0" {
				writeScanPage(conn, encodeFanoutScanCursor(shardIdx, nextInner), keys)
				return
			}
			shardIdx++
			if shardIdx < numShards {
				writeScanPage(conn, encodeFanoutScanCursor(shardIdx, "0"), keys)
				return
			}
			writeScanPage(conn, "0", keys)
			return
		}

		if nextInner != "0" {
			innerCursor = nextInner
			continue
		}

		shardIdx++
		innerCursor = "0"
	}

	writeScanPage(conn, "0", keys)
}
