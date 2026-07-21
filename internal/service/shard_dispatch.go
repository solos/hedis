package service

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"

	raft "hedis/internal/raft"
)

func (s *service) buildRedisCommand(db int, clusterID uint64, args []string) raft.RedisCommand {
	return raft.RedisCommand{
		DB:        db,
		Args:      args,
		ClusterID: clusterID,
	}
}

func (s *service) routeClusterID(cmdName string, args []string) (uint64, bool, error) {
	if raft.IsGlobalCommand(cmdName) {
		return 0, false, nil
	}
	if raft.IsDBFanoutCommand(cmdName) {
		return 0, true, nil
	}
	keys, err := raft.LogicalKeysForCommand(cmdName, args)
	if err != nil {
		return 0, false, err
	}
	clusterID, err := s.router.ResolveClusterID(keys)
	if err != nil {
		return 0, false, err
	}
	return clusterID, false, nil
}

func (s *service) handleDBFanout(conn redcon.Conn, db int, args []string) {
	cmdName := strings.ToLower(args[0])
	switch cmdName {
	case "dbsize":
		s.fanoutDbsize(conn, db, args)
	case "flushdb":
		s.fanoutFlushdb(conn, db, args)
	case "flushall":
		s.fanoutFlushall(conn, args)
	case "scan":
		s.fanoutScan(conn, db, args)
	case "keys":
		s.fanoutKeys(conn, db, args)
	default:
		conn.WriteError(fmt.Sprintf("ERR unsupported fanout command '%s'", cmdName))
	}
}

func (s *service) fanoutDbsize(conn redcon.Conn, db int, args []string) {
	args = []string{"dbsize", strconv.Itoa(db)}
	var total int64
	for _, shard := range s.router.Shards {
		resp, err := raft.ExecuteRead(s.nh, s.buildRedisCommand(db, shard.ClusterID, args))
		if err != nil {
			conn.WriteError(err.Error())
			return
		}
		n, err := raft.ResponseInt64(resp)
		if err != nil {
			conn.WriteError(err.Error())
			return
		}
		total += n
	}
	conn.WriteInt64(total)
}

func (s *service) fanoutFlushdb(conn redcon.Conn, db int, args []string) {
	args = []string{"flushdb", strconv.Itoa(db)}
	var flushErr error
	for _, shard := range s.router.Shards {
		if _, err := raft.ExecuteWrite(s.nh, s.buildRedisCommand(db, shard.ClusterID, args)); err != nil {
			if flushErr == nil {
				flushErr = err
			}
		}
	}
	if flushErr != nil {
		conn.WriteError(flushErr.Error())
		return
	}
	conn.WriteString("OK")
}

func (s *service) fanoutFlushall(conn redcon.Conn, args []string) {
	if len(args) > 2 {
		conn.WriteError("ERR syntax error")
		return
	}
	if len(args) == 2 {
		mode := strings.ToUpper(args[1])
		if mode != "ASYNC" && mode != "SYNC" {
			conn.WriteError("ERR syntax error")
			return
		}
	}
	for db := 0; db < raft.MaxDBCount; db++ {
		flushArgs := []string{"flushdb", strconv.Itoa(db)}
		for _, shard := range s.router.Shards {
			if _, err := raft.ExecuteWrite(s.nh, s.buildRedisCommand(db, shard.ClusterID, flushArgs)); err != nil {
				conn.WriteError(err.Error())
				return
			}
		}
	}
	conn.WriteString("OK")
}

func (s *service) fanoutKeys(conn redcon.Conn, db int, args []string) {
	if !raft.AllowKeysCommand {
		conn.WriteError("ERR KEYS is disabled; use SCAN")
		return
	}
	raft.PrefixCommandKeys("keys", args, db)
	var merged []string
	seen := make(map[string]struct{})
	for _, shard := range s.router.Shards {
		resp, err := raft.ExecuteRead(s.nh, s.buildRedisCommand(db, shard.ClusterID, args))
		if err != nil {
			conn.WriteError(err.Error())
			return
		}
		items, ok := resp.Response.([]string)
		if !ok {
			conn.WriteError(raft.InvalidResponseErr)
			return
		}
		for _, item := range items {
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
			merged = append(merged, item)
		}
	}
	sort.Strings(merged)
	conn.WriteAny(merged)
}

func (s *service) validateTxnClusterID(queue [][]string, db int) (uint64, error) {
	var clusterID uint64
	for _, args := range queue {
		cmdName := strings.ToLower(args[0])
		if raft.IsGlobalCommand(cmdName) || raft.IsDBFanoutCommand(cmdName) {
			return 0, fmt.Errorf("ERR command not allowed in MULTI/EXEC")
		}
		keys, err := raft.LogicalKeysForCommand(cmdName, args)
		if err != nil {
			return 0, err
		}
		id, err := s.router.ResolveClusterID(keys)
		if err != nil {
			return 0, err
		}
		if clusterID == 0 {
			clusterID = id
		} else if clusterID != id {
			return 0, fmt.Errorf(crossSlotErr)
		}
	}
	return clusterID, nil
}
