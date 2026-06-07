package service

import (
	"fmt"
	"net"
	"strings"

	"github.com/tidwall/redcon"

	raft "hedis/internal/raft"
)

func writeClusterMoved(conn redcon.Conn, slot int, addr string) {
	conn.WriteError(fmt.Sprintf("MOVED %d %s", slot, addr))
}

func normalizeRedisAddr(addr string) (host, port string, ok bool) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", "", false
	}
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", "", false
	}
	if h == "" || h == "0.0.0.0" || h == "[::]" || h == "::" {
		h = "127.0.0.1"
	}
	return h, p, true
}

func redisAddrsEqual(a, b string) bool {
	ah, ap, aok := normalizeRedisAddr(a)
	bh, bp, bok := normalizeRedisAddr(b)
	if !aok || !bok {
		return strings.TrimSpace(a) == strings.TrimSpace(b)
	}
	return ah == bh && ap == bp
}

func connectionLocalAddr(conn redcon.Conn) string {
	if conn == nil {
		return ""
	}
	nc := conn.NetConn()
	if nc == nil {
		return ""
	}
	la := nc.LocalAddr()
	if la == nil {
		return ""
	}
	return la.String()
}

func (s *service) clusterRedirectTarget(localAddr, cmdName string, args []string) (slot int, targetAddr string, redirect bool) {
	if s.router == nil || s.router.NumShards() <= 1 {
		return 0, "", false
	}
	if raft.IsGlobalCommand(cmdName) || raft.IsDBFanoutCommand(cmdName) {
		return 0, "", false
	}

	keys, err := raft.LogicalKeysForCommand(cmdName, args)
	if err != nil || len(keys) == 0 {
		return 0, "", false
	}

	slot = raft.KeySlot(keys[0])
	shard, err := s.router.SlotShard(slot)
	if err != nil {
		return 0, "", false
	}

	targetAddr = s.router.ShardAdvertiseAddr(shard.Index)
	if localAddr == "" || redisAddrsEqual(localAddr, targetAddr) {
		return slot, targetAddr, false
	}
	return slot, targetAddr, true
}

func (s *service) maybeClusterMoved(conn redcon.Conn, cmdName string, args []string) bool {
	slot, targetAddr, redirect := s.clusterRedirectTarget(connectionLocalAddr(conn), cmdName, args)
	if !redirect {
		return false
	}
	writeClusterMoved(conn, slot, targetAddr)
	return true
}
