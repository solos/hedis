package service

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"

	raft "hedis/internal/raft"
)

func (s *service) configValues() map[string]string {
	clusterEnabled := "no"
	if s.router.NumShards() > 1 {
		clusterEnabled = "yes"
	}
	return map[string]string{
		"databases":          strconv.Itoa(raft.MaxDBCount),
		"maxmemory":          "0",
		"maxmemory-policy":   "noeviction",
		"timeout":            "0",
		"tcp-keepalive":      "300",
		"cluster-enabled":    clusterEnabled,
		"appendonly":         "no",
		"save":               "",
		"hz":                 "10",
		"notify-keyspace-events": "",
	}
}

func matchConfigPattern(pattern, key string) bool {
	if pattern == "*" {
		return true
	}
	matched, err := filepath.Match(strings.ToLower(pattern), strings.ToLower(key))
	return err == nil && matched
}

func (s *service) handleConfig(conn redcon.Conn, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'config' command")
		return
	}
	sub := strings.ToLower(args[1])
	switch sub {
	case "get":
		if len(args) != 3 {
			conn.WriteError("ERR wrong number of arguments for 'config|get' command")
			return
		}
		pattern := args[2]
		values := s.configValues()
		var keys []string
		for key := range values {
			if matchConfigPattern(pattern, key) {
				keys = append(keys, key)
			}
		}
		sortStrings(keys)
		conn.WriteArray(len(keys) * 2)
		for _, key := range keys {
			conn.WriteBulkString(key)
			conn.WriteBulkString(values[key])
		}
	case "set", "rewrite", "resetstat":
		if sub == "set" && len(args) == 4 {
			if err := s.configSet(args[2], args[3]); err != nil {
				conn.WriteError(err.Error())
				return
			}
			conn.WriteString("OK")
			return
		}
		conn.WriteError("ERR CONFIG SET is not supported")
	default:
		conn.WriteError("ERR unknown subcommand or wrong number of arguments for 'CONFIG'. Try CONFIG GET.")
	}
}

func (s *service) handleTime(conn redcon.Conn) {
	now := time.Now()
	sec := strconv.FormatInt(now.Unix(), 10)
	usec := strconv.FormatInt(now.UnixMicro()%1_000_000, 10)
	conn.WriteArray(2)
	conn.WriteBulkString(sec)
	conn.WriteBulkString(usec)
}

func (s *service) configSet(key, value string) error {
	key = strings.ToLower(key)
	switch key {
	case "timeout", "tcp-keepalive", "hz":
		if _, err := strconv.Atoi(value); err != nil {
			return errors.New("ERR CONFIG SET failed")
		}
		return nil
	default:
		return errors.New("ERR Unsupported CONFIG parameter: " + key)
	}
}

func (s *service) handleShutdown(conn redcon.Conn, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'shutdown' command")
		return
	}
	if len(args) == 2 {
		switch strings.ToUpper(args[1]) {
		case "SAVE", "NOSAVE":
		default:
			conn.WriteError("ERR syntax error")
			return
		}
	}
	conn.WriteString("OK")
}

func sortStrings(items []string) {
	for i := 0; i < len(items); i++ {
		for j := i + 1; j < len(items); j++ {
			if items[j] < items[i] {
				items[i], items[j] = items[j], items[i]
			}
		}
	}
}
