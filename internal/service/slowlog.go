package service

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/redcon"
)

const (
	slowLogMaxLen    = 128
	slowLogThreshold = 10 * time.Millisecond
)

type slowLogEntry struct {
	id        int64
	timestamp int64
	duration  int64
	args      []string
	addr      string
}

type slowLog struct {
	mu      sync.Mutex
	nextID  int64
	entries []slowLogEntry
}

var globalSlowLog = &slowLog{}

func (l *slowLog) add(args []string, addr string, elapsed time.Duration) {
	if elapsed < slowLogThreshold {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextID++
	entry := slowLogEntry{
		id:        l.nextID,
		timestamp: time.Now().Unix(),
		duration:  elapsed.Microseconds(),
		args:      append([]string(nil), args...),
		addr:      addr,
	}
	l.entries = append(l.entries, entry)
	if len(l.entries) > slowLogMaxLen {
		l.entries = l.entries[len(l.entries)-slowLogMaxLen:]
	}
}

func (l *slowLog) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

func (l *slowLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = nil
}

func (l *slowLog) get(count int) []slowLogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	if count <= 0 || count > len(l.entries) {
		count = len(l.entries)
	}
	start := len(l.entries) - count
	out := make([]slowLogEntry, count)
	copy(out, l.entries[start:])
	return out
}

func (s *service) recordSlowLog(args []string, addr string, elapsed time.Duration) {
	globalSlowLog.add(args, addr, elapsed)
}

func (s *service) handleSlowlog(conn redcon.Conn, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'slowlog' command")
		return
	}
	switch strings.ToLower(args[1]) {
	case "get":
		count := 10
		if len(args) == 3 {
			n, err := strconv.Atoi(args[2])
			if err != nil || n < 0 {
				conn.WriteError("ERR value is not an integer or out of range")
				return
			}
			count = n
		} else if len(args) > 3 {
			conn.WriteError("ERR wrong number of arguments for 'slowlog get' command")
			return
		}
		entries := globalSlowLog.get(count)
		conn.WriteArray(len(entries))
		for _, e := range entries {
			conn.WriteArray(6)
			conn.WriteInt64(e.id)
			conn.WriteInt64(e.timestamp)
			conn.WriteInt64(e.duration)
			conn.WriteArray(len(e.args))
			for _, arg := range e.args {
				conn.WriteBulkString(arg)
			}
			conn.WriteBulkString(e.addr)
			conn.WriteNull()
		}
	case "len":
		conn.WriteInt(globalSlowLog.len())
	case "reset":
		globalSlowLog.reset()
		conn.WriteString("OK")
	default:
		conn.WriteError("ERR unknown subcommand or wrong number of arguments for 'slowlog'. Try SLOWLOG HELP.")
	}
}
