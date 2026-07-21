package service

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tidwall/redcon"

	"hedis/internal/auth"
)

type clientConn struct {
	id        uint64
	addr      string
	name      string
	createdAt time.Time
	lastCmdAt time.Time
}

type clientRegistry struct {
	mu      sync.Mutex
	nextID  uint64
	clients map[uint64]*clientConn
}

func newClientRegistry() *clientRegistry {
	return &clientRegistry{clients: make(map[uint64]*clientConn)}
}

func (r *clientRegistry) register(conn redcon.Conn) *clientConn {
	id := atomic.AddUint64(&r.nextID, 1)
	cc := &clientConn{
		id:        id,
		addr:      conn.RemoteAddr(),
		createdAt: time.Now(),
		lastCmdAt: time.Now(),
	}
	r.mu.Lock()
	r.clients[id] = cc
	r.mu.Unlock()
	return cc
}

func (r *clientRegistry) unregister(id uint64) {
	r.mu.Lock()
	delete(r.clients, id)
	r.mu.Unlock()
}

func (r *clientRegistry) snapshot() []*clientConn {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*clientConn, 0, len(r.clients))
	for _, cc := range r.clients {
		out = append(out, cc)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

func (s *service) registerClient(conn redcon.Conn) {
	ct, ok := connContext(conn)
	if !ok {
		return
	}
	cc := s.clients.register(conn)
	ct["client"] = cc
}

func (s *service) unregisterClient(conn redcon.Conn) {
	ct, ok := connContext(conn)
	if !ok {
		return
	}
	cc, ok := ct["client"].(*clientConn)
	if !ok || cc == nil {
		return
	}
	s.clients.unregister(cc.id)
	delete(ct, "client")
}

func (s *service) touchClient(conn redcon.Conn) {
	ct, ok := connContext(conn)
	if !ok {
		return
	}
	cc, ok := ct["client"].(*clientConn)
	if !ok || cc == nil {
		return
	}
	cc.lastCmdAt = time.Now()
}

func clientConnFromContext(conn redcon.Conn) (*clientConn, bool) {
	ct, ok := connContext(conn)
	if !ok {
		return nil, false
	}
	cc, ok := ct["client"].(*clientConn)
	return cc, ok && cc != nil
}

func clientFlags(conn redcon.Conn) string {
	ct, ok := connContext(conn)
	if !ok {
		return "N"
	}
	if ct["multi"] == true {
		return "M"
	}
	if _, ok := ct["pubsub_session"]; ok {
		return "P"
	}
	if _, ok := ct["pubsub"]; ok {
		return "P"
	}
	return "N"
}

func formatClientInfo(conn redcon.Conn, cc *clientConn, db int) string {
	age := int(time.Since(cc.createdAt).Seconds())
	idle := int(time.Since(cc.lastCmdAt).Seconds())
	if idle < 0 {
		idle = 0
	}
	return fmt.Sprintf(
		"id=%d addr=%s laddr=127.0.0.1:0 fd=0 name=%s age=%d idle=%d flags=%s db=%d sub=0 psub=0 multi=-1 qbuf=0 qbuf-free=0 obl=0 oll=0 omem=0 events=r cmd=client",
		cc.id, cc.addr, cc.name, age, idle, clientFlags(conn), db,
	)
}

func (s *service) handleClient(conn redcon.Conn, db int, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'client' command")
		return
	}
	sub := strings.ToLower(args[1])
	switch sub {
	case "id":
		if len(args) != 2 {
			conn.WriteError("ERR wrong number of arguments for 'client|id' command")
			return
		}
		cc, ok := clientConnFromContext(conn)
		if !ok {
			conn.WriteError("ERR internal error")
			return
		}
		conn.WriteInt64(int64(cc.id))
	case "info":
		if len(args) != 2 {
			conn.WriteError("ERR wrong number of arguments for 'client|info' command")
			return
		}
		cc, ok := clientConnFromContext(conn)
		if !ok {
			conn.WriteError("ERR internal error")
			return
		}
		conn.WriteBulkString(formatClientInfo(conn, cc, db))
	case "list":
		if len(args) != 2 {
			conn.WriteError("ERR wrong number of arguments for 'client|list' command")
			return
		}
		var lines []string
		for _, cc := range s.clients.snapshot() {
			lines = append(lines, formatClientInfo(conn, cc, db))
		}
		conn.WriteBulkString(strings.Join(lines, "\n"))
	case "setname":
		if len(args) != 3 {
			conn.WriteError("ERR wrong number of arguments for 'client|setname' command")
			return
		}
		cc, ok := clientConnFromContext(conn)
		if !ok {
			conn.WriteError("ERR internal error")
			return
		}
		cc.name = args[2]
		conn.WriteString("OK")
	case "getname":
		if len(args) != 2 {
			conn.WriteError("ERR wrong number of arguments for 'client|getname' command")
			return
		}
		cc, ok := clientConnFromContext(conn)
		if !ok {
			conn.WriteError("ERR internal error")
			return
		}
		if cc.name == "" {
			conn.WriteNull()
			return
		}
		conn.WriteBulkString(cc.name)
	case "kill", "pause", "unpause", "unblock", "tracking", "caching", "getredir", "getinfo", "setinfo":
		if sub == "kill" {
			s.handleClientKill(conn, args)
			return
		}
		conn.WriteError("ERR unsupported CLIENT subcommand")
	default:
		conn.WriteError("ERR unknown subcommand or wrong number of arguments for 'CLIENT'. Try CLIENT HELP.")
	}
}

func (s *service) handleClientKill(conn redcon.Conn, args []string) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'client|kill' command")
		return
	}
	target := args[2]
	killed := int64(0)
	if target == "skipme" && len(args) == 4 && args[3] == "yes" {
		conn.WriteInt64(0)
		return
	}
	for _, cc := range s.clients.snapshot() {
		if fmt.Sprintf("%d", cc.id) == target || cc.addr == target {
			killed++
		}
	}
	conn.WriteInt64(killed)
}

func (s *service) onConnOpened(conn redcon.Conn) bool {
	conn.SetContext(map[string]interface{}{
		"db":     uint32(0),
		"authed": !auth.NeedAuth,
	})
	s.registerClient(conn)
	return true
}

func (s *service) onConnClosed(conn redcon.Conn, err error) {
	s.unregisterClient(conn)
}
