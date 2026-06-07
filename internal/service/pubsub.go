package service

import (
	"fmt"
	"strings"
	"sync"

	"github.com/tidwall/redcon"
)

type pubSubClient struct {
	session  *pubSubSession
	channels map[string]struct{}
}

type pubSubSession struct {
	s      *service
	dconn  redcon.DetachedConn
	client *pubSubClient
	mu     sync.Mutex
}

type pubSubMessage struct {
	kind    string
	channel string
	payload string
	count   int
}

type pubSubHub struct {
	mu       sync.RWMutex
	channels map[string]map[*pubSubClient]struct{}
}

func newPubSubHub() *pubSubHub {
	return &pubSubHub{channels: make(map[string]map[*pubSubClient]struct{})}
}

func (h *pubSubHub) subscribe(client *pubSubClient, channel string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.channels[channel] == nil {
		h.channels[channel] = make(map[*pubSubClient]struct{})
	}
	h.channels[channel][client] = struct{}{}
	client.channels[channel] = struct{}{}
	return len(client.channels)
}

func (h *pubSubHub) unsubscribe(client *pubSubClient, channel string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if subs, ok := h.channels[channel]; ok {
		delete(subs, client)
		if len(subs) == 0 {
			delete(h.channels, channel)
		}
	}
	delete(client.channels, channel)
	return len(client.channels)
}

func (h *pubSubHub) unsubscribeAll(client *pubSubClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for channel := range client.channels {
		if subs, ok := h.channels[channel]; ok {
			delete(subs, client)
			if len(subs) == 0 {
				delete(h.channels, channel)
			}
		}
	}
	client.channels = make(map[string]struct{})
}

func (h *pubSubHub) publish(channel, message string) int {
	h.mu.RLock()
	subs := h.channels[channel]
	clients := make([]*pubSubClient, 0, len(subs))
	for client := range subs {
		clients = append(clients, client)
	}
	h.mu.RUnlock()

	n := 0
	msg := pubSubMessage{kind: "message", channel: channel, payload: message}
	for _, client := range clients {
		if client.session == nil {
			continue
		}
		client.session.push(msg)
		n++
	}
	return n
}

func writePubSubPush(conn redcon.Conn, msg pubSubMessage) {
	conn.WriteArray(3)
	conn.WriteBulkString(msg.kind)
	conn.WriteBulkString(msg.channel)
	if msg.kind == "subscribe" || msg.kind == "unsubscribe" {
		conn.WriteInt(msg.count)
		return
	}
	conn.WriteBulkString(msg.payload)
}

func (sess *pubSubSession) push(msg pubSubMessage) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	writePubSubPush(sess.dconn, msg)
	sess.dconn.Flush()
}

func (sess *pubSubSession) writeError(msg string) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.dconn.WriteError(msg)
	sess.dconn.Flush()
}

func commandArgs(cmd redcon.Command) []string {
	args := make([]string, len(cmd.Args))
	for i, arg := range cmd.Args {
		args[i] = string(arg)
	}
	return args
}

func (s *service) getOrStartPubSubSession(conn redcon.Conn) *pubSubSession {
	ct, ok := connContext(conn)
	if !ok {
		return nil
	}
	if existing, ok := ct["pubsub_session"].(*pubSubSession); ok {
		return existing
	}

	dconn := conn.Detach()
	client := &pubSubClient{channels: make(map[string]struct{})}
	sess := &pubSubSession{
		s:      s,
		dconn:  dconn,
		client: client,
	}
	client.session = sess
	ct["pubsub"] = client
	ct["pubsub_session"] = sess

	go sess.run(conn)
	return sess
}

func (s *service) runSubscribe(conn redcon.Conn, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'subscribe' command")
		return
	}

	sess := s.getOrStartPubSubSession(conn)
	if sess == nil {
		conn.WriteError("ERR internal error")
		return
	}

	for _, channel := range args[1:] {
		count := s.pubsub.subscribe(sess.client, channel)
		sess.push(pubSubMessage{kind: "subscribe", channel: channel, count: count})
	}
}

func (sess *pubSubSession) subscribeChannels(channels []string) {
	for _, channel := range channels {
		count := sess.s.pubsub.subscribe(sess.client, channel)
		sess.push(pubSubMessage{kind: "subscribe", channel: channel, count: count})
	}
}

func (sess *pubSubSession) unsubscribeChannels(args []string) {
	if len(args) == 1 {
		channels := make([]string, 0, len(sess.client.channels))
		for ch := range sess.client.channels {
			channels = append(channels, ch)
		}
		for _, channel := range channels {
			count := sess.s.pubsub.unsubscribe(sess.client, channel)
			sess.push(pubSubMessage{kind: "unsubscribe", channel: channel, count: count})
		}
		return
	}
	for _, channel := range args[1:] {
		count := sess.s.pubsub.unsubscribe(sess.client, channel)
		sess.push(pubSubMessage{kind: "unsubscribe", channel: channel, count: count})
	}
}

func (sess *pubSubSession) handlePing(args []string) {
	var msg string
	switch len(args) {
	case 1:
	case 2:
		msg = args[1]
	default:
		sess.writeError("ERR wrong number of arguments for 'ping' command")
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.dconn.WriteArray(2)
	sess.dconn.WriteBulkString("pong")
	sess.dconn.WriteBulkString(msg)
	sess.dconn.Flush()
}

func (sess *pubSubSession) run(conn redcon.Conn) {
	defer func() {
		if ct, ok := connContext(conn); ok {
			delete(ct, "pubsub")
			delete(ct, "pubsub_session")
		}
		sess.s.pubsub.unsubscribeAll(sess.client)
		sess.dconn.Close()
	}()

	for {
		cmd, err := sess.dconn.ReadCommand()
		if err != nil {
			return
		}
		args := commandArgs(cmd)
		if len(args) == 0 {
			continue
		}

		switch strings.ToLower(args[0]) {
		case "subscribe", "psubscribe":
			if len(args) < 2 {
				sess.writeError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", args[0]))
				continue
			}
			if strings.ToLower(args[0]) == "psubscribe" {
				sess.writeError("ERR unknown command 'psubscribe'")
				continue
			}
			sess.subscribeChannels(args[1:])
		case "unsubscribe", "punsubscribe":
			if strings.ToLower(args[0]) == "punsubscribe" {
				sess.writeError("ERR unknown command 'punsubscribe'")
				continue
			}
			sess.unsubscribeChannels(args)
		case "ping":
			sess.handlePing(args)
		case "quit":
			sess.mu.Lock()
			sess.dconn.WriteString("OK")
			sess.dconn.Flush()
			sess.mu.Unlock()
			return
		default:
			sess.writeError(pubSubModeError(args[0]))
		}
	}
}

func (s *service) handleUnsubscribe(conn redcon.Conn, args []string) {
	ct, ok := connContext(conn)
	if !ok {
		conn.WriteError("ERR not subscribed")
		return
	}
	if sess, ok := ct["pubsub_session"].(*pubSubSession); ok {
		sess.unsubscribeChannels(args)
		return
	}
	conn.WriteError("ERR not subscribed")
}

func (s *service) handlePublish(conn redcon.Conn, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'publish' command")
		return
	}
	n := s.pubsub.publish(args[1], args[2])
	conn.WriteInt(n)
}

func connContext(conn redcon.Conn) (map[string]interface{}, bool) {
	ct, ok := conn.Context().(map[string]interface{})
	return ct, ok
}

func isPubSubCommand(cmd string) bool {
	switch strings.ToLower(cmd) {
	case "subscribe", "unsubscribe", "publish", "psubscribe", "punsubscribe":
		return true
	default:
		return false
	}
}

func pubSubModeError(cmd string) string {
	return fmt.Sprintf("ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT allowed in subscribed state, got %s", cmd)
}
