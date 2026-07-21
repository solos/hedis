package service

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"

	"hedis/internal/auth"
	raft "hedis/internal/raft"
)

func (s *service) handleMulti(conn redcon.Conn) {
	ct, ok := connContext(conn)
	if !ok {
		conn.WriteError("ERR internal error")
		return
	}
	if ct["multi"] == true {
		conn.WriteError("ERR MULTI calls can not be nested")
		return
	}
	ct["multi"] = true
	ct["txn_cmds"] = [][]string{}
	conn.WriteString("OK")
}

func (s *service) handleDiscard(conn redcon.Conn) {
	ct, ok := connContext(conn)
	if !ok {
		conn.WriteError("ERR internal error")
		return
	}
	ct["multi"] = false
	ct["txn_cmds"] = nil
	conn.WriteString("OK")
}

func (s *service) queueTxnCommand(conn redcon.Conn, args []string) {
	ct, _ := connContext(conn)
	queue, _ := ct["txn_cmds"].([][]string)
	ct["txn_cmds"] = append(queue, append([]string(nil), args...))
	conn.WriteString("QUEUED")
}

func (s *service) handleExec(conn redcon.Conn, db int) {
	ct, ok := connContext(conn)
	if !ok {
		conn.WriteError("ERR internal error")
		return
	}
	queue, _ := ct["txn_cmds"].([][]string)
	ct["multi"] = false
	ct["txn_cmds"] = nil

	clusterID, err := s.validateTxnClusterID(queue, db)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if len(queue) > 0 {
		first := queue[0]
		if s.maybeClusterMoved(conn, strings.ToLower(first[0]), first) {
			return
		}
	}
	if len(queue) == 0 {
		conn.WriteArray(0)
		return
	}

	prefixed := make([][]string, len(queue))
	for i, args := range queue {
		cmdArgs := append([]string(nil), args...)
		cmdName := strings.ToLower(cmdArgs[0])
		switch cmdName {
		case "ping", "auth", "select", "nodes", "cluster", "scan", "info", "slowlog", "eval", "evalsha", "script":
		default:
			raft.PrefixCommandKeys(cmdName, cmdArgs, db)
		}
		prefixed[i] = cmdArgs
	}

	payload, err := json.Marshal(prefixed)
	if err != nil {
		conn.WriteError("ERR internal error")
		return
	}
	result, err := raft.ExecuteWrite(s.nh, s.buildRedisCommand(db, clusterID, []string{raft.ExecBatchCommand, string(payload)}))
	raft.WriteExecBatchResults(conn, result, err)
}

func (s *service) dispatchCommand(conn redcon.Conn, db int, args []string, inExec bool) {
	if len(args) == 0 {
		conn.WriteError(ErrWrongNumArgs.Error())
		return
	}
	cmdName := strings.ToLower(args[0])

	if cmdName == "auth" {
		auth.HandleAuth(conn, args)
		return
	}
	if auth.NeedAuth && cmdName != "ping" && !auth.IsAuthed(conn) {
		conn.WriteError("NOAUTH Authentication required.")
		return
	}

	switch cmdName {
	case "monitor":
		if inExec {
			conn.WriteError("ERR MONITOR is not allowed in a transaction")
			return
		}
		s.runMonitor(conn, db)
		return
	case "subscribe", "psubscribe":
		if inExec {
			conn.WriteError("ERR SUBSCRIBE is not allowed in a transaction")
			return
		}
		s.runSubscribe(conn, args)
		return
	}

	clusterID, fanout, routeErr := s.routeClusterID(cmdName, args)
	if routeErr != nil {
		conn.WriteError(routeErr.Error())
		return
	}
	if s.maybeClusterMoved(conn, cmdName, args) {
		return
	}
	if fanout {
		if inExec {
			conn.WriteError("ERR command not allowed in MULTI/EXEC")
			return
		}
		s.handleDBFanout(conn, db, args)
		return
	}

	if cmdName == "flushdb" {
		args = []string{"flushdb", strconv.Itoa(db)}
	} else if cmdName == "dbsize" {
		args = []string{"dbsize", strconv.Itoa(db)}
	} else if cmdName == "randomkey" {
		args = []string{"randomkey", strconv.Itoa(db)}
	}

	switch cmdName {
	case "ping", "auth", "select", "nodes", "cluster", "scan", "info", "slowlog", "eval", "evalsha", "script":
	default:
		raft.PrefixCommandKeys(cmdName, args, db)
	}

	if handler, ok := commandRegistry[cmdName]; ok {
		handler(s.nh, conn, db, s.buildRedisCommand(db, clusterID, args))
		return
	}
	switch cmdName {
	case "info":
		s.handleInfo(conn, args)
	case "config":
		s.handleConfig(conn, args)
	case "time":
		s.handleTime(conn)
	case "client":
		s.handleClient(conn, db, args)
	case "slowlog":
		s.handleSlowlog(conn, args)
	case "publish":
		s.handlePublish(conn, args)
	case "unsubscribe":
		s.handleUnsubscribe(conn, args)
	default:
		conn.WriteError(fmt.Sprintf("ERR unknown command '%s'", cmdName))
	}
}
