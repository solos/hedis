package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/tidwall/redcon"
)

const execBatchCommand = "_execbatch"

// ExecBatchCommand is the internal Raft command used to run MULTI/EXEC atomically.
const ExecBatchCommand = execBatchCommand

type execBatchItem struct {
	Err     string        `json:"err,omitempty"`
	OK      bool          `json:"ok,omitempty"`
	Null    bool          `json:"null,omitempty"`
	Bulk    string        `json:"bulk,omitempty"`
	Int64   *int64        `json:"int64,omitempty"`
	Int     *int          `json:"int,omitempty"`
	Strings []string      `json:"strings,omitempty"`
	IFaces  []interface{} `json:"ifaces,omitempty"`
}

func responseToExecBatchItem(cmdName string, resp RedisResponse, err error) execBatchItem {
	if err != nil {
		return execBatchItem{Err: err.Error()}
	}
	if resp.Response == nil {
		switch cmdName {
		case "set":
			return execBatchItem{Null: true}
		default:
			return execBatchItem{Null: true}
		}
	}
	switch v := resp.Response.(type) {
	case []byte:
		if len(v) == 0 {
			return execBatchItem{Null: true}
		}
		if string(v) == "OK" {
			return execBatchItem{OK: true}
		}
		return execBatchItem{Bulk: string(v)}
	case int64:
		n := v
		return execBatchItem{Int64: &n}
	case int:
		n := v
		return execBatchItem{Int: &n}
	case float64:
		n := int64(v)
		return execBatchItem{Int64: &n}
	case string:
		return execBatchItem{Bulk: v}
	case []string:
		return execBatchItem{Strings: append([]string(nil), v...)}
	case []interface{}:
		return execBatchItem{IFaces: normalizeExecIFaces(v)}
	default:
		return execBatchItem{Err: InvalidResponseErr}
	}
}

func normalizeExecIFaces(v []interface{}) []interface{} {
	out := make([]interface{}, len(v))
	for i, item := range v {
		if b, ok := item.([]byte); ok {
			out[i] = string(b)
			continue
		}
		out[i] = item
	}
	return out
}

func writeExecBatchItem(conn redcon.Conn, item execBatchItem) {
	if item.Err != "" {
		conn.WriteError(item.Err)
		return
	}
	if item.OK {
		conn.WriteString("OK")
		return
	}
	if item.Null {
		conn.WriteNull()
		return
	}
	if item.Int64 != nil {
		conn.WriteInt64(*item.Int64)
		return
	}
	if item.Int != nil {
		conn.WriteInt(*item.Int)
		return
	}
	if item.Strings != nil {
		conn.WriteArray(len(item.Strings))
		for _, s := range item.Strings {
			conn.WriteBulkString(s)
		}
		return
	}
	if item.IFaces != nil {
		conn.WriteArray(len(item.IFaces))
		for _, v := range item.IFaces {
			switch x := v.(type) {
			case nil:
				conn.WriteNull()
			case string:
				conn.WriteBulkString(x)
			case float64:
				conn.WriteInt64(int64(x))
			default:
				conn.WriteAny(v)
			}
		}
		return
	}
	conn.WriteBulkString(item.Bulk)
}

func (d *DiskKV) runExecBatchCommand(bitdb *sync.Map, kvdb *pebbledb, args []string) execBatchItem {
	if len(args) == 0 {
		return execBatchItem{Err: "ERR empty command"}
	}
	cmdName := strings.ToLower(args[0])
	if handler, ok := writeHandlers[cmdName]; ok {
		resp, err := handler(bitdb, kvdb, args)
		if err == nil && (cmdName == "zadd" || cmdName == "zincrby") && len(args) >= 2 {
			NotifyBZPopWaiters(args[1])
		}
		return responseToExecBatchItem(cmdName, resp, err)
	}
	if handler, ok := readHandlers[cmdName]; ok {
		resp, err := handler(d, args)
		return responseToExecBatchItem(cmdName, resp, err)
	}
	return execBatchItem{Err: fmt.Sprintf("ERR unknown command '%s'", cmdName)}
}

func (d *DiskKV) execBatch(bitdb *sync.Map, kvdb *pebbledb, args []string) (RedisResponse, error) {
	resp := RedisResponse{}
	if len(args) != 2 {
		return resp, errors.New("ERR wrong number of arguments for '_execbatch' command")
	}
	var queue [][]string
	if err := json.Unmarshal([]byte(args[1]), &queue); err != nil {
		return resp, errors.New("ERR invalid exec batch payload")
	}
	items := make([]execBatchItem, len(queue))
	for i, cmdArgs := range queue {
		items[i] = d.runExecBatchCommand(bitdb, kvdb, cmdArgs)
	}
	data, err := json.Marshal(items)
	if err != nil {
		return resp, err
	}
	resp.Response = data
	return resp, nil
}

func WriteExecBatchResults(conn redcon.Conn, result RedisResponse, err error) {
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	data, ok := result.Response.([]byte)
	if !ok {
		conn.WriteError(InvalidResponseErr)
		return
	}
	var items []execBatchItem
	if err := json.Unmarshal(data, &items); err != nil {
		conn.WriteError(InvalidResponseErr)
		return
	}
	conn.WriteArray(len(items))
	for _, item := range items {
		writeExecBatchItem(conn, item)
	}
}
