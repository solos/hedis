package raft

import (
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
)

func TestExecBatchRunsWriteCommands(t *testing.T) {
	bitdb := &sync.Map{}
	kvdb, err := createDB(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("createDB: %v", err)
	}
	defer kvdb.close()

	dkv := &DiskKV{bitdb: bitdb}
	key := GenKey("a", 0)
	payload, err := json.Marshal([][]string{
		{"set", key, "10"},
		{"incr", key},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	resp, err := dkv.execBatch(bitdb, kvdb, []string{execBatchCommand, string(payload)})
	if err != nil {
		t.Fatalf("execBatch: %v", err)
	}
	data, ok := resp.Response.([]byte)
	if !ok {
		t.Fatalf("response type = %T", resp.Response)
	}
	var items []execBatchItem
	if err := json.Unmarshal(data, &items); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("items = %d", len(items))
	}
	if !items[0].OK || items[1].Int64 == nil || *items[1].Int64 != 11 {
		t.Fatalf("items = %#v", items)
	}
}
