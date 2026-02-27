package raft

import (
	"bytes"
	"encoding/gob"
	"reflect"
	"testing"

	dbsm "github.com/lni/dragonboat/v3/statemachine"
)

func TestMemFSM_Snapshot(t *testing.T) {
	// 1. 创建并初始化 FSM
	f := NewLinearizableFSM()
	fsm := f(1, 1).(*linearizableFSM)

	// 写入模拟数据
	fsm.data[0]["key1"] = "value1"
	fsm.bitmap[0]["bit1"] = "some_bitmap_meta"

	// 2. 保存快照到 Buffer
	buf := new(bytes.Buffer)
	if err := fsm.SaveSnapshot(nil, buf, nil, nil); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	// 3. 创建空的新 FSM 并恢复
	fsmNew := f(1, 2).(*linearizableFSM)
	if err := fsmNew.RecoverFromSnapshot(buf, nil, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot failed: %v", err)
	}

	// 4. 验证数据一致性
	if !reflect.DeepEqual(fsm.data[0]["key1"], fsmNew.data[0]["key1"]) {
		t.Errorf("Data mismatch after snapshot recovery. Got %v", fsmNew.data[0]["key1"])
	}

	if fsmNew.data[0]["key1"] != "value1" {
		t.Errorf("Value mismatch, expected 'value1'")
	}
}

func TestMemFSM_Update(t *testing.T) {
	f := NewLinearizableFSM()
	fsm := f(1, 1).(*linearizableFSM)

	// 模拟 Redis SET 命令
	cmd := RedisCommand{
		DB:   0,
		Args: []string{"set", "name", "hedis"},
	}
	var buf bytes.Buffer
	gob.NewEncoder(&buf).Encode(cmd)
	data := buf.Bytes()

	entries := []dbsm.Entry{
		{Index: 1, Cmd: data},
	}

	// 执行更新
	results, err := fsm.Update(entries)
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	if results[0].Result.Value != ResultCodeSuccess {
		t.Errorf("Expected Success ResultCode, got %d", results[0].Result.Value)
	}

	// 验证查找
	res, _ := fsm.Lookup(RedisCommand{DB: 0, Args: []string{"get", "name"}})
	resp := res.(RedisResponse)
	if resp.Response.(string) != "hedis" {
		t.Errorf("Lookup failed to return correct value")
	}
}
