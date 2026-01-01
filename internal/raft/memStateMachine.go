package raft

import (
	"bytes"
	"encoding/gob"
	"io"
	"strings"

	dbsm "github.com/lni/dragonboat/v3/statemachine"
)

// 修改: 注册 gob 类型以便序列化
func init() {
	gob.Register(Entry{})
}

type Entry struct {
	Key string
	Val string
}

type linearizableFSM struct {
	clusterID uint64
	vnodeID   uint64
	data      []map[string]string
	bitmap    []map[string]string
}

func NewLinearizableFSM() dbsm.CreateConcurrentStateMachineFunc {
	return func(clusterID, vnodeID uint64) dbsm.IConcurrentStateMachine {
		data := make([]map[string]string, 256)
		for i := 0; i < 256; i++ {
			data[i] = make(map[string]string)
		}
		bitmap := make([]map[string]string, 256)
		for i := 0; i < 256; i++ {
			bitmap[i] = make(map[string]string)
		}
		return &linearizableFSM{
			clusterID: clusterID,
			vnodeID:   vnodeID,
			data:      data,
			bitmap:    bitmap,
		}
	}
}

func (fsm *linearizableFSM) Update(entries []dbsm.Entry) ([]dbsm.Entry, error) {
	for i, ent := range entries {
		var cmd RedisCommand
		gob.NewDecoder(bytes.NewReader(ent.Cmd)).Decode(&cmd)
		
		if strings.ToLower(cmd.Args[0]) == "set" {
			fsm.data[cmd.DB][cmd.Args[1]] = cmd.Args[2]
			entries[i].Result = dbsm.Result{Value: uint64(ResultCodeSuccess)}
		}
	}
	return entries, nil
}

func (fsm *linearizableFSM) Lookup(e interface{}) (interface{}, error) {
	com := e.(RedisCommand)
	if val, ok := fsm.data[com.DB][com.Args[1]]; ok {
		return RedisResponse{Response: val}, nil
	}
	return RedisResponse{Code: 1}, nil
}



// 修改: 实现快照保存
func (fsm *linearizableFSM) SaveSnapshot(ctx interface{}, w io.Writer, sfc dbsm.ISnapshotFileCollection, stopc <-chan struct{}) (err error) {
	enc := gob.NewEncoder(w)
	if err := enc.Encode(fsm.data); err != nil {
		return err
	}
	if err := enc.Encode(fsm.bitmap); err != nil {
		return err
	}
	return nil
}

// 修改: 实现快照恢复
func (fsm *linearizableFSM) RecoverFromSnapshot(r io.Reader, sfc []dbsm.SnapshotFile, stopc <-chan struct{}) (err error) {
	dec := gob.NewDecoder(r)
	if err := dec.Decode(&fsm.data); err != nil {
		return err
	}
	if err := dec.Decode(&fsm.bitmap); err != nil {
		return err
	}
	return nil
}

func (fsm *linearizableFSM) Close() error { return nil }
func (fsm *linearizableFSM) PrepareSnapshot() (interface{}, error) { return nil, nil }


