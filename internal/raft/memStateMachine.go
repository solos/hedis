package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"strings"

	dbsm "github.com/lni/dragonboat/v3/statemachine"
)

// 修改: 注册 gob 类型以便序列化
func init() {
	gob.Register(Entry{})
}

// ... (省略 NewLinearizableFSM, Update, Lookup)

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