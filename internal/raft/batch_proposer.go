package raft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/lni/dragonboat/v3"

	pb "hedis/internal/proto/types"
)

const batchProposeCommand = "_batchpropose"

// batchProposeCmd is the JSON payload embedded in a single Raft log entry.
// It carries multiple client commands so they are applied atomically.
type batchProposeCmd struct {
	Commands []batchCmdEntry `json:"c"`
}

type batchCmdEntry struct {
	DB   int      `json:"d"`
	Args []string `json:"a"`
}

// batchCmdResult is the per-command result returned by the state machine
// after executing a batch.
type batchCmdResult struct {
	OK   bool   `json:"ok"`
	Err  string `json:"e,omitempty"`
	Data []byte `json:"d,omitempty"`
}

// pendingWrite represents a single write request waiting to be batched.
type pendingWrite struct {
	db   int
	args []string
	ch   chan batchWriteResult
}

type batchWriteResult struct {
	resp RedisResponse
	err  error
}

// BatchProposer collects concurrent write requests and flushes them as a
// single Raft proposal, amortising the consensus cost across many commands.
type BatchProposer struct {
	nh        *dragonboat.NodeHost
	clusterID uint64
	submitCh  chan pendingWrite
	stopCh    chan struct{}
	stopOnce  sync.Once
}

var (
	globalBatchProposer *BatchProposer
	batchProposerMu     sync.RWMutex
)

// NewBatchProposer creates and starts a batch proposer for the given cluster.
func NewBatchProposer(nh *dragonboat.NodeHost, clusterID uint64) *BatchProposer {
	bp := &BatchProposer{
		nh:        nh,
		clusterID: clusterID,
		submitCh:  make(chan pendingWrite, 4096),
		stopCh:    make(chan struct{}),
	}
	go bp.run()

	batchProposerMu.Lock()
	globalBatchProposer = bp
	batchProposerMu.Unlock()

	return bp
}

func getBatchProposer() *BatchProposer {
	batchProposerMu.RLock()
	bp := globalBatchProposer
	batchProposerMu.RUnlock()
	return bp
}

// Stop shuts down the batch proposer goroutine.
func (bp *BatchProposer) Stop() {
	bp.stopOnce.Do(func() { close(bp.stopCh) })
}

// Submit enqueues a write command and blocks until the batch containing it
// has been applied by the Raft state machine.
func (bp *BatchProposer) Submit(db int, args []string) (RedisResponse, error) {
	pw := pendingWrite{
		db:   db,
		args: args,
		ch:   make(chan batchWriteResult, 1),
	}
	select {
	case bp.submitCh <- pw:
	case <-bp.stopCh:
		return RedisResponse{}, errors.New("batch proposer stopped")
	}
	result := <-pw.ch
	return result.resp, result.err
}

// run is the main loop: wait for the first command, then drain as many
// pending commands as possible within a short window before flushing.
func (bp *BatchProposer) run() {
	var batch []pendingWrite
	for {
		select {
		case <-bp.stopCh:
			return
		case pw := <-bp.submitCh:
			batch = append(batch[:0], pw)
			batch = bp.drain(batch)
			bp.flush(batch)
		}
	}
}

// drain collects additional pending writes up to maxBatchSize or until a
// short timeout expires, whichever comes first.
func (bp *BatchProposer) drain(batch []pendingWrite) []pendingWrite {
	const maxBatchSize = 128
	deadline := time.After(2 * time.Millisecond)
	for len(batch) < maxBatchSize {
		select {
		case pw := <-bp.submitCh:
			batch = append(batch, pw)
		case <-deadline:
			return batch
		case <-bp.stopCh:
			return batch
		}
	}
	return batch
}

// flush proposes the entire batch as a single Raft log entry and distributes
// the per-command results back to the waiting callers.
func (bp *BatchProposer) flush(batch []pendingWrite) {
	if len(batch) == 0 {
		return
	}

	// Fast path: single command – use the normal (non-batch) Raft path to
	// avoid the JSON overhead.
	if len(batch) == 1 {
		bp.flushSingle(batch[0])
		return
	}

	cmds := make([]batchCmdEntry, len(batch))
	for i, pw := range batch {
		cmds[i] = batchCmdEntry{DB: pw.db, Args: pw.args}
	}
	bc := batchProposeCmd{Commands: cmds}
	payload, err := json.Marshal(bc)
	if err != nil {
		bp.failBatch(batch, err)
		return
	}

	pbcmd := &pb.RedisCommand{
		Db:   int32(batch[0].db),
		Args: []string{batchProposeCommand, string(payload)},
	}
	data, err := proto.Marshal(pbcmd)
	if err != nil {
		bp.failBatch(batch, err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	session := bp.nh.GetNoOPSession(bp.clusterID)
	result, err := bp.nh.SyncPropose(ctx, session, data)
	cancel()

	if err != nil {
		bp.failBatch(batch, err)
		return
	}

	if result.Value == ResultCodeSuccess {
		var results []batchCmdResult
		if jsonErr := json.Unmarshal(result.Data, &results); jsonErr != nil || len(results) != len(batch) {
			bp.failBatch(batch, errors.New("invalid batch result from state machine"))
			return
		}
		for i, pw := range batch {
			r := results[i]
			if r.OK {
				var resp interface{}
				if len(r.Data) > 0 {
					resp = r.Data
				}
				pw.ch <- batchWriteResult{resp: RedisResponse{Response: resp}}
			} else {
				msg := r.Err
				if msg == "" {
					msg = "command failed"
				}
				pw.ch <- batchWriteResult{err: errors.New(msg)}
			}
		}
	} else {
		msg := string(result.Data)
		if msg == "" {
			msg = "batch propose failed"
		}
		bp.failBatch(batch, errors.New(msg))
	}
}

// flushSingle proposes a single command via the standard Raft path.
func (bp *BatchProposer) flushSingle(pw pendingWrite) {
	pbcmd := &pb.RedisCommand{
		Db:   int32(pw.db),
		Args: pw.args,
	}
	data, err := proto.Marshal(pbcmd)
	if err != nil {
		pw.ch <- batchWriteResult{err: err}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	session := bp.nh.GetNoOPSession(bp.clusterID)
	result, err := bp.nh.SyncPropose(ctx, session, data)
	cancel()

	if err != nil {
		pw.ch <- batchWriteResult{err: err}
		return
	}

	if result.Value == ResultCodeSuccess {
		var resp interface{}
		if len(result.Data) > 0 {
			resp = result.Data
		}
		pw.ch <- batchWriteResult{resp: RedisResponse{Response: resp}}
	} else {
		msg := string(result.Data)
		if msg == "" {
			msg = "command failed"
		}
		pw.ch <- batchWriteResult{err: errors.New(msg)}
	}
}

func (bp *BatchProposer) failBatch(batch []pendingWrite, err error) {
	for _, pw := range batch {
		pw.ch <- batchWriteResult{err: err}
	}
}

// executeBatchPropose runs all commands inside a batch proposal and returns
// the aggregated JSON result. Called from DiskKV.Update().
func executeBatchPropose(bitdb *sync.Map, kvdb *pebbledb, args []string) ([]byte, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR invalid batch propose payload")
	}
	var bc batchProposeCmd
	if err := json.Unmarshal([]byte(args[1]), &bc); err != nil {
		return nil, errors.New("ERR invalid batch propose payload")
	}

	results := make([]batchCmdResult, len(bc.Commands))
	for i, cmd := range bc.Commands {
		cmdName := strings.ToLower(cmd.Args[0])
		if handler, ok := writeHandlers[cmdName]; ok {
			resp, err := handler(bitdb, kvdb, cmd.Args)
			if err != nil {
				results[i] = batchCmdResult{Err: err.Error()}
			} else {
				if cmdName == "zadd" || cmdName == "zincrby" {
					if len(cmd.Args) >= 2 {
						NotifyBZPopWaiters(cmd.Args[1])
					}
				}
				results[i] = batchCmdResult{OK: true, Data: encodeBatchResponseValue(resp)}
			}
		} else {
			results[i] = batchCmdResult{Err: "ERR unknown write command '" + cmdName + "'"}
		}
	}

	return json.Marshal(results)
}

func encodeBatchResponseValue(resp RedisResponse) []byte {
	if resp.Response == nil {
		return nil
	}
	switch v := resp.Response.(type) {
	case []byte:
		return v
	case int64:
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v))
		return b
	case int:
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v))
		return b
	case string:
		return []byte(v)
	default:
		return nil
	}
}
