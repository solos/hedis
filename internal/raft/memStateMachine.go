package raft

import (
	"bytes"
	"encoding/gob"
	//"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	dbsm "github.com/lni/dragonboat/v3/statemachine"
)

const (
	ResultCodeFailure = iota
	ResultCodeSuccess
	ResultCodeVersionMismatch
)

type Query struct {
	Key string
}

type Entry struct {
	Key string `json:"key"`
	Val string `json:"val"`
}

func NewLinearizableFSM() dbsm.CreateConcurrentStateMachineFunc {
	return dbsm.CreateConcurrentStateMachineFunc(func(clusterID, vnodeID uint64) dbsm.IConcurrentStateMachine {
		data := []map[string]interface{}{}
		bitmap := []map[string]interface{}{}
		i := 0
		for i < 256 {
			m := map[string]interface{}{}
			data = append(data, m)
			bitm := map[string]interface{}{}
			bitmap = append(bitmap, bitm)
			i += 1
		}

		return &linearizableFSM{
			clusterID: clusterID,
			vnodeID:   vnodeID,
			data:      data,
			bitmap:    bitmap,
		}
	})
}

type linearizableFSM struct {
	clusterID uint64
	vnodeID   uint64
	data      []map[string]interface{}
	bitmap    []map[string]interface{}
}

//node := base.KeyNode{Key: string(key), KeyType: keyType, ExpireAt: expireAt, Bitmap: rb, UpdatedAt: ts, SyncedAt: ts}

func NewFSM(clusterID uint64, nodeID uint64) dbsm.IConcurrentStateMachine {
	data := []map[string]interface{}{}
	bitmap := []map[string]interface{}{}
	i := 0
	for i < 256 {
		m := map[string]interface{}{}
		data = append(data, m)
		bitm := map[string]interface{}{}
		bitmap = append(bitmap, bitm)
		i += 1
	}

	return &linearizableFSM{
		clusterID: clusterID,
		vnodeID:   nodeID,
		data:      data,
		bitmap:    bitmap,
	}
}

func (fsm *linearizableFSM) Update(entries []dbsm.Entry) ([]dbsm.Entry, error) {
	for i, ent := range entries {
		var entry Entry

		//var network bytes.Buffer
		var dec = gob.NewDecoder(bytes.NewReader(ent.Cmd))

		var cmd RedisCommand
		err := dec.Decode(&cmd)
		if err != nil {
			return entries, fmt.Errorf("Invalid entry %#v, %w", ent, err)
		}

		dbIndex := cmd.DB
		args := cmd.Args
		cmdName := strings.ToLower(args[0])
		key := args[1]

		value := args[2]
		entry.Key = key
		entry.Val = value

		switch cmdName {
		case "set":
			if _, ok := fsm.data[dbIndex][key]; ok {
				// Reject entries with mismatched versions
				/*
					if v.(Entry).Ver != entry.Ver {

						//data, _ := json.Marshal(v)

						encodedCmd, err := EncodeCommand(v)
						if err != nil {

						}

						entries[i].Result = dbsm.Result{
							Value: ResultCodeVersionMismatch,
							Data:  encodedCmd,
						}
						continue
					}
				*/
				fsm.data[dbIndex][entry.Key] = entry

			} else {
				fsm.data[dbIndex][entry.Key] = entry
			}

			//b, _ := json.Marshal(entry)

			encodedCmd, err := EncodeCommand(entry)
			if err != nil {

			}

			entries[i].Result = dbsm.Result{
				Value: ResultCodeSuccess,
				Data:  encodedCmd,
			}

		default:
			/*
				if v, ok := fsm.data[entry.Key]; ok {
					// Reject entries with mismatched versions
					if v.(Entry).Ver != entry.Ver {
						data, _ := json.Marshal(v)
						entries[i].Result = dbsm.Result{
							Value: ResultCodeVersionMismatch,
							Data:  data,
						}
						continue
					}
				}
				entry.Ver = ent.Index
				fsm.data[entry.Key] = entry
				b, _ := json.Marshal(entry)
				entries[i].Result = dbsm.Result{
					Value: ResultCodeSuccess,
					Data:  b,
				}
			*/
		}

	}

	return entries, nil
}

func (fsm *linearizableFSM) Lookup(e interface{}) (val interface{}, err error) {

	/*
			data := e.([]byte)
			decoder := gob.NewDecoder(bytes.NewReader(data))

			var com redisCommand

		  //进行解码操作，相当于反序列化过程哟~
		decoder.Decode(&com)
	*/

	com, ok := e.(RedisCommand)
	if !ok {
		return nil, errors.New("invalid command")
	}
	index := com.DB
	db := fsm.data[index]

	args := com.Args
	commandName := args[0]

	switch commandName {
	case "get":
		key := args[1]
		if value, ok := db[key]; ok {
			//
			//resp := redisResponse{} // wrong data
			//cmd := redisCommand{DB: index, Args: args}
			resp := RedisResponse{
				DB:       index,
				Code:     0,
				Type:     0,
				Error:    nil,
				Response: value,
			}
			return resp, nil
		} else {
			err := errors.New("key not found")
			resp := RedisResponse{
				DB:       index,
				Code:     1,
				Type:     0,
				Error:    err,
				Response: nil,
			}

			return resp, err
		}
	default:
	}

	/*
		query, ok := e.(Query)
		if !ok {
			return nil, fmt.Errorf("Invalid query %#v", e)
		}
		val, _ = fsm.data[query.Key]
	*/

	return
}

func (fsm *linearizableFSM) PrepareSnapshot() (ctx interface{}, err error) {
	return
}

func (fsm *linearizableFSM) SaveSnapshot(ctx interface{}, w io.Writer, sfc dbsm.ISnapshotFileCollection, stopc <-chan struct{}) (err error) {
	/*
		b, err := json.Marshal(fsm.data)
		if err == nil {
			_, err = io.Copy(w, bytes.NewReader(b))
		}
	*/

	return
}

func (fsm *linearizableFSM) RecoverFromSnapshot(r io.Reader, sfc []dbsm.SnapshotFile, stopc <-chan struct{}) (err error) {
	//return json.NewDecoder(r).Decode(fsm.data)
	return nil
}

func (fsm *linearizableFSM) Close() (err error) {
	return
}

func EncodeCommand(v interface{}) ([]byte, error) {
	var network bytes.Buffer
	var enc = gob.NewEncoder(&network)
	err := enc.Encode(v)
	if err != nil {
		fmt.Println(err)
		return nil, err
	}
	encodedCmd := network.Bytes()
	return encodedCmd, nil
}
