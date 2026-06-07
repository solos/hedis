package service

import (
	"fmt"
	"strings"

	raft "hedis/internal/raft"
)

const crossSlotErr = "CROSSSLOT Keys in request don't hash to the same slot"

// Shard maps a slot range to one Dragonboat Raft group.
type Shard struct {
	Index     int
	ClusterID uint64
	SlotMin   int
	SlotMax   int
	Addr      string
}

// ShardRouter routes logical Redis keys to Raft groups by CRC16 slot.
type ShardRouter struct {
	Shards []Shard
}

func NewShardRouter(numShards int, baseClusterID uint64, addrs []string) (*ShardRouter, error) {
	if numShards < 1 {
		return nil, fmt.Errorf("shards must be >= 1")
	}
	if numShards > raft.ClusterSlotCount() {
		return nil, fmt.Errorf("shards must be <= %d", raft.ClusterSlotCount())
	}
	if len(addrs) > 0 && len(addrs) != 1 && len(addrs) != numShards {
		return nil, fmt.Errorf("shard address count must be 0, 1, or equal to numShards")
	}

	perShard := raft.ClusterSlotCount() / numShards
	router := &ShardRouter{Shards: make([]Shard, numShards)}
	for i := 0; i < numShards; i++ {
		min := i * perShard
		max := (i+1)*perShard - 1
		if i == numShards-1 {
			max = raft.ClusterSlotCount() - 1
		}
		addr := ""
		switch len(addrs) {
		case 1:
			addr = strings.TrimSpace(addrs[0])
		case numShards:
			addr = strings.TrimSpace(addrs[i])
		}
		router.Shards[i] = Shard{
			Index:     i,
			ClusterID: baseClusterID + uint64(i),
			SlotMin:   min,
			SlotMax:   max,
			Addr:      addr,
		}
	}
	return router, nil
}

func (r *ShardRouter) NumShards() int {
	return len(r.Shards)
}

func (r *ShardRouter) SlotShard(slot int) (*Shard, error) {
	if len(r.Shards) == 0 {
		return nil, fmt.Errorf("ERR no shards configured")
	}
	if slot < 0 || slot >= raft.ClusterSlotCount() {
		return nil, fmt.Errorf("ERR invalid slot %d", slot)
	}
	for i := range r.Shards {
		s := &r.Shards[i]
		if slot >= s.SlotMin && slot <= s.SlotMax {
			return s, nil
		}
	}
	return nil, fmt.Errorf("ERR no shard for slot %d", slot)
}

func (r *ShardRouter) KeyShard(logicalKey string) (*Shard, error) {
	return r.SlotShard(raft.KeySlot(logicalKey))
}

func (r *ShardRouter) ClusterIDs() []uint64 {
	out := make([]uint64, len(r.Shards))
	for i, s := range r.Shards {
		out[i] = s.ClusterID
	}
	return out
}

func (r *ShardRouter) ResolveClusterID(logicalKeys []string) (uint64, error) {
	if len(logicalKeys) == 0 {
		if len(r.Shards) == 0 {
			return 0, fmt.Errorf("ERR no shards configured")
		}
		return r.Shards[0].ClusterID, nil
	}
	var clusterID uint64
	for _, key := range logicalKeys {
		shard, err := r.KeyShard(key)
		if err != nil {
			return 0, err
		}
		if clusterID == 0 {
			clusterID = shard.ClusterID
		} else if clusterID != shard.ClusterID {
			return 0, fmt.Errorf(crossSlotErr)
		}
	}
	return clusterID, nil
}

func (r *ShardRouter) ShardAdvertiseAddr(index int) string {
	if index >= 0 && index < len(r.Shards) {
		if addr := r.Shards[index].Addr; addr != "" {
			return addr
		}
	}
	return raft.RedisAdvertiseAddr()
}

func (r *ShardRouter) RaftShardAdvertises() []raft.ShardAdvertise {
	out := make([]raft.ShardAdvertise, len(r.Shards))
	for i, s := range r.Shards {
		out[i] = raft.ShardAdvertise{
			Index:     s.Index,
			SlotMin:   s.SlotMin,
			SlotMax:   s.SlotMax,
			ClusterID: s.ClusterID,
			Addr:      r.ShardAdvertiseAddr(s.Index),
		}
	}
	return out
}
