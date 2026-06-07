package raft

import "testing"

func TestIsDBFanoutCommand(t *testing.T) {
	if !IsDBFanoutCommand("scan") || !IsDBFanoutCommand("dbsize") {
		t.Fatal("expected fanout commands")
	}
	if IsDBFanoutCommand("set") {
		t.Fatal("set should not fanout")
	}
}

func TestBuildClusterSlotsMulti(t *testing.T) {
	SetShardAdvertises([]ShardAdvertise{
		{Index: 0, SlotMin: 0, SlotMax: 8191, ClusterID: 128},
		{Index: 1, SlotMin: 8192, SlotMax: 16383, ClusterID: 129},
	})
	slots := BuildClusterSlots()
	if len(slots) != 2 {
		t.Fatalf("slots = %d", len(slots))
	}
}

func TestActiveShardAdvertisesFallback(t *testing.T) {
	SetShardAdvertises(nil)
	SetClusterID(128)
	shards := ActiveShardAdvertises()
	if len(shards) != 1 || shards[0].ClusterID != 128 || shards[0].SlotMax != 16383 {
		t.Fatalf("fallback shards = %#v", shards)
	}
}
