package service

import (
	"testing"

	raft "hedis/internal/raft"
)

func TestShardRouterEvenSplit(t *testing.T) {
	router, err := NewShardRouter(4, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(router.Shards) != 4 {
		t.Fatalf("shards = %d", len(router.Shards))
	}
	if router.Shards[0].SlotMin != 0 || router.Shards[3].SlotMax != 16383 {
		t.Fatalf("slot bounds = %d-%d / %d-%d",
			router.Shards[0].SlotMin, router.Shards[0].SlotMax,
			router.Shards[3].SlotMin, router.Shards[3].SlotMax)
	}
	if router.Shards[0].ClusterID != 128 || router.Shards[1].ClusterID != 129 {
		t.Fatalf("cluster ids = %d %d", router.Shards[0].ClusterID, router.Shards[1].ClusterID)
	}
}

func TestShardRouterResolveCrossslot(t *testing.T) {
	router, err := NewShardRouter(4, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = router.ResolveClusterID([]string{"{a}", "{b}"})
	if err == nil || err.Error() != crossSlotErr {
		t.Fatalf("expected CROSSSLOT, got %v", err)
	}
	id, err := router.ResolveClusterID([]string{"{a}.1", "{a}.2"})
	shard, err2 := router.KeyShard("{a}.1")
	if err != nil || err2 != nil || id != shard.ClusterID {
		t.Fatalf("same tag keys: id=%d err=%v keyShardErr=%v", id, err, err2)
	}
}

func TestShardRouterSlotShardMissingSlot(t *testing.T) {
	router := &ShardRouter{Shards: []Shard{
		{Index: 0, ClusterID: 128, SlotMin: 0, SlotMax: 100},
		{Index: 1, ClusterID: 129, SlotMin: 200, SlotMax: 300},
	}}
	if _, err := router.SlotShard(150); err == nil {
		t.Fatal("expected error for uncovered slot")
	}
	shard, err := router.SlotShard(50)
	if err != nil || shard.ClusterID != 128 {
		t.Fatalf("slot 50: shard=%v err=%v", shard, err)
	}
}

func TestLogicalKeysMset(t *testing.T) {
	keys, err := raft.LogicalKeysForCommand("mset", []string{"mset", "a", "1", "b", "2"})
	if err != nil || len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("keys=%v err=%v", keys, err)
	}
}

func TestTTLCommandsRouteByKey(t *testing.T) {
	router, err := NewShardRouter(4, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []string{"expire", "ttl", "pttl", "persist"} {
		t.Run(cmd, func(t *testing.T) {
			args := []string{cmd, "foo"}
			if cmd == "expire" {
				args = append(args, "60")
			}
			keys, err := raft.LogicalKeysForCommand(cmd, args)
			if err != nil || len(keys) != 1 || keys[0] != "foo" {
				t.Fatalf("keys=%v err=%v", keys, err)
			}
			id, err := router.ResolveClusterID(keys)
			if err != nil {
				t.Fatal(err)
			}
			shard, err := router.KeyShard("foo")
			if err != nil {
				t.Fatal(err)
			}
			if id != shard.ClusterID {
				t.Fatalf("%s routed to cluster %d, want %d", cmd, id, shard.ClusterID)
			}
		})
	}
}
