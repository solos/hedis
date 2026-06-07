package service

import (
	"strings"
	"testing"
)

func TestAggregateReplicationRole(t *testing.T) {
	if got := aggregateReplicationRole([]shardRaftInfo{
		{LocalRole: "follower"},
		{LocalRole: "leader"},
	}); got != "leader" {
		t.Fatalf("role = %q, want leader", got)
	}
	if got := aggregateReplicationRole([]shardRaftInfo{
		{LocalRole: "follower"},
		{LocalRole: "follower"},
	}); got != "follower" {
		t.Fatalf("role = %q, want follower", got)
	}
}

func TestWriteInfoDragonboatSection(t *testing.T) {
	var b strings.Builder
	writeInfoDragonboatSection(&b, []shardRaftInfo{
		{Index: 0, ClusterID: 128, LeaderID: 1, LocalRole: "leader", Members: 3},
		{Index: 1, ClusterID: 129, LeaderID: 2, LocalRole: "follower", Members: 3},
	})
	out := b.String()
	for _, want := range []string{
		"dragonboat_shard_count:2",
		"dragonboat_shard_0_cluster_id:128",
		"dragonboat_shard_1_local_role:follower",
		"dragonboat_shard_1_members:3",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
}
