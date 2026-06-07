package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/tidwall/redcon"

	raft "hedis/internal/raft"
)

type shardRaftInfo struct {
	Index     int
	ClusterID uint64
	LeaderID  uint64
	LocalRole string
	Members   int
}

func aggregateReplicationRole(stats []shardRaftInfo) string {
	for _, stat := range stats {
		if stat.LocalRole == "leader" {
			return "leader"
		}
	}
	return "follower"
}

func (s *service) collectShardRaftInfo(ctx context.Context) []shardRaftInfo {
	stats := make([]shardRaftInfo, len(s.router.Shards))
	for i, shard := range s.router.Shards {
		leaderID, _, _ := s.nh.GetLeaderID(shard.ClusterID)
		localRole := "follower"
		if s.nodeID == leaderID {
			localRole = "leader"
		}
		members := 0
		if membership, err := s.nh.GetClusterMembership(ctx, shard.ClusterID); err == nil {
			members = len(membership.Nodes)
		}
		stats[i] = shardRaftInfo{
			Index:     shard.Index,
			ClusterID: shard.ClusterID,
			LeaderID:  leaderID,
			LocalRole: localRole,
			Members:   members,
		}
	}
	return stats
}

func writeInfoDragonboatSection(b *strings.Builder, stats []shardRaftInfo) {
	b.WriteString("# Dragonboat\r\n")
	b.WriteString(fmt.Sprintf("dragonboat_shard_count:%d\r\n", len(stats)))
	for _, stat := range stats {
		prefix := fmt.Sprintf("dragonboat_shard_%d", stat.Index)
		b.WriteString(fmt.Sprintf("%s_cluster_id:%d\r\n", prefix, stat.ClusterID))
		b.WriteString(fmt.Sprintf("%s_leader:%d\r\n", prefix, stat.LeaderID))
		b.WriteString(fmt.Sprintf("%s_local_role:%s\r\n", prefix, stat.LocalRole))
		b.WriteString(fmt.Sprintf("%s_members:%d\r\n", prefix, stat.Members))
	}
}

func (s *service) handleInfo(conn redcon.Conn, args []string) {
	section := "default"
	if len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'info' command")
		return
	}
	if len(args) == 2 {
		section = strings.ToLower(args[1])
	}

	ctx := context.Background()
	shardStats := s.collectShardRaftInfo(ctx)
	role := aggregateReplicationRole(shardStats)
	baseClusterID := raft.GetClusterID()

	var b strings.Builder
	writeSection := func(name string, lines ...string) {
		b.WriteString("# ")
		b.WriteString(name)
		b.WriteString("\r\n")
		for _, line := range lines {
			b.WriteString(line)
			b.WriteString("\r\n")
		}
	}

	switch section {
	case "default", "all":
		serverLines := []string{
			"redis_version:7.0.0-hedis",
			fmt.Sprintf("dragonboat_node_id:%d", s.nodeID),
			fmt.Sprintf("dragonboat_cluster_id:%d", baseClusterID),
		}
		if len(s.router.Shards) > 1 {
			last := s.router.Shards[len(s.router.Shards)-1].ClusterID
			serverLines = append(serverLines, fmt.Sprintf("dragonboat_cluster_id_max:%d", last))
		}
		writeSection("Server", serverLines...)
		writeSection("Replication",
			fmt.Sprintf("role:%s", role),
			fmt.Sprintf("connected_slaves:%d", 0),
		)
		writeSection("Cluster",
			"cluster_enabled:1",
			"cluster_slots:16384",
			fmt.Sprintf("cluster_shard_count:%d", s.router.NumShards()),
		)
	case "server":
		writeSection("Server",
			"redis_version:7.0.0-hedis",
			fmt.Sprintf("dragonboat_node_id:%d", s.nodeID),
		)
	case "replication":
		writeSection("Replication", fmt.Sprintf("role:%s", role))
	case "cluster":
		writeSection("Cluster",
			"cluster_enabled:1",
			fmt.Sprintf("cluster_shard_count:%d", s.router.NumShards()),
		)
	default:
		conn.WriteError("ERR unsupported INFO section")
		return
	}

	if section == "default" || section == "all" {
		writeInfoDragonboatSection(&b, shardStats)
	}

	conn.WriteBulkString(b.String())
}
