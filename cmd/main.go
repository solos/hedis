package main

import (
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/natefinch/lumberjack"

	"hedis/internal/auth"
	"hedis/internal/service"
)

func main() {
	loggerR := &lumberjack.Logger{
		Filename:   "logs/log.txt",
		MaxSize:    10,
		MaxBackups: 3,
		MaxAge:     30,
		Compress:   true,
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(loggerR, nil)))

	auth.Init()

	nodeID := flag.Int("nodeid", 1, "NodeID to use")
	clusterID := flag.Uint64("cluster-id", 128, "Dragonboat cluster ID")
	addr := flag.String("addr", "", "Nodehost address")
	redisAddr := flag.String("redis-addr", "", "redis address")
	join := flag.Bool("join", false, "Joining a new node")
	openReads := flag.Bool("openreads", false, "Allow stale follower reads")
	allowKeys := flag.Bool("allow-keys", false, "Enable KEYS command (prefer SCAN)")
	shards := flag.Int("shards", 1, "Number of Raft groups (Redis Cluster hash slots)")
	shardRedisAddrs := flag.String("shard-redis-addrs", "", "Per-shard Redis advertise addresses (comma-separated)")
	flag.Parse()

	addresses := strings.Split(*addr, ",")
	nh := service.Init(uint64(*nodeID), *clusterID, *join, addresses, *redisAddr, *shardRedisAddrs, *openReads, *allowKeys, *shards)

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	<-ch

	slog.Info("shutting down gracefully...")
	if nh != nil {
		nh.Stop()
	}
	slog.Info("shutdown complete")
}
