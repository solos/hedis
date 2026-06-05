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

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ch
		os.Exit(0)
	}()

	nodeID := flag.Int("nodeid", 1, "NodeID to use")
	clusterID := flag.Uint64("cluster-id", 128, "Dragonboat cluster ID")
	addr := flag.String("addr", "", "Nodehost address")
	redisAddr := flag.String("redis-addr", "", "redis address")
	join := flag.Bool("join", false, "Joining a new node")
	flag.Parse()

	addresses := strings.Split(*addr, ",")
	service.Init(uint64(*nodeID), *clusterID, *join, addresses, *redisAddr)

	select {}
}
