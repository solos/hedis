package service

import (
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	"github.com/tidwall/redcon"

	"hedis/internal/auth"
	raft "hedis/internal/raft"
)

type testServerOptions struct {
	shards    int
	allowKeys bool
}

var testServerSerial uint64

func pickFreeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr, nil
}

func waitShardLeaders(nh *dragonboat.NodeHost, clusterIDs []uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for _, clusterID := range clusterIDs {
		for time.Now().Before(deadline) {
			leader, _, err := nh.GetLeaderID(clusterID)
			if err == nil && leader != 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		leader, _, err := nh.GetLeaderID(clusterID)
		if err != nil || leader == 0 {
			return err
		}
	}
	return nil
}

func setupCompatServer(opts testServerOptions) (addr string, cleanup func(), err error) {
	if opts.shards < 1 {
		opts.shards = 1
	}

	auth.Init()
	raft.SetUseStaleRead(false)
	raft.SetAllowKeysCommand(opts.allowKeys)

	serial := atomic.AddUint64(&testServerSerial, 1)
	baseClusterID := uint64(500000 + serial)
	deploymentID := uint64(100000 + serial)

	redisAddr, err := pickFreeAddr()
	if err != nil {
		return "", nil, err
	}
	raftAddr, err := pickFreeAddr()
	if err != nil {
		return "", nil, err
	}

	router, err := NewShardRouter(opts.shards, baseClusterID, nil)
	if err != nil {
		return "", nil, err
	}
	raft.SetClusterID(baseClusterID)
	raft.SetRedisAdvertiseAddr(redisAddr)
	raft.SetShardAdvertises(router.RaftShardAdvertises())

	datadir, err := os.MkdirTemp("", "hedis-compat-*")
	if err != nil {
		return "", nil, err
	}
	kvDir := filepath.Join(datadir, "kv")
	if err := os.MkdirAll(kvDir, 0o755); err != nil {
		os.RemoveAll(datadir)
		return "", nil, err
	}
	raft.SetDataDir(kvDir)

	raftDir := filepath.Join(datadir, "raft")
	nhc := config.NodeHostConfig{
		WALDir:         raftDir,
		NodeHostDir:    raftDir,
		RTTMillisecond: 200,
		RaftAddress:    raftAddr,
		DeploymentID:   deploymentID,
	}
	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		return "", nil, err
	}

	initialNodes := map[uint64]string{1: raftAddr}
	for _, shard := range router.Shards {
		rc := config.Config{
			NodeID:             1,
			ClusterID:          shard.ClusterID,
			ElectionRTT:        10,
			HeartbeatRTT:       1,
			CheckQuorum:        true,
			SnapshotEntries:    10000,
			CompactionOverhead: 500,
		}
		if err := nh.StartOnDiskCluster(initialNodes, false, raft.NewDiskKV, rc); err != nil {
			nh.Stop()
			return "", nil, err
		}
	}
	if err := waitShardLeaders(nh, router.ClusterIDs(), 15*time.Second); err != nil {
		nh.Stop()
		return "", nil, err
	}

	srv := newService(nh, "", newPubSubHub(), 1, router)
	ln, err := net.Listen("tcp", redisAddr)
	if err != nil {
		nh.Stop()
		return "", nil, err
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = redcon.Serve(ln, func(conn redcon.Conn, cmd redcon.Command) {
			args := make([]string, len(cmd.Args))
			for i, arg := range cmd.Args {
				args[i] = string(arg)
			}
			srv.Send(conn, args, defSendOpts)
		}, func(conn redcon.Conn) bool {
			conn.SetContext(map[string]interface{}{
				"db":     uint32(0),
				"authed": !auth.NeedAuth,
			})
			return true
		}, nil)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		c, dialErr := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond)
		if dialErr == nil {
			c.Close()
			break
		}
		if time.Now().After(deadline) {
			ln.Close()
			nh.Stop()
			return "", nil, dialErr
		}
		time.Sleep(20 * time.Millisecond)
	}

	return ln.Addr().String(), func() {
		ln.Close()
		<-serveDone
		nh.Stop()
		raft.SetDataDir("data")
		os.RemoveAll(datadir)
	}, nil
}

func startTestRedisServer(t *testing.T, opts testServerOptions) (addr string, cleanup func()) {
	t.Helper()
	addr, cleanup, err := setupCompatServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	return addr, cleanup
}

func startTestRedisClient(t *testing.T, opts testServerOptions) (addr string, cleanup func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping redis compat integration test in short mode")
	}
	return startTestRedisServer(t, opts)
}
