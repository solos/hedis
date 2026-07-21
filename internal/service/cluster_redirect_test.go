package service

import (
	"fmt"
	"testing"

	raft "hedis/internal/raft"
)

func TestRedisAddrsEqual(t *testing.T) {
	if !redisAddrsEqual("127.0.0.1:6379", "0.0.0.0:6379") {
		t.Fatal("expected wildcard listen addr to match advertise addr")
	}
	if redisAddrsEqual("127.0.0.1:6379", "127.0.0.1:6380") {
		t.Fatal("different ports should not match")
	}
}

func TestClusterRedirectTarget(t *testing.T) {
	prev := raft.RedisAdvertiseAddr()
	t.Cleanup(func() { raft.SetRedisAdvertiseAddr(prev) })
	raft.SetRedisAdvertiseAddr("127.0.0.1:6379")
	router, err := NewShardRouter(2, 128, []string{"127.0.0.1:6379", "127.0.0.1:6380"})
	if err != nil {
		t.Fatal(err)
	}
	s := &service{router: router}

	var keyOnShard1 string
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		shard, err := router.KeyShard(key)
		if err != nil {
			t.Fatal(err)
		}
		if shard.Index == 1 {
			keyOnShard1 = key
			break
		}
	}
	if keyOnShard1 == "" {
		t.Fatal("could not find key on shard 1")
	}

	slot, addr, redirect := s.clusterRedirectTarget("127.0.0.1:6379", "set", []string{"set", keyOnShard1, "v"})
	if !redirect || addr != "127.0.0.1:6380" || slot != raft.KeySlot(keyOnShard1) {
		t.Fatalf("redirect = %v addr=%q slot=%d", redirect, addr, slot)
	}

	_, _, redirect = s.clusterRedirectTarget("127.0.0.1:6380", "set", []string{"set", keyOnShard1, "v"})
	if redirect {
		t.Fatal("expected no redirect on owning endpoint")
	}

	_, _, redirect = s.clusterRedirectTarget("127.0.0.1:6379", "ping", []string{"ping"})
	if redirect {
		t.Fatal("global commands should not redirect")
	}
}

func TestClusterRedirectSingleShard(t *testing.T) {
	router, err := NewShardRouter(1, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &service{router: router}
	_, _, redirect := s.clusterRedirectTarget("127.0.0.1:6379", "set", []string{"set", "foo", "bar"})
	if redirect {
		t.Fatal("single shard should not redirect")
	}
}

func TestNewShardRouterAddrs(t *testing.T) {
	if _, err := NewShardRouter(2, 128, []string{"127.0.0.1:6379", "127.0.0.1:6380", "127.0.0.1:6381"}); err == nil {
		t.Fatal("expected error for mismatched address count")
	}
	router, err := NewShardRouter(2, 128, []string{"127.0.0.1:6379", "127.0.0.1:6380"})
	if err != nil {
		t.Fatal(err)
	}
	if router.ShardAdvertiseAddr(1) != "127.0.0.1:6380" {
		t.Fatalf("addr = %q", router.ShardAdvertiseAddr(1))
	}
}
