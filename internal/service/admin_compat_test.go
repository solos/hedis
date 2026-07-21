package service

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestAdminCommandsCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	cfg, err := rdb.ConfigGet(ctx, "databases").Result()
	if err != nil {
		t.Fatal(err)
	}
	if cfg["databases"] != "16" {
		t.Fatalf("config databases = %v", cfg)
	}

	allCfg, err := rdb.ConfigGet(ctx, "*").Result()
	if err != nil || len(allCfg) == 0 {
		t.Fatalf("config get * = %v err=%v", allCfg, err)
	}

	tm, err := rdb.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if tm.Before(now.Add(-5*time.Second)) || tm.After(now.Add(5*time.Second)) {
		t.Fatalf("time out of range: %v", tm)
	}

	id, err := rdb.ClientID(ctx).Result()
	if err != nil || id <= 0 {
		t.Fatalf("client id = %d err=%v", id, err)
	}
	info, err := rdb.Do(ctx, "CLIENT", "INFO").Text()
	if err != nil || !strings.Contains(info, "id=") {
		t.Fatalf("client info = %q err=%v", info, err)
	}
	if err := rdb.Do(ctx, "CLIENT", "SETNAME", "compat-test").Err(); err != nil {
		t.Fatal(err)
	}
	name, err := rdb.Do(ctx, "CLIENT", "GETNAME").Text()
	if err != nil || name != "compat-test" {
		t.Fatalf("client getname = %q err=%v", name, err)
	}
	list, err := rdb.Do(ctx, "CLIENT", "LIST").Text()
	if err != nil || !strings.Contains(list, "compat-test") {
		t.Fatalf("client list = %q err=%v", list, err)
	}
	if err := rdb.Do(ctx, "CONFIG", "SET", "databases", "16").Err(); err == nil {
		t.Fatal("expected CONFIG SET to fail")
	}
}

func TestFlushAllCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	key := compatKey("flushall", "k")
	if err := rdb.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "SELECT", 1).Err(); err != nil {
		t.Fatal(err)
	}
	keyDB1 := compatKey("flushall", "db1")
	if err := rdb.Set(ctx, keyDB1, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "FLUSHALL").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "SELECT", 0).Err(); err != nil {
		t.Fatal(err)
	}
	n, err := rdb.Exists(ctx, key).Result()
	if err != nil || n != 0 {
		t.Fatalf("db0 key exists = %d err=%v", n, err)
	}
	if err := rdb.Do(ctx, "SELECT", 1).Err(); err != nil {
		t.Fatal(err)
	}
	n, err = rdb.Exists(ctx, keyDB1).Result()
	if err != nil || n != 0 {
		t.Fatalf("db1 key exists = %d err=%v", n, err)
	}
	if err := rdb.Do(ctx, "SELECT", 0).Err(); err != nil {
		t.Fatal(err)
	}
}
