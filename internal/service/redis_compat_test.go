package service

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const compatTag = "{c}"

func compatKey(parts ...string) string {
	return compatTag + ":" + strings.Join(parts, ":")
}

var (
	compatRedisAddr string
	compatCleanup   func()
)

func isShortTestRun() bool {
	for _, arg := range os.Args {
		if arg == "-test.short" || arg == "-short" || arg == "-test.short=true" {
			return true
		}
	}
	return false
}

func TestMain(m *testing.M) {
	if !isShortTestRun() {
		addr, cleanup, err := setupCompatServer(testServerOptions{shards: 2})
		if err != nil {
			fmt.Fprintf(os.Stderr, "redis compat server: %v\n", err)
			os.Exit(1)
		}
		compatRedisAddr = addr
		compatCleanup = cleanup

		client := redis.NewClient(&redis.Options{Addr: addr})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := client.FlushDB(ctx).Err(); err != nil {
			fmt.Fprintf(os.Stderr, "redis compat flushdb: %v\n", err)
			cancel()
			cleanup()
			os.Exit(1)
		}
		cancel()
		client.Close()
	}
	code := m.Run()
	if compatCleanup != nil {
		compatCleanup()
	}
	os.Exit(code)
}

func compatClient(t *testing.T) *redis.Client {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping redis compat integration test in short mode")
	}
	client := redis.NewClient(&redis.Options{Addr: compatRedisAddr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	return client
}

func TestRedisCompatStrings(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	if err := rdb.Set(ctx, compatKey("s"), "hello", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := rdb.Get(ctx, compatKey("s")).Result(); err != nil || got != "hello" {
		t.Fatalf("get = %q err=%v", got, err)
	}

	if err := rdb.MSet(ctx, compatKey("a"), "1", compatKey("b"), "2").Err(); err != nil {
		t.Fatal(err)
	}
	vals, err := rdb.MGet(ctx, compatKey("a"), compatKey("b")).Result()
	if err != nil || len(vals) != 2 || vals[0] != "1" || vals[1] != "2" {
		t.Fatalf("mget = %v err=%v", vals, err)
	}

	n, err := rdb.Incr(ctx, compatKey("n")).Result()
	if err != nil || n != 1 {
		t.Fatalf("incr = %d err=%v", n, err)
	}
	n, err = rdb.IncrBy(ctx, compatKey("n"), 4).Result()
	if err != nil || n != 5 {
		t.Fatalf("incrby = %d err=%v", n, err)
	}

	if err := rdb.Del(ctx, compatKey("s"), compatKey("a"), compatKey("b"), compatKey("n")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatHash(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	if err := rdb.HSet(ctx, compatKey("h"), "f1", "v1", "f2", "v2").Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := rdb.HGet(ctx, compatKey("h"), "f1").Result(); err != nil || got != "v1" {
		t.Fatalf("hget = %q err=%v", got, err)
	}
	all, err := rdb.HGetAll(ctx, compatKey("h")).Result()
	if err != nil || len(all) != 2 || all["f2"] != "v2" {
		t.Fatalf("hgetall = %v err=%v", all, err)
	}
	if err := rdb.Del(ctx, compatKey("h")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatList(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	if err := rdb.LPush(ctx, compatKey("l"), "a", "b", "c").Err(); err != nil {
		t.Fatal(err)
	}
	v, err := rdb.LPop(ctx, compatKey("l")).Result()
	if err != nil || v != "c" {
		t.Fatalf("lpop = %q err=%v", v, err)
	}
	vals, err := rdb.LRange(ctx, compatKey("l"), 0, -1).Result()
	if err != nil || len(vals) != 2 || vals[0] != "b" || vals[1] != "a" {
		t.Fatalf("lrange = %v err=%v", vals, err)
	}
	if err := rdb.Del(ctx, compatKey("l")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatSet(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	if err := rdb.SAdd(ctx, compatKey("set"), "x", "y", "x").Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.SCard(ctx, compatKey("set")).Result(); err != nil || n != 2 {
		t.Fatalf("scard = %d err=%v", n, err)
	}
	ok, err := rdb.SIsMember(ctx, compatKey("set"), "y").Result()
	if err != nil || !ok {
		t.Fatalf("sismember = %v err=%v", ok, err)
	}
	members, err := rdb.SMembers(ctx, compatKey("set")).Result()
	if err != nil || len(members) != 2 {
		t.Fatalf("smembers = %v err=%v", members, err)
	}
	if err := rdb.Del(ctx, compatKey("set")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatSortedSet(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	if err := rdb.ZAdd(ctx, compatKey("z"),
		redis.Z{Score: 1, Member: "a"},
		redis.Z{Score: 2, Member: "b"},
	).Err(); err != nil {
		t.Fatal(err)
	}
	vals, err := rdb.ZRange(ctx, compatKey("z"), 0, -1).Result()
	if err != nil || len(vals) != 2 || vals[0] != "a" || vals[1] != "b" {
		t.Fatalf("zrange = %v err=%v", vals, err)
	}
	score, err := rdb.ZScore(ctx, compatKey("z"), "b").Result()
	if err != nil || score != 2 {
		t.Fatalf("zscore = %v err=%v", score, err)
	}
	if err := rdb.Del(ctx, compatKey("z")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatTTLAndScan(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	key := compatKey("ttl")
	if err := rdb.Set(ctx, key, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	ok, err := rdb.Expire(ctx, key, 3600*time.Second).Result()
	if err != nil || !ok {
		t.Fatalf("expire = %v err=%v", ok, err)
	}
	ttl, err := rdb.TTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("ttl after expire err=%v", err)
	}
	if ttl <= 0 || ttl > 3600*time.Second {
		t.Fatalf("ttl after expire = %v", ttl)
	}

	if err := rdb.Set(ctx, key, "v", 3600*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	ttl, err = rdb.TTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("ttl after set ex err=%v", err)
	}
	if ttl <= 0 || ttl > 3600*time.Second {
		t.Fatalf("ttl after set ex = %v", ttl)
	}
	ok, err = rdb.Persist(ctx, key).Result()
	if err != nil || !ok {
		t.Fatalf("persist = %v err=%v", ok, err)
	}
	if ttl, err = rdb.TTL(ctx, key).Result(); err != nil || ttl != -1 {
		t.Fatalf("ttl after persist = %v err=%v", ttl, err)
	}
	if err := rdb.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}

	if err := rdb.Set(ctx, compatKey("scan", "1"), "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, compatKey("scan", "2"), "2", 0).Err(); err != nil {
		t.Fatal(err)
	}
	var found int
	iter := rdb.Scan(ctx, 0, compatKey("scan", "*"), 10).Iterator()
	for iter.Next(ctx) {
		found++
	}
	if err := iter.Err(); err != nil {
		t.Fatal(err)
	}
	if found != 2 {
		t.Fatalf("scan found %d keys, want 2", found)
	}
	if err := rdb.Del(ctx, compatKey("scan", "1"), compatKey("scan", "2")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatTransaction(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	pipe := rdb.TxPipeline()
	pipe.Set(ctx, compatKey("tx", "a"), "1", 0)
	pipe.Set(ctx, compatKey("tx", "b"), "2", 0)
	pipe.Incr(ctx, compatKey("tx", "n"))
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	a, err := rdb.Get(ctx, compatKey("tx", "a")).Result()
	if err != nil || a != "1" {
		t.Fatalf("tx get a = %q err=%v", a, err)
	}
	n, err := rdb.Get(ctx, compatKey("tx", "n")).Result()
	if err != nil || n != "1" {
		t.Fatalf("tx get n = %q err=%v", n, err)
	}
	if err := rdb.Del(ctx, compatKey("tx", "a"), compatKey("tx", "b"), compatKey("tx", "n")).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatPubSub(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	channel := compatKey("chan")
	pubsub := rdb.Subscribe(ctx, channel)
	defer pubsub.Close()

	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	if err := rdb.Publish(ctx, channel, "hello").Err(); err != nil {
		t.Fatal(err)
	}
	msg, err := pubsub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Channel != channel || msg.Payload != "hello" {
		t.Fatalf("message = %+v", msg)
	}
}

func TestRedisCompatClusterSlots(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	slots, err := rdb.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(slots) != 2 {
		t.Fatalf("cluster slots = %d, want 2", len(slots))
	}
}

func TestRedisCompatCrossslot(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	err := rdb.MSet(ctx, "{a}:1", "1", "{b}:2", "2").Err()
	if err == nil {
		t.Fatal("expected CROSSSLOT error")
	}
	if !strings.Contains(err.Error(), "CROSSSLOT") {
		t.Fatalf("error = %v", err)
	}
}

func TestRedisCompatWrongType(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	key := compatKey("wt")
	if err := rdb.HSet(ctx, key, "f", "v").Err(); err != nil {
		t.Fatal(err)
	}
	err := rdb.Set(ctx, key, "string", 0).Err()
	if err == nil {
		t.Fatal("expected WRONGTYPE")
	}
	if !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("error = %v", err)
	}
	if err := rdb.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatMetaCommands(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	strKey := compatKey("meta", "s")
	listKey := compatKey("meta", "l")

	if n, err := rdb.Exists(ctx, strKey).Result(); err != nil || n != 0 {
		t.Fatalf("exists missing = %d err=%v", n, err)
	}
	if err := rdb.Set(ctx, strKey, "10", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.Exists(ctx, strKey, compatKey("meta", "missing")).Result(); err != nil || n != 1 {
		t.Fatalf("exists = %d err=%v", n, err)
	}
	if typ, err := rdb.Type(ctx, strKey).Result(); err != nil || typ != "string" {
		t.Fatalf("type = %q err=%v", typ, err)
	}

	n, err := rdb.Decr(ctx, strKey).Result()
	if err != nil || n != 9 {
		t.Fatalf("decr = %d err=%v", n, err)
	}
	n, err = rdb.DecrBy(ctx, strKey, 4).Result()
	if err != nil || n != 5 {
		t.Fatalf("decrby = %d err=%v", n, err)
	}

	if err := rdb.LPush(ctx, listKey, "a", "b").Err(); err != nil {
		t.Fatal(err)
	}
	length, err := rdb.LLen(ctx, listKey).Result()
	if err != nil || length != 2 {
		t.Fatalf("llen = %d err=%v", length, err)
	}
	if typ, err := rdb.Type(ctx, listKey).Result(); err != nil || typ != "list" {
		t.Fatalf("type list = %q err=%v", typ, err)
	}

	if err := rdb.Del(ctx, strKey, listKey).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRedisCompatPingSelect(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	pong, err := rdb.Ping(ctx).Result()
	if err != nil || pong != "PONG" {
		t.Fatalf("ping = %q err=%v", pong, err)
	}
	if err := rdb.Do(ctx, "SELECT", 0).Err(); err != nil {
		t.Fatalf("select: %v", err)
	}
}
