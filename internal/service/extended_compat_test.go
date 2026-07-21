package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestExtendedKeyCommandsCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	src := compatKey("rename", "src")
	dst := compatKey("rename", "dst")
	if err := rdb.Set(ctx, src, "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Rename(ctx, src, dst).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.Exists(ctx, src).Result(); err != nil || n != 0 {
		t.Fatalf("src exists = %d err=%v", n, err)
	}
	got, err := rdb.Get(ctx, dst).Result()
	if err != nil || got != "v" {
		t.Fatalf("dst get = %q err=%v", got, err)
	}

	copySrc := compatKey("copy", "src")
	copyDst := compatKey("copy", "dst")
	if err := rdb.Set(ctx, copySrc, "copy-v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.Copy(ctx, copySrc, copyDst, 0, false).Result(); err != nil || n != 1 {
		t.Fatalf("copy = %d err=%v", n, err)
	}
	if got, err := rdb.Get(ctx, copyDst).Result(); err != nil || got != "copy-v" {
		t.Fatalf("copy dst = %q err=%v", got, err)
	}

	unlinkKey := compatKey("unlink", "k")
	if err := rdb.Set(ctx, unlinkKey, "x", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.Unlink(ctx, unlinkKey).Result(); err != nil || n != 1 {
		t.Fatalf("unlink = %d err=%v", n, err)
	}
	if n, err := rdb.Exists(ctx, unlinkKey).Result(); err != nil || n != 0 {
		t.Fatalf("unlink exists = %d err=%v", n, err)
	}

	touchKey := compatKey("touch", "k")
	if err := rdb.Set(ctx, touchKey, "x", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.Touch(ctx, touchKey).Result(); err != nil || n != 1 {
		t.Fatalf("touch = %d err=%v", n, err)
	}
	if n, err := rdb.Touch(ctx, compatKey("touch", "missing")).Result(); err != nil || n != 0 {
		t.Fatalf("touch missing = %d err=%v", n, err)
	}

	rk, err := rdb.RandomKey(ctx).Result()
	if err != nil || rk == "" {
		t.Fatalf("randomkey = %q err=%v", rk, err)
	}
}

func TestExtendedStringCommandsCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	key := compatKey("str", "ext")
	if err := rdb.Set(ctx, key, "hello", 0).Err(); err != nil {
		t.Fatal(err)
	}

	prev, err := rdb.GetSet(ctx, key, "world").Result()
	if err != nil || prev != "hello" {
		t.Fatalf("getset prev = %q err=%v", prev, err)
	}
	if got, err := rdb.Get(ctx, key).Result(); err != nil || got != "world" {
		t.Fatalf("getset value = %q err=%v", got, err)
	}

	n, err := rdb.Append(ctx, key, "!").Result()
	if err != nil || n != 6 {
		t.Fatalf("append len = %d err=%v", n, err)
	}
	if n, err := rdb.StrLen(ctx, key).Result(); err != nil || n != 6 {
		t.Fatalf("strlen = %d err=%v", n, err)
	}

	setexKey := compatKey("str", "setex")
	if err := rdb.SetEx(ctx, setexKey, "ttl-v", 60*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if ttl, err := rdb.TTL(ctx, setexKey).Result(); err != nil || ttl <= 0 {
		t.Fatalf("setex ttl = %v err=%v", ttl, err)
	}

	setnxKey := compatKey("str", "setnx")
	ok, err := rdb.SetNX(ctx, setnxKey, "a", 0).Result()
	if err != nil || !ok {
		t.Fatalf("setnx = %v err=%v", ok, err)
	}
	ok, err = rdb.SetNX(ctx, setnxKey, "b", 0).Result()
	if err != nil || ok {
		t.Fatalf("setnx again = %v err=%v", ok, err)
	}

	getdelKey := compatKey("str", "getdel")
	if err := rdb.Set(ctx, getdelKey, "gone", 0).Err(); err != nil {
		t.Fatal(err)
	}
	val, err := rdb.GetDel(ctx, getdelKey).Result()
	if err != nil || val != "gone" {
		t.Fatalf("getdel = %q err=%v", val, err)
	}

	msetnxA := compatKey("str", "msetnx", "a")
	msetnxB := compatKey("str", "msetnx", "b")
	ok, err = rdb.MSetNX(ctx, msetnxA, "1", msetnxB, "2").Result()
	if err != nil || !ok {
		t.Fatalf("msetnx = %v err=%v", ok, err)
	}
	ok, err = rdb.MSetNX(ctx, msetnxA, "x", msetnxB, "y").Result()
	if err != nil || ok {
		t.Fatalf("msetnx again = %v err=%v", ok, err)
	}

	n, err = rdb.Decr(ctx, compatKey("str", "decr")).Result()
	if err != nil || n != -1 {
		t.Fatalf("decr = %d err=%v", n, err)
	}
	n, err = rdb.DecrBy(ctx, compatKey("str", "decr"), 3).Result()
	if err != nil || n != -4 {
		t.Fatalf("decrby = %d err=%v", n, err)
	}
}

func TestExtendedListCommandsCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	listKey := compatKey("list", "ext")
	if err := rdb.RPush(ctx, listKey, "a", "b", "c", "b").Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.LLen(ctx, listKey).Result(); err != nil || n != 4 {
		t.Fatalf("llen = %d err=%v", n, err)
	}
	if v, err := rdb.LIndex(ctx, listKey, 1).Result(); err != nil || v != "b" {
		t.Fatalf("lindex = %q err=%v", v, err)
	}
	if err := rdb.LSet(ctx, listKey, 1, "B").Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.LInsert(ctx, listKey, "BEFORE", "B", "x").Result(); err != nil || n != 5 {
		t.Fatalf("linsert = %d err=%v", n, err)
	}
	if n, err := rdb.LRem(ctx, listKey, 1, "b").Result(); err != nil || n != 1 {
		t.Fatalf("lrem = %d err=%v", n, err)
	}
	if err := rdb.LTrim(ctx, listKey, 0, 2).Err(); err != nil {
		t.Fatal(err)
	}
	vals, err := rdb.LRange(ctx, listKey, 0, -1).Result()
	if err != nil || len(vals) != 3 {
		t.Fatalf("lrange = %v err=%v", vals, err)
	}
	pos, err := rdb.LPos(ctx, listKey, "B", redis.LPosArgs{}).Result()
	if err != nil || pos != 2 {
		t.Fatalf("lpos = %d err=%v", pos, err)
	}

	blockKey := compatKey("list", "block")
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = rdb.LPush(ctx, blockKey, "ready").Err()
	}()
	val, err := rdb.BLPop(ctx, 2*time.Second, blockKey).Result()
	if err != nil || len(val) != 2 || val[1] != "ready" {
		t.Fatalf("blpop = %v err=%v", val, err)
	}
}

func TestExtendedStreamCommandsCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	stream := compatKey("stream", "ext")
	id1, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]interface{}{"f": "1"}}).Result()
	if err != nil || id1 == "" {
		t.Fatalf("xadd 1 = %q err=%v", id1, err)
	}
	id2, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]interface{}{"f": "2"}}).Result()
	if err != nil || id2 == "" {
		t.Fatalf("xadd 2 = %q err=%v", id2, err)
	}
	if n, err := rdb.XLen(ctx, stream).Result(); err != nil || n != 2 {
		t.Fatalf("xlen = %d err=%v", n, err)
	}

	rev, err := rdb.XRevRange(ctx, stream, "+", "-").Result()
	if err != nil || len(rev) != 2 || rev[0].ID != id2 {
		t.Fatalf("xrevrange = %+v err=%v", rev, err)
	}
	if n, err := rdb.XDel(ctx, stream, id1).Result(); err != nil || n != 1 {
		t.Fatalf("xdel = %d err=%v", n, err)
	}
	if n, err := rdb.XTrimMaxLen(ctx, stream, 1).Result(); err != nil || n < 0 {
		t.Fatalf("xtrim = %d err=%v", n, err)
	}

	group := "g1"
	if err := rdb.XGroupCreate(ctx, stream, group, "0").Err(); err != nil {
		t.Fatal(err)
	}
	info, err := rdb.XInfoGroups(ctx, stream).Result()
	if err != nil || len(info) != 1 || info[0].Name != group {
		t.Fatalf("xinfo groups = %+v err=%v", info, err)
	}
	reads, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    group,
		Consumer: "c1",
		Streams:  []string{stream, ">"},
		Count:    10,
	}).Result()
	if err != nil || len(reads) == 0 {
		t.Fatalf("xreadgroup = %+v err=%v", reads, err)
	}
	if n, err := rdb.XAck(ctx, stream, group, id2).Result(); err != nil || n != 1 {
		t.Fatalf("xack = %d err=%v", n, err)
	}
	if err := rdb.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestExtendedScriptAndServerCompat(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	sha, err := rdb.ScriptLoad(ctx, "return 1").Result()
	if err != nil || len(sha) != 40 {
		t.Fatalf("script load = %q err=%v", sha, err)
	}
	if exists, err := rdb.ScriptExists(ctx, sha).Result(); err != nil || len(exists) != 1 || !exists[0] {
		t.Fatalf("script exists = %v err=%v", exists, err)
	}
	if err := rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if exists, err := rdb.ScriptExists(ctx, sha).Result(); err != nil || len(exists) != 1 || exists[0] {
		t.Fatalf("script exists after flush = %v err=%v", exists, err)
	}
	if err := rdb.Eval(ctx, "return 1", []string{}).Err(); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("eval err = %v", err)
	}

	if err := rdb.Do(ctx, "CONFIG", "SET", "timeout", "300").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "SHUTDOWN", "NOSAVE").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "CLIENT", "KILL", "ID", "999999").Err(); err != nil {
		t.Fatal(err)
	}
}
