package service

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestRedisCompatStreamRead(t *testing.T) {
	rdb := compatClient(t)
	defer rdb.Close()
	ctx := context.Background()

	stream := compatKey("stream")

	id, err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		ID:     "1-0",
		Values: map[string]interface{}{"event": "created"},
	}).Result()
	if err != nil || id != "1-0" {
		t.Fatalf("xadd 1 = %q err=%v", id, err)
	}
	id, err = rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		ID:     "2-0",
		Values: map[string]interface{}{"event": "updated"},
	}).Result()
	if err != nil || id != "2-0" {
		t.Fatalf("xadd 2 = %q err=%v", id, err)
	}

	length, err := rdb.XLen(ctx, stream).Result()
	if err != nil || length != 2 {
		t.Fatalf("xlen = %d err=%v", length, err)
	}

	entries, err := rdb.XRange(ctx, stream, "-", "+").Result()
	if err != nil || len(entries) != 2 {
		t.Fatalf("xrange = %d err=%v", len(entries), err)
	}
	if entries[0].ID != "1-0" || entries[0].Values["event"] != "created" {
		t.Fatalf("first entry = %+v", entries[0])
	}

	streams, err := rdb.XRead(ctx, &redis.XReadArgs{
		Streams: []string{stream, "0"},
		Count:   1,
	}).Result()
	if err != nil || len(streams) != 1 || len(streams[0].Messages) != 1 {
		t.Fatalf("xread = %+v err=%v", streams, err)
	}
	if streams[0].Messages[0].ID != "1-0" {
		t.Fatalf("xread message = %+v", streams[0].Messages[0])
	}

	typ, err := rdb.Type(ctx, stream).Result()
	if err != nil || typ != "stream" {
		t.Fatalf("type = %q err=%v", typ, err)
	}

	if err := rdb.Del(ctx, stream).Err(); err != nil {
		t.Fatal(err)
	}
}
