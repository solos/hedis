package raft

import (
	"encoding/binary"
	"testing"
)

func TestRaftInt64Response(t *testing.T) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, 42)

	val, err := raftInt64Response(RedisResponse{Response: buf})
	if err != nil || val != 42 {
		t.Fatalf("raftInt64Response = (%d, %v), want (42, nil)", val, err)
	}

	_, err = raftInt64Response(RedisResponse{Response: []byte{1, 2}})
	if err == nil {
		t.Fatal("expected error for short response")
	}

	_, err = raftInt64Response(RedisResponse{Response: "not bytes"})
	if err == nil {
		t.Fatal("expected error for non-byte response")
	}
}

func TestRaftValueHelpers(t *testing.T) {
	val, err := raftValueInt64(RedisResponse{Response: int64(7)})
	if err != nil || val != 7 {
		t.Fatalf("raftValueInt64 direct = (%d, %v)", val, err)
	}

	i, err := raftValueInt(RedisResponse{Response: 1})
	if err != nil || i != 1 {
		t.Fatalf("raftValueInt = (%d, %v)", i, err)
	}

	slice, err := raftValueInt64Slice(RedisResponse{Response: []int64{1, 2}})
	if err != nil || len(slice) != 2 {
		t.Fatalf("raftValueInt64Slice = (%v, %v)", slice, err)
	}

	strs, err := raftValueStringSlice(RedisResponse{Response: []string{"a"}})
	if err != nil || len(strs) != 1 || strs[0] != "a" {
		t.Fatalf("raftValueStringSlice = (%v, %v)", strs, err)
	}

	_, err = raftValueInt64(RedisResponse{Response: "bad"})
	if err == nil {
		t.Fatal("expected error for invalid int64 response")
	}
}

func TestRaftScanAndHmgetHelpers(t *testing.T) {
	cursor, items, err := raftScanResult(RedisResponse{Response: []interface{}{"0", []string{"a", "b"}}})
	if err != nil || cursor != "0" || len(items) != 2 {
		t.Fatalf("raftScanResult = (%q, %v, %v)", cursor, items, err)
	}

	_, _, err = raftScanResult(RedisResponse{Response: []interface{}{1, []string{}}})
	if err == nil {
		t.Fatal("expected error for invalid scan cursor type")
	}

	_, err = unmarshalJSONStringSlice(RedisResponse{Response: []byte(`["x","y"]`)})
	if err != nil {
		t.Fatalf("unmarshalJSONStringSlice: %v", err)
	}

	_, err = unmarshalJSONStringSlice(RedisResponse{Response: "not-json-bytes"})
	if err == nil {
		t.Fatal("expected error for invalid json bytes type")
	}
}

