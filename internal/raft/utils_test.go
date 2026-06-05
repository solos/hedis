package raft

import "testing"

func TestPrefixCommandKeysSetStore(t *testing.T) {
	args := []string{"sdiffstore", "out", "2", "k1", "k2"}
	PrefixCommandKeys("sdiffstore", args, 1)
	if args[1] != "1-out" {
		t.Fatalf("dest key = %q, want %q", args[1], "1-out")
	}
	if args[2] != "2" {
		t.Fatalf("numkeys = %q, want %q", args[2], "2")
	}
	if args[3] != "1-k1" || args[4] != "1-k2" {
		t.Fatalf("source keys = %v, want [1-k1 1-k2]", args[3:])
	}
}

func TestDisplayKey(t *testing.T) {
	if got := DisplayKey("0-mykey", 0); got != "mykey" {
		t.Fatalf("DisplayKey = %q, want mykey", got)
	}
	if got := DisplayKey("1-a-b", 1); got != "a-b" {
		t.Fatalf("DisplayKey = %q, want a-b", got)
	}
	if got := DisplayKey("mykey", 0); got != "mykey" {
		t.Fatalf("DisplayKey unprefixed = %q, want mykey", got)
	}
}

func TestParseSetStoreKeys(t *testing.T) {
	_, keys, err := parseSetStoreKeys([]string{"sdiffstore", "out", "2", "a", "b"}, "sdiffstore")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("keys = %v", keys)
	}
	_, _, err = parseSetStoreKeys([]string{"sdiffstore", "out", "2", "a"}, "sdiffstore")
	if err == nil {
		t.Fatal("expected syntax error for missing key")
	}
}

func TestParseZSetStoreKeys(t *testing.T) {
	_, numKeys, keys, err := parseZSetStoreKeys([]string{"zunionstore", "out", "2", "a", "b"}, "zunionstore")
	if err != nil {
		t.Fatal(err)
	}
	if numKeys != 2 || len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("numKeys=%d keys=%v", numKeys, keys)
	}

	_, _, _, err = parseZSetStoreKeys([]string{"zinterstore", "out", "foo", "a"}, "zinterstore")
	if err == nil {
		t.Fatal("expected syntax error for invalid numkeys")
	}

	_, _, _, err = parseZSetStoreKeys([]string{"zunionstore", "out", "0", "a"}, "zunionstore")
	if err == nil {
		t.Fatal("expected syntax error for zero numkeys")
	}
}
