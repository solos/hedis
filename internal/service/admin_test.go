package service

import (
	"testing"
)

func TestConfigGetPattern(t *testing.T) {
	if !matchConfigPattern("max*", "maxmemory") {
		t.Fatal("expected max* to match maxmemory")
	}
	if matchConfigPattern("max*", "databases") {
		t.Fatal("max* should not match databases")
	}
	s := &service{router: mustTestRouter(t, 1)}
	values := s.configValues()
	if values["databases"] != "16" {
		t.Fatalf("databases = %q", values["databases"])
	}
}

func mustTestRouter(t *testing.T, shards int) *ShardRouter {
	t.Helper()
	r, err := NewShardRouter(shards, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
