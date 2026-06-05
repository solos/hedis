package service

import "testing"

func TestNormalizeNodeAddresses(t *testing.T) {
	out, err := normalizeNodeAddresses([]string{"", "  ", "127.0.0.1:6301"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(out) != 1 || out[0] != "127.0.0.1:6301" {
		t.Fatalf("normalizeNodeAddresses = %v, want [127.0.0.1:6301]", out)
	}

	_, err = normalizeNodeAddresses([]string{"", "  "})
	if err == nil {
		t.Fatal("expected error for all-empty addresses")
	}
}
