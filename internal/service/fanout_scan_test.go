package service

import "testing"

func TestDecodeFanoutScanCursor(t *testing.T) {
	idx, inner, err := decodeFanoutScanCursor("0", 4)
	if err != nil || idx != 0 || inner != "0" {
		t.Fatalf("start cursor: idx=%d inner=%q err=%v", idx, inner, err)
	}

	idx, inner, err = decodeFanoutScanCursor("2:150", 4)
	if err != nil || idx != 2 || inner != "150" {
		t.Fatalf("resume cursor: idx=%d inner=%q err=%v", idx, inner, err)
	}

	for _, bad := range []string{"1", "4:0", "-1:0", "1:", "1:abc"} {
		if _, _, err := decodeFanoutScanCursor(bad, 4); err == nil {
			t.Fatalf("expected error for cursor %q", bad)
		}
	}
}

func TestEncodeFanoutScanCursor(t *testing.T) {
	got := encodeFanoutScanCursor(2, "150")
	if got != "2:150" {
		t.Fatalf("encoded = %q", got)
	}
}
