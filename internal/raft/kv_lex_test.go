package raft

import "testing"

func TestLexCompareEmptyBound(t *testing.T) {
	if !compareLexMin("a", "[") {
		t.Fatal("[ min should include member a")
	}
	if !compareLexMin("", "[") {
		t.Fatal("[ min should include empty member")
	}
	if compareLexMin("", "(") {
		t.Fatal("( min should exclude empty member")
	}
	if !compareLexMax("", "[") {
		t.Fatal("[ max should include empty member")
	}
	if compareLexMax("a", "[") {
		t.Fatal("[ max should exclude non-empty member a")
	}
}

func TestLexCompareInclusiveExclusive(t *testing.T) {
	if !compareLexMin("b", "[b") {
		t.Fatal("[b min should include b")
	}
	if compareLexMin("b", "(b") {
		t.Fatal("(b min should exclude b")
	}
	if !compareLexMax("a", "(b") {
		t.Fatal("(b max should include a")
	}
	if compareLexMax("b", "(b") {
		t.Fatal("(b max should exclude b")
	}
}

func TestLexCompareInfinityBounds(t *testing.T) {
	if !compareLexMin("anything", "-") {
		t.Fatal("- min should include any member")
	}
	if !compareLexMax("anything", "+") {
		t.Fatal("+ max should include any member")
	}
	if compareLexMin("anything", "+") {
		t.Fatal("+ min should exclude any member")
	}
}
