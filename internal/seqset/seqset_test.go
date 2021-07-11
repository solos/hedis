package seqset

import (
	"fmt"
	"testing"
)

func TestParseSeqSet(t *testing.T) {
	list := []string{
		"1",
		"2",
		"3",
	}

	expected := []uint32{
		1,
		2,
		3,
	}
	for i, _ := range list {
		seqset := list[i]
		s, err := ParseSeqSet(seqset)
		if err != nil {
			t.Errorf("%v", err)
		}
		//actual := GetSeqFromRB(rb, seqRb)
		//actual := s.Set
		fmt.Println(s.Set)
		if !s.Contains(expected[i]) {

			t.Errorf("ParseSeqSet(%v) not contains expected %v", s.Set, expected[i])
		}
	}

}
