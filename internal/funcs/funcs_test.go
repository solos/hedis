package funcs

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/RoaringBitmap/roaring/roaring64"

	"hedis/internal/seqset"
)

func TestGetSeqFromRB(t *testing.T) {
	rbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 2, 3, 4, 5, 100, 1000),
		roaring64.BitmapOf(5, 100, 1000, 10000),
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
	}
	seqRbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 2, 3),
		roaring64.BitmapOf(2, 3),
		roaring64.BitmapOf(3, 5),
	}

	expectedList := [][]int64{
		[]int64{1, 1, 2, 2, 3, 3},
		[]int64{2, 100, 3, 1000},
		[]int64{3, 1003, 5, 1005},
	}

	for i, _ := range rbList {
		rb := rbList[i]
		seqRb := seqRbList[i]
		expected := expectedList[i]
		actual := GetSeqFromRB(rb, seqRb)
		if !reflect.DeepEqual(actual, expected) {
			//if actual != expected {
			t.Errorf("GetSeqFromRB(%v, %v) = %v; expected %v", rb, seqRb, actual, expected)
		}
	}

}

func TestGetSeqBitmap(t *testing.T) {

	//seqSet *seqset.SeqSet, max int64

	seqsetList := []*seqset.SeqSet{
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{3, 4}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 5}}},
	}

	maxList := []int64{
		5,
		10,
		10,
		10,
	}

	expectedList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 2, 3, 4),
		roaring64.BitmapOf(1, 2, 5, 6, 7, 8, 9, 10),
		roaring64.BitmapOf(5, 6, 7, 8, 9, 10),
		roaring64.BitmapOf(5),
	}

	for i, _ := range seqsetList {
		seqset := seqsetList[i]
		max := maxList[i]
		expected := expectedList[i]
		actual, err := GetSeqBitmap(seqset, max)
		if err != nil {
			t.Errorf("GetSeqBitmap(%v, %d) error;", seqset, max)
			return
		}
		fmt.Println(actual)
		fmt.Println(expected)
		if actual.String() != expected.String() {
			//if actual != expected {
			t.Errorf("GetSeqBitmap(%v, %d) = %v; expected %v", seqset, max, actual, expected)
		}
	}

}
