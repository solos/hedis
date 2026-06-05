//go:build legacy

package bitmap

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
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
	}
	seqRbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 2, 3),
		roaring64.BitmapOf(2, 3),
		roaring64.BitmapOf(3, 5),
		roaring64.BitmapOf(3, 3),
	}

	expectedList := [][]int64{
		[]int64{1, 1, 2, 2, 3, 3},
		[]int64{2, 100, 3, 1000},
		[]int64{3, 1003, 5, 1005},
		[]int64{3, 1003},
	}

	for i := range rbList {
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
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{3, 3}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{3, 4}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{7, 10}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 5}, seqset.Seq{100, 105}}},
	}

	maxList := []int64{
		5,
		5,
		10,
		10,
		10,
		10,
	}

	expectedList := []*roaring64.Bitmap{
		roaring64.BitmapOf(3),
		roaring64.BitmapOf(1, 2, 3, 4),
		roaring64.BitmapOf(1, 2, 5, 6, 7, 8, 9, 10),
		roaring64.BitmapOf(5, 6, 7, 8, 9, 10),
		roaring64.BitmapOf(7, 8, 9, 10),
		roaring64.BitmapOf(5, 100, 101, 102, 103, 104, 105),
	}

	for i := range seqsetList {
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

func TestBitcount(t *testing.T) {

	index := 0
	key := "__x"
	rbList := [][]uint64{
		[]uint64{0, 1},
		[]uint64{1, 2, 3, 4, 5, 100, 1000},
		[]uint64{5, 100, 1000, 10000},
		[]uint64{1000, 1002, 1003, 1004, 1005, 1006},
		[]uint64{1, 1002, 1003, 1004, 1005, 1006},
	}

	seqRbList := [][]int64{
		[]int64{1, -1},
		[]int64{1, 2},
		[]int64{2, 3},
		[]int64{1000, 1006},
		[]int64{0, -1},
	}

	hasRanges := []bool{
		true,
		true,
		true,
		true,
		true,
	}

	expectedList := []int64{
		0,
		2,
		2,
		0,
		6,
	}

	for i := range rbList {
		rb := rbList[i]
		clear(index, key)
		setbits(index, key, true, rb)
		seqRb := seqRbList[i]
		expected := expectedList[i]
		hasRange := hasRanges[i]
		start := seqRb[0]
		end := seqRb[1]
		actual, err := bitcount(index, key, hasRange, start, end)
		if err != nil {
			t.Errorf("%v", err)
			return
		}
		if actual != expected {
			//if actual != expected {
			t.Errorf("bitcount(%d, %s, %t, %d, %d) = %d; expected %d", index, key, hasRange, start, end, actual, expected)
		}
	}

}

/*
func TestSetBits(t *testing.T) {

	list := [][]int64{
		[]int64{1, 2, 3},
		[]int64{1000, 2000, 3000},
		[]int64{12, 2333, 333333},
		[]int64{0, 2333, 333333},
	}

	expected := [][]int64{
		[]int64{1, 2, 3},
		[]int64{1000, 2000, 3000},
		[]int64{12, 2333, 333333},
		[]int64{0, 2333, 333333},
	}

	for i := range list {
		bits := list[i]
		expect := expected[i]
		//Setbits()
		//todo
	}

}
*/

func TestBitindexof(t *testing.T) {

	rbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(1, 2, 3, 4, 5, 100, 1000),
		roaring64.BitmapOf(5, 100, 1000, 10000),
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
	}

	numberList := []int64{
		1,
		100,
		5,
		1002,
		1006,
	}

	expectedList := []int64{
		2,
		6,
		1,
		2,
		6,
	}

	for i := range rbList {
		rb := rbList[i]
		expected := expectedList[i]
		number := numberList[i]
		actual := Bitindexof(rb, number)
		if actual != expected {
			t.Errorf("Bitindexof(%v, %d) = %d; expected %d", rb, number, actual, expected)
		}
	}

}

func TestBitindexesof(t *testing.T) {

	index := 0
	key := "__test"
	rbList := [][]uint64{
		[]uint64{0, 1},
		[]uint64{1, 2, 3, 4, 5, 100, 1000},
		[]uint64{5, 100, 1000, 10000},
		[]uint64{1000, 1002, 1003, 1004, 1005, 1006},
		[]uint64{1, 1002, 1003, 1004, 1005, 1006},
	}

	numberList := [][]uint64{
		[]uint64{1, 2},
		[]uint64{2, 3, 5},
		[]uint64{5, 1000, 1001},
		[]uint64{1003, 1005, 1006},
		[]uint64{1003, 1004, 1005},
	}

	expectedList := [][]int64{
		[]int64{2, -1},
		[]int64{2, 3, 5},
		[]int64{1, 3, -1},
		[]int64{3, 5, 6},
		[]int64{3, 4, 5},
	}

	for i := range rbList {
		rb := rbList[i]
		clear(index, key)
		setbits(index, key, true, rb)
		expected := expectedList[i]
		numbers := numberList[i]
		actual, err := bitindexesof(index, key, numbers)
		if err != nil {
			t.Errorf("%v", err)
			return
		}
		if !reflect.DeepEqual(actual, expected) {
			t.Errorf("Bitindexesof(%v, %v) = %v; expected %d", rb, numbers, actual, expected)
		}
	}
}

func TestBitand(t *testing.T) {

	rbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(1, 2, 3, 4, 5, 100, 1000),
		roaring64.BitmapOf(5, 100, 1000, 10000),
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
	}

	andRbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(3, 4, 5, 100, 1000),
		roaring64.BitmapOf(10000, 1000003),
		roaring64.BitmapOf(1000, 1006),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
	}

	numberList := []int64{
		1,
		-1,
		100,
		5,
		1002,
		1006,
		1,
		2,
		3,
		-1,
	}

	expectedList := [][]int64{
		[]int64{1},
		[]int64{1},
		[]int64{3, 4, 5, 100, 1000},
		[]int64{10000},
		[]int64{1000, 1006},
		[]int64{1, 1005, 1006},
		[]int64{1},
		[]int64{1, 1005},
		[]int64{1, 1005, 1006},
		[]int64{3},
	}

	for i := range rbList {
		rb := rbList[i]
		andRb := andRbList[i]
		expected := expectedList[i]
		number := numberList[i]
		actual := bitAnd(rb, andRb, number)
		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("Bitand(%v, %v, %d) = %v; expected %v", rb, andRb, number, actual, expected)
		}
	}

}

func TestBitor(t *testing.T) {

	rbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(1, 2, 3, 4, 5, 100, 1000),
		roaring64.BitmapOf(5, 100, 1000, 10000),
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
	}

	orRbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(3, 4, 5, 100, 1000),
		roaring64.BitmapOf(10000, 1000003),
		roaring64.BitmapOf(1000, 1006),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
	}

	numberList := []int64{
		5,
		-1,
		100,
		5,
		1002,
		1006,
		3,
		1,
		-1,
	}

	expectedList := [][]int64{
		[]int64{0, 1, 3},
		[]int64{3},
		[]int64{1, 2, 3, 4, 5, 100, 1000},
		[]int64{5, 100, 1000, 10000, 1000003},
		[]int64{1000, 1002, 1003, 1004, 1005, 1006},
		[]int64{1, 1002, 1003, 1004, 1005, 1006, 1008},
		[]int64{1, 1002, 1003},
		[]int64{1},
		[]int64{7},
	}

	for i := range rbList {
		rb := rbList[i]
		orRb := orRbList[i]
		expected := expectedList[i]
		number := numberList[i]
		actual := bitOr(rb, orRb, number)
		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("Bitor(%v, %v, %d) = %v; expected %v", rb, orRb, number, actual, expected)
		}
	}

}

func TestBitnot(t *testing.T) {

	rbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(0, 1),
		roaring64.BitmapOf(1, 2, 3, 4, 5, 100, 1000),
		roaring64.BitmapOf(5, 100, 1000, 10000),
		roaring64.BitmapOf(1000, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
		roaring64.BitmapOf(1, 1002, 1003, 1004, 1005, 1006),
	}

	notRbList := []*roaring64.Bitmap{
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(1, 3),
		roaring64.BitmapOf(3, 4, 5, 100, 1000),
		roaring64.BitmapOf(10000, 1000003),
		roaring64.BitmapOf(1000, 1006),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
		roaring64.BitmapOf(1, 1005, 1006, 1008),
	}

	numberList := []int64{
		1,
		-1,
		100,
		5,
		1002,
		1006,
		5,
		1,
		2,
		-1,
	}

	expectedList := [][]int64{
		[]int64{0},
		[]int64{1},
		[]int64{1, 2},
		[]int64{5, 100, 1000},
		[]int64{1002, 1003, 1004, 1005},
		[]int64{1002, 1003, 1004},
		[]int64{1002, 1003, 1004},
		[]int64{1002},
		[]int64{1002, 1003},
		[]int64{3},
	}

	for i := range rbList {
		rb := rbList[i]
		notRb := notRbList[i]
		expected := expectedList[i]
		number := numberList[i]
		actual := bitNot(rb, notRb, number)
		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("Bitnot(%v, %v, %d) = %v; expected %v", rb, notRb, number, actual, expected)
		}
	}

}

func TestBitseq(t *testing.T) {

	index := 1
	key := "__x"
	setbits(index, key, true, []uint64{1, 3, 5, 7, 9, 11, 13, 15, 17})
	seqsetList := []*seqset.SeqSet{
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{3, 3}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{3, 4}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{7, 10}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 5}, seqset.Seq{100, 105}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{4, 4}}},
	}
	//todo delkey

	expectedList := [][]int64{
		[]int64{3, 5},
		[]int64{1, 1, 2, 3, 3, 5, 4, 7},
		[]int64{1, 1, 2, 3, 5, 9, 6, 11, 7, 13, 8, 15, 9, 17},
		[]int64{5, 9, 6, 11, 7, 13, 8, 15, 9, 17},
		[]int64{7, 13, 8, 15, 9, 17},
		[]int64{5, 9},
		[]int64{4, 7},
	}

	for i := range seqsetList {
		sq := seqsetList[i]
		expected := expectedList[i]
		actual, err := bitseq(index, sq.String(), key)
		t.Logf("bitseq")
		if err != nil {
			t.Errorf("%v", err)
		}

		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("bitseq(%d, %s, %v) = %v; expected %v", index, key, sq.String(), actual, expected)
		}
	}

}

func TestGetBits(t *testing.T) {

	index := 1
	key := "__x"
	setbits(index, key, true, []uint64{1, 3, 5, 7, 9, 11, 13, 15, 17})
	seqsetList := []*seqset.SeqSet{
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{3, 3}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{3, 4}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{1, 2}, seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 0}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{7, 10}}},
		&seqset.SeqSet{Set: []seqset.Seq{seqset.Seq{5, 5}, seqset.Seq{100, 105}}},
	}
	//todo delkey

	expectedList := [][]int64{
		[]int64{3, 5},
		[]int64{1, 1, 2, 3, 3, 5, 4, 7},
		[]int64{1, 1, 2, 3, 5, 9, 6, 11, 7, 13, 8, 15, 9, 17},
		[]int64{5, 9, 6, 11, 7, 13, 8, 15, 9, 17},
		[]int64{7, 13, 8, 15, 9, 17},
		[]int64{5, 9},
	}

	for i := range seqsetList {
		sq := seqsetList[i]
		expected := expectedList[i]
		actual, err := bitseq(index, sq.String(), key)
		if err != nil {
			t.Errorf("%v", err)
		}

		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("bitseq(%d, %s, %v) = %v; expected %v", index, key, sq.String(), actual, expected)
		}
	}
	clear(index, key)
}

func TestBitrange(t *testing.T) {

	index := 0
	key := "__x"
	rbList := [][]uint64{
		[]uint64{0, 1},
		[]uint64{1, 2, 3, 4, 5, 100, 1000},
		[]uint64{5, 100, 1000, 10000},
		[]uint64{1000, 1002, 1003, 1004, 1005, 1006},
		[]uint64{1, 1002, 1003, 1004, 1005, 1006},
	}

	seqRbList := [][]int64{
		[]int64{1, 2},
		[]int64{2, 3},
		[]int64{2, 3},
		[]int64{4, 5},
		[]int64{3, 5},
	}

	expectedList := [][]int64{
		[]int64{0, 1},
		[]int64{2, 3},
		[]int64{100, 1000},
		[]int64{1004, 1005},
		[]int64{1003, 1004, 1005},
	}

	for i := range rbList {
		rb := rbList[i]
		clear(index, key)
		setbits(index, key, true, rb)
		seqRb := seqRbList[i]
		expected := expectedList[i]
		start := seqRb[0]
		end := seqRb[1]
		actual, err := bitrange(index, key, start, end)
		if err != nil {
			t.Errorf("%v", err)
			return
		}
		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("bitrange(%d, %s, %d, %d) = %v; expected %v", index, key, start, end, actual, expected)
		}
	}

}

func TestBitofindexes(t *testing.T) {

	index := 0
	key := "__x"
	rbList := [][]uint64{
		[]uint64{0, 1},
		[]uint64{1, 2, 3, 4, 5, 100, 1000},
		[]uint64{5, 100, 1000, 10000},
		[]uint64{1000, 1002, 1003, 1004, 1005, 1006},
		[]uint64{1, 1002, 1003, 1004, 1005, 1006},
	}

	seqRbList := [][]uint64{
		[]uint64{1, 2},
		[]uint64{2, 3, 5},
		[]uint64{2, 3, 4},
		[]uint64{4, 5, 6},
		[]uint64{3, 4, 5},
	}

	expectedList := [][]int64{
		[]int64{1, -1},
		[]int64{3, 4, 100},
		[]int64{1000, 10000, -1},
		[]int64{1005, 1006, -1},
		[]int64{1004, 1005, 1006},
	}

	for i := range rbList {
		rb := rbList[i]
		clear(index, key)
		setbits(index, key, true, rb)
		indexes := seqRbList[i]
		expected := expectedList[i]
		actual, err := bitofindexes(index, key, indexes)
		if err != nil {
			t.Errorf("%v", err)
			return
		}
		if fmt.Sprint(actual) != fmt.Sprint(expected) {
			t.Errorf("bitofindexes(%d, %s, %v) = %v; expected %v", index, key, indexes, actual, expected)
		}
	}

}

func TestBitIndexOf(t *testing.T) {
}
