package base

import (
	"sync"

	"github.com/RoaringBitmap/roaring/roaring64"
)

/*
type List struct {
	lock        sync.RWMutex
	expireAt    uint64
	key         string
	leftBitmap  *roaring64.Bitmap
	rightBitmap *roaring64.Bitmap
}
*/

type KeyNode struct {
	Lock        sync.RWMutex
	Key         string
	KeyType     string
	ExpireAt    uint64
	UpdatedAt   uint64
	SyncedAt    uint64
	Bitmap      *roaring64.Bitmap
	LeftBitmap  *roaring64.Bitmap
	RightBitmap *roaring64.Bitmap
}

const (
	ResultCodeSuccess uint64 = 0
	ResultCodeFailure uint64 = 1
)
