package raft

import "sync"

// clusterID is the Dragonboat cluster ID used for SyncRead/SyncPropose.
// Set via SetClusterID during service startup; defaults to 128 for tests.
var clusterID uint64 = 128

// useStaleRead enables follower-local reads via StaleRead when true.
var useStaleRead bool

// singleNodeMode skips Raft consensus for writes when true.
var singleNodeMode bool

// diskKVRegistry maps clusterID -> *DiskKV for direct access in single-node mode.
var diskKVRegistry sync.Map

func SetClusterID(id uint64) {
	clusterID = id
}

func GetClusterID() uint64 {
	return clusterID
}

func SetUseStaleRead(enabled bool) {
	useStaleRead = enabled
}

// SetSingleNodeMode enables direct-apply mode that bypasses Raft for writes.
func SetSingleNodeMode(enabled bool) {
	singleNodeMode = enabled
}

// RegisterDiskKV registers a DiskKV instance for direct access.
func RegisterDiskKV(clusterID uint64, d *DiskKV) {
	diskKVRegistry.Store(clusterID, d)
}

func getDiskKV(cid uint64) *DiskKV {
	if v, ok := diskKVRegistry.Load(cid); ok {
		return v.(*DiskKV)
	}
	return nil
}
