package raft

// clusterID is the Dragonboat cluster ID used for SyncRead/SyncPropose.
// Set via SetClusterID during service startup; defaults to 128 for tests.
var clusterID uint64 = 128

func SetClusterID(id uint64) {
	clusterID = id
}

func GetClusterID() uint64 {
	return clusterID
}
