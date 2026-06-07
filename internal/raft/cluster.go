package raft

// clusterID is the Dragonboat cluster ID used for SyncRead/SyncPropose.
// Set via SetClusterID during service startup; defaults to 128 for tests.
var clusterID uint64 = 128

// useStaleRead enables follower-local reads via StaleRead when true.
var useStaleRead bool

func SetClusterID(id uint64) {
	clusterID = id
}

func GetClusterID() uint64 {
	return clusterID
}

func SetUseStaleRead(enabled bool) {
	useStaleRead = enabled
}
