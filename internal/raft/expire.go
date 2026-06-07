package raft

import (
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/lni/dragonboat/v3"
)

const expirePurgeInterval = 30 * time.Second

func deleteExpiredStringKey(bitdb *sync.Map, kvdb *pebbledb, key string) (bool, error) {
	if isBitmapKey(bitdb, key) {
		return false, nil
	}
	v, err := kvdb.lookup([]byte(key))
	if err == pebble.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	obj, err := unmarshalValue(v)
	if err != nil {
		return false, err
	}
	if !isValueExpired(obj) {
		return false, nil
	}
	if err := deleteOneKey(bitdb, kvdb, key); err != nil {
		return false, err
	}
	return true, nil
}

func purgeExpiredKeys(bitdb *sync.Map, kvdb *pebbledb) (int64, error) {
	iter := kvdb.db.NewIter(kvdb.ro)
	defer iter.Close()

	var keys []string
	for iter.First(); iter.Valid(); iter.Next() {
		key := string(iter.Key())
		if key == appliedIndexKey || strings.Contains(key, ":") {
			continue
		}
		obj, err := unmarshalValue(iter.Value())
		if err != nil || obj.ExpireAt == 0 || !isValueExpired(obj) {
			continue
		}
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		return 0, nil
	}

	batch := kvdb.db.NewBatch()
	for _, key := range keys {
		bitdb.Delete(key)
		deleteCompositeSubkeys(batch, key)
		batch.Delete([]byte(key), nil)
	}
	if err := kvdb.db.Apply(batch, kvdb.wo); err != nil {
		return 0, err
	}
	return int64(len(keys)), nil
}

func deleteExpiredAfterGet(nh *dragonboat.NodeHost, db int, key string, clusterID uint64) {
	_, err := raftWrite(nh, RedisCommand{
		DB:        db,
		ClusterID: clusterID,
		Args:      []string{"delexpired", key},
	})
	if err != nil {
		slog.Error("failed to delete expired key after GET", "key", key, "error", err)
	}
}

// StartExpirePurger periodically proposes purge of expired string keys on each shard leader.
func StartExpirePurger(nh *dragonboat.NodeHost, nodeID uint64, clusterIDs []uint64) {
	if len(clusterIDs) == 0 {
		clusterIDs = []uint64{GetClusterID()}
	}
	go func() {
		ticker := time.NewTicker(expirePurgeInterval)
		defer ticker.Stop()
		for range ticker.C {
			for _, clusterID := range clusterIDs {
				leaderID, _, err := nh.GetLeaderID(clusterID)
				if err != nil || leaderID != nodeID {
					continue
				}
				if _, err := raftWrite(nh, RedisCommand{
					ClusterID: clusterID,
					Args:      []string{"_purgeexpired"},
				}); err != nil {
					slog.Debug("expire purge failed", "cluster", clusterID, "error", err)
				}
			}
		}
	}()
}
