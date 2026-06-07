package raft

import "encoding/binary"

// ResponseInt64 extracts an int64 from a RedisResponse produced by DiskKV.
func ResponseInt64(resp RedisResponse) (int64, error) {
	switch v := resp.Response.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case []byte:
		if len(v) != 8 {
			return 0, errInvalidResponse
		}
		return int64(binary.BigEndian.Uint64(v)), nil
	default:
		return 0, errInvalidResponse
	}
}

var errInvalidResponse = errorString(InvalidResponseErr)

type errorString string

func (e errorString) Error() string { return string(e) }
