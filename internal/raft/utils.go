package raft

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

func GenKey(key string, dbindex int) string {
	dbIndex := strconv.Itoa(dbindex)
	dbKey := fmt.Sprintf("%s-%s", dbIndex, key)
	return dbKey
}

func SplitKey(key string) (string, int, error) {

	originalKey := key
	dbIndex := 0
	var err error

	arr := strings.SplitN(key, "-", 2)
	if len(arr) == 2 {
		dbIndex, err = strconv.Atoi(arr[0])
		if err != nil {
			return originalKey, dbIndex, err
		}
		originalKey = arr[1]
	} else {
		err = errors.New("invalid key")

	}
	return originalKey, dbIndex, err
}
