package utils

import (
	"strconv"
	"strings"
)

// GetIndexes 解析字节数组参数为 uint64 索引列表
func GetIndexes(args [][]byte) ([]uint64, error) {
	indexes := make([]uint64, 0, len(args))
	for _, arg := range args {
		trimmed := strings.TrimSpace(string(arg))
		if trimmed == "" {
			continue
		}
		num, err := strconv.ParseUint(trimmed, 10, 64)
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, num)
	}
	return indexes, nil
}

// GetValues 解析字节数组参数为 uint64 数值列表
func GetValues(args [][]byte) ([]uint64, error) {
	values := make([]uint64, 0, len(args))
	for _, arg := range args {
		trimmed := strings.TrimSpace(string(arg))
		if trimmed == "" {
			continue
		}
		num, err := strconv.ParseUint(trimmed, 10, 64)
		if err != nil {
			return nil, err
		}
		values = append(values, num)
	}
	return values, nil
}

// GetStringValues 解析字节数组参数为字符串列表
func GetStringValues(args [][]byte) []string {
	values := make([]string, 0, len(args))
	for _, arg := range args {
		values = append(values, string(arg))
	}
	return values
}