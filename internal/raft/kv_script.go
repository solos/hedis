package raft

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
)

var scriptStore sync.Map

func scriptLoadBody(body string) (string, error) {
	sum := sha1.Sum([]byte(body))
	sha := hex.EncodeToString(sum[:])
	scriptStore.Store(sha, body)
	return sha, nil
}

func scriptExistsSHA(sha string) (int64, error) {
	if _, ok := scriptStore.Load(sha); ok {
		return 1, nil
	}
	return 0, nil
}

func scriptFlushAll() error {
	scriptStore = sync.Map{}
	return nil
}

func evalCommand(args []string) (interface{}, error) {
	return nil, errors.New("ERR EVAL is not supported yet")
}

func evalshaCommand(args []string) (interface{}, error) {
	return nil, errors.New("ERR EVALSHA is not supported yet")
}

func scriptCommand(args []string) (interface{}, error) {
	if len(args) < 2 {
		return nil, errors.New("ERR wrong number of arguments for 'script' command")
	}
	switch strings.ToUpper(args[1]) {
	case "LOAD":
		if len(args) != 3 {
			return nil, errors.New("ERR wrong number of arguments for 'script|load' command")
		}
		return scriptLoadBody(args[2])
	case "EXISTS":
		if len(args) != 3 {
			return nil, errors.New("ERR wrong number of arguments for 'script|exists' command")
		}
		return scriptExistsSHA(args[2])
	case "FLUSH":
		if len(args) != 2 {
			return nil, errors.New("ERR wrong number of arguments for 'script|flush' command")
		}
		return nil, scriptFlushAll()
	default:
		return nil, errors.New("ERR unknown subcommand '" + args[1] + "'")
	}
}
