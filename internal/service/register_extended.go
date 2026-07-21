package service

import raft "hedis/internal/raft"

func init() {
	registerExtendedCommands()
}

func registerExtendedCommands() {
	commandRegistry["rename"] = raft.Rename
	commandRegistry["renamenx"] = raft.Renamenx
	commandRegistry["copy"] = raft.Copy
	commandRegistry["unlink"] = raft.Unlink
	commandRegistry["touch"] = raft.Touch
	commandRegistry["randomkey"] = raft.Randomkey
	commandRegistry["getset"] = raft.Getset
	commandRegistry["append"] = raft.Append
	commandRegistry["strlen"] = raft.Strlen
	commandRegistry["setex"] = raft.Setex
	commandRegistry["setnx"] = raft.Setnx
	commandRegistry["getdel"] = raft.Getdel
	commandRegistry["getex"] = raft.Getex
	commandRegistry["msetnx"] = raft.Msetnx
	commandRegistry["lindex"] = raft.Lindex
	commandRegistry["lset"] = raft.Lset
	commandRegistry["linsert"] = raft.Linsert
	commandRegistry["ltrim"] = raft.Ltrim
	commandRegistry["lrem"] = raft.Lrem
	commandRegistry["lpos"] = raft.Lpos
	commandRegistry["blpop"] = raft.Blpop
	commandRegistry["brpop"] = raft.Brpop
	commandRegistry["brpoplpush"] = raft.Brpoplpush
	commandRegistry["xrevrange"] = raft.Xrevrange
	commandRegistry["xdel"] = raft.Xdel
	commandRegistry["xtrim"] = raft.Xtrim
	commandRegistry["xinfo"] = raft.Xinfo
	commandRegistry["xgroup"] = raft.Xgroup
	commandRegistry["xreadgroup"] = raft.Xreadgroup
	commandRegistry["xack"] = raft.Xack
	commandRegistry["eval"] = raft.Eval
	commandRegistry["evalsha"] = raft.Evalsha
	commandRegistry["script"] = raft.Script
}
