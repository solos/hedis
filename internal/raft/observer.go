package raft

import "time"

// CommandObserver records commands executed outside service.Send (e.g. BZPOP internal writes).
var CommandObserver func(args []string, elapsed time.Duration, addr string)
