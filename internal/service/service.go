package service

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	"github.com/lni/dragonboat/v3/logger"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"github.com/tidwall/redcon"

	"hedis/internal/auth"
	raft "hedis/internal/raft"
)

// ... (省略 Config 和其他结构体定义，保持不变) ...
const usage = `{{NAME}} version: {{VERSION}} ({{GITSHA}})

Usage: {{NAME}} [-n id] [-a addr] [options]
Basic options:
  -v               : display version
  -h               : display help, this screen
  -a addr          : bind to address  (default: 127.0.0.1:11001)
  -n id            : node ID  (default: 1)
  -d dir           : data directory  (default: data)
  -j addr          : leader address of a cluster to join
  -l level         : log level  (default: info) [debug,verb,info,warn,silent]
Security options:
  --tls-cert path  : path to TLS certificate
  --tls-key path   : path to TLS private key
  --auth auth      : cluster authorization, shared by all servers and clients
Networking options:
  --advertise addr : advertise address  (default: network bound address)
Advanced options:
  --nosync         : turn off syncing data to disk after every write. This leads
                     to faster write operations but opens up the chance for data
                     loss due to catastrophic events such as power failure.
  --openreads      : allow followers to process read commands, but with the
                     possibility of returning stale data.
  --localtime      : have the raft machine time synchronized with the local
                     server rather than the public internet. This will run the
                     risk of time shifts when the local server time is
                     drastically changed during live operation.
  --init-run-quit  : initialize a bootstrap operation and then quit.
`

// Config is the configuration for managing the behavior of the application.
// This must be fill out prior and then passed to the uhaha.Main() function.
type Config struct {
       cmds      map[string]command // appended by AddCommand
       catchall  command            // set by AddCatchallCommand
       services  []serviceEntry     // appended by AddService
       jsonType  reflect.Type       // used by UseJSONSnapshots
       jsonSnaps bool               // used by UseJSONSnapshots

       // Name gives the server application a name. Default "uhaha-app"
       Name string

       // Version of the application. Default "0.0.0"
       Version string

       // GitSHA of the application.
       GitSHA string

       // Flag is used to manage the application startup flags.
       Flag struct {
               // Custom tells Main to not automatically parse the application startup
               // flags. When set it is up to the user to parse the os.Args manually
               // or with a different library.
               Custom bool
               // Usage is an optional function that allows for altering the usage
               // message.
               Usage func(usage string) string
               // PreParse is an optional function that allows for adding command line
               // flags before the user flags are parsed.
               PreParse func()
               // PostParse is an optional function that fires after user flags are
               // parsed.
               PostParse func()
       }

       // UseJSONSnapshots is a convienence field that tells the machine to use
       // JSON as the format for all snapshots and restores. This may be good for
       // small simple data models which have types that can be fully marshalled
       // into JSON, ie. all imporant data fields need to exportable (Capitalized).
       // For more complicated or specialized data, it's proabably best to assign
       // custom functions to the Config.Snapshot and Config.Restore fields.
       // It's invalid to set this field while also setting Snapshot and/or
       // Restore. Default false
       UseJSONSnapshots bool

       // Tick fires at regular intervals as specified by TickDelay. This function
       // can be used to make updates to the database.
       Tick func(m *sm.IOnDiskStateMachine)

       // DataDirReady is an optional callback function that fires containing the
       // path to the directory where all the logs and snapshots are stored.
       DataDirReady func(dir string)

       // LogReady is an optional callback function that fires when the logger has
       // been initialized. The logger is can be safely used concurrently.
       LogReady func(log Logger)

       // ServerReady is an optional callback function that fires when the server
       // socket is listening and is ready to accept incoming connections. The
       // network address, auth, and tls-config are provided to allow for
       // background connections to be made to self, if desired.
       ServerReady func(addr, auth string, tlscfg *tls.Config)

       // ConnOpened is an optional callback function that fires when a new
       // network connection was opened on this machine. You can accept or deny
       // the connection, and optionally provide a client-specific context that
       // stick around until the connection is closed with ConnClosed.
       ConnOpened func(addr string) (context interface{}, accept bool)

       // ConnClosed is an optional callback function that fires when a network
       // connection has been closed on this machine.
       ConnClosed func(context interface{}, addr string)

       LocalTime   bool          // default false
       TickDelay   time.Duration // default 200ms
       BackupPath  string        // default ""
       InitialData interface{}   // default nil
       NodeID      string        // default "1"
       Addr        string        // default ":11001"
       DataDir     string        // default "data"
       LogOutput   io.Writer     // default os.Stderr
       LogLevel    string        // default "notice"
       JoinAddr    string        // default ""
       Backend     Backend       // default LevelDB
       NoSync      bool          // default false
       OpenReads   bool          // default false
       MaxPool     int           // default 8
       TLSCertPath string        // default ""
       TLSKeyPath  string        // default ""
       Auth        string        // default ""
       Advertise   string        // default ""
       TryErrors   bool          // default false (return TRY instead of MOVED)
       InitRunQuit bool          // default false
}

// The Backend database format used for storing Raft logs and meta data.
type Backend int

const (
       // LevelDB is an on-disk LSM (LSM log-structured merge-tree) database. This
       // format is optimized for fast sequential reads and writes, which is ideal
       // for most Raft implementations. This is the default format used by Uhaha.
       LevelDB Backend = iota
       // Bolt is an on-disk single-file b+tree database. This format has been a
       // popular choice for Go-based Raft implementations for years.
       Bolt
)

func (conf *Config) def() {
       if conf.Addr == "" {
               conf.Addr = "127.0.0.1:11001"
       }
       if conf.Version == "" {
               conf.Version = "0.0.0"
       }
       if conf.Name == "" {
               conf.Name = "uhaha-app"
       }
       if conf.NodeID == "" {
               conf.NodeID = "1"
       }
       if conf.DataDir == "" {
               conf.DataDir = "data"
       }
       if conf.LogLevel == "" {
               conf.LogLevel = "info"
       }
       if conf.LogOutput == nil {
               conf.LogOutput = os.Stderr
       }
       if conf.TickDelay == 0 {
               conf.TickDelay = time.Millisecond * 200
       }
       if conf.MaxPool == 0 {
               conf.MaxPool = 8
       }
}

func confInit(conf *Config) {
}

func (conf *Config) addCommand(kind byte, name string,
       fn func(m *sm.IOnDiskStateMachine, args []string) (interface{}, error),
) {
       name = strings.ToLower(name)
       if conf.cmds == nil {
               conf.cmds = make(map[string]command)
       }
       conf.cmds[name] = command{kind, func(m *sm.IOnDiskStateMachine, nh *dragonboat.NodeHost,
               args []string) (interface{}, error) {
               return fn(m, args)
       }}
}

// AddService adds a custom client network service, such as HTTP or gRPC.
// By default, a Redis compatible service is already included.
func (conf *Config) AddService(sniff func(rd io.Reader) bool,
       acceptor func(s Service, ln net.Listener),
) {
       conf.services = append(conf.services, serviceEntry{sniff, acceptor})
}

type serviceEntry struct {
	sniff    func(rd io.Reader) bool
	acceptor func(s Service, ln net.Listener)
}

type command struct {
       kind byte // 's' system, 'r' read, 'w' write
       fn   func(m *sm.IOnDiskStateMachine, nh *dragonboat.NodeHost, args []string) (interface{}, error)
}

// Logger is the logger used by Uhaha for printing all console messages.
type Logger interface {
       Debugf(format string, args ...interface{})
       Debug(args ...interface{})
       Debugln(args ...interface{})
       Verbf(format string, args ...interface{})
       Verb(args ...interface{})
       Verbln(args ...interface{})
       Noticef(format string, args ...interface{})
       Notice(args ...interface{})
       Noticeln(args ...interface{})
       Printf(format string, args ...interface{})
       Print(args ...interface{})
       Println(args ...interface{})
       Warningf(format string, args ...interface{})
       Warning(args ...interface{})
       Warningln(args ...interface{})
       Fatalf(format string, args ...interface{})
       Fatal(args ...interface{})
       Fatalln(args ...interface{})
       Panicf(format string, args ...interface{})
       Panic(args ...interface{})
       Panicln(args ...interface{})
       Errorf(format string, args ...interface{})
       Error(args ...interface{})
       Errorln(args ...interface{})
}

// ErrWrongNumArgs is returned when the arg count is wrong
var ErrWrongNumArgs = errors.New("wrong number of arguments")

// ErrUnauthorized is returned when a client connection has not been authorized
var ErrUnauthorized = errors.New("unauthorized")

// ErrUnknownCommand is returned when a command is not known
var ErrUnknownCommand = errors.New("unknown command")

// ErrInvalid is returned when an operation has invalid arguments or options
var ErrInvalid = errors.New("invalid")

// ErrCorrupt is returned when a data is invalid or corrupt
var ErrCorrupt = errors.New("corrupt")

// Receiver ...
type Receiver interface {
       Recv() (interface{}, time.Duration, error)
}

// SendOptions ...
type SendOptions struct {
       Context        interface{}
       From           interface{}
       AllowOpenReads bool
       DenyOpenReads  bool
}

var defSendOpts = &SendOptions{}

// An Observer holds a channel that delivers the messages for all commands
// processed by a Service.
type Observer interface {
       Stop()
       C() <-chan Message
}

type observer struct {
       mon  *monitor
       msgC chan Message
}

func (o *observer) C() <-chan Message {
       return o.msgC
}

func (o *observer) Stop() {
       o.mon.obMu.Lock()
       defer o.mon.obMu.Unlock()
       if _, ok := o.mon.obs[o]; ok {
               delete(o.mon.obs, o)
               close(o.msgC)
       }
}

// A Message represents a command and is in a format that is consumed by
// an Observer.
type Message struct {
       // Args are the original command arguments.
       Args []string
       // Resp is the command reponse, if not an error.
       Resp interface{}
       // Err is the command error, if not successful.
       Err error
       // Elapsed is the amount of time that the command took to process.
       Elapsed time.Duration
       // Addr is the remote TCP address of the connection that generated
       // this message.
       Addr string
}

type Monitor interface {
       // Send a message to observers
       Send(msg Message)
       // NewObjser returns a new Observer containing a channel that will send the
       // messages for every command processed by the service.
       // Stop the observer to release associated resources.
       NewObserver() Observer
}

type monitor struct {
       s    *service
       obMu sync.Mutex
       obs  map[*observer]struct{}
}

func newMonitor(s *service) *monitor {
       m := &monitor{s: s}
       m.obs = make(map[*observer]struct{})
       return m
}

func (m *monitor) Send(msg Message) {
       if len(msg.Args) > 0 {
               // do not allow monitoring of certain system commands
               switch msg.Args[0] {
               case "raft", "machine", "auth", "cluster", "monitor", "delexpired", "_purgeexpired":
                       return
               }
       }

       m.obMu.Lock()
       defer m.obMu.Unlock()
       for o := range m.obs {
               select {
               case o.msgC <- msg:
               default:
               }
       }
}

func (m *monitor) NewObserver() Observer {
       o := new(observer)
       o.mon = m
       o.msgC = make(chan Message, 64)
       m.obMu.Lock()
       m.obs[o] = struct{}{}
       m.obMu.Unlock()
       return o
}

type Service interface {
       // Send a command with args from a client
       Send(conn redcon.Conn, args []string, opts *SendOptions)
       // Auth authorizes a client
       Auth(auth string) error
       // Log is shared logger
       Log() Logger
       // Monitor returns a service monitor for observing client commands.
       Monitor() Monitor
       // Opened
       Opened(addr string) (context interface{}, accept bool)
       // Closed
       Closed(context interface{}, addr string)
}

// CommandHandler 定义指令处理函数类型
type CommandHandler func(nh *dragonboat.NodeHost, conn redcon.Conn, db int, cmd raft.RedisCommand)

// 指令注册表
var commandRegistry = make(map[string]CommandHandler)

func normalizeNodeAddresses(addresses []string) ([]string, error) {
	var out []string
	for _, a := range addresses {
		a = strings.TrimSpace(a)
		if a != "" {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("at least one non-empty node address is required")
	}
	return out, nil
}

func Init(nodeID uint64, clusterID uint64, join bool, addresses []string, redisAddr string, shardRedisAddrs string, openReads bool, allowKeys bool, numShards int) {
	normalized, err := normalizeNodeAddresses(addresses)
	if err != nil {
		panic("Init: " + err.Error())
	}
	addresses = normalized

	redisAddr = strings.TrimSpace(redisAddr)
	if redisAddr == "" {
		panic("Init: redis-addr is required")
	}

	if nodeID == 0 || nodeID > uint64(len(addresses)) {
		panic(fmt.Sprintf("Init: nodeID %d out of range for %d addresses (valid: 1-%d)", nodeID, len(addresses), len(addresses)))
	}

	var shardAddrs []string
	if shardRedisAddrs = strings.TrimSpace(shardRedisAddrs); shardRedisAddrs != "" {
		for _, a := range strings.Split(shardRedisAddrs, ",") {
			a = strings.TrimSpace(a)
			if a != "" {
				shardAddrs = append(shardAddrs, a)
			}
		}
	}

	router, err := NewShardRouter(numShards, clusterID, shardAddrs)
	if err != nil {
		panic("Init: " + err.Error())
	}

	raft.SetClusterID(clusterID)
	raft.SetUseStaleRead(openReads)
	raft.SetAllowKeysCommand(allowKeys)
	raft.SetRedisAdvertiseAddr(redisAddr)
	raft.SetShardAdvertises(router.RaftShardAdvertises())

	// 设置 Dragonboat 日志级别为 WARNING，减少调试日志输出
	logger.GetLogger("raft").SetLevel(logger.WARNING)
	logger.GetLogger("rsm").SetLevel(logger.WARNING)
	logger.GetLogger("transport").SetLevel(logger.WARNING)
	logger.GetLogger("grpc").SetLevel(logger.WARNING)

	datadir := fmt.Sprintf("data/node%d", nodeID)
	nhc := config.NodeHostConfig{
		WALDir:         datadir,
		NodeHostDir:    datadir,
		RTTMillisecond: 50, // 降低 RTT 时间，提高响应速度
		RaftAddress:    addresses[nodeID-1],
	}

	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		panic(err)
	}

	initialNodes := make(map[uint64]string)
	if !join {
		for i, addr := range addresses {
			initialNodes[uint64(i+1)] = addr
		}
	}

	for _, shard := range router.Shards {
		rc := config.Config{
			NodeID:             nodeID,
			ClusterID:          shard.ClusterID,
			ElectionRTT:        10,
			HeartbeatRTT:       1,
			CheckQuorum:        true,
			SnapshotEntries:    10000,
			CompactionOverhead: 500,
		}
		if err := nh.StartOnDiskCluster(initialNodes, join, raft.NewDiskKV, rc); err != nil {
			panic(fmt.Sprintf("StartOnDiskCluster shard %d (cluster %d): %v", shard.Index, shard.ClusterID, err))
		}
	}

	s := newService(nh, "", newPubSubHub(), nodeID, router)
	raft.CommandObserver = func(args []string, elapsed time.Duration, addr string) {
		s.mon.Send(Message{Args: args, Elapsed: elapsed, Addr: addr})
	}
	raft.StartExpirePurger(nh, nodeID, router.ClusterIDs())

	fmt.Printf("Started %d Raft group(s) on cluster-id base %d (slots 0-%d)\n",
		router.NumShards(), clusterID, raft.ClusterSlotCount()-1)

	go func() {
		fmt.Printf("Redis server starting on %s\n", redisAddr)
		err := redcon.ListenAndServe(redisAddr,
			func(conn redcon.Conn, cmd redcon.Command) {
				args := make([]string, len(cmd.Args))
				for i, arg := range cmd.Args {
					args[i] = string(arg)
				}
				s.Send(conn, args, &SendOptions{})
			},
			func(conn redcon.Conn) bool {
				conn.SetContext(map[string]interface{}{
					"db":     uint32(0),
					"authed": !auth.NeedAuth,
				})
				return true
			},
			func(conn redcon.Conn, err error) {
			},
		)
		if err != nil {
			panic(fmt.Sprintf("Redis server error: %v", err))
		}
	}()
}

func init() {
	// 注册 KV 指令
	commandRegistry["set"] = raft.Set
	commandRegistry["mset"] = raft.Mset
	commandRegistry["get"] = raft.Get
	commandRegistry["mget"] = raft.Mget
	commandRegistry["keys"] = raft.Keys
	commandRegistry["dbsize"] = raft.Dbsize
	commandRegistry["flushdb"] = raft.Flushdb
	commandRegistry["scan"] = raft.Scan
	commandRegistry["expire"] = raft.Expire
	commandRegistry["ttl"] = raft.Ttl
	commandRegistry["pttl"] = raft.Pttl
	commandRegistry["persist"] = raft.Persist
	commandRegistry["ping"] = raft.Ping
	commandRegistry["select"] = raft.Select
	commandRegistry["nodes"] = raft.Nodes
	commandRegistry["cluster"] = raft.Cluster
	commandRegistry["lpush"] = raft.Lpush
	commandRegistry["lpop"] = raft.Lpop
	commandRegistry["rpush"] = raft.Rpush
	commandRegistry["rpop"] = raft.Rpop
	commandRegistry["sadd"] = raft.Sadd
	commandRegistry["scard"] = raft.Scard
	commandRegistry["sismember"] = raft.Sismember
	commandRegistry["smembers"] = raft.Smembers
	commandRegistry["srem"] = raft.Srem
	commandRegistry["smove"] = raft.Smove
	commandRegistry["sdiff"] = raft.Sdiff
	commandRegistry["sdiffstore"] = raft.Sdiffstore
	commandRegistry["sinter"] = raft.Sinter
	commandRegistry["sinterstore"] = raft.Sinterstore
	commandRegistry["sunion"] = raft.Sunion
	commandRegistry["sunionstore"] = raft.Sunionstore
	commandRegistry["spop"] = raft.Spop
	commandRegistry["srandmember"] = raft.Srandmember
	commandRegistry["hset"] = raft.Hset
	commandRegistry["hget"] = raft.Hget
	commandRegistry["hdel"] = raft.Hdel
	commandRegistry["hlen"] = raft.Hlen
	commandRegistry["hexists"] = raft.Hexists
	commandRegistry["hgetall"] = raft.Hgetall
	commandRegistry["hscan"] = raft.Hscan
	commandRegistry["sscan"] = raft.Sscan
	commandRegistry["hmset"] = raft.Hset
	commandRegistry["hkeys"] = raft.Hkeys
	commandRegistry["hvals"] = raft.Hvals
	commandRegistry["hmget"] = raft.Hmget
	commandRegistry["hincrby"] = raft.Hincrby
	commandRegistry["hincrbyfloat"] = raft.Hincrbyfloat
	commandRegistry["hsetnx"] = raft.Hsetnx
	commandRegistry["zadd"] = raft.Zadd
	commandRegistry["zcard"] = raft.Zcard
	commandRegistry["zscore"] = raft.Zscore
	commandRegistry["zincrby"] = raft.Zincrby
	commandRegistry["zcount"] = raft.Zcount
	commandRegistry["zlexcount"] = raft.Zlexcount
	commandRegistry["zrange"] = raft.Zrange
	commandRegistry["zrevrange"] = raft.Zrevrange
	commandRegistry["zrangebyscore"] = raft.Zrangebyscore
	commandRegistry["zrevrangebyscore"] = raft.Zrevrangebyscore
	commandRegistry["zrangebylex"] = raft.Zrangebylex
	commandRegistry["zrank"] = raft.Zrank
	commandRegistry["zrevrank"] = raft.Zrevrank
	commandRegistry["zremrangebyrank"] = raft.Zremrangebyrank
	commandRegistry["zremrangebyscore"] = raft.Zremrangebyscore
	commandRegistry["zremrangebylex"] = raft.Zremrangebylex
	commandRegistry["zunionstore"] = raft.Zunionstore
	commandRegistry["zinterstore"] = raft.Zinterstore
	commandRegistry["zpopmin"] = raft.Zpopmin
	commandRegistry["zpopmax"] = raft.Zpopmax
	commandRegistry["bzpopmin"] = raft.Bzpopmin
	commandRegistry["bzpopmax"] = raft.Bzpopmax
	commandRegistry["zscan"] = raft.Zscan
	commandRegistry["zrem"] = raft.Zrem
	commandRegistry["xadd"] = raft.Xadd
	commandRegistry["lrange"] = raft.Lrange
	commandRegistry["del"] = raft.Del
	commandRegistry["incr"] = raft.Incr
	commandRegistry["incrby"] = raft.Incrby

	// 注册 Bitmap 指令
	commandRegistry["setbit"] = raft.Setbit
	commandRegistry["setbits"] = raft.Setbits
	commandRegistry["getbit"] = raft.Getbit
	commandRegistry["getbits"] = raft.Getbits
	commandRegistry["bitcount"] = raft.Bitcount
	commandRegistry["bitseq"] = raft.Bitseq
	commandRegistry["bitrange"] = raft.Bitrange
	commandRegistry["bitofindexes"] = raft.Bitofindexes
	commandRegistry["bitindexof"] = raft.Bitindexof
	commandRegistry["bitindexesof"] = raft.Bitindexesof
	commandRegistry["bitand"] = raft.Bitand
	commandRegistry["bitor"] = raft.Bitor
	commandRegistry["bitnot"] = raft.Bitnot
}

type service struct {
	nh     *dragonboat.NodeHost
	nodeID uint64
	router *ShardRouter
	auth   string
	mon    *monitor
	pubsub *pubSubHub
}

func newService(nh *dragonboat.NodeHost, auth string, pubsub *pubSubHub, nodeID uint64, router *ShardRouter) *service {
	s := &service{nh: nh, nodeID: nodeID, router: router, auth: auth, pubsub: pubsub}
	s.mon = newMonitor(s)
	return s
}

func connectionDB(conn redcon.Conn) int {
	ct, ok := conn.Context().(map[string]interface{})
	if !ok {
		return 0
	}
	if d, ok := ct["db"].(uint32); ok {
		return int(d)
	}
	return 0
}

func (s *service) Send(conn redcon.Conn, args []string, opts *SendOptions) {
	if len(args) == 0 {
		conn.WriteError(ErrWrongNumArgs.Error())
		return
	}

	start := time.Now()
	addr := conn.RemoteAddr()
	elapsed := time.Duration(0)
	defer func() {
		elapsed = time.Since(start)
		s.recordSlowLog(args, addr, elapsed)
		s.mon.Send(Message{
			Args:    args,
			Elapsed: elapsed,
			Addr:    addr,
		})
	}()

	db := connectionDB(conn)
	if opts != nil && opts.Context != nil {
		if ct, ok := opts.Context.(map[string]interface{}); ok {
			if d, exists := ct["db"].(uint32); exists {
				db = int(d)
			}
		}
	}

	cmdName := strings.ToLower(args[0])

	if ct, ok := connContext(conn); ok {
		if ct["multi"] == true {
			switch cmdName {
			case "exec":
				s.handleExec(conn, db)
				return
			case "discard":
				s.handleDiscard(conn)
				return
			case "multi":
				conn.WriteError("ERR MULTI calls can not be nested")
				return
			default:
				if s.maybeClusterMoved(conn, cmdName, args) {
					return
				}
				s.queueTxnCommand(conn, args)
				return
			}
		}
	}

	if cmdName == "auth" {
		auth.HandleAuth(conn, args)
		return
	}
	if auth.NeedAuth && cmdName != "ping" && !auth.IsAuthed(conn) {
		conn.WriteError("NOAUTH Authentication required.")
		return
	}

	switch cmdName {
	case "multi":
		s.handleMulti(conn)
		return
	case "monitor":
		s.runMonitor(conn, db)
		return
	case "subscribe":
		s.runSubscribe(conn, args)
		return
	case "info":
		s.handleInfo(conn, args)
		return
	case "slowlog":
		s.handleSlowlog(conn, args)
		return
	case "publish":
		s.handlePublish(conn, args)
		return
	case "unsubscribe":
		s.handleUnsubscribe(conn, args)
		return
	}

	s.dispatchCommand(conn, db, args, false)
}

// ... (省略后续 Auth, Opened, Closed 等函数，保持不变) ...

func (s *service) runMonitor(conn redcon.Conn, db int) {
	conn.WriteString("OK")
	obs := s.mon.NewObserver()
	defer obs.Stop()
	for msg := range obs.C() {
		ts := float64(time.Now().UnixNano()) / 1e9
		line := fmt.Sprintf("%.6f [%d %s]", ts, db, msg.Addr)
		for _, arg := range msg.Args {
			line += fmt.Sprintf(" %q", arg)
		}
		conn.WriteString(line)
	}
}

func (s *service) Log() Logger { return nil }
func (s *service) Monitor() Monitor { return s.mon }

func (s *service) Auth(auth string) error {
	if s.auth != auth {
		return ErrUnauthorized
	}
	return nil
}

func (s *service) Opened(addr string) (interface{}, bool) { return nil, true }
func (s *service) Closed(context interface{}, addr string) {}

// ... (省略 Init 和 Redis 服务相关逻辑，保持不变) ...
