package service

import (
	"context"
	"errors"
	//"bufio"
	//"compress/gzip"
	"runtime"
	//"crypto/rand"
	//"crypto/sha1"
	"crypto/tls"
	//"crypto/x509"
	//"encoding/binary"
	//"encoding/hex"
	//"encoding/json"
	//"errors"
	//"flag"
	"fmt"
	"io"
	"os/signal"
	"syscall"
	//"io/ioutil"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	//"sync/atomic"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/tidwall/redcon"
	//"github.com/hashicorp/go-hclog"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	sm "github.com/lni/dragonboat/v3/statemachine"

	pb "hedis/internal/proto/types"
	raft "hedis/internal/raft"
)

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
		case "raft", "machine", "auth", "cluster":
			return
		}
	}

	m.obMu.Lock()
	defer m.obMu.Unlock()
	for o := range m.obs {
		o.msgC <- msg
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

type serviceEntry struct {
	sniff func(rd io.Reader) bool
	serve func(s Service, ln net.Listener)
}

type service struct {
	//m    *sm.IOnDiskStateMachine
	nh   *dragonboat.NodeHost
	auth string
	mon  *monitor
}

func newService(nh *dragonboat.NodeHost, auth string) *service {
	s := &service{nh: nh, auth: auth}
	s.mon = newMonitor(s)
	return s
}

// Monitor allows for observing all incoming service commands from all clients.
// See an example in the examples/kvdb project.
func (s *service) Monitor() Monitor {
	return s.mon
}

func (s *service) Log() Logger {
	//return s.m.log
	return nil
}

func (s *service) Auth(auth string) error {
	if s.auth != auth {
		return ErrUnauthorized
	}
	return nil
}

// The Send function sends command args to the service and return a future
// receiver for getting the response.
// There are three type of commands: write, read, and system.
// - Write commands always go though the raft log one at a time.
// - Read commands do not go though the raft log but do need to be executed
//   on the leader. Many reads from multiple clients can execute at the same
//   time, but each read must wait until the leader has applied at least one
//   new tick (which acts as a barrier) and must wait for any pending writes
//   that the same client has issued to be fully applied before executing the
//   read.
// - System commands run independently from the machine or user data space, and
//   are primarily used for executing lower level system operations such as
//   Raft functions, backups, server stats, etc.
//
// ** Open Reads **
// When the server has been started with the --openreads flag or when
// SendOptions.AllowOpenReads is true, followers can also accept reads.
// Using open reads runs the risk of returning stale data.
func (s *service) Send(conn redcon.Conn, args []string, opts *SendOptions) {

	if len(args) == 0 {
		// Empty command gets an empty response
		//return Response(nil, 0, nil)
		conn.WriteError(ErrWrongNumArgs.Error())
		return
	}

	//var network bytes.Buffer
	//var enc = gob.NewEncoder(&network)
	//var dec = gob.NewDecoder(&network)

	db := int(0)
	ctx := opts.Context
	ct, ok := ctx.(map[string]interface{})
	if ok {
		ct["db"] = uint32(db)
		if _db, ok := ct["db"].(int); ok {
			db = _db
		}
	}

	cmd := raft.RedisCommand{DB: db, Args: args}

	/*
		err := enc.Encode(cmd)
		if err != nil {
			fmt.Println(err)
		}
	*/

	pbcmd := &pb.RedisCommand{
		Db:   int32(db),
		Args: args,
	}

	cmdName := strings.ToLower(args[0])

	//isWrite := false
	//
	switch cmdName {

	case "set":

		result, err := s.update(pbcmd)
		if err != nil {
			conn.WriteError(err.Error())
			return
		}

		resp, _ := result.Response.([]byte)
		conn.WriteBulk(resp)
		return
	/*
		state := result.Value
		if state == ResultCodeSuccess {
			value := result.Data
			//return Response(value, 0, nil)
			conn.WriteBulk(value)
			return
		}
	*/
	case "setbit":
		/*
			_number := pbcmd.Args[2]
			number, err := strconv.ParseInt(_number, 10, 64)
			if err != nil {
				conn.WriteError(err.Error())
				return
			}
			_, err = s.update(pbcmd)
			if err != nil {
				conn.WriteError(err.Error())
				return
			}
			conn.WriteInt64(number)
			return
		*/
		raft.Setbit(s.nh, conn, db, cmd)
	case "setbits":
		raft.Setbits(s.nh, conn, db, cmd)
	case "get":
		//data := network.Bytes()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)

		clusterId := uint64(128)

		result, err := s.nh.SyncRead(ctx, clusterId, cmd)
		cancel()

		if err != nil {
			//return Response(nil, 0, err)
			conn.WriteError(err.Error())
			return
		}

		r, ok := result.(raft.RedisResponse)
		if !ok {
			err := errors.New("invalid response")
			conn.WriteError(err.Error())
			return
		}
		//res := r.Response.(string)
		conn.WriteAny(r.Response)
		return
	case "getbit":
		raft.Getbit(s.nh, conn, db, cmd)
	case "getbits":
		raft.Getbits(s.nh, conn, db, cmd)
	case "bitofindexes":
		raft.Bitofindexes(s.nh, conn, db, cmd)
	case "bitindexof":
		raft.Bitindexof(s.nh, conn, db, cmd)
	case "bitindexesof":
		raft.Bitindexesof(s.nh, conn, db, cmd)
	case "bitand":
		raft.Bitand(s.nh, conn, db, cmd)
	case "bitor":
		raft.Bitor(s.nh, conn, db, cmd)
	case "bitnot":
		raft.Bitnot(s.nh, conn, db, cmd)
	case "bitcount":
		raft.Bitcount(s.nh, conn, db, cmd)
	case "bitseq":
		raft.Bitseq(s.nh, conn, db, cmd)
	case "bitrange":
		raft.Bitrange(s.nh, conn, db, cmd)
	default:
		msg := fmt.Sprintf("ERR invalid command %s", cmd.Args[0])
		conn.WriteError(msg)
	}
}

func (s *service) Opened(addr string) (context interface{}, accept bool) {
	/*
		if s.m.connOpened != nil {
			return s.m.connOpened(addr)
		}
	*/
	return nil, true
}

func (s *service) Closed(context interface{}, addr string) {
	/*
		if s.m.connClosed != nil {
			s.m.connClosed(context, addr)
		}
	*/
}

func (s *service) update(pbcmd *pb.RedisCommand) (raft.RedisResponse, error) {
	data, err := proto.Marshal(pbcmd)
	if err != nil {
		fmt.Println(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	clusterId := uint64(128)
	session := s.nh.GetNoOPSession(clusterId)

	result, err := s.nh.SyncPropose(ctx, session, data)
	cancel()

	state := result.Value
	if state == raft.ResultCodeSuccess {
		value := result.Data
		//return Response(value, 0, nil)
		//conn.WriteBulk(value)
		//return
		resp := raft.RedisResponse{
			DB:       0,
			Code:     0,
			Type:     0,
			Error:    nil,
			Response: value,
		}
		return resp, nil
	} else {
		return raft.RedisResponse{}, err
	}

}

func redisService() (func(io.Reader) bool, func(Service, net.Listener)) {
	return nil, redisServiceHandler
}

type redisClient struct {
	authorized bool
	opts       SendOptions
}

func redisCommandToArgs(cmd redcon.Command) []string {
	args := make([]string, len(cmd.Args))
	args[0] = strings.ToLower(string(cmd.Args[0]))
	for i := 1; i < len(cmd.Args); i++ {
		args[i] = string(cmd.Args[i])
	}
	return args
}

func selectDB(conn redcon.Conn, client *redisClient, args []string) {
	if len(args) != 2 {
		//conn.WriteError("ERR wrong number of arguments for '" + string(args[0]) + "' command")
		//r := Response(nil, 0, ErrWrongNumArgs)
		conn.WriteError(ErrWrongNumArgs.Error())
		return
	}

	index := string(args[1])
	db, err := strconv.Atoi(index)
	if err != nil {
		//conn.WriteError("ERR wrong arguments for '" + string(args[0]) + "' command")
		//r := Response(nil, 0, ErrWrongNumArgs)
		conn.WriteError(ErrWrongNumArgs.Error())
		return
	}

	if db > 256 {
		//conn.WriteError("ERR wrong index of arguments for '" + string(cmd.Args[0]) + "' command")
		//r := Response(nil, 0, ErrWrongNumArgs)
		conn.WriteError("max db is 255")
		return
	}

	ctx := client.opts.Context
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		v := map[string]interface{}{"db": uint32(db)}
		client.opts.Context = v
		conn.WriteString("OK")
		return
	} else {
		ct["db"] = uint32(db)
		client.opts.Context = ct
		conn.WriteString("OK")
		return
	}
}

type redisQuitClose struct{}

func redisServiceExecArgs(s Service, client *redisClient, conn redcon.Conn,
	args []string,
) {

	/*
		defer func() {
			if err := recover(); err != nil {
				// 打印异常，关闭资源，退出此函数
				fmt.Println(err)
			}
		}()
	*/

	//recvs := make([]Receiver, len(args))
	switch args[0] {
	case "quit":
		conn.WriteString("OK")
		conn.Close()
	case "auth":
		if len(args) != 2 {
			conn.WriteError(ErrWrongNumArgs.Error())
		} else if err := s.Auth(args[1]); err != nil {
			client.authorized = false
			conn.WriteError(err.Error())
		} else {
			client.authorized = true
			conn.WriteString("OK")
		}
	default:
		if !client.authorized {
			if err := s.Auth(""); err != nil {
				client.authorized = false
				conn.WriteError(err.Error())
			} else {
				client.authorized = true
			}
		}
		if client.authorized {
			switch args[0] {
			case "ping":
				if len(args) == 1 {
					conn.WriteString("PONG")
				} else if len(args) == 2 {
					conn.WriteString(args[1])
				} else {
					conn.WriteError(ErrWrongNumArgs.Error())
				}
			case "shutdown":
				s.Log().Error("Shutting down")
				os.Exit(0)
			case "echo":
				if len(args) != 2 {
					conn.WriteError(ErrWrongNumArgs.Error())
				} else {
					conn.WriteString(args[1])
				}
			case "select":
				selectDB(conn, client, args)
			default:
				s.Send(conn, args, &client.opts)
			}
		}
	}

	/*
		var filteredArgs [][]string
		for i, r := range recvs {
			//resp, elapsed, err := r.Recv()
			resp, _, err := r.Recv()
			if err != nil {
				if err == ErrUnknownCommand {
					err = fmt.Errorf("%s '%s'", err, args[i][0])
				}
				conn.WriteAny(err)
			} else {
				switch v := resp.(type) {
				case FilterArgs:
					filteredArgs = append(filteredArgs, v)
				case Hijack:
					conn := newRedisHijackedConn(conn.Detach())
					go v(s, conn)
				case redisQuitClose:
					conn.WriteString("OK")
					conn.Close()
				default:
					conn.WriteAny(v)
				}
			}
			// broadcast the request and response to all observers
				s.Monitor().Send(Message{
					Addr:    conn.RemoteAddr(),
					Args:    args[i],
					Resp:    resp,
					Err:     err,
					Elapsed: elapsed,
				})
		}
		if len(filteredArgs) > 0 {
			redisServiceExecArgs(s, client, conn, filteredArgs)
		}
	*/
}

func redisServiceHandler(s Service, ln net.Listener) {

	redcon.Serve(ln,
		// handle commands
		func(conn redcon.Conn, cmd redcon.Command) {
			client := conn.Context().(*redisClient)
			args := redisCommandToArgs(cmd)
			redisServiceExecArgs(s, client, conn, args)
		},
		// handle opened connection
		func(conn redcon.Conn) bool {
			context, accept := s.Opened(conn.RemoteAddr())
			if !accept {
				return false
			}
			client := new(redisClient)
			client.opts.From = client
			client.opts.Context = context
			conn.SetContext(client)
			return true
		},
		// handle closed connection
		func(conn redcon.Conn, err error) {
			if conn.Context() == nil {
				return
			}
			client := conn.Context().(*redisClient)
			s.Closed(client.opts.Context, conn.RemoteAddr())
		})
}

func tlsInit(conf Config) *tls.Config {
	if conf.TLSCertPath == "" || conf.TLSKeyPath == "" {
		return nil
	}
	/*
		tlscfg, err := parseTLSConfig(conf.TLSCertPath, conf.TLSKeyPath)
		if err != nil {
			//log.Fatal(err)
		}
	*/
	//return tlscfg
	return nil
}

// splitServer split a sinle server socket/listener into multiple logical
// listeners. For our use case, there is one transport listener and one client
// listener sharing the same server socket.
type splitServer struct {
	ln       net.Listener
	matchers []*matcher
}

func newSplitServer(ln net.Listener) *splitServer {
	return &splitServer{ln: ln}
}

func (m *splitServer) serve() error {
	for {
		c, err := m.ln.Accept()
		if err != nil {
			continue
		}
		conn := &conn{Conn: c, matching: true}
		var matched bool
		for _, ma := range m.matchers {
			conn.bufpos = 0
			if n, ok := ma.sniff(conn); ok {
				conn.buffer = conn.buffer[n:]
				conn.matching = false
				ma.ln.next <- conn
				matched = true
				break
			}
		}
		if !matched {
			c.Close()
		}
	}
}

func (m *splitServer) split(sniff func(r io.Reader) (n int, ok bool),
) net.Listener {
	ln := &listener{addr: m.ln.Addr(), next: make(chan net.Conn)}
	m.matchers = append(m.matchers, &matcher{sniff, ln})
	return ln
}

type matcher struct {
	sniff func(r io.Reader) (n int, matched bool)
	ln    *listener
}

type conn struct {
	net.Conn
	matching bool
	buffer   []byte
	bufpos   int
}

func (c *conn) Read(p []byte) (n int, err error) {
	if c.matching {
		// matching mode
		if c.bufpos == len(c.buffer) {
			// need more buffer
			packet := make([]byte, 4096)
			nn, err := c.Conn.Read(packet)
			if err != nil {
				return 0, err
			}
			if nn == 0 {
				return 0, nil
			}
			c.buffer = append(c.buffer, packet[:nn]...)
		}
		copy(p, c.buffer[c.bufpos:])
		if len(p) < len(c.buffer)-c.bufpos {
			n = len(p)
		} else {
			n = len(c.buffer) - c.bufpos
		}
		c.bufpos += n
		return n, nil
	}
	if len(c.buffer) > 0 {
		// normal mode but with a buffer
		copy(p, c.buffer)
		if len(p) < len(c.buffer) {
			n = len(p)
			c.buffer = c.buffer[len(p):]
			if len(c.buffer) == 0 {
				c.buffer = nil
			}
		} else {
			n = len(c.buffer)
			c.buffer = nil
		}
		return n, nil
	}
	// normal mode, no buffer
	return c.Conn.Read(p)
}

// listener is a split network listener
type listener struct {
	addr net.Addr
	next chan net.Conn
}

func (l *listener) Accept() (net.Conn, error) {
	return <-l.next, nil
}
func (l *listener) Addr() net.Addr {
	return l.addr
}
func (l *listener) Close() error {
	return errors.New("disabled")
}

func serverInit(conf Config, tlscfg *tls.Config) (*splitServer, net.Addr) {
	var ln net.Listener
	var err error
	if tlscfg != nil {
		ln, err = tls.Listen("tcp4", conf.Addr, tlscfg)
	} else {
		ln, err = net.Listen("tcp4", conf.Addr)
	}
	if err != nil {
		//log.Fatal(err)
	}
	//log.Printf("server listening at %s", ln.Addr())
	if conf.Advertise != "" {
		//log.Printf("server advertising as %s", conf.Advertise)
	}
	if conf.ServerReady != nil {
		conf.ServerReady(ln.Addr().String(), conf.Auth, tlscfg)
	}
	return newSplitServer(ln), ln.Addr()
}

func Init(nodeID uint64, clusterID uint64, join bool, addresses []string, redisAddr string) {

	rc := config.Config{
		NodeID:             nodeID,
		ClusterID:          clusterID,
		ElectionRTT:        10,
		HeartbeatRTT:       1,
		CheckQuorum:        true,
		SnapshotEntries:    10000,
		CompactionOverhead: 5,
	}

	if runtime.GOOS == "darwin" {
		signal.Ignore(syscall.Signal(0xd))
	}
	initialMembers := make(map[uint64]string)
	if !join {
		for idx, v := range addresses {
			initialMembers[uint64(idx+1)] = v
		}
	}
	var nodeAddr string
	if len(addresses) == 0 {

		return
	}

	if len(addresses) == 1 {
		nodeAddr = addresses[0]
	} else {
		nodeAddr = initialMembers[nodeID]
	}

	fmt.Println("nodeAddr")
	fmt.Println(nodeAddr)

	datadir := filepath.Join(
		"example-data",
		"helloworld-data",
		fmt.Sprintf("node%d", nodeID))

	fmt.Println(datadir)

	nhc := config.NodeHostConfig{
		WALDir:         datadir,
		NodeHostDir:    datadir,
		RTTMillisecond: 2000,
		RaftAddress:    nodeAddr,
	}
	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		panic(err)
	}

	//statemachine := NewLinearizableFSM(clusterID, nodeID)

	useDisk := true
	if useDisk {
		//statemachine := NewDiskKV(clusterID, nodeID)
		if err := nh.StartOnDiskCluster(initialMembers, join, raft.NewDiskKV, rc); err != nil {
			fmt.Fprintf(os.Stderr, "failed to add cluster, %v\n", err)
			os.Exit(1)
		}

		sniff, acceptor := redisService()
		srv := serviceEntry{sniff, acceptor}

		//services = append(services, f)

		//f.serve(newService(statemachine, ra, conf.Auth), ln)
		conf := Config{}
		confInit(&conf)
		//conf.AddService(redisService())
		tlscfg := tlsInit(conf)
		fmt.Println(tlscfg)

		news := newService(nh, conf.Auth)

		ln, err := net.Listen("tcp", redisAddr)
		if err != nil {
			// handle error
			fmt.Println(err)
		}
		go srv.serve(news, ln)

	} else {
		statemachine := raft.NewLinearizableFSM()
		err = nh.StartConcurrentCluster(initialMembers, false, statemachine, rc)
		if err != nil {
			panic(err)
		}

		sniff, acceptor := redisService()
		srv := serviceEntry{sniff, acceptor}

		//services = append(services, f)

		//f.serve(newService(statemachine, ra, conf.Auth), ln)
		conf := Config{}
		confInit(&conf)
		//conf.AddService(redisService())
		tlscfg := tlsInit(conf)
		fmt.Println(tlscfg)

		news := newService(nh, conf.Auth)

		ln, err := net.Listen("tcp", redisAddr)
		if err != nil {
			// handle error
			fmt.Println(err)
		}
		go srv.serve(news, ln)

	}
}
