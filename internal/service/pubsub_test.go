package service

import (
	"bufio"
	"io"
	"net"
	"testing"
	"time"

	"github.com/tidwall/redcon"
)

func startPubSubTestServer(t *testing.T, srv *service) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		_ = redcon.Serve(ln, func(conn redcon.Conn, cmd redcon.Command) {
			args := make([]string, len(cmd.Args))
			for i, arg := range cmd.Args {
				args[i] = string(arg)
			}
			srv.Send(conn, args, defSendOpts)
		}, func(conn redcon.Conn) bool {
			conn.SetContext(map[string]interface{}{
				"db":     uint32(0),
				"authed": true,
			})
			return true
		}, nil)
		close(stopped)
	}()
	time.Sleep(100 * time.Millisecond)
	return ln.Addr().String(), func() {
		ln.Close()
		<-stopped
	}
}

func readLine(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return line
}

func TestPubSubDetachHandlesFollowUpCommands(t *testing.T) {
	hub := newPubSubHub()
	router, err := NewShardRouter(1, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := newService(nil, "", hub, 1, router)
	addr, stop := startPubSubTestServer(t, srv)
	defer stop()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)

	if _, err := conn.Write([]byte("*2\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n")); err != nil {
		t.Fatal(err)
	}
	if line := readLine(t, r); line != "*3\r\n" {
		t.Fatalf("subscribe header = %q", line)
	}
	for i := 0; i < 5; i++ {
		readLine(t, r)
	}

	if _, err := conn.Write([]byte("*2\r\n$9\r\nsubscribe\r\n$3\r\nbar\r\n")); err != nil {
		t.Fatal(err)
	}
	if line := readLine(t, r); line != "*3\r\n" {
		t.Fatalf("second subscribe header = %q", line)
	}
	for i := 0; i < 5; i++ {
		readLine(t, r)
	}

	if _, err := conn.Write([]byte("*2\r\n$11\r\nunsubscribe\r\n$3\r\nfoo\r\n")); err != nil {
		t.Fatal(err)
	}
	if line := readLine(t, r); line != "*3\r\n" {
		t.Fatalf("unsubscribe header = %q", line)
	}
	for i := 0; i < 5; i++ {
		readLine(t, r)
	}

	if _, err := conn.Write([]byte("*1\r\n$4\r\nping\r\n")); err != nil {
		t.Fatal(err)
	}
	if line := readLine(t, r); line != "*2\r\n" {
		t.Fatalf("ping header = %q", line)
	}
	readLine(t, r) // $4
	readLine(t, r) // pong
	readLine(t, r) // $0
	readLine(t, r) // empty bulk
}

func TestPublishDeliveredToDetachedSubscriber(t *testing.T) {
	hub := newPubSubHub()
	router, err := NewShardRouter(1, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := newService(nil, "", hub, 1, router)
	addr, stop := startPubSubTestServer(t, srv)
	defer stop()

	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	sub.SetReadDeadline(time.Now().Add(5 * time.Second))
	subReader := bufio.NewReader(sub)

	if _, err := sub.Write([]byte("*2\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		readLine(t, subReader)
	}

	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	pub.SetReadDeadline(time.Now().Add(5 * time.Second))
	pubReader := bufio.NewReader(pub)

	if _, err := pub.Write([]byte("*3\r\n$7\r\npublish\r\n$3\r\nfoo\r\n$2\r\nhi\r\n")); err != nil {
		t.Fatal(err)
	}
	readLine(t, pubReader)

	if line := readLine(t, subReader); line != "*3\r\n" {
		t.Fatalf("message header = %q", line)
	}
	for i := 0; i < 6; i++ {
		readLine(t, subReader)
	}
}

func TestPubSubInitialSubscribeResponse(t *testing.T) {
	hub := newPubSubHub()
	router, err := NewShardRouter(1, 128, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := newService(nil, "", hub, 1, router)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = redcon.Serve(ln, func(conn redcon.Conn, cmd redcon.Command) {
			args := make([]string, len(cmd.Args))
			for i, arg := range cmd.Args {
				args[i] = string(arg)
			}
			srv.Send(conn, args, defSendOpts)
		}, func(conn redcon.Conn) bool {
			conn.SetContext(map[string]interface{}{"db": uint32(0), "authed": true})
			return true
		}, nil)
	}()
	time.Sleep(100 * time.Millisecond)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("*2\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := io.ReadAtLeast(conn, buf, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if buf[0] != '*' {
		t.Fatalf("response = %q", string(buf[:n]))
	}
	ln.Close()
}
