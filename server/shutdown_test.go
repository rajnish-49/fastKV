package server

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"raftkv/protocol"
	"raftkv/storage"
)

func awaitServerResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("server operation did not finish")
		return nil
	}
}

func awaitServerSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("server operation did not reach the expected step")
	}
}

func startShutdownTestServer(t *testing.T, listener net.Listener) (*Server, <-chan error) {
	t.Helper()
	s := New(listener, storage.New())
	done := make(chan error, 1)
	go func() {
		done <- s.Serve()
		close(done)
	}()
	t.Cleanup(func() {
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		if err := awaitServerResult(t, closed); err != nil {
			t.Errorf("Close: %v", err)
		}
		awaitServerResult(t, done)
	})
	return s, done
}

func assertClientClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	_, err := conn.Read(data[:])
	if err == nil {
		t.Fatal("client connection is still open")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatal("client timed out instead of being disconnected")
	}
}

func TestCloseDisconnectsActiveClients(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s, done := startShutdownTestServer(t, listener)
	clients := make([]net.Conn, 2)
	for i := range clients {
		conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		// A completed exchange ensures each client has an active handler.
		if response := exchange(t, conn, `{"op":"GET","key":"missing"}`); !response.OK {
			t.Fatal(response.Error)
		}
		clients[i] = conn
	}
	// One client is idle; the other sends only part of its next frame header.
	if _, err := clients[1].Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	if err := awaitServerResult(t, closed); err != nil {
		t.Fatal(err)
	}
	if err := awaitServerResult(t, done); err != nil {
		t.Fatal(err)
	}
	for _, conn := range clients {
		assertClientClosed(t, conn)
	}
	s.mu.Lock()
	remaining := len(s.conns)
	s.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("Close returned with %d handlers still registered", remaining)
	}
	if conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second); err == nil {
		conn.Close()
		t.Fatal("server still accepts connections after Close")
	}
}

// A channel-backed listener lets tests hand specific net.Pipe connections to Serve.
type shutdownListener struct {
	connections chan net.Conn
	closed      chan struct{}
	once        sync.Once
}

func newShutdownListener(conn net.Conn) *shutdownListener {
	l := &shutdownListener{connections: make(chan net.Conn, 1), closed: make(chan struct{})}
	l.connections <- conn
	return l
}

func (l *shutdownListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.connections:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *shutdownListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (*shutdownListener) Addr() net.Addr { return &net.TCPAddr{} }

type observedWriteConn struct {
	net.Conn
	writing chan struct{}
	once    sync.Once
}

func (c *observedWriteConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func TestCloseUnblocksResponseWrite(t *testing.T) {
	client, peer := net.Pipe()
	t.Cleanup(func() { client.Close(); peer.Close() })
	observed := &observedWriteConn{Conn: peer, writing: make(chan struct{})}
	s, done := startShutdownTestServer(t, newShutdownListener(observed))
	if err := client.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(client, []byte(`{"op":"GET","key":"missing"}`)); err != nil {
		t.Fatal(err)
	}
	// net.Pipe blocks writes until the peer reads. This client never reads its reply.
	awaitServerSignal(t, observed.writing)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	if err := awaitServerResult(t, closed); err != nil {
		t.Fatal(err)
	}
	if err := awaitServerResult(t, done); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	if _, err := client.Read(data[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("client read = %v, want EOF", err)
	}
}

type delayedReadConn struct {
	net.Conn
	interrupted chan struct{}
	release     chan struct{}
}

func (c *delayedReadConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		close(c.interrupted)
		<-c.release
	}
	return n, err
}

func TestConcurrentCloseWaitsForHandlers(t *testing.T) {
	client, peer := net.Pipe()
	t.Cleanup(func() { client.Close(); peer.Close() })
	delayed := &delayedReadConn{Conn: peer, interrupted: make(chan struct{}), release: make(chan struct{})}
	s, done := startShutdownTestServer(t, newShutdownListener(delayed))
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(delayed.release) }) }
	t.Cleanup(release)
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	exchange(t, client, `{"op":"GET","key":"missing"}`)

	const callers = 8
	closed := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() { closed <- s.Close() }()
	}
	// The connection is closed, but deliberately keep its handler from returning.
	awaitServerSignal(t, delayed.interrupted)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before its handler finished: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	for i := 0; i < callers; i++ {
		if err := awaitServerResult(t, closed); err != nil {
			t.Fatal(err)
		}
	}
	if err := awaitServerResult(t, done); err != nil {
		t.Fatal(err)
	}
}

// Model Accept returning a connection just after Close has begun.
type delayedAcceptListener struct {
	net.Listener
	conn     net.Conn
	accepted chan struct{}
	release  chan struct{}
}

func (l *delayedAcceptListener) Accept() (net.Conn, error) {
	close(l.accepted)
	<-l.release
	return l.conn, nil
}

func TestCloseRejectsConnectionAcceptedDuringShutdown(t *testing.T) {
	client, peer := net.Pipe()
	t.Cleanup(func() { client.Close(); peer.Close() })
	listener := &delayedAcceptListener{
		Listener: newShutdownListener(peer), conn: peer,
		accepted: make(chan struct{}), release: make(chan struct{}),
	}
	s, done := startShutdownTestServer(t, listener)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(listener.release) }) }
	t.Cleanup(release)
	awaitServerSignal(t, listener.accepted)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	if err := awaitServerResult(t, closed); err != nil {
		t.Fatal(err)
	}
	release()
	if err := awaitServerResult(t, done); err != nil {
		t.Fatal(err)
	}
	var data [1]byte
	if _, err := client.Read(data[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("late connection read = %v, want EOF", err)
	}
}

func TestCloseBeforeServe(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := New(listener, storage.New())
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.Serve(); err != nil {
		t.Fatalf("Serve after Close: %v", err)
	}
}
