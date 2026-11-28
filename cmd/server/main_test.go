package main

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"raftkv/protocol"
)

func TestServeStopsOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, listener)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		listener.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("server did not stop")
		}
	})
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(conn, []byte(`{"op":"GET","key":"missing"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadFrame(conn); err != nil {
		t.Fatal(err)
	}

	// Ctrl+C cancels the context in main; exercise that same shutdown path here.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not stop the server")
	}
	if _, err := protocol.ReadFrame(conn); !errors.Is(err, io.EOF) {
		t.Fatalf("active client read = %v, want EOF", err)
	}
}

type failedListener struct{ err error }

func (l failedListener) Accept() (net.Conn, error) { return nil, l.err }
func (failedListener) Close() error                { return nil }
func (failedListener) Addr() net.Addr              { return &net.TCPAddr{} }

func TestServeReturnsListenerError(t *testing.T) {
	want := errors.New("listener failed")
	if err := serve(context.Background(), failedListener{err: want}); !errors.Is(err, want) {
		t.Fatalf("serve error = %v, want %v", err, want)
	}
}
