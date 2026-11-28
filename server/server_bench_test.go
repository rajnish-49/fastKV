package server

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"raftkv/protocol"
	"raftkv/storage"
)

// BenchmarkServerGetTCP measures one client fetching the same 64-byte value
// over a reused TCP connection. Each request waits for its reply before the
// next one starts. Timing includes JSON, framing, TCP, and checking the reply.
func BenchmarkServerGetTCP(b *testing.B) {
	const key = "benchmark-key"
	const value = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	store := storage.New()
	store.Set(key, value)

	// Port 0 asks the OS to choose an available local port.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	s := New(listener, store)
	done := make(chan error, 1)
	go func() { done <- s.Serve() }()
	b.Cleanup(func() {
		if err := s.Close(); err != nil {
			b.Errorf("close server: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				b.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			b.Error("server did not stop")
		}
	})

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { conn.Close() })

	req := protocol.Request{Op: protocol.OpGet, Key: key}
	get := func() {
		// Bound each exchange so a server failure cannot hang the benchmark.
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			b.Fatal(err)
		}
		payload, err := json.Marshal(req)
		if err != nil {
			b.Fatal(err)
		}
		if err := protocol.WriteFrame(conn, payload); err != nil {
			b.Fatal(err)
		}
		reply, err := protocol.ReadFrame(conn)
		if err != nil {
			b.Fatal(err)
		}
		var response protocol.Response
		if err := json.Unmarshal(reply, &response); err != nil {
			b.Fatal(err)
		}
		if !response.OK || response.Found == nil || !*response.Found || response.Value != value || response.Error != "" {
			b.Fatalf("unexpected GET response: %#v", response)
		}
	}

	// Complete one exchange before timing, so setup and the first request
	// are excluded from the result.
	get()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		get()
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "requests/s")
}
