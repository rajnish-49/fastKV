package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	"raftkv/command"
	"raftkv/protocol"
	"raftkv/storage"
)

type Server struct {
	listener net.Listener
	store    *storage.Store

	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closed    bool
	handlers  sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// A net.Listener is a socket waiting for clients to connect.
// New creates a server using the listener and a shared store.
func New(listener net.Listener, store *storage.Store) *Server {
	return &Server{
		listener: listener,
		store:    store,
		conns:    make(map[net.Conn]struct{}),
	}
}

// Serve accepts clients and handles each connection in its own goroutine.
// Closing the listener stops Serve with a nil error. Before returning, Serve
// closes all active connections and waits for their handlers to finish.
func (s *Server) Serve() error {
	defer s.Close()

	for {
		conn, err := s.listener.Accept()   // wait here till client connects
		if errors.Is(err, net.ErrClosed) { // check if the listener was closed , handles an intentional listener shutdownn
			return nil
		}
		if err != nil {
			return fmt.Errorf("accept connection: %w", err)
		}

		// Register the connection before starting its handler. Close uses the
		// same mutex, so no handler can be added after shutdown begins.
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.handlers.Add(1)
		s.mu.Unlock()

		go func(clientConn net.Conn) {
			defer s.handlers.Done()
			err := s.handleConn(clientConn)

			s.mu.Lock()
			delete(s.conns, clientConn)
			closing := s.closed
			s.mu.Unlock()

			// Closing connections during shutdown normally interrupts their I/O.
			if err != nil && !closing {
				log.Printf("connection %s: %v", clientConn.RemoteAddr(), err)
			}
		}(conn)
	}
}

// Close stops accepting clients, closes their connections, and waits for the
// handlers started by Serve to finish. Requests in progress may be interrupted.
// It is safe to call Close more than once or from multiple goroutines.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		conns := make([]net.Conn, 0, len(s.conns))
		for conn := range s.conns {
			conns = append(conns, conn)
		}
		s.mu.Unlock()

		// Close outside the mutex so handlers can remove themselves as they exit.
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.closeErr = err
		}
		for _, conn := range conns {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
		s.handlers.Wait()
	})
	return s.closeErr
}

func (s *Server) handleConn(conn net.Conn) error {
	defer conn.Close() // when handleconn exits

	for {
		payload, err := protocol.ReadFrame(conn) // tcp has no message boundaries , returns 1 complete message from client
		// if client hasn't sent enough bytes only this goroutine waits
		if errors.Is(err, io.EOF) { // client closed connection
			return nil
		}
		if err != nil { // anything else
			return err
		}

		var response protocol.Response
		req, err := protocol.DecodeRequest(payload) // turn into structured request
		if err != nil {
			response.OK = false
			response.Error = err.Error()
		} else {
			response = command.Execute(s.store, req)
		}

		encoded, err := protocol.EncodeResponse(response) // turns the Response struct into bytes , TCP sends bytes
		if err != nil {
			encoded, err = protocol.EncodeResponse(protocol.Response{ // small error msg in case the response is too big
				OK: false, Error: "response too large",
			})
			if err != nil { //in case the tiny error cant be encoded
				return err
			}
		}
		if err := protocol.WriteFrame(conn, encoded); err != nil {
			return err
		}
	}
}
