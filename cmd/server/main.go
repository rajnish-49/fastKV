package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"

	"raftkv/server"
	"raftkv/storage"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:6379", "TCP address to listen on")
	flag.Parse()

	// Ctrl+C cancels this context instead of immediately exiting the process.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	log.Printf("listening on %s", listener.Addr())
	return serve(ctx, listener)
}

func serve(ctx context.Context, listener net.Listener) error {
	s := server.New(listener, storage.New())
	done := make(chan error, 1)
	go func() {
		done <- s.Serve()
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		log.Print("shutting down")
		closeErr := s.Close()
		serveErr := <-done
		return errors.Join(closeErr, serveErr)
	}
}
