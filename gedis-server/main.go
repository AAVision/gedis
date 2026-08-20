package main

import (
	"bufio"
	"context"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func handleConnection(conn net.Conn, store *Store) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	for {
		args, err := readArray(reader)
		if err != nil {
			if err == io.EOF {
				return
			}
			writeError(writer, "ERR "+err.Error())
			writer.Flush()
			continue
		}

		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		args = args[1:]

		if handler, ok := commandHandlers[cmd]; ok {
			handler(store, writer, args)
		} else {
			writeError(writer, "ERR unknown command")
		}

		writer.Flush()

	}
}

func main() {
	store := NewStore()
	defer store.Close()
	listener, err := net.Listen("tcp", ":9999")
	if err != nil {
		log.Fatal("Failed to start server:", err)
	}

	defer listener.Close()
	log.Println("Gedis server listening on port 9999")

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, os.Interrupt, syscall.SIGTERM)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		<-shutdownCh
		log.Println("Shutting down server...")
		cancel()
		listener.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				log.Println("Server stopped")
				return
			default:
				log.Println("Connection error:", err)
				continue
			}
		}
		go handleConnection(conn, store)
	}
}
