package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/server"
	"github.com/dexisback/memecached/internal/store"
)

func main() {
	cfg := server.DefaultConfig()
	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "bind address")
	flag.IntVar(&cfg.TCPPort, "port", cfg.TCPPort, "TCP port")
	flag.IntVar(&cfg.UDPPort, "udp-port", cfg.UDPPort, "UDP port")
	flag.IntVar(&cfg.MaxMemBytes, "m", cfg.MaxMemBytes, "max memory in bytes")

	flag.Parse()

	if err := cfg.Validate(); err != nil {
		log.Fatalf("config: %v", err)
	}

	reg := observability.NewRegistry()

	st := store.NewStore(cfg.MaxMemBytes, reg)

	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			st.Tick(time.Now().Unix())
		}
	}()

	handler := server.NewHandler(st, reg)
	addr := net.JoinHostPort(cfg.Addr, itoa(cfg.TCPPort))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen tcp %s: %v", addr, err)
	}
	log.Printf("memcached listening on %s", listener.Addr())

	udpAddr := net.JoinHostPort(cfg.Addr, itoa(cfg.UDPPort))
	udpConn, err := net.ListenPacket("udp", udpAddr)
	if err != nil {
		log.Fatalf("listen udp %s: %v", udpAddr, err)
	}
	log.Printf("memcached udp listening on %s", udpConn.LocalAddr())
	go serveUDP(handler, udpConn)

	srv := server.New(handler, listener)
	go func() {
		if err := srv.Start(); err != nil {
			log.Fatalf("server error: %v", err)
		}
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown error: %v", err)
	}
	udpConn.Close()
}

func itoa(n int) string {
	return strconv.Itoa(n)
}

func serveUDP(handler *server.Handler, conn net.PacketConn) {
	buf := make([]byte, 64*1024)
	for {
		n, addr, err := conn.ReadFrom(buf)
		if err != nil {
			return
		}

		packet := append([]byte(nil), buf[:n]...)
		go func(packet []byte, addr net.Addr) {
			client, serverConn := net.Pipe()
			defer client.Close()

			go handler.HandleConn(serverConn)
			if _, err := client.Write(packet); err != nil {
				serverConn.Close()
				return
			}

			response := make([]byte, 64*1024)
			if n, err := client.Read(response); err == nil {
				_, _ = conn.WriteTo(response[:n], addr)
			}
			serverConn.Close()
		}(packet, addr)
	}
}
