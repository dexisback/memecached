//binary's entry point.
//parse command line flags
//initialise store
//start background TTL sweeper
//start TCP/UDP listeners

package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/dexisback/memecached/internal/server"
	"github.com/dexisback/memecached/internal/store"
)

func main() {

	port := flag.Int("port", 11211, "TCP port to listen on")
	maxMemMB := flag.Int("m", 64, "max memory in MB")
	flag.Parse()

	maxMemBytes := *maxMemMB * 1024 * 1024

	st := store.NewStore(maxMemBytes) //init store

	go func() { //TTL background process init
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			now := time.Now().Unix()
			st.Tick(now) //this wakes up every second, grabs the current UNix timestamp, and tells ht eTIC to sweep the expired bucket
		}
	}()

	handler := server.NewHandler(st) //server init

	addr := net.JoinHostPort("0.0.0.0", strconv.Itoa(*port)) // e.g. "0.0.0.0:11211"
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", addr, err)
	}
	log.Printf("memcached listening on %s", addr)

	sigCh := make(chan os.Signal, 1) //graceful shutdown
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("shutting down...")
		listener.Close()
		os.Exit(0)
	}()

	if err := handler.ServeTCP(listener); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
