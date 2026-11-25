//main entrypoint for a single memcached node.
//parse flags into a Config, constructs the Store/Registry/Handler/Server
//run until SIGINT/SIGTERM

package main

import (
	"flag"
	"log"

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

	//build the observability registry ( passed to Store + Registry )
	reg := observability.NewRegistry()

	//build store:\
	st := store.NewStore(cfg.MaxMemBytes, reg)

}
