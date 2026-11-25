package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/region"
	"github.com/dexisback/memecached/internal/router"
)

func main() {
	dbConnStr := flag.String("db", "postgres://postgres:postgres@localhost:5432/postgres", "Postgres connection string")
	routerAddrs := flag.String("routers", "127.0.0.1:11211", "comma-separated list of mcrouter addresses")
	poolName := flag.String("pool", "wildcard", "pool to invalidate")
	flag.Parse()

	var routers []*router.Router
	for _, addr := range strings.Split(*routerAddrs, ",") {
		host, portStr, err := net.SplitHostPort(addr)
		if err != nil {
			log.Fatalf("invalid router address %q: %v", addr, err)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			log.Fatalf("invalid port in %q: %v", addr, err)
		}

		srv := pool.Server{Addr: host, TCPPort: port, UDPPort: port}
		pools := map[string]pool.Pool{
			*poolName: pool.NewWildcardPool(*poolName, []pool.Server{srv}),
		}
		sm := router.NewServerMap(pools)
		reg := observability.NewRegistry()
		routers = append(routers, router.NewRouter(sm, 16, reg))
	}

	monitor := observability.NewDeleteMonitor(1_000_000, func(key string) bool {
		return false
	})

	squealer := region.NewMcsqueal(routers, *poolName, *dbConnStr, monitor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("shutting down mcsqueal...")
		squealer.Stop()
		cancel()
	}()

	log.Printf("starting mcsqueal, listening to %s", *dbConnStr)
	if err := squealer.Run(ctx); err != nil {
		log.Fatalf("mcsqueal error: %v", err)
	}
}
