package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/protocol/text"
	"github.com/dexisback/memecached/internal/router"
)

type Topology struct {
	Servers []pool.Server `json:"servers"`
}

func main() {
	cfgPath := flag.String("config", "topology.json", "path to topology config file")
	listenPort := flag.Int("port", 11211, "port to listen on")
	windowSize := flag.Int("window-size", 16, "window size")
	flag.Parse()

	data, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatalf("reading topology config: %v", err)

	}
	var topology Topology
	if err := json.Unmarshal(data, &topology); err != nil {
		log.Fatalf("unmarshalling topology config: %v", err)
	}

	pools := map[string]pool.Pool{
		"wildcard":   pool.NewWildcardPool("wildcard", topology.Servers),
		"app":        pool.NewAppPool("app", topology.Servers),
		"replicated": pool.NewReplicatedPool("replicated", topology.Servers, 2),
		"regional":   pool.NewRegionalPool("regional", topology.Servers, topology.Servers),
	}
	sm := router.NewServerMap(pools)

	reg := observability.NewRegistry()
	r := router.NewRouter(sm, *windowSize, reg)

	addr := net.JoinHostPort("0.0.0.0", strconv.Itoa(*listenPort))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("mcrouter listening on %s", addr)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				rd := bufio.NewReader(c)
				w := text.NewWriter(func(b []byte) error { _, err := c.Write(b); return err })
				for {
					cmd, err := text.Parse(rd)
					if err != nil {
						return
					}
					switch cmd.Op {
					case "get", "gets":
						res, err := r.MultiGet("wildcard", cmd.Keys, c.RemoteAddr().String())
						if err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
							continue
						}
						w.WriteValues(cmd, res)
					case "set", "add", "replace":
						err := r.Set("wildcard", cmd.Key, cmd.Value)
						if err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
						} else {
							w.WriteStored(cmd)
						}
					case "delete":
						r.Delete("wildcard", cmd.Key)
						w.WriteDeleted(cmd)
					default:
						w.WriteError("ERROR")
					}
				}
			}(conn)
		}
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("shutting down mcrouter...")
	listener.Close()
}
