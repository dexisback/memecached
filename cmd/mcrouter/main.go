package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"syscall"
	"time"

	"github.com/dexisback/memecached/internal/crossregion"
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/protocol/text"
	"github.com/dexisback/memecached/internal/region"
	"github.com/dexisback/memecached/internal/router"
)

type RegionTopology struct {
	Name    string        `json:"name"`
	Servers []pool.Server `json:"servers"`
}

type Topology struct {
	Servers []pool.Server    `json:"servers"`
	Regions []RegionTopology `json:"regions"`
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

	if len(topology.Regions) == 0 {
		topology.Regions = []RegionTopology{{Name: "local", Servers: topology.Servers}}
	}
	local := topology.Regions[0]
	primary := local
	if len(topology.Regions) > 1 {
		primary = topology.Regions[1]
	}
	reg := observability.NewRegistry()
	localRegion := region.NewRegion(local.Name, []*region.Frontend{{Name: local.Name, Servers: local.Servers}}, nil, *windowSize, reg)
	primaryRegion := region.NewRegion(primary.Name, []*region.Frontend{{Name: primary.Name, Servers: primary.Servers}}, nil, *windowSize, reg)
	master := crossregion.NewMasterRegion(primaryRegion.Router, []*router.Router{localRegion.Router}, "wildcard")
	go master.Run(context.Background())
	warmup := region.NewWarmup(localRegion.Router, primaryRegion.Router, nil, "wildcard", time.Hour)
	r := localRegion.Router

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
						res := make(map[string][]byte, len(cmd.Keys))
						for _, key := range cmd.Keys {
							if value, ok := warmup.Get(key, c.RemoteAddr().String()); ok {
								res[key] = value
							}
						}
						w.WriteValues(cmd, res)
					case "set", "add", "replace", "append", "prepend":
						var err error
						if cmd.Op == "set" {
							err = master.SetWith(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
						} else {
							err = r.Storage("wildcard", cmd.Op, cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
						}
						if err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
						} else {
							w.WriteStored(cmd)
						}
					case "incr", "decr":
						n, err := r.Increment("wildcard", cmd.Key, cmd.Delta, cmd.Op == "decr")
						if err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
						} else {
							w.WriteNumber(cmd, n)
						}
					case "touch":
						if err := r.Touch("wildcard", cmd.Key, cmd.Exptime); err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
						} else if !cmd.NoReply {
							w.WriteError("TOUCHED")
						}
					case "cas":
						if err := r.CAS("wildcard", cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.Token); err != nil {
							w.WriteError("SERVER_ERROR " + err.Error())
						} else {
							w.WriteStored(cmd)
						}
					case "delete":
						var deleteErr error
						// A frontend miss falls back to the master region, so an
						// invalidation must remove every cached copy. Deleting only
						// from the local router leaves stale master data available to
						// warmup and makes the key appear to survive invalidation.
						if err := r.Delete("wildcard", cmd.Key); err != nil {
							deleteErr = err
						}
						if err := primaryRegion.Router.Delete("wildcard", cmd.Key); err != nil && deleteErr == nil {
							deleteErr = err
						}
						if deleteErr != nil {
							w.WriteError("SERVER_ERROR " + deleteErr.Error())
						} else {
							w.WriteDeleted(cmd)
						}
					case "stats":
						stats := make(map[string]int64)
						for _, backend := range []*router.Router{r, primaryRegion.Router} {
							values, err := backend.BackendStats("wildcard")
							if err != nil {
								continue
							}
							for name, value := range values {
								stats[name] += value
							}
						}
						names := make([]string, 0, len(stats))
						for name := range stats {
							names = append(names, name)
						}
						sort.Strings(names)
						for _, name := range names {
							w.WriteError("STAT " + name + " " + strconv.FormatInt(stats[name], 10))
						}
						w.WriteError("END")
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
