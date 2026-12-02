package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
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

const gutterSweepInterval = 3 * time.Second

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
	role := flag.String("role", "frontend", "router role: frontend or master")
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
	frontend := topology.Regions[0]
	primary := frontend
	if len(topology.Regions) > 1 {
		primary = topology.Regions[1]
	}
	reg := observability.NewRegistry()
	localRegion := region.NewRegion(frontend.Name, []*region.Frontend{{Name: frontend.Name, Servers: frontend.Servers}}, nil, *windowSize, reg)
	primaryRegion := region.NewRegion(primary.Name, []*region.Frontend{{Name: primary.Name, Servers: primary.Servers}}, nil, *windowSize, reg)
	if *role == "master" {
		localRegion = primaryRegion
	}
	var replicas []*router.Router
	if *role != "master" {
		replicas = []*router.Router{localRegion.Router}
	}
	master := crossregion.NewMasterRegion(primaryRegion.Router, replicas, "wildcard")
	go master.Run(context.Background())
	warmRouter := primaryRegion.Router
	if *role == "master" {
		warmRouter = nil
	}
	warmup := region.NewWarmup(localRegion.Router, warmRouter, nil, "wildcard", time.Hour)
	if *role != "master" {
		// Replica-region reads must distrust a local hit while a master-region
		// write is still invalidating it. The master region itself only reads
		// its own authoritative copy, so it never checks markers.
		warmup.SetMarkers(master.Markers())
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			warmup.Tick()
			if !warmup.Active() {
				return
			}
		}
	}()
	r := localRegion.Router

	// Gutter entries expire within seconds; sweep them so a burst of writes
	// does not keep a copy of every key forever.
	go func() {
		ticker := time.NewTicker(gutterSweepInterval)
		defer ticker.Stop()
		for range ticker.C {
			r.Gutter().Sweep()
		}
	}()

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
						if !errors.Is(err, io.EOF) {
							w.WriteError("ERROR")
						}
						return
					}
					switch cmd.Op {
					case "get", "gets":
						res := warmup.MultiGet(cmd.Keys, c.RemoteAddr().String())
						w.WriteValues(cmd, res)
					case "set", "add", "replace", "append", "prepend":
						var err error
						if cmd.Op == "set" && *role != "master" {
							// This region is the origin of the write, so its own stale
							// copy is dropped synchronously instead of waiting on the
							// delete buffer. Other replicas are still notified async.
							if derr := r.Delete("wildcard", cmd.Key); derr != nil {
								err = master.SetWith(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
							} else {
								err = master.SetFromReplica(cmd.Key, cmd.Value, 0)
							}
						} else if cmd.Op == "set" {
							err = master.SetWith(cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
						} else {
							// The master region holds the authoritative copy, so add,
							// replace, append and prepend must be checked there. A
							// cold frontend replica would let add "succeed" on a key
							// that already exists in the master region.
							err = master.Storage(cmd.Op, cmd.Key, cmd.Value, cmd.Flags, cmd.Exptime, cmd.LeaseToken)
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
						if *role != "master" {
							if err := primaryRegion.Router.Delete("wildcard", cmd.Key); err != nil && deleteErr == nil {
								deleteErr = err
							}
						}
						if deleteErr != nil {
							w.WriteError("SERVER_ERROR " + deleteErr.Error())
						} else {
							w.WriteDeleted(cmd)
						}
					case "stats":
						poolName := "wildcard"
						if cmd.Key != "" {
							poolName = cmd.Key
						}
						stats := make(map[string]int64)
						seen := make(map[*router.Router]bool)
						for _, backend := range []*router.Router{r, primaryRegion.Router} {
							if seen[backend] {
								continue
							}
							seen[backend] = true
							values, err := backend.BackendStats(poolName)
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
