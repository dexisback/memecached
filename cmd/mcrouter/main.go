package main

import (
	"encoding/json"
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
		"wildcard": pool.NewWildcardPool("wildcard", topology.Servers),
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
			go handleClient(conn, r)
		}
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("shutting down mcrouter...")
	listener.Close()
}

func handleClient(conn net.Conn, r *router.Router) {
	defer conn.Close()
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}

		line := string(buf[:n])
		if len(line) > 4 && line[:4] == "get " {
			key := line[4 : len(line)-2]
			val, err := r.Get("wildcard", key, conn.RemoteAddr().String())
			if err != nil {
				conn.Write([]byte("END\r\n"))
			} else {
				resp := "VALUE " + key + " 0 " + strconv.Itoa(len(val)) + "\r\n" + string(val) + "\r\nEND\r\n"
				conn.Write([]byte(resp))
			}
		} else if len(line) > 4 && line[:4] == "set " {
			parts := strings.SplitN(line[4:], " ", 2)
			if len(parts) == 2 {
				key := parts[0]
				val := strings.TrimRight(parts[1], "\r\n")
				err := r.Set("wildcard", key, []byte(val))
				if err != nil {
					conn.Write([]byte("SERVER_ERROR " + err.Error() + "\r\n"))
				} else {
					conn.Write([]byte("STORED\r\n"))
				}
			} else {
				conn.Write([]byte("ERROR\r\n"))
			}
		} else {
			conn.Write([]byte("ERROR\r\n"))
		}
	}
}
