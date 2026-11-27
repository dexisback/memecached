package e2e

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/dexisback/memecached/internal/db"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/router"
)

func TestMcsquealInvalidatesRouterCache(t *testing.T) {
	routerAddr := os.Getenv("ROUTER_ADDR")
	postgresURL := os.Getenv("POSTGRES_URL")
	if routerAddr == "" || postgresURL == "" {
		t.Skip("requires the Docker integration cluster")
	}

	host, portText, err := net.SplitHostPort(routerAddr)
	if err != nil {
		t.Fatalf("invalid ROUTER_ADDR %q: %v", routerAddr, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("invalid router port %q: %v", portText, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	database, err := db.New(ctx, postgresURL)
	if err != nil {
		t.Fatalf("connect to Postgres: %v", err)
	}
	defer database.Close()

	r := router.NewRouter(router.NewServerMap(map[string]pool.Pool{
		"wildcard": pool.NewWildcardPool("wildcard", []pool.Server{{Addr: host, TCPPort: port}}),
	}), 4)
	key := "user:1"
	if err := r.Set("wildcard", key, []byte("cached_value")); err != nil {
		t.Fatalf("seed cache through mcrouter: %v", err)
	}
	if _, err := r.Get("wildcard", key, ""); err != nil {
		t.Fatalf("verify seeded cache: %v", err)
	}

	if err := database.Write(ctx, key, "new_value"); err != nil {
		t.Fatalf("write Postgres row: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_, err := r.Get("wildcard", key, "")
		if errors.Is(err, router.ErrCacheMiss) {
			return
		}
		if err != nil {
			t.Fatalf("check cache after database write: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("mcsqueal did not invalidate the cached key")
}
