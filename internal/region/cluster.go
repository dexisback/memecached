// region topology:
package region

import (
	"context"
	"time"

	"github.com/dexisback/memecached/internal/crossregion"
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/router"
)

type Frontend struct {
	Name    string
	Servers []pool.Server
}

type StorageCluster struct {
	DBAddr    string
	Squealers []*Mcsqueal
}

type Region struct {
	Name      string
	Frontends []*Frontend
	Storage   []*StorageCluster
	ServerMap *router.ServerMap
	Router    *router.Router
	Master    *crossregion.MasterRegion
	Warmup    *Warmup
}

func NewRegion(name string, frontends []*Frontend, storage []*StorageCluster, windowSize int, reg *observability.Registry) *Region { // FIX: reg is now a pointer
	return newRegion(name, frontends, storage, windowSize, reg, true)
}

// NewRegionNoWorkers builds a region for processes that own their replication
// and warmup lifecycle at a higher level (for example, mcrouter).
func NewRegionNoWorkers(name string, frontends []*Frontend, storage []*StorageCluster, windowSize int, reg *observability.Registry) *Region {
	return newRegion(name, frontends, storage, windowSize, reg, false)
}

func newRegion(name string, frontends []*Frontend, storage []*StorageCluster, windowSize int, reg *observability.Registry, startWorkers bool) *Region {
	var allServers []pool.Server
	for _, f := range frontends {
		allServers = append(allServers, f.Servers...)
	}

	pools := map[string]pool.Pool{
		"wildcard":   pool.NewWildcardPool("wildcard", allServers),
		"app":        pool.NewAppPool("app", allServers),
		"replicated": pool.NewReplicatedPool("replicated", allServers, 2),
		"regional":   pool.NewRegionalPool("regional", allServers, allServers),
		"gutter":     pool.NewWildcardPool("gutter", selectGutterServers(allServers)),
	}

	sm := router.NewServerMap(pools)
	r := router.NewRouter(sm, windowSize, reg)
	master := crossregion.NewMasterRegion(r, nil, "wildcard")
	if startWorkers {
		go master.Run(context.Background())
	}
	warmup := NewWarmup(r, nil, nil, "wildcard", time.Hour)
	if startWorkers {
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
	}

	return &Region{
		Name:      name,
		Frontends: frontends,
		Storage:   storage,
		ServerMap: sm,
		Router:    r,
		Master:    master,
		Warmup:    warmup,
	}
}

func selectGutterServers(all []pool.Server) []pool.Server {
	if len(all) == 0 {
		return nil
	}
	n := len(all) / 100
	if n < 1 {
		n = 1
	}
	return all[:n]
}
