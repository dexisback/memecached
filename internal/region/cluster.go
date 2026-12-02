// region topology: a region owns its cache nodes, the pools that hash across
// them, and the router that uses those pools. Region processes start their own
// cross-region and warmup workers (see cmd/mcrouter), so this constructor never
// starts a goroutine: previous versions built a warmup and master coordinator
// here that nothing ever ran.
package region

import (
	"github.com/dexisback/memecached/internal/observability"
	"github.com/dexisback/memecached/internal/pool"
	"github.com/dexisback/memecached/internal/router"
)

type Frontend struct {
	Name    string
	Servers []pool.Server
}

// StorageCluster is a region's PostgreSQL writer, the source mcsqueal listens to.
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
}

func NewRegion(name string, frontends []*Frontend, storage []*StorageCluster, windowSize int, reg *observability.Registry) *Region {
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

	return &Region{
		Name:      name,
		Frontends: frontends,
		Storage:   storage,
		ServerMap: sm,
		Router:    r,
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
