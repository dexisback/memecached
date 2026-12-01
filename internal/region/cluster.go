// region topology:
package region

import (
	"context"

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
}

func NewRegion(name string, frontends []*Frontend, storage []*StorageCluster, windowSize int, reg *observability.Registry) *Region { // FIX: reg is now a pointer
	var allServers []pool.Server
	for _, f := range frontends {
		allServers = append(allServers, f.Servers...)
	}

	pools := map[string]pool.Pool{
		"wildcard":   pool.NewWildcardPool("wildcard", allServers),
		"replicated": pool.NewReplicatedPool("replicated", allServers, 2),
		"gutter":     pool.NewWildcardPool("gutter", selectGutterServers(allServers)),
	}

	sm := router.NewServerMap(pools)
	r := router.NewRouter(sm, windowSize, reg)
	master := crossregion.NewMasterRegion(r, nil, "wildcard")
	go master.Run(context.Background())

	return &Region{
		Name:      name,
		Frontends: frontends,
		Storage:   storage,
		ServerMap: sm,
		Router:    r,
		Master:    master,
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
