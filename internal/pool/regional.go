// one shared copy per region,for large and rarely used items
package pool

type RegionalPool struct {
	name    string
	local   *WildcardPool // The local region's servers
	primary *WildcardPool // The master region's servers
}

func NewRegionalPool(name string, localServers, primaryServers []Server) *RegionalPool {
	return &RegionalPool{
		name:    name,
		local:   NewWildcardPool(name+"_local", localServers),
		primary: NewWildcardPool(name+"_primary", primaryServers),
	}
}

func (p *RegionalPool) Name() string { return p.name }

// the router will fallback to Primary() if the local server returns a miss.
func (p *RegionalPool) Pick(key string) Server {
	return p.local.Pick(key)
}

func (p *RegionalPool) Replicas(key string) []Server {
	return []Server{p.local.Pick(key)}
}

// Primary returns the server in the master region, used for fallback.
func (p *RegionalPool) Primary(key string) Server {
	return p.primary.Pick(key)
}
