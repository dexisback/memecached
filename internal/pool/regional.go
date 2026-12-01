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
func (p *RegionalPool) Pick(clientIP, key string) Server {
	return p.local.Pick(clientIP, key)
}

func (p *RegionalPool) Replicas(key string) []Server {
	srv := p.local.Pick("", key)
	if srv.Addr == "" {
		return nil
	}
	return []Server{srv}
}

// Primary returns the server in the master region, used for fallback.
func (p *RegionalPool) Primary(clientIP, key string) Server {
	return p.primary.Pick(clientIP, key)
}

func (p *RegionalPool) Servers() []Server {
	return append(append([]Server(nil), p.local.servers...), p.primary.servers...)
}
