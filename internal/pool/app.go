// isolated set of servers for a specific application
package pool

type AppPool struct {
	*WildcardPool
}

func NewAppPool(name string, servers []Server) *AppPool {
	return &AppPool{
		WildcardPool: NewWildcardPool(name, servers),
	}
}

// Replicas for an app pool is also just the single primary server.
func (p *AppPool) Replicas(key string) []Server {
	srv := p.Pick("", key)
	if srv.Addr == "" {
		return nil
	}
	return []Server{srv}
}
