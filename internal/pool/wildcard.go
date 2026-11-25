// catch all for all specific keys which dont belong to a particular app
package pool

type WildcardPool struct {
	name    string
	servers []Server
	// ring     []uint32
	// ringMap  map[uint32]Server
	// replicas int
	ring *HashRing
}

func NewWildcardPool(name string, servers []Server) *WildcardPool {
	p := &WildcardPool{
		name:    name,
		servers: servers,
		ring:    NewHashRing(servers, 150),
	}

	return p
}

func (p *WildcardPool) Name() string { return p.name }

func (p *WildcardPool) Servers() []Server { return p.servers }

//no need now
// func (p *WildcardPool) buildRing() {
// 	for _, srv := range p.servers {
// 		for i := 0; i < p.replicas; i++ {
// 			h := fnv.New32a()
// 			h.Write([]byte(srv.Addr + "#" + string(rune(i))))
// 			pos := h.Sum32()
// 			p.ring = append(p.ring, pos)
// 			p.ringMap[pos] = srv
// 		}
// 	}
// 	sort.Slice(p.ring, func(i, j int) bool { return p.ring[i] < p.ring[j] })
// }

func (p *WildcardPool) Pick(clientIP string, key string) Server {
	return p.ring.Pick(key)
	//	if len(p.ring) == 0 {
	//		return Server{}
	//	}
	//
	// h := fnv.New32a()
	// h.Write([]byte(key))
	// hash := h.Sum32()
	//
	// idx := sort.Search(len(p.ring), func(i int) bool { return p.ring[i] >= hash })
	//
	//	if idx == len(p.ring) {
	//		idx = 0 // wrap around after overflow
	//	}
	//
	// return p.ringMap[p.ring[idx]]
}

func (p *WildcardPool) Replicas(key string) []Server {
	return []Server{p.Pick("", key)} //
	// srv := p.Pick("", key)
	//
	//	if srv.Addr == "" {
	//		return nil
	//	}
	//
	// return []Server{srv}
}
