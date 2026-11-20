package pool

import (
	"hash/fnv"
	"sort"
)

type ReplicatedPool struct {
	name     string
	servers  []Server
	ring     []uint32
	ringMap  map[uint32]Server
	replicas int
	copies   int // how many actual copies of the data (ex: 2 or 3)
}

func NewReplicatedPool(name string, servers []Server, copies int) *ReplicatedPool {
	if copies < 1 {
		copies = 2
	}
	p := &ReplicatedPool{
		name:     name,
		servers:  servers,
		ringMap:  make(map[uint32]Server),
		replicas: 150,
		copies:   copies,
	}
	p.buildRing()
	return p
}

// buildRing is identical to WildcardPool
func (p *ReplicatedPool) buildRing() {
	for _, srv := range p.servers {
		for i := 0; i < p.replicas; i++ {
			h := fnv.New32a()
			h.Write([]byte(srv.Addr + "#" + string(rune(i))))
			pos := h.Sum32()
			p.ring = append(p.ring, pos)
			p.ringMap[pos] = srv
		}
	}
	sort.Slice(p.ring, func(i, j int) bool { return p.ring[i] < p.ring[j] })
}

func (p *ReplicatedPool) Name() string { return p.name }

// this is where behaviour diverges from app and wildcard, replicas returns all N distinct servers on the ring for a key.
func (p *ReplicatedPool) Replicas(key string) []Server {
	h := fnv.New32a()
	h.Write([]byte(key))
	hash := h.Sum32()

	start := sort.Search(len(p.ring), func(i int) bool { return p.ring[i] >= hash })
	seen := make(map[string]bool)
	var out []Server

	for i := 0; i < len(p.ring) && len(out) < p.copies; i++ {
		srv := p.ringMap[p.ring[(start+i)%len(p.ring)]]
		if !seen[srv.Addr] {
			seen[srv.Addr] = true
			out = append(out, srv)
		}
	}
	return out
}

// pick a server based on the client's IP
func (p *ReplicatedPool) Pick(clientIP string, key string) Server {
	reps := p.Replicas(key)
	if len(reps) == 0 {
		return Server{}
	}

	// Hash the client IP to consistently pick the same replica for this client
	h := fnv.New32a()
	h.Write([]byte(clientIP))
	idx := h.Sum32() % uint32(len(reps))

	return reps[idx]
}
