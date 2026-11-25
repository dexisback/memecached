//consistent hashing ring. instead of wilccard.go and instead of replicated.go we'll define the type here

package pool

import (
	"hash/fnv"
	"sort"
)

type HashRing struct {
	ring     []uint32 // sorted hash positions of all virtual nodes
	ringMap  map[uint32]Server
	replicas int
}

//ring = [hash(A#0), hash(B#0), hash(C#0), hash(A#1), ...] sorted
// ringMap[hash(A#0)] = A
// ringMap[hash(B#0)] = B

func NewHashRing(servers []Server, replicas int) *HashRing {
	if replicas <= 0 {
		replicas = 150
	}
	r := &HashRing{
		ringMap:  make(map[uint32]Server),
		replicas: replicas,
	}
	r.build(servers)
	return r
}

func (r *HashRing) build(servers []Server) {
	for _, srv := range servers {
		for i := 0; i < r.replicas; i++ {
			h := fnv.New32a()
			h.Write([]byte(srv.Addr + "#" + string(rune(i))))
			pos := h.Sum32()
			r.ring = append(r.ring, pos)
			r.ringMap[pos] = srv
		}
	}
	sort.Slice(r.ring, func(i, j int) bool {
		return r.ring[i] < r.ring[j]
	})
}

func (r *HashRing) hashKey(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32()
}

// Pick returns the server that owns key.
func (r *HashRing) Pick(key string) Server {
	if len(r.ring) == 0 {
		return Server{}
	}

	h := r.hashKey(key)

	idx := sort.Search(len(r.ring), func(i int) bool {
		return r.ring[i] >= h
	})
	if idx == len(r.ring) {
		idx = 0 // wrap around
	}
	return r.ringMap[r.ring[idx]]
}

// Replicas return upto n distinct servers for a key, walking clockwise
func (r *HashRing) Replicas(key string, n int) []Server {
	if len(r.ring) == 0 || n <= 0 {
		return nil
	}
	h := r.hashKey(key)
	start := sort.Search(len(r.ring), func(i int) bool {
		return r.ring[i] >= h
	})

	seen := make(map[string]bool)
	var out []Server
	for i := 0; i < len(r.ring) && len(out) < n; i++ {
		srv := r.ringMap[r.ring[(start+i)%len(r.ring)]]
		if !seen[srv.Addr] {
			seen[srv.Addr] = true
			out = append(out, srv)
		}
	}
	return out
}
