// // memecached's client side impl
// // a pool represents a logical group of memecached servers
// // pool answers: given a key,which server(or servers)should receive this key. only performs the mapping btw, doesnt send actually
//
// package pool
//
// import (
// 	"hash/fnv"
// 	"sort"
// )
//
// type Kind int
//
// const (
// 	Wildcard Kind = iota
// 	App
// 	Replicated
// 	Regional
// )
//
// type Pool struct {
// 	name     string            //identifies the pool
// 	kind     Kind              //wildcard, app, replicated, regional
// 	servers  []string          //actual server addresses
// 	ring     []uint32          //sorted positions of servers on the hash ring
// 	ringMap  map[uint32]string //maps ring positions to server addresses
// 	replicas int               // number of virtual nodes per server (default 150)
// }
//
// // create a pool of the given kind with the given servers:
// // NewPool creates a pool of the given kind with the given servers.
// func NewPool(name string, kind Kind, servers []string, replicas int) *Pool {
// 	if replicas <= 0 {
// 		replicas = 150
// 	}
// 	p := &Pool{
// 		name:     name,
// 		kind:     kind,
// 		servers:  servers,
// 		ringMap:  make(map[uint32]string),
// 		replicas: replicas,
// 	}
// 	p.buildRing()
// 	return p
// }
//
// func (p *Pool) buildRing() {
// 	for _, srv := range p.servers {
// 		for i := 0; i < p.replicas; i++ {
// 			h := fnv.New32a()
// 			h.Write([]byte(srv + "#" + string(rune(i))))
// 			pos := h.Sum32()
// 			p.ring = append(p.ring, pos)
// 			p.ringMap[pos] = srv
// 		}
// 	}
// 	sort.Slice(p.ring, func(i, j int) bool {
// 		return p.ring[i] < p.ring[j]
// 	})
// }
//
// // returning the server in this pool that owns the key (for replicated pools, we use Replicas() instead)
// func (p *Pool) Pick(key string) string {
// 	if len(p.ring) == 0 {
// 		return ""
// 	}
// 	h := fnv.New32a()
// 	h.Write([]byte(key))
// 	hash := h.Sum32()
//
// 	// binary search for the first ring position >= hash
// 	idx := sort.Search(len(p.ring), func(i int) bool {
// 		return p.ring[i] >= hash
// 	})
// 	// wrap around the ring if we fell off the end
// 	if idx == len(p.ring) {
// 		idx = 0
// 	}
// 	return p.ringMap[p.ring[idx]]
// }
//
// func (p *Pool) Replicas(key string) []string {
// 	primary := p.Pick(key)
// 	if p.kind != Replicated {
// 		return []string{primary}
// 	}
// 	if len(p.servers) <= 1 {
// 		return []string{primary}
// 	}
//
// 	// Walk clockwise on the ring, collecting distinct servers.
// 	h := fnv.New32a()
// 	h.Write([]byte(key))
// 	hash := h.Sum32()
//
// 	start := sort.Search(len(p.ring), func(i int) bool { return p.ring[i] >= hash })
// 	seen := make(map[string]bool)
// 	var out []string
// 	for i := 0; i < len(p.ring) && len(out) < len(p.servers); i++ {
// 		srv := p.ringMap[p.ring[(start+i)%len(p.ring)]]
// 		if !seen[srv] {
// 			seen[srv] = true
// 			out = append(out, srv)
// 		}
// 	}
// 	return out
// }
//
// func (p *Pool) Name() string { return p.name }
// func (p *Pool) Kind() Kind   { return p.kind }
//
// //circular ring/hashing so that when our server size increases, we dont start hashing inconsistently

// refactor: move every pool to their own specific file, this just binds together and implements interrfaces

package pool

// Server represents a memcached node.
type Server struct {
	Addr    string // e.g. "10.0.0.1"
	TCPPort int    // e.g. 11211
	UDPPort int    // e.g. 11211
}

func (s Server) String() string {
	return s.Addr
}

// Pool is the interface every specific pool type must implement.
type Pool interface {
	Name() string                            //ex: wildcard  , etc
	Pick(clientIP string, key string) Server //returns the single server that owns the given key
	Replicas(key string) []Server            //returns all servers that hold a copy of the given key
}

var (
	_ Pool = (*WildcardPool)(nil)
	_ Pool = (*AppPool)(nil)
	_ Pool = (*ReplicatedPool)(nil)
	_ Pool = (*RegionalPool)(nil)
)
