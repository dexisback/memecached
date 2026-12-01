package pool

import (
	"hash/fnv"
)

type ReplicatedPool struct {
	name    string
	servers []Server
	ring    *HashRing
	copies  int
}

func NewReplicatedPool(name string, servers []Server, copies int) *ReplicatedPool {
	if copies < 1 {
		copies = 2
	}
	p := &ReplicatedPool{
		name:    name,
		servers: servers,
		ring:    NewHashRing(servers, 150),
		copies:  copies,
	}
	return p
}

func (p *ReplicatedPool) Name() string { return p.name }

// this is where behaviour diverges from app and wildcard, replicas returns all N distinct servers on the ring for a key.
func (p *ReplicatedPool) Replicas(key string) []Server {
	return p.ring.Replicas(key, p.copies)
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
	return reps[h.Sum32()%uint32(len(reps))]

}

func (p *ReplicatedPool) Servers() []Server { return p.servers }
