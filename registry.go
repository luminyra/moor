package moor

import (
	"hash/maphash"
	"slices"
	"sync"
)

// shardCount is the number of registry shards. Lookups lock one shard.
const shardCount = 256

// registry indexes authenticated connections by user, in shards.
type registry struct {
	seed   maphash.Seed
	shards [shardCount]shard
}

type shard struct {
	mu    sync.RWMutex
	users map[string][]*Conn
	_     [32]byte // keeps shards on separate cache lines
}

type localVictim struct {
	c      *Conn
	reason Reason
}

func newRegistry() *registry {
	r := &registry{seed: maphash.MakeSeed()}
	for i := range r.shards {
		r.shards[i].users = make(map[string][]*Conn)
	}
	return r
}

func (r *registry) shard(user string) *shard {
	return &r.shards[maphash.String(r.seed, user)%shardCount]
}

// add applies the policies to c, given the user's routes on other nodes,
// and indexes c unless it is refused. It removes the local connections that
// c displaces and calls admitted under the shard lock, before any lookup can
// find c.
func (r *registry) add(c *Conn, policies []Policy, remote []Route, admitted func()) (local []localVictim, others []victim, rejected bool) {
	sh := r.shard(c.id.User)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	list := sh.users[c.id.User]
	existing := slices.Clip(remote)
	for _, o := range list {
		existing = append(existing, o.route())
	}
	victims, rejected := admit(policies, existing, c.route())
	if rejected {
		return nil, nil, true
	}
	for _, v := range victims {
		i := slices.IndexFunc(list, func(o *Conn) bool { return o.id.Session == v.Session })
		if i < 0 {
			others = append(others, v)
			continue
		}
		local = append(local, localVictim{list[i], v.reason})
		list = slices.Delete(list, i, i+1)
	}
	sh.users[c.id.User] = append(list, c)
	admitted()
	return local, others, false
}

// remove drops c from the index and reports whether it was there.
func (r *registry) remove(c *Conn) bool {
	sh := r.shard(c.id.User)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	list := sh.users[c.id.User]
	i := slices.Index(list, c)
	if i < 0 {
		return false
	}
	list = slices.Delete(list, i, i+1)
	if len(list) == 0 {
		delete(sh.users, c.id.User)
	} else {
		sh.users[c.id.User] = list
	}
	return true
}

// collect appends the connections that t selects to dst.
func (r *registry) collect(t *Target, dst []*Conn) []*Conn {
	sh := r.shard(t.User)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	for _, c := range sh.users[t.User] {
		if t.match(c.id.User, c.id.Device, c.id.Platform, c.id.Session) {
			dst = append(dst, c)
		}
	}
	return dst
}

// snapshot appends the connections of shard i to dst.
func (r *registry) snapshot(i int, dst []*Conn) []*Conn {
	sh := &r.shards[i]
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	for _, list := range sh.users {
		dst = append(dst, list...)
	}
	return dst
}
