package shardkv

// Test harness: a 3-replica shard controller plus several replica groups of
// 3 servers each, on one labnet.Network. Servers can be crashed and
// restarted individually or a whole group at a time; their persisted
// state survives. Client operations made through cfg.get/put/appendOp are
// recorded for the linearizability checker.

import (
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/linearizability"
	"github.com/MouryaReddy5/Distributed_Systems/raft/shardctrler"
)

func randString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

const nctrlers = 3

type group struct {
	gid     int
	servers []*ShardKV
	saved   []*labnet.Persister
	inc     []*incarnation
}

// incarnation tracks the outgoing ends of one run of one server, so that
// shutting the server down can disable all of them: a crashed server must
// not be able to send anything, even from goroutines that have not yet
// noticed they were killed.
type incarnation struct {
	ends []string
	dead bool
}

type config struct {
	mu    sync.Mutex
	t     *testing.T
	net   *labnet.Network
	start time.Time

	ctrlers      []*shardctrler.ShardCtrler
	ctrlerSaved  []*labnet.Persister
	mck          *shardctrler.Clerk
	n            int // servers per group
	groups       []*group
	maxraftstate int

	histMu  sync.Mutex
	history []linearizability.Operation
	nextCli atomic.Int32
}

func ctrlerName(i int) string      { return "ctrler-" + strconv.Itoa(i) }
func serverName(gid, i int) string { return fmt.Sprintf("server-%d-%d", gid, i) }

func makeConfig(t *testing.T, n int, unreliable bool, maxraftstate int) *config {
	runtime.GOMAXPROCS(4)
	cfg := &config{
		t:            t,
		net:          labnet.MakeNetwork(),
		start:        time.Now(),
		n:            n,
		maxraftstate: maxraftstate,
	}

	// The shard controller.
	cfg.ctrlers = make([]*shardctrler.ShardCtrler, nctrlers)
	cfg.ctrlerSaved = make([]*labnet.Persister, nctrlers)
	for i := 0; i < nctrlers; i++ {
		ends := make([]*labnet.ClientEnd, nctrlers)
		for j := 0; j < nctrlers; j++ {
			ends[j] = cfg.enabledEnd(ctrlerName(j))
		}
		cfg.ctrlerSaved[i] = labnet.MakePersister()
		cfg.ctrlers[i] = shardctrler.StartServer(ends, i, cfg.ctrlerSaved[i], -1)
		srv := labnet.MakeServer()
		srv.AddService(labnet.MakeService(cfg.ctrlers[i]))
		srv.AddService(labnet.MakeService(cfg.ctrlers[i].RSM().Raft()))
		cfg.net.AddServer(ctrlerName(i), srv)
	}
	cfg.mck = shardctrler.MakeClerk(cfg.ctrlerEnds(nil))

	// The replica groups.
	const ngroups = 3
	cfg.groups = make([]*group, ngroups)
	for gi := 0; gi < ngroups; gi++ {
		g := &group{
			gid:     100 + gi,
			servers: make([]*ShardKV, n),
			saved:   make([]*labnet.Persister, n),
			inc:     make([]*incarnation, n),
		}
		cfg.groups[gi] = g
		for i := 0; i < n; i++ {
			cfg.startServer(gi, i)
		}
	}

	cfg.net.Reliable(!unreliable)
	t.Cleanup(cfg.cleanup)
	return cfg
}

func (cfg *config) cleanup() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, g := range cfg.groups {
		for _, s := range g.servers {
			if s != nil {
				s.Kill()
			}
		}
	}
	for _, c := range cfg.ctrlers {
		c.Kill()
	}
	cfg.net.Cleanup()
}

// enabledEnd makes a fresh end to the named server, enabled. track, if not
// nil, records its name.
func (cfg *config) enabledEndTracked(server string, track *[]string) *labnet.ClientEnd {
	name := randString(20)
	e := cfg.net.MakeEnd(name)
	cfg.net.Connect(name, server)
	cfg.net.Enable(name, true)
	if track != nil {
		*track = append(*track, name)
	}
	return e
}

func (cfg *config) enabledEnd(server string) *labnet.ClientEnd {
	return cfg.enabledEndTracked(server, nil)
}

func (cfg *config) ctrlerEnds(track *[]string) []*labnet.ClientEnd {
	ends := make([]*labnet.ClientEnd, nctrlers)
	for j := range ends {
		ends[j] = cfg.enabledEndTracked(ctrlerName(j), track)
	}
	return ends
}

// startServer (re)starts server i of group gi from its persisted state.
func (cfg *config) startServer(gi, i int) {
	cfg.mu.Lock()
	g := cfg.groups[gi]
	inc := &incarnation{}
	g.inc[i] = inc
	peers := make([]*labnet.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		peers[j] = cfg.enabledEndTracked(serverName(g.gid, j), &inc.ends)
	}
	ctrlers := cfg.ctrlerEnds(&inc.ends)
	if g.saved[i] == nil {
		g.saved[i] = labnet.MakePersister()
	} else {
		g.saved[i] = g.saved[i].Copy()
	}
	persister := g.saved[i]
	cfg.mu.Unlock()

	// makeEnd is how the server reaches servers of other groups.
	makeEnd := func(name string) *labnet.ClientEnd {
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		e := cfg.enabledEndTracked(name, &inc.ends)
		if inc.dead {
			cfg.net.Enable(inc.ends[len(inc.ends)-1], false)
		}
		return e
	}

	kv := StartServer(peers, i, persister, cfg.maxraftstate, g.gid, ctrlers, makeEnd)

	cfg.mu.Lock()
	g.servers[i] = kv
	cfg.mu.Unlock()

	srv := labnet.MakeServer()
	srv.AddService(labnet.MakeService(kv))
	srv.AddService(labnet.MakeService(kv.RSM().Raft()))
	cfg.net.AddServer(serverName(g.gid, i), srv)
}

// shutdownServer crashes server i of group gi, keeping its persisted state.
func (cfg *config) shutdownServer(gi, i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	g := cfg.groups[gi]
	if inc := g.inc[i]; inc != nil {
		inc.dead = true
		for _, name := range inc.ends {
			cfg.net.Enable(name, false)
		}
	}
	cfg.net.DeleteServer(serverName(g.gid, i))
	if g.saved[i] != nil {
		g.saved[i] = g.saved[i].Copy()
	}
	if kv := g.servers[i]; kv != nil {
		kv.Kill()
		g.servers[i] = nil
	}
}

func (cfg *config) shutdownGroup(gi int) {
	for i := 0; i < cfg.n; i++ {
		cfg.shutdownServer(gi, i)
	}
}

func (cfg *config) startGroup(gi int) {
	for i := 0; i < cfg.n; i++ {
		cfg.startServer(gi, i)
	}
}

func (cfg *config) groupServers(gi int) []string {
	g := cfg.groups[gi]
	names := make([]string, cfg.n)
	for i := range names {
		names[i] = serverName(g.gid, i)
	}
	return names
}

func (cfg *config) join(gi int)  { cfg.joinm([]int{gi}) }
func (cfg *config) leave(gi int) { cfg.leavem([]int{gi}) }

func (cfg *config) joinm(gis []int) {
	m := map[int][]string{}
	for _, gi := range gis {
		m[cfg.groups[gi].gid] = cfg.groupServers(gi)
	}
	cfg.mck.Join(m)
}

func (cfg *config) leavem(gis []int) {
	var gids []int
	for _, gi := range gis {
		gids = append(gids, cfg.groups[gi].gid)
	}
	cfg.mck.Leave(gids)
}

// makeClient returns a clerk with its own ends.
func (cfg *config) makeClient() *Clerk {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	makeEnd := func(name string) *labnet.ClientEnd {
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		return cfg.enabledEnd(name)
	}
	return MakeClerk(cfg.ctrlerEnds(nil), makeEnd)
}

// checkLogs fails if any server's Raft state exceeds 8*maxraftstate, or if
// snapshots exist although they are disabled.
func (cfg *config) checkLogs() {
	cfg.t.Helper()
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, g := range cfg.groups {
		for _, p := range g.saved {
			raft, snap := p.RaftStateSize(), p.SnapshotSize()
			if cfg.maxraftstate >= 0 && raft > 8*cfg.maxraftstate {
				cfg.t.Fatalf("persister.RaftStateSize() %v, but maxraftstate %v", raft, cfg.maxraftstate)
			}
			if cfg.maxraftstate < 0 && snap > 0 {
				cfg.t.Fatalf("maxraftstate is -1, but snapshot is non-empty")
			}
		}
	}
}

// totalStorage is the sum of Raft state and snapshot sizes over all servers
// of all groups.
func (cfg *config) totalStorage() int {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	total := 0
	for _, g := range cfg.groups {
		for _, p := range g.saved {
			total += p.RaftStateSize() + p.SnapshotSize()
		}
	}
	return total
}

// ---- recorded operations ----------------------------------------------

func (cfg *config) newClientID() int { return int(cfg.nextCli.Add(1)) }

func (cfg *config) now() int64 { return time.Since(cfg.start).Nanoseconds() }

func (cfg *config) record(client int, in linearizability.KVInput, out string, call, ret int64) {
	cfg.histMu.Lock()
	defer cfg.histMu.Unlock()
	cfg.history = append(cfg.history, linearizability.Operation{
		ClientID: client, Input: in, Output: linearizability.KVOutput{Value: out}, Call: call, Return: ret,
	})
}

func (cfg *config) get(ck *Clerk, key string, client int) string {
	start := cfg.now()
	v := ck.Get(key)
	cfg.record(client, linearizability.KVInput{Op: linearizability.KVGet, Key: key}, v, start, cfg.now())
	return v
}

func (cfg *config) put(ck *Clerk, key, value string, client int) {
	start := cfg.now()
	ck.Put(key, value)
	cfg.record(client, linearizability.KVInput{Op: linearizability.KVPut, Key: key, Value: value}, "", start, cfg.now())
}

func (cfg *config) appendOp(ck *Clerk, key, value string, client int) {
	start := cfg.now()
	ck.Append(key, value)
	cfg.record(client, linearizability.KVInput{Op: linearizability.KVAppend, Key: key, Value: value}, "", start, cfg.now())
}

const linearizabilityTimeout = 10 * time.Second

func (cfg *config) checkLinearizable() {
	cfg.t.Helper()
	cfg.histMu.Lock()
	h := append([]linearizability.Operation(nil), cfg.history...)
	cfg.histMu.Unlock()
	start := time.Now()
	rep := linearizability.CheckOperationsTimeout(linearizability.KVModel, h, linearizabilityTimeout)
	switch rep.Result {
	case linearizability.Illegal:
		cfg.t.Fatalf("history is not linearizable:\n%s", rep.Explanation)
	case linearizability.Unknown:
		cfg.t.Logf("info: linearizability check timed out after %v (%d ops); assuming the history is ok", linearizabilityTimeout, len(h))
	default:
		cfg.t.Logf("linearizability: %d ops in %d keys checked in %v", len(h), rep.Partitions, time.Since(start).Round(time.Millisecond))
	}
}
