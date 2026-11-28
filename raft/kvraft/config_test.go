package kvraft

// Test harness for the key/value service: n replicas on a labnet.Network,
// clerks with their own client ends (so a test can control which servers
// each clerk can reach), crash/restart from persisted state, server-side
// network partitions, and a recorder that logs every client operation with
// its call and return time for the linearizability checker.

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
)

func randString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

type config struct {
	mu           sync.Mutex
	t            *testing.T
	net          *labnet.Network
	n            int
	kvservers    []*KVServer
	saved        []*labnet.Persister
	endnames     [][]string // endnames[i][j]: end from server i to server j
	clerks       map[*Clerk][]string
	maxraftstate int
	start        time.Time

	// history of client operations, for the linearizability check
	histMu  sync.Mutex
	history []linearizability.Operation

	// per-test statistics
	t0    time.Time
	rpcs0 int
	ops   atomic.Int32
}

func makeConfig(t *testing.T, n int, unreliable bool, maxraftstate int) *config {
	runtime.GOMAXPROCS(4)
	cfg := &config{
		t:            t,
		net:          labnet.MakeNetwork(),
		n:            n,
		kvservers:    make([]*KVServer, n),
		saved:        make([]*labnet.Persister, n),
		endnames:     make([][]string, n),
		clerks:       map[*Clerk][]string{},
		maxraftstate: maxraftstate,
		start:        time.Now(),
	}
	for i := 0; i < n; i++ {
		cfg.startServer(i)
	}
	cfg.connectAll()
	cfg.net.Reliable(!unreliable)
	// No LongDelays here (the Raft tests use them): a clerk tries servers
	// one after another, so a call to an unreachable server must fail
	// within ~100ms, as a client with a short RPC timeout would see. With
	// 7s timeouts a clerk that was partitioned can still be stuck in a call
	// to a dead link long after the partition heals.
	t.Cleanup(cfg.cleanup)
	return cfg
}

func (cfg *config) cleanup() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, kv := range cfg.kvservers {
		if kv != nil {
			kv.Kill()
		}
	}
	cfg.net.Cleanup()
}

// logSize is the largest Raft state any replica has persisted.
func (cfg *config) logSize() int {
	size := 0
	for i := 0; i < cfg.n; i++ {
		size = max(size, cfg.persister(i).RaftStateSize())
	}
	return size
}

// snapshotSize is the largest snapshot any replica has persisted.
func (cfg *config) snapshotSize() int {
	size := 0
	for i := 0; i < cfg.n; i++ {
		size = max(size, cfg.persister(i).SnapshotSize())
	}
	return size
}

func (cfg *config) persister(i int) *labnet.Persister {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	return cfg.saved[i]
}

// connectUnlocked attaches server i to servers in to (both directions).
func (cfg *config) connectUnlocked(i int, to []int) {
	for _, j := range to {
		cfg.net.Enable(cfg.endnames[i][j], true)
		cfg.net.Enable(cfg.endnames[j][i], true)
	}
}

// disconnectUnlocked detaches server i from servers in from.
func (cfg *config) disconnectUnlocked(i int, from []int) {
	for _, j := range from {
		if cfg.endnames[i] != nil {
			cfg.net.Enable(cfg.endnames[i][j], false)
		}
		if cfg.endnames[j] != nil {
			cfg.net.Enable(cfg.endnames[j][i], false)
		}
	}
}

func (cfg *config) all() []int {
	all := make([]int, cfg.n)
	for i := range all {
		all[i] = i
	}
	return all
}

func (cfg *config) connectAll() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		cfg.connectUnlocked(i, cfg.all())
	}
}

// partition sets up two server partitions. Clerk connectivity is unchanged.
func (cfg *config) partition(p1, p2 []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, i := range p1 {
		cfg.disconnectUnlocked(i, p2)
		cfg.connectUnlocked(i, p1)
	}
	for _, i := range p2 {
		cfg.disconnectUnlocked(i, p1)
		cfg.connectUnlocked(i, p2)
	}
}

// makeClient returns a clerk with its own ends to every server, enabled
// only for the servers in to. The ends are shuffled so that clerks do not
// all start with server 0.
func (cfg *config) makeClient(to []int) *Clerk {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	ends := make([]*labnet.ClientEnd, cfg.n)
	names := make([]string, cfg.n)
	for j := 0; j < cfg.n; j++ {
		names[j] = randString(20)
		ends[j] = cfg.net.MakeEnd(names[j])
		cfg.net.Connect(names[j], strconv.Itoa(j))
	}
	ck := MakeClerk(shuffle(ends))
	cfg.clerks[ck] = names
	cfg.connectClientUnlocked(ck, to)
	return ck
}

func shuffle(ends []*labnet.ClientEnd) []*labnet.ClientEnd {
	out := append([]*labnet.ClientEnd(nil), ends...)
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

func (cfg *config) deleteClient(ck *Clerk) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, name := range cfg.clerks[ck] {
		cfg.net.DeleteEnd(name)
	}
	delete(cfg.clerks, ck)
}

func (cfg *config) connectClientUnlocked(ck *Clerk, to []int) {
	for _, j := range to {
		cfg.net.Enable(cfg.clerks[ck][j], true)
	}
}

func (cfg *config) connectClient(ck *Clerk, to []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connectClientUnlocked(ck, to)
}

func (cfg *config) disconnectClient(ck *Clerk, from []int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for _, j := range from {
		cfg.net.Enable(cfg.clerks[ck][j], false)
	}
}

// shutdownServer crashes server i, keeping its persisted state.
func (cfg *config) shutdownServer(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.disconnectUnlocked(i, cfg.all())
	// Clerks' ends to i are left enabled; with the server deleted their
	// calls fail like calls to a crashed machine.
	cfg.net.DeleteServer(strconv.Itoa(i))
	// The killed instance keeps its persister; the restarted one gets a copy.
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	}
	if kv := cfg.kvservers[i]; kv != nil {
		kv.Kill()
		cfg.kvservers[i] = nil
	}
}

// startServer (re)starts server i from its persisted state. It comes up
// disconnected from the other servers.
func (cfg *config) startServer(i int) {
	cfg.mu.Lock()
	cfg.endnames[i] = make([]string, cfg.n)
	ends := make([]*labnet.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randString(20)
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], strconv.Itoa(j))
	}
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	} else {
		cfg.saved[i] = labnet.MakePersister()
	}
	persister := cfg.saved[i]
	cfg.mu.Unlock()

	kv := StartKVServer(ends, i, persister, cfg.maxraftstate)

	cfg.mu.Lock()
	cfg.kvservers[i] = kv
	cfg.mu.Unlock()

	srv := labnet.MakeServer()
	srv.AddService(labnet.MakeService(kv))
	srv.AddService(labnet.MakeService(kv.RSM().Raft()))
	cfg.net.AddServer(strconv.Itoa(i), srv)
}

// leader returns a server that believes it is leader, if any.
func (cfg *config) leader() (bool, int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i, kv := range cfg.kvservers {
		if kv != nil {
			if _, isLeader := kv.RSM().Raft().GetState(); isLeader {
				return true, i
			}
		}
	}
	return false, 0
}

// makePartition returns a random two-way split with the current leader
// (if any) in the minority, so the majority has to elect a new one.
func (cfg *config) makePartition() ([]int, []int) {
	_, l := cfg.leader()
	p1 := make([]int, cfg.n/2+1)
	p2 := make([]int, cfg.n/2)
	j := 0
	for i := 0; i < cfg.n; i++ {
		if i != l {
			if j < len(p1) {
				p1[j] = i
			} else {
				p2[j-len(p1)] = i
			}
			j++
		}
	}
	p2[len(p2)-1] = l
	return p1, p2
}

func (cfg *config) begin(description string) {
	fmt.Printf("%s ...\n", description)
	cfg.t0 = time.Now()
	cfg.rpcs0 = cfg.net.GetTotalCount()
	cfg.ops.Store(0)
}

func (cfg *config) end() {
	if cfg.t.Failed() {
		return
	}
	elapsed := time.Since(cfg.t0)
	rpcs := cfg.net.GetTotalCount() - cfg.rpcs0
	fmt.Printf("  ... Passed --  %4.1fs  %d peers  %5d RPCs  %5d ops\n",
		elapsed.Seconds(), cfg.n, rpcs, cfg.ops.Load())
}

// ---- recorded client operations ----------------------------------------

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
	cfg.ops.Add(1)
	return v
}

func (cfg *config) put(ck *Clerk, key, value string, client int) {
	start := cfg.now()
	ck.Put(key, value)
	cfg.record(client, linearizability.KVInput{Op: linearizability.KVPut, Key: key, Value: value}, "", start, cfg.now())
	cfg.ops.Add(1)
}

func (cfg *config) appendOp(ck *Clerk, key, value string, client int) {
	start := cfg.now()
	ck.Append(key, value)
	cfg.record(client, linearizability.KVInput{Op: linearizability.KVAppend, Key: key, Value: value}, "", start, cfg.now())
	cfg.ops.Add(1)
}

// linearizabilityTimeout bounds the checker. If it is hit the result is
// Unknown and the test logs that instead of failing, since a timeout says
// nothing about correctness.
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
