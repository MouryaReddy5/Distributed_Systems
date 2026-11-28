package raft

// Test harness for the Raft tests.
//
// A config runs n Raft peers on a labnet.Network and watches everything they
// do. Besides the helpers the tests call (one, wait, checkOneLeader, crash1,
// start1, ...), it checks Raft's safety properties continuously, not just at
// the points where a test happens to look:
//
//   - State Machine Safety: every applied command is compared with what
//     every other peer applied at the same index; any difference fails the
//     test.
//   - Ordered delivery: each peer's commands must arrive with index
//     lastApplied+1 (a snapshot may move lastApplied forward).
//   - Election Safety: a monitor goroutine samples GetState on all peers
//     every few milliseconds and remembers which peer it saw leading each
//     term; two different leaders for one term fail the test. Sampling can
//     miss a short-lived second leader, so this check can only find
//     violations, never prove their absence.
//
// Violations found in background goroutines are recorded and reported by
// the test goroutine (Go does not allow t.Fatal from other goroutines).

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

// electionTimeout is how long tests wait for an election to settle.
const electionTimeout = 1 * time.Second

// snapshotInterval: with snapshots on, each peer's service snapshots after
// every this many applied commands.
const snapshotInterval = 10

// maxLogSize is the Raft state size the snapshot tests allow; with a
// snapshot every 10 commands the log should stay far below it.
const maxLogSize = 2000

func randString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

type config struct {
	mu        sync.Mutex
	t         *testing.T
	finished  atomic.Bool
	net       *labnet.Network
	n         int
	rafts     []*Raft
	connected []bool
	saved     []*labnet.Persister
	endnames  [][]string
	snapshots bool

	logs        []map[int]any // per peer: index -> command, as applied
	lastApplied []int
	errors      []string // safety violations seen by background goroutines

	leaderOfTerm map[int]int // Election Safety monitor: term -> leader id

	start time.Time
	// per-test statistics, set by begin
	t0, rpcs0, cmds0 int64
	bytes0           int64
	maxIndex         int
	maxIndex0        int
	stop             chan struct{}
}

var ncpuOnce sync.Once

func makeConfig(t *testing.T, n int, unreliable, snapshots bool) *config {
	ncpuOnce.Do(func() {
		if runtime.NumCPU() < 2 {
			fmt.Println("warning: only one CPU, which may conceal locking bugs")
		}
	})
	runtime.GOMAXPROCS(4)
	cfg := &config{
		t:            t,
		net:          labnet.MakeNetwork(),
		n:            n,
		rafts:        make([]*Raft, n),
		connected:    make([]bool, n),
		saved:        make([]*labnet.Persister, n),
		endnames:     make([][]string, n),
		logs:         make([]map[int]any, n),
		lastApplied:  make([]int, n),
		leaderOfTerm: map[int]int{},
		snapshots:    snapshots,
		start:        time.Now(),
		stop:         make(chan struct{}),
	}
	cfg.net.Reliable(!unreliable)
	cfg.net.LongDelays(true)
	for i := 0; i < n; i++ {
		cfg.logs[i] = map[int]any{}
		cfg.start1(i)
	}
	for i := 0; i < n; i++ {
		cfg.connect(i)
	}
	go cfg.monitorLeaders()
	t.Cleanup(cfg.cleanup)
	return cfg
}

func (cfg *config) cleanup() {
	cfg.finished.Store(true)
	close(cfg.stop)
	cfg.mu.Lock()
	rafts := append([]*Raft(nil), cfg.rafts...)
	cfg.mu.Unlock()
	for _, rf := range rafts {
		if rf != nil {
			rf.Kill()
		}
	}
	cfg.net.Cleanup()
	cfg.checkErrors()
}

// fail records a safety violation from a background goroutine.
func (cfg *config) fail(format string, args ...any) {
	cfg.errors = append(cfg.errors, fmt.Sprintf(format, args...))
}

// checkErrors fails the test if any background check failed. Called with
// cfg.mu not held.
func (cfg *config) checkErrors() {
	cfg.mu.Lock()
	errs := append([]string(nil), cfg.errors...)
	cfg.mu.Unlock()
	if len(errs) > 0 {
		cfg.t.Helper()
		cfg.t.Fatalf("safety violation(s):\n%s", joinLines(errs))
	}
}

func joinLines(ss []string) string {
	var b bytes.Buffer
	for _, s := range ss {
		b.WriteString("  ")
		b.WriteString(s)
		b.WriteByte('\n')
	}
	return b.String()
}

// monitorLeaders is the Election Safety check described at the top.
func (cfg *config) monitorLeaders() {
	tick := time.NewTicker(3 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-cfg.stop:
			return
		case <-tick.C:
		}
		cfg.mu.Lock()
		rafts := append([]*Raft(nil), cfg.rafts...)
		cfg.mu.Unlock()
		for i, rf := range rafts {
			if rf == nil {
				continue
			}
			term, isLeader := rf.GetState()
			if !isLeader {
				continue
			}
			cfg.mu.Lock()
			if prev, ok := cfg.leaderOfTerm[term]; ok && prev != i {
				cfg.fail("term %d has two leaders: %d and %d", term, prev, i)
			}
			cfg.leaderOfTerm[term] = i
			cfg.mu.Unlock()
		}
	}
}

// checkLogs records that peer i applied cmd at index and compares it with
// every other peer. Called with cfg.mu held.
func (cfg *config) checkLogs(i int, index int, cmd any) {
	for j := range cfg.logs {
		if old, ok := cfg.logs[j][index]; ok && old != cmd {
			cfg.fail("commit index=%d: peer %d applied %v but peer %d applied %v", index, i, cmd, j, old)
		}
	}
	cfg.logs[i][index] = cmd
	if index > cfg.maxIndex {
		cfg.maxIndex = index
	}
}

// applier consumes peer i's applyCh. rf identifies the incarnation: after a
// crash and restart, messages still in flight from the old incarnation must
// not be checked against the new one's lastApplied.
func (cfg *config) applier(i int, rf *Raft, applyCh chan ApplyMsg) {
	for {
		var m ApplyMsg
		select {
		case m = <-applyCh:
		case <-cfg.stop:
			return
		}
		cfg.mu.Lock()
		if cfg.rafts[i] != rf {
			cfg.mu.Unlock()
			return // this incarnation was crashed
		}
		switch {
		case m.SnapshotValid:
			if !cfg.snapshots {
				cfg.fail("peer %d delivered a snapshot, but this test never takes one", i)
			} else {
				cfg.ingestSnapshot(i, m.Snapshot, m.SnapshotIndex)
			}
			cfg.mu.Unlock()
		case m.CommandValid:
			if m.CommandIndex != cfg.lastApplied[i]+1 {
				cfg.fail("peer %d applied index %d after %d (out of order)", i, m.CommandIndex, cfg.lastApplied[i])
			}
			cfg.checkLogs(i, m.CommandIndex, m.Command)
			cfg.lastApplied[i] = m.CommandIndex
			takeSnapshot := cfg.snapshots && m.CommandIndex%snapshotInterval == 0
			var snap []byte
			if takeSnapshot {
				snap = cfg.encodeSnapshot(i, m.CommandIndex)
			}
			cfg.mu.Unlock()
			if takeSnapshot {
				rf.Snapshot(m.CommandIndex, snap)
			}
		default:
			cfg.fail("peer %d sent an ApplyMsg with neither flag set", i)
			cfg.mu.Unlock()
		}
	}
}

// The test "service" snapshot is just the list of applied commands, so
// ingestSnapshot can check it against what other peers applied. Called with
// cfg.mu held.
func (cfg *config) encodeSnapshot(i, index int) []byte {
	cmds := make([]any, 0, index)
	for j := 1; j <= index; j++ {
		cmds = append(cmds, cfg.logs[i][j])
	}
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(index); err != nil {
		panic(err)
	}
	if err := enc.Encode(cmds); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// ingestSnapshot installs a snapshot into peer i's view. want is the index
// the ApplyMsg claimed, or -1 when loading from the persister at restart.
// Called with cfg.mu held.
func (cfg *config) ingestSnapshot(i int, snap []byte, want int) {
	if len(snap) == 0 {
		cfg.fail("peer %d: empty snapshot", i)
		return
	}
	dec := gob.NewDecoder(bytes.NewReader(snap))
	var index int
	var cmds []any
	if dec.Decode(&index) != nil || dec.Decode(&cmds) != nil {
		cfg.fail("peer %d: cannot decode snapshot", i)
		return
	}
	if want != -1 && want != index {
		cfg.fail("peer %d: snapshot message says index %d, contents say %d", i, want, index)
	}
	if want != -1 && index <= cfg.lastApplied[i] {
		// Raft must only deliver a snapshot that moves the service forward.
		cfg.fail("peer %d: snapshot for %d delivered after applying %d", i, index, cfg.lastApplied[i])
	}
	cfg.logs[i] = map[int]any{}
	for j, c := range cmds {
		cfg.checkLogs(i, j+1, c)
	}
	cfg.lastApplied[i] = index
}

// crash1 kills peer i but keeps its persisted state, as a power failure
// would.
func (cfg *config) crash1(i int) {
	cfg.disconnect(i)
	cfg.net.DeleteServer(strconv.Itoa(i))
	cfg.mu.Lock()
	// From here on the dead incarnation writes to a persister nobody reads.
	if cfg.saved[i] != nil {
		cfg.saved[i] = cfg.saved[i].Copy()
	}
	rf := cfg.rafts[i]
	cfg.rafts[i] = nil
	cfg.mu.Unlock()
	if rf != nil {
		rf.Kill()
	}
}

// start1 (re)starts peer i from its persisted state, with fresh client
// ends so that replies addressed to its previous incarnation cannot reach
// it. The new peer starts disconnected.
func (cfg *config) start1(i int) {
	cfg.crash1(i)

	cfg.endnames[i] = make([]string, cfg.n)
	ends := make([]*labnet.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randString(20)
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], strconv.Itoa(j))
	}

	cfg.mu.Lock()
	cfg.lastApplied[i] = 0
	if cfg.saved[i] == nil {
		cfg.saved[i] = labnet.MakePersister()
	} else {
		cfg.saved[i] = cfg.saved[i].Copy()
	}
	// Like a real service, load the snapshot before starting Raft.
	if snap := cfg.saved[i].ReadSnapshot(); len(snap) > 0 {
		cfg.ingestSnapshot(i, snap, -1)
	}
	persister := cfg.saved[i]
	cfg.mu.Unlock()

	applyCh := make(chan ApplyMsg)
	rf := Make(ends, i, persister, applyCh)
	cfg.mu.Lock()
	cfg.rafts[i] = rf
	cfg.mu.Unlock()
	go cfg.applier(i, rf, applyCh)

	srv := labnet.MakeServer()
	srv.AddService(labnet.MakeService(rf))
	cfg.net.AddServer(strconv.Itoa(i), srv)
}

// connect attaches peer i to every other connected peer, in both
// directions.
func (cfg *config) connect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = true
	for j := 0; j < cfg.n; j++ {
		if cfg.connected[j] {
			cfg.net.Enable(cfg.endnames[i][j], true)
			cfg.net.Enable(cfg.endnames[j][i], true)
		}
	}
}

// disconnect cuts every link to and from peer i.
func (cfg *config) disconnect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = false
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[i] != nil {
			cfg.net.Enable(cfg.endnames[i][j], false)
		}
		if cfg.endnames[j] != nil {
			cfg.net.Enable(cfg.endnames[j][i], false)
		}
	}
}

func (cfg *config) isConnected(i int) bool {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	return cfg.connected[i]
}

func (cfg *config) raft(i int) *Raft {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	return cfg.rafts[i]
}

func (cfg *config) rpcCount(i int) int { return cfg.net.GetCount(strconv.Itoa(i)) }
func (cfg *config) rpcTotal() int      { return cfg.net.GetTotalCount() }
func (cfg *config) bytesTotal() int64  { return cfg.net.GetTotalBytes() }

func (cfg *config) setUnreliable(unrel bool) { cfg.net.Reliable(!unrel) }
func (cfg *config) setLongReordering(b bool) { cfg.net.LongReordering(b) }

// checkOneLeader waits for exactly one connected peer to claim leadership
// in the latest term and returns it.
func (cfg *config) checkOneLeader() int {
	cfg.t.Helper()
	for iters := 0; iters < 10; iters++ {
		time.Sleep(time.Duration(450+rand.Intn(100)) * time.Millisecond)
		cfg.checkErrors()
		leaders := map[int][]int{}
		for i := 0; i < cfg.n; i++ {
			if rf := cfg.raft(i); rf != nil && cfg.isConnected(i) {
				if term, isLeader := rf.GetState(); isLeader {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		lastTerm := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				cfg.t.Fatalf("term %d has %d (>1) leaders: %v", term, len(ls), ls)
			}
			lastTerm = max(lastTerm, term)
		}
		if len(leaders) != 0 {
			return leaders[lastTerm][0]
		}
	}
	cfg.t.Fatalf("expected one leader, got none")
	return -1
}

// checkTerms checks that all connected peers agree on the term.
func (cfg *config) checkTerms() int {
	cfg.t.Helper()
	term := -1
	for i := 0; i < cfg.n; i++ {
		if rf := cfg.raft(i); rf != nil && cfg.isConnected(i) {
			t, _ := rf.GetState()
			if term == -1 {
				term = t
			} else if term != t {
				cfg.t.Fatalf("connected peers disagree on term: %d vs %d", term, t)
			}
		}
	}
	return term
}

// checkNoLeader checks that no connected peer thinks it is leader.
func (cfg *config) checkNoLeader() {
	cfg.t.Helper()
	for i := 0; i < cfg.n; i++ {
		if rf := cfg.raft(i); rf != nil && cfg.isConnected(i) {
			if _, isLeader := rf.GetState(); isLeader {
				cfg.t.Fatalf("expected no leader among connected peers, but %d claims to be one", i)
			}
		}
	}
}

// nCommitted returns how many peers have applied index, and the command.
func (cfg *config) nCommitted(index int) (int, any) {
	cfg.t.Helper()
	cfg.checkErrors()
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	count := 0
	var cmd any
	for i := range cfg.rafts {
		if c, ok := cfg.logs[i][index]; ok {
			if count > 0 && c != cmd {
				cfg.t.Fatalf("committed values at index %d do not match: %v vs %v", index, c, cmd)
			}
			count++
			cmd = c
		}
	}
	return count, cmd
}

// wait waits for at least n peers to apply index. If startTerm > -1 and
// some peer moves past startTerm meanwhile, it gives up and returns -1,
// because the command may legitimately never commit.
func (cfg *config) wait(index, n, startTerm int) any {
	cfg.t.Helper()
	to := 10 * time.Millisecond
	for iters := 0; iters < 30; iters++ {
		if nd, _ := cfg.nCommitted(index); nd >= n {
			break
		}
		time.Sleep(to)
		if to < time.Second {
			to *= 2
		}
		if startTerm > -1 {
			for i := 0; i < cfg.n; i++ {
				rf := cfg.raft(i)
				if rf == nil {
					continue
				}
				if t, _ := rf.GetState(); t > startTerm {
					return -1
				}
			}
		}
	}
	nd, cmd := cfg.nCommitted(index)
	if nd < n {
		cfg.t.Fatalf("only %d peers applied index %d; wanted %d", nd, index, n)
	}
	return cmd
}

// one submits cmd and waits until at least expected peers have applied it,
// returning its index. It keeps looking for a leader for up to 10s. If
// retry is false, a command that a leader accepted but that did not commit
// within 2s fails the test; if true, it is resubmitted, which is right when
// the test expects leaders to churn.
func (cfg *config) one(cmd any, expected int, retry bool) int {
	cfg.t.Helper()
	t0 := time.Now()
	starts := 0
	for time.Since(t0) < 10*time.Second && !cfg.finished.Load() {
		index := -1
		for si := 0; si < cfg.n; si++ {
			starts = (starts + 1) % cfg.n
			var rf *Raft
			cfg.mu.Lock()
			if cfg.connected[starts] {
				rf = cfg.rafts[starts]
			}
			cfg.mu.Unlock()
			if rf != nil {
				if i, _, ok := rf.Start(cmd); ok {
					index = i
					break
				}
			}
		}
		if index != -1 {
			t1 := time.Now()
			for time.Since(t1) < 2*time.Second {
				nd, c := cfg.nCommitted(index)
				if nd > 0 && nd >= expected && c == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				cfg.t.Fatalf("one(%v) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	cfg.t.Fatalf("one(%v) failed to reach agreement within 10s", cmd)
	return -1
}

// begin and end bracket a test and print the statistics that make
// performance regressions visible: elapsed time, peers, RPCs, bytes and
// commands agreed.
func (cfg *config) begin(description string) {
	fmt.Printf("%s ...\n", description)
	cfg.t0 = time.Now().UnixNano()
	cfg.rpcs0 = int64(cfg.rpcTotal())
	cfg.bytes0 = cfg.bytesTotal()
	cfg.cmds0 = 0
	cfg.mu.Lock()
	cfg.maxIndex0 = cfg.maxIndex
	cfg.mu.Unlock()
}

func (cfg *config) end() {
	cfg.t.Helper()
	cfg.checkErrors()
	if cfg.t.Failed() {
		return
	}
	elapsed := time.Duration(time.Now().UnixNano() - cfg.t0)
	rpcs := int64(cfg.rpcTotal()) - cfg.rpcs0
	bytesSent := cfg.bytesTotal() - cfg.bytes0
	cfg.mu.Lock()
	cmds := cfg.maxIndex - cfg.maxIndex0
	cfg.mu.Unlock()
	fmt.Printf("  ... Passed --  %4.1fs  %d peers  %5d RPCs  %8d bytes  %4d cmds\n",
		elapsed.Seconds(), cfg.n, rpcs, bytesSent, cmds)
}

// logSize returns the largest persisted Raft state among the peers.
func (cfg *config) logSize() int {
	size := 0
	for i := 0; i < cfg.n; i++ {
		cfg.mu.Lock()
		p := cfg.saved[i]
		cfg.mu.Unlock()
		size = max(size, p.RaftStateSize())
	}
	return size
}
