package raft

// End-to-end tests for Raft. Their scenarios follow the MIT 6.5840 Raft
// test suite (labs 3A-3D); the code is written from scratch against the
// harness in config_test.go. Every test also gets the harness's continuous
// safety checks (identical commands at each index on every peer, in-order
// delivery, at most one leader per term).

import (
	"math/rand"
	"sync"
	"testing"
	"time"
)

// ---- 3A: leader election ----------------------------------------------

func TestInitialElection3A(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3A): initial election")

	cfg.checkOneLeader()

	// Sleep a bit to avoid racing with followers learning of the
	// election, then check that all peers agree on the term.
	time.Sleep(50 * time.Millisecond)
	term1 := cfg.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, but there should be a leader", term1)
	}

	// With no failures, the leader and term should stay the same.
	time.Sleep(2 * electionTimeout)
	if term2 := cfg.checkTerms(); term1 != term2 {
		t.Logf("warning: term changed from %d to %d with no failures", term1, term2)
	}
	cfg.checkOneLeader()
	cfg.end()
}

func TestReElection3A(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3A): election after network failure")

	leader1 := cfg.checkOneLeader()

	// If the leader disconnects, a new one should be elected.
	cfg.disconnect(leader1)
	cfg.checkOneLeader()

	// The old leader rejoining must not disturb the new one.
	cfg.connect(leader1)
	leader2 := cfg.checkOneLeader()

	// With no quorum, no new leader may be elected.
	cfg.disconnect(leader2)
	cfg.disconnect((leader2 + 1) % servers)
	time.Sleep(2 * electionTimeout)
	cfg.checkNoLeader()

	// Restoring a quorum must produce a leader.
	cfg.connect((leader2 + 1) % servers)
	cfg.checkOneLeader()

	// Rejoining the last peer must not stop there being one leader.
	cfg.connect(leader2)
	cfg.checkOneLeader()
	cfg.end()
}

func TestManyElections3A(t *testing.T) {
	servers := 7
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3A): multiple elections")

	cfg.checkOneLeader()
	for iters := 0; iters < 10; iters++ {
		// Disconnect three peers; the remaining four are a majority of
		// seven and must elect (or keep) a leader.
		i1, i2, i3 := rand.Intn(servers), rand.Intn(servers), rand.Intn(servers)
		cfg.disconnect(i1)
		cfg.disconnect(i2)
		cfg.disconnect(i3)
		cfg.checkOneLeader()
		cfg.connect(i1)
		cfg.connect(i2)
		cfg.connect(i3)
	}
	cfg.checkOneLeader()
	cfg.end()
}

// ---- 3B: log replication ----------------------------------------------

func TestBasicAgree3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): basic agreement")

	for index := 1; index <= 3; index++ {
		if nd, _ := cfg.nCommitted(index); nd > 0 {
			t.Fatalf("some peers applied index %d before Start()", index)
		}
		if xindex := cfg.one(index*100, servers, false); xindex != index {
			t.Fatalf("got index %d but expected %d", xindex, index)
		}
	}
	cfg.end()
}

// Each command should be sent to each follower roughly once: heartbeats
// must not resend entries that a follower already acknowledged.
func TestRPCBytes3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): RPC byte count")

	cfg.one(99, servers, false)
	bytes0 := cfg.bytesTotal()

	iters := 10
	var sent int64
	for index := 2; index < iters+2; index++ {
		cmd := randString(5000)
		if xindex := cfg.one(cmd, servers, false); xindex != index {
			t.Fatalf("got index %d but expected %d", xindex, index)
		}
		sent += int64(len(cmd))
	}
	got := cfg.bytesTotal() - bytes0
	expected := int64(servers) * sent
	if got > expected+50000 {
		t.Fatalf("too many RPC bytes; got %d, expected at most %d", got, expected+50000)
	}
	t.Logf("%d bytes sent for %d bytes of commands x %d peers", got, sent, servers)
	cfg.end()
}

// Agreement continues while a majority is up, and stops once the leader is
// alone: a leader by itself must not commit anything.
func TestFollowerFailure3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): test progressive failure of followers")

	cfg.one(101, servers, false)

	// Disconnect one follower; the other two still agree.
	leader1 := cfg.checkOneLeader()
	cfg.disconnect((leader1 + 1) % servers)
	cfg.one(102, servers-1, false)
	time.Sleep(electionTimeout)
	cfg.one(103, servers-1, false)

	// Disconnect the remaining follower.
	leader2 := cfg.checkOneLeader()
	cfg.disconnect((leader2 + 1) % servers)
	cfg.disconnect((leader2 + 2) % servers)

	index, _, ok := cfg.raft(leader2).Start(104)
	if !ok {
		t.Fatalf("leader rejected Start()")
	}
	if index != 4 {
		t.Fatalf("expected index 4, got %d", index)
	}
	time.Sleep(2 * electionTimeout)

	// The leader alone is not a majority.
	if n, _ := cfg.nCommitted(index); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}
	cfg.end()
}

func TestLeaderFailure3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): test failure of leaders")

	cfg.one(101, servers, false)

	// Disconnect the first leader; the others elect a new one and agree.
	leader1 := cfg.checkOneLeader()
	cfg.disconnect(leader1)
	cfg.one(102, servers-1, false)
	time.Sleep(electionTimeout)
	cfg.one(103, servers-1, false)

	// Disconnect the new leader too; one peer is left.
	leader2 := cfg.checkOneLeader()
	cfg.disconnect(leader2)

	// Submit a command to every peer; none can commit it.
	for i := 0; i < servers; i++ {
		cfg.raft(i).Start(104)
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := cfg.nCommitted(4); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}
	cfg.end()
}

// A follower that rejoins must catch up.
func TestFailAgree3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): agreement after follower reconnects")

	cfg.one(101, servers, false)

	leader := cfg.checkOneLeader()
	cfg.disconnect((leader + 1) % servers)

	// The leader and the remaining follower agree without it.
	cfg.one(102, servers-1, false)
	cfg.one(103, servers-1, false)
	time.Sleep(electionTimeout)
	cfg.one(104, servers-1, false)
	cfg.one(105, servers-1, false)

	// Reconnect; the follower must receive 102-105.
	cfg.connect((leader + 1) % servers)
	cfg.one(106, servers, true)
	time.Sleep(electionTimeout)
	cfg.one(107, servers, true)
	cfg.end()
}

func TestFailNoAgree3B(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): no agreement if too many followers disconnect")

	cfg.one(10, servers, false)

	// Three of five followers gone: no majority.
	leader := cfg.checkOneLeader()
	cfg.disconnect((leader + 1) % servers)
	cfg.disconnect((leader + 2) % servers)
	cfg.disconnect((leader + 3) % servers)

	index, _, ok := cfg.raft(leader).Start(20)
	if !ok {
		t.Fatalf("leader rejected Start()")
	}
	if index != 2 {
		t.Fatalf("expected index 2, got %d", index)
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := cfg.nCommitted(index); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}

	// Repair. The uncommitted 20 may or may not survive, depending on
	// who wins the next election, but agreement must resume.
	cfg.connect((leader + 1) % servers)
	cfg.connect((leader + 2) % servers)
	cfg.connect((leader + 3) % servers)

	leader2 := cfg.checkOneLeader()
	index2, _, ok2 := cfg.raft(leader2).Start(30)
	if !ok2 {
		t.Fatalf("leader2 rejected Start()")
	}
	if index2 < 2 || index2 > 3 {
		t.Fatalf("unexpected index %d", index2)
	}
	cfg.one(1000, servers, true)
	cfg.end()
}

func TestConcurrentStarts3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): concurrent Start()s")

	success := false
loop:
	for try := 0; try < 5; try++ {
		if try > 0 {
			time.Sleep(3 * time.Second) // give the cluster a chance to settle
		}
		leader := cfg.checkOneLeader()
		_, term, ok := cfg.raft(leader).Start(1)
		if !ok {
			continue // leader moved on quickly
		}

		iters := 5
		var wg sync.WaitGroup
		is := make(chan int, iters)
		for ii := 0; ii < iters; ii++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				i1, term1, ok := cfg.raft(leader).Start(100 + i)
				if term1 != term || !ok {
					return
				}
				is <- i1
			}(ii)
		}
		wg.Wait()
		close(is)

		for j := 0; j < servers; j++ {
			if tt, _ := cfg.raft(j).GetState(); tt != term {
				continue loop // term changed; cannot expect low RPC counts
			}
		}

		var cmds []int
		for index := range is {
			cmd := cfg.wait(index, servers, term)
			if ix, ok := cmd.(int); ok {
				if ix == -1 {
					continue loop // peers moved on to a later term
				}
				cmds = append(cmds, ix)
			} else {
				t.Fatalf("value %v is not an int", cmd)
			}
		}
		for ii := 0; ii < iters; ii++ {
			x := 100 + ii
			found := false
			for _, c := range cmds {
				if c == x {
					found = true
				}
			}
			if !found {
				t.Fatalf("cmd %d missing in %v", x, cmds)
			}
		}
		success = true
		break
	}
	if !success {
		t.Fatalf("term changed too often")
	}
	cfg.end()
}

// A partitioned leader that accepted commands nobody else saw must have
// them overwritten when it rejoins.
func TestRejoin3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): rejoin of partitioned leader")

	cfg.one(101, servers, true)

	// Leader network failure.
	leader1 := cfg.checkOneLeader()
	cfg.disconnect(leader1)

	// Make the old leader try to agree on some entries.
	cfg.raft(leader1).Start(102)
	cfg.raft(leader1).Start(103)
	cfg.raft(leader1).Start(104)

	// The new leader commits, also for index 2.
	cfg.one(103, 2, true)

	// New leader network failure.
	leader2 := cfg.checkOneLeader()
	cfg.disconnect(leader2)

	// Old leader connected again: its uncommitted 102-104 must lose.
	cfg.connect(leader1)
	cfg.one(104, 2, true)

	// All together now.
	cfg.connect(leader2)
	cfg.one(105, servers, true)
	cfg.end()
}

// Followers with long divergent logs must be brought back in line quickly;
// this exercises the fast backtracking (one round trip per term).
func TestBackup3B(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): leader backs up quickly over incorrect follower logs")

	cfg.one(rand.Int(), servers, true)

	// Put the leader and one follower in a partition.
	leader1 := cfg.checkOneLeader()
	cfg.disconnect((leader1 + 2) % servers)
	cfg.disconnect((leader1 + 3) % servers)
	cfg.disconnect((leader1 + 4) % servers)

	// Submit lots of commands that will not commit.
	for i := 0; i < 50; i++ {
		cfg.raft(leader1).Start(rand.Int())
	}
	time.Sleep(electionTimeout / 2)

	cfg.disconnect((leader1 + 0) % servers)
	cfg.disconnect((leader1 + 1) % servers)

	// Allow the other partition to recover and commit lots of commands.
	cfg.connect((leader1 + 2) % servers)
	cfg.connect((leader1 + 3) % servers)
	cfg.connect((leader1 + 4) % servers)
	for i := 0; i < 50; i++ {
		cfg.one(rand.Int(), 3, true)
	}

	// Now another partitioned leader and one follower.
	leader2 := cfg.checkOneLeader()
	other := (leader1 + 2) % servers
	if leader2 == other {
		other = (leader2 + 1) % servers
	}
	cfg.disconnect(other)

	// More commands that will not commit.
	for i := 0; i < 50; i++ {
		cfg.raft(leader2).Start(rand.Int())
	}
	time.Sleep(electionTimeout / 2)

	// Bring the original leader back to life.
	for i := 0; i < servers; i++ {
		cfg.disconnect(i)
	}
	cfg.connect((leader1 + 0) % servers)
	cfg.connect((leader1 + 1) % servers)
	cfg.connect(other)

	// Commit lots of commands in the new group.
	for i := 0; i < 50; i++ {
		cfg.one(rand.Int(), 3, true)
	}

	// Now everyone.
	for i := 0; i < servers; i++ {
		cfg.connect(i)
	}
	cfg.one(rand.Int(), servers, true)
	cfg.end()
}

// RPC counts must stay proportional to the work done: an election takes
// few RPCs, agreeing on N commands takes O(N) RPCs per peer (batched), and
// an idle leader sends no more than ~10 heartbeats per second per peer.
func TestCount3B(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3B): RPC counts aren't too high")

	rpcs := func() int {
		n := 0
		for j := 0; j < servers; j++ {
			n += cfg.rpcCount(j)
		}
		return n
	}

	leader := cfg.checkOneLeader()
	total1 := rpcs()
	if total1 > 30 || total1 < 1 {
		t.Fatalf("too many or few RPCs (%d) to elect initial leader", total1)
	}

	var total2 int
	success := false
loop:
	for try := 0; try < 5; try++ {
		if try > 0 {
			time.Sleep(3 * time.Second)
		}
		leader = cfg.checkOneLeader()
		total1 = rpcs()

		iters := 10
		starti, term, ok := cfg.raft(leader).Start(1)
		if !ok {
			continue
		}
		cmds := []int{}
		for i := 1; i < iters+2; i++ {
			x := int(rand.Int31())
			cmds = append(cmds, x)
			index1, term1, ok := cfg.raft(leader).Start(x)
			if term1 != term {
				continue loop
			}
			if !ok {
				continue loop
			}
			if starti+i != index1 {
				t.Fatalf("Start() failed to return consecutive indices")
			}
		}
		for i := 1; i < iters+1; i++ {
			cmd := cfg.wait(starti+i, servers, term)
			if ix, ok := cmd.(int); !ok || ix != cmds[i-1] {
				if ix == -1 {
					continue loop
				}
				t.Fatalf("wrong value %v committed for index %d; expected %v", cmd, starti+i, cmds)
			}
		}

		failed := false
		total2 = 0
		for j := 0; j < servers; j++ {
			if tt, _ := cfg.raft(j).GetState(); tt != term {
				failed = true
			}
			total2 += cfg.rpcCount(j)
		}
		if failed {
			continue loop
		}
		if total2-total1 > (iters+1+3)*3 {
			t.Fatalf("too many RPCs (%d) for %d entries", total2-total1, iters)
		}
		t.Logf("%d RPCs to agree on %d commands", total2-total1, iters+2)
		success = true
		break
	}
	if !success {
		t.Fatalf("term changed too often")
	}

	time.Sleep(electionTimeout)
	total3 := rpcs()
	if total3-total2 > 3*20 {
		t.Fatalf("too many RPCs (%d) for 1 second of idleness", total3-total2)
	}
	cfg.end()
}

// ---- 3C: persistence ---------------------------------------------------

func TestPersist13C(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3C): basic persistence")

	cfg.one(11, servers, true)

	// Crash and restart everyone.
	for i := 0; i < servers; i++ {
		cfg.start1(i)
	}
	for i := 0; i < servers; i++ {
		cfg.disconnect(i)
		cfg.connect(i)
	}
	cfg.one(12, servers, true)

	leader1 := cfg.checkOneLeader()
	cfg.disconnect(leader1)
	cfg.start1(leader1)
	cfg.connect(leader1)
	cfg.one(13, servers, true)

	leader2 := cfg.checkOneLeader()
	cfg.disconnect(leader2)
	cfg.one(14, servers-1, true)
	cfg.start1(leader2)
	cfg.connect(leader2)

	cfg.wait(4, servers, -1) // wait for leader2 to join before killing i3

	i3 := (cfg.checkOneLeader() + 1) % servers
	cfg.disconnect(i3)
	cfg.one(15, servers-1, true)
	cfg.start1(i3)
	cfg.connect(i3)
	cfg.one(16, servers, true)
	cfg.end()
}

func TestPersist23C(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3C): more persistence")

	index := 1
	for iters := 0; iters < 5; iters++ {
		cfg.one(10+index, servers, true)
		index++

		leader1 := cfg.checkOneLeader()
		cfg.disconnect((leader1 + 1) % servers)
		cfg.disconnect((leader1 + 2) % servers)

		cfg.one(10+index, servers-2, true)
		index++

		cfg.disconnect((leader1 + 0) % servers)
		cfg.disconnect((leader1 + 3) % servers)
		cfg.disconnect((leader1 + 4) % servers)

		// Restart the two that missed the last entry; with only them and
		// one more up there is no majority that lacks it.
		cfg.start1((leader1 + 1) % servers)
		cfg.start1((leader1 + 2) % servers)
		cfg.connect((leader1 + 1) % servers)
		cfg.connect((leader1 + 2) % servers)

		time.Sleep(electionTimeout)

		cfg.start1((leader1 + 3) % servers)
		cfg.connect((leader1 + 3) % servers)

		cfg.one(10+index, servers-2, true)
		index++

		cfg.connect((leader1 + 4) % servers)
		cfg.connect((leader1 + 0) % servers)
	}
	cfg.one(1000, servers, true)
	cfg.end()
}

func TestPersist33C(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3C): partitioned leader and one follower crash, leader restarts")

	cfg.one(101, 3, true)

	leader := cfg.checkOneLeader()
	cfg.disconnect((leader + 2) % servers)

	cfg.one(102, 2, true)

	cfg.crash1((leader + 0) % servers)
	cfg.crash1((leader + 1) % servers)
	cfg.connect((leader + 2) % servers)
	cfg.start1((leader + 0) % servers)
	cfg.connect((leader + 0) % servers)

	cfg.one(103, 2, true)

	cfg.start1((leader + 1) % servers)
	cfg.connect((leader + 1) % servers)

	cfg.one(104, servers, true)
	cfg.end()
}

// The scenario of Figure 8 of the paper: leaders crash after replicating
// entries to a minority, so peers end up with logs from many different
// terms. A leader that committed an old-term entry by counting replicas
// would sooner or later see it overwritten, which the harness detects as
// two peers applying different commands at one index.
func TestFigure83C(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, false, false)
	cfg.begin("Test (3C): Figure 8")

	cfg.one(rand.Int(), 1, true)

	nup := servers
	for iters := 0; iters < 1000; iters++ {
		leader := -1
		for i := 0; i < servers; i++ {
			if rf := cfg.raft(i); rf != nil {
				if _, _, ok := rf.Start(rand.Int()); ok {
					leader = i
				}
			}
		}

		if rand.Intn(1000) < 100 {
			ms := rand.Int63n(int64(electionTimeout/time.Millisecond) / 2)
			time.Sleep(time.Duration(ms) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Int63n(13)) * time.Millisecond)
		}

		if leader != -1 {
			cfg.crash1(leader)
			nup--
		}

		if nup < 3 {
			s := rand.Intn(servers)
			if cfg.raft(s) == nil {
				cfg.start1(s)
				cfg.connect(s)
				nup++
			}
		}
	}

	for i := 0; i < servers; i++ {
		if cfg.raft(i) == nil {
			cfg.start1(i)
			cfg.connect(i)
		}
	}
	cfg.one(rand.Int(), servers, true)
	cfg.end()
}

func TestUnreliableAgree3C(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, true, false)
	cfg.begin("Test (3C): unreliable agreement")

	var wg sync.WaitGroup
	for iters := 1; iters < 50; iters++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(iters, j int) {
				defer wg.Done()
				cfg.one((100*iters)+j, 1, true)
			}(iters, j)
		}
		cfg.one(iters, 1, true)
	}
	cfg.setUnreliable(false)
	wg.Wait()
	cfg.one(100, servers, true)
	cfg.end()
}

// Figure 8 again, on a network that drops and long-delays messages and
// reorders replies by seconds.
func TestFigure8Unreliable3C(t *testing.T) {
	servers := 5
	cfg := makeConfig(t, servers, true, false)
	cfg.begin("Test (3C): Figure 8 (unreliable)")

	cfg.one(rand.Intn(10000), 1, true)

	nup := servers
	for iters := 0; iters < 1000; iters++ {
		if iters == 200 {
			cfg.setLongReordering(true)
		}
		leader := -1
		for i := 0; i < servers; i++ {
			if _, _, ok := cfg.raft(i).Start(rand.Intn(10000)); ok && cfg.isConnected(i) {
				leader = i
			}
		}

		if rand.Intn(1000) < 100 {
			ms := rand.Int63n(int64(electionTimeout/time.Millisecond) / 2)
			time.Sleep(time.Duration(ms) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Int63n(13)) * time.Millisecond)
		}

		if leader != -1 && rand.Intn(1000) < int(electionTimeout/time.Millisecond)/2 {
			cfg.disconnect(leader)
			nup--
		}

		if nup < 3 {
			s := rand.Intn(servers)
			if !cfg.isConnected(s) {
				cfg.connect(s)
				nup++
			}
		}
	}

	for i := 0; i < servers; i++ {
		if !cfg.isConnected(i) {
			cfg.connect(i)
		}
	}
	cfg.one(rand.Intn(10000), servers, true)
	cfg.end()
}

// internalChurn runs three clients submitting commands while peers are
// randomly disconnected, crashed and restarted, then checks that every
// command a client saw committed at its index is in the final log.
func internalChurn(t *testing.T, unreliable bool) {
	servers := 5
	cfg := makeConfig(t, servers, unreliable, false)
	if unreliable {
		cfg.begin("Test (3C): unreliable churn")
	} else {
		cfg.begin("Test (3C): churn")
	}

	var stop sync.WaitGroup
	var stopFlag sync.Mutex
	stopped := false
	isStopped := func() bool {
		stopFlag.Lock()
		defer stopFlag.Unlock()
		return stopped
	}

	cfn := func(me int, ch chan []int) {
		defer stop.Done()
		var values []int
		for !isStopped() {
			x := rand.Int()
			index := -1
			ok := false
			for i := 0; i < servers; i++ {
				// Try them all; maybe one of them is a leader.
				if rf := cfg.raft(i); rf != nil {
					if index1, _, ok1 := rf.Start(x); ok1 {
						ok = ok1
						index = index1
					}
				}
			}
			if ok {
				// Maybe leader will commit our value, maybe not, but don't
				// wait forever.
				for _, to := range []int{10, 20, 50, 100, 200} {
					nd, cmd := cfg.nCommitted(index)
					if nd > 0 {
						if xx, ok := cmd.(int); ok && xx == x {
							values = append(values, x)
						}
						break
					}
					time.Sleep(time.Duration(to) * time.Millisecond)
				}
			} else {
				time.Sleep(time.Duration(79+me*17) * time.Millisecond)
			}
		}
		ch <- values
	}

	ncli := 3
	cha := make([]chan []int, ncli)
	for i := 0; i < ncli; i++ {
		cha[i] = make(chan []int, 1)
		stop.Add(1)
		go cfn(i, cha[i])
	}

	for iters := 0; iters < 20; iters++ {
		if rand.Intn(1000) < 200 {
			cfg.disconnect(rand.Intn(servers))
		}
		if rand.Intn(1000) < 500 {
			i := rand.Intn(servers)
			if cfg.raft(i) == nil {
				cfg.start1(i)
			}
			cfg.connect(i)
		}
		if rand.Intn(1000) < 200 {
			i := rand.Intn(servers)
			if cfg.raft(i) != nil {
				cfg.crash1(i)
			}
		}
		// Sleep a fraction of an election timeout so that the
		// cluster sometimes, but not always, has a leader.
		time.Sleep(electionTimeout * 7 / 10)
	}

	time.Sleep(electionTimeout)
	cfg.setUnreliable(false)
	for i := 0; i < servers; i++ {
		if cfg.raft(i) == nil {
			cfg.start1(i)
		}
		cfg.connect(i)
	}

	stopFlag.Lock()
	stopped = true
	stopFlag.Unlock()
	stop.Wait()

	var values []int
	for i := 0; i < ncli; i++ {
		values = append(values, <-cha[i]...)
	}

	time.Sleep(electionTimeout)

	lastIndex := cfg.one(rand.Int(), servers, true)

	var really []int
	for index := 1; index <= lastIndex; index++ {
		v := cfg.wait(index, servers, -1)
		if vi, ok := v.(int); ok {
			really = append(really, vi)
		} else {
			t.Fatalf("not an int")
		}
	}
	present := map[int]bool{}
	for _, v := range really {
		present[v] = true
	}
	for _, v := range values {
		if !present[v] {
			t.Fatalf("didn't find a value %d committed earlier", v)
		}
	}
	t.Logf("%d values observed committed by clients, %d entries in final log", len(values), len(really))
	cfg.end()
}

func TestReliableChurn3C(t *testing.T)   { internalChurn(t, false) }
func TestUnreliableChurn3C(t *testing.T) { internalChurn(t, true) }

// ---- 3D: snapshots -----------------------------------------------------

// snapCommon is the shared body of the snapshot tests. In each iteration a
// victim peer misses a batch of commands (by being disconnected or
// crashed) while the others snapshot past them, so the victim can only
// catch up through InstallSnapshot.
func snapCommon(t *testing.T, name string, disconnect, reliable, crash bool) {
	const iters = 30
	servers := 3
	cfg := makeConfig(t, servers, !reliable, true)
	cfg.begin(name)

	cfg.one(rand.Int(), servers, true)
	leader1 := cfg.checkOneLeader()

	for i := 0; i < iters; i++ {
		victim := (leader1 + 1) % servers
		sender := leader1
		if i%3 == 1 {
			sender = (leader1 + 1) % servers
			victim = leader1
		}

		if disconnect {
			cfg.disconnect(victim)
			cfg.one(rand.Int(), servers-1, true)
		}
		if crash {
			cfg.crash1(victim)
			cfg.one(rand.Int(), servers-1, true)
		}

		// Perhaps send enough to get a snapshot.
		nn := (snapshotInterval / 2) + rand.Intn(snapshotInterval)
		for j := 0; j < nn; j++ {
			if rf := cfg.raft(sender); rf != nil {
				rf.Start(rand.Int())
			}
		}

		// Let applier threads catch up with the Start()s.
		if !disconnect && !crash {
			// Make sure all followers have caught up, so that an
			// InstallSnapshot RPC isn't required for TestSnapshotBasic3D().
			cfg.one(rand.Int(), servers, true)
		} else {
			cfg.one(rand.Int(), servers-1, true)
		}

		if size := cfg.logSize(); size >= maxLogSize {
			t.Fatalf("log size too large: %d bytes (limit %d)", size, maxLogSize)
		}
		if disconnect {
			// Reconnect a follower, who may have to catch up via snapshot.
			cfg.connect(victim)
			cfg.one(rand.Int(), servers, true)
			leader1 = cfg.checkOneLeader()
		}
		if crash {
			cfg.start1(victim)
			cfg.connect(victim)
			cfg.one(rand.Int(), servers, true)
			leader1 = cfg.checkOneLeader()
		}
	}
	cfg.end()
}

func TestSnapshotBasic3D(t *testing.T) {
	snapCommon(t, "Test (3D): snapshots basic", false, true, false)
}

func TestSnapshotInstall3D(t *testing.T) {
	snapCommon(t, "Test (3D): install snapshots (disconnect)", true, true, false)
}

func TestSnapshotInstallUnreliable3D(t *testing.T) {
	snapCommon(t, "Test (3D): install snapshots (disconnect+unreliable)", true, false, false)
}

func TestSnapshotInstallCrash3D(t *testing.T) {
	snapCommon(t, "Test (3D): install snapshots (crash)", false, true, true)
}

func TestSnapshotInstallUnCrash3D(t *testing.T) {
	snapCommon(t, "Test (3D): install snapshots (unreliable+crash)", false, false, true)
}

// Crash all peers repeatedly; each must come back from its snapshot plus
// log, and the log index must keep growing past what was snapshotted.
func TestSnapshotAllCrash3D(t *testing.T) {
	servers := 3
	iters := 5
	cfg := makeConfig(t, servers, false, true)
	cfg.begin("Test (3D): crash and restart all servers")

	cfg.one(rand.Int(), servers, true)

	for i := 0; i < iters; i++ {
		// Perhaps enough to get a snapshot.
		nn := (snapshotInterval / 2) + rand.Intn(snapshotInterval)
		for j := 0; j < nn; j++ {
			cfg.one(rand.Int(), servers, true)
		}

		index1 := cfg.one(rand.Int(), servers, true)

		// Crash all.
		for k := 0; k < servers; k++ {
			cfg.crash1(k)
		}
		// Revive all.
		for k := 0; k < servers; k++ {
			cfg.start1(k)
			cfg.connect(k)
		}

		index2 := cfg.one(rand.Int(), servers, true)
		if index2 < index1+1 {
			t.Fatalf("index decreased from %d to %d", index1, index2)
		}
	}
	cfg.end()
}

// A peer restarted from a snapshot must initialise its log offset from it;
// one that does not will misnumber the next command.
func TestSnapshotInit3D(t *testing.T) {
	servers := 3
	cfg := makeConfig(t, servers, false, true)
	cfg.begin("Test (3D): snapshot initialization after crash")
	cfg.one(rand.Int(), servers, true)

	// Enough ops to make a snapshot.
	nn := snapshotInterval + 1
	for i := 0; i < nn; i++ {
		cfg.one(rand.Int(), servers, true)
	}

	// Crash all.
	for i := 0; i < servers; i++ {
		cfg.crash1(i)
	}
	// Revive all.
	for i := 0; i < servers; i++ {
		cfg.start1(i)
		cfg.connect(i)
	}

	// A single op, to get something to be written back to the persister.
	cfg.one(rand.Int(), servers, true)

	for i := 0; i < servers; i++ {
		cfg.crash1(i)
	}
	for i := 0; i < servers; i++ {
		cfg.start1(i)
		cfg.connect(i)
	}

	// Do another op to trigger potential bug.
	cfg.one(rand.Int(), servers, true)
	cfg.end()
}
