package shardkv

// Tests for the sharded store. The scenarios follow the MIT 6.5840 shardkv
// suite (5A/5B and the two challenges); the code is written from scratch.
// Concurrent tests record every client operation and check the whole
// history for linearizability at the end.

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/shardctrler"
)

// check fails the test unless key has the expected value.
func (cfg *config) check(ck *Clerk, key, want string) {
	cfg.t.Helper()
	if v := cfg.get(ck, key, 0); v != want {
		cfg.t.Fatalf("Get(%v): expected:\n%v\nreceived:\n%v", key, want, v)
	}
}

// keys returns n keys "0".."n-1"; for n = 10 they cover all ten shards.
func keys(n int) []string {
	ka := make([]string, n)
	for i := range ka {
		ka[i] = strconv.Itoa(i)
	}
	return ka
}

// ---- 5A-style: static sharding and basic movement ---------------------

// Data is really partitioned: with one of two groups down, exactly the keys
// on the other group's shards are reachable.
func TestStaticShards5A(t *testing.T) {
	cfg := makeConfig(t, 3, false, -1)
	ck := cfg.makeClient()

	cfg.join(0)
	cfg.join(1)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(20)
		cfg.put(ck, ka[i], va[i], 0)
	}
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}

	// Which keys does group 1 serve in the final configuration?
	c := cfg.mck.Query(-1)
	onGroup1 := 0
	for i := 0; i < n; i++ {
		if c.Shards[key2shard(ka[i])] == cfg.groups[1].gid {
			onGroup1++
		}
	}

	cfg.shutdownGroup(1)

	ch := make(chan string, n)
	for xi := 0; xi < n; xi++ {
		ck1 := cfg.makeClient() // only one call allowed per client
		go func(i int) {
			if v := ck1.Get(ka[i]); v != va[i] {
				ch <- fmt.Sprintf("Get(%v): expected:\n%v\nreceived:\n%v", ka[i], va[i], v)
			} else {
				ch <- ""
			}
		}(xi)
	}

	// Wait a bit; only the keys on the live group should complete.
	ndone := 0
	for done := false; !done; {
		select {
		case err := <-ch:
			if err != "" {
				t.Fatal(err)
			}
			ndone++
		case <-time.After(2 * time.Second):
			done = true
		}
	}
	if ndone != n-onGroup1 {
		t.Fatalf("expected %d completions with one group dead; got %d", n-onGroup1, ndone)
	}

	// Bring the crashed group back to life.
	cfg.startGroup(1)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
}

func TestJoinLeave5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, -1)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(5)
		cfg.put(ck, ka[i], va[i], 0)
	}
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}

	cfg.join(1)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
		x := randString(5)
		cfg.appendOp(ck, ka[i], x, 0)
		va[i] += x
	}

	cfg.leave(0)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
		x := randString(5)
		cfg.appendOp(ck, ka[i], x, 0)
		va[i] += x
	}

	// Allow time for shards to transfer, then make sure group 0 is not
	// needed any more: its data must have moved.
	time.Sleep(time.Second)
	cfg.checkLogs()
	cfg.shutdownGroup(0)

	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

func TestSnapshot5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, 1000)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 30
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(20)
		cfg.put(ck, ka[i], va[i], 0)
	}
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}

	cfg.join(1)
	cfg.join(2)
	cfg.leave(0)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
		x := randString(20)
		cfg.appendOp(ck, ka[i], x, 0)
		va[i] += x
	}

	cfg.leave(1)
	cfg.join(0)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
		x := randString(20)
		cfg.appendOp(ck, ka[i], x, 0)
		va[i] += x
	}

	time.Sleep(time.Second)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	time.Sleep(time.Second)
	cfg.checkLogs()

	// Everything restarts from snapshots + logs.
	cfg.shutdownGroup(0)
	cfg.shutdownGroup(1)
	cfg.shutdownGroup(2)
	cfg.startGroup(0)
	cfg.startGroup(1)
	cfg.startGroup(2)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// Servers that are down while configurations change must catch up on all
// of them, in order, when they restart.
func TestMissChange5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, 1000)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(20)
		cfg.put(ck, ka[i], va[i], 0)
	}
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}

	cfg.join(1)

	cfg.shutdownServer(0, 0)
	cfg.shutdownServer(1, 0)
	cfg.shutdownServer(2, 0)

	cfg.join(2)
	cfg.leave(1)
	cfg.leave(0)

	appendAll := func() {
		for i := 0; i < n; i++ {
			cfg.check(ck, ka[i], va[i])
			x := randString(20)
			cfg.appendOp(ck, ka[i], x, 0)
			va[i] += x
		}
	}
	appendAll()

	cfg.join(1)
	appendAll()

	cfg.startServer(0, 0)
	cfg.startServer(1, 0)
	cfg.startServer(2, 0)
	appendAll()

	time.Sleep(2 * time.Second)

	cfg.shutdownServer(0, 1)
	cfg.shutdownServer(1, 1)
	cfg.shutdownServer(2, 1)

	cfg.join(0)
	cfg.leave(2)
	appendAll()

	cfg.startServer(0, 1)
	cfg.startServer(1, 1)
	cfg.startServer(2, 1)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// appendWorkers runs one client per key, each appending to its key until
// stop is set. It returns a function that stops them and waits.
func appendWorkers(cfg *config, ka, va []string, pause func() time.Duration) func() {
	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := range ka {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ck := cfg.makeClient()
			id := cfg.newClientID()
			for !stop.Load() {
				x := randString(5)
				cfg.appendOp(ck, ka[i], x, id)
				va[i] += x
				time.Sleep(pause())
			}
		}(i)
	}
	return func() {
		stop.Store(true)
		wg.Wait()
	}
}

// Appends continue while groups join, leave, and all crash and restart.
func TestConcurrent1_5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, 100)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(5)
		cfg.put(ck, ka[i], va[i], 0)
	}

	stop := appendWorkers(cfg, ka, va, func() time.Duration { return 10 * time.Millisecond })

	time.Sleep(150 * time.Millisecond)
	cfg.join(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(2)
	time.Sleep(500 * time.Millisecond)
	cfg.leave(0)

	cfg.shutdownGroup(0)
	time.Sleep(100 * time.Millisecond)
	cfg.shutdownGroup(1)
	time.Sleep(100 * time.Millisecond)
	cfg.shutdownGroup(2)

	cfg.leave(2)

	time.Sleep(100 * time.Millisecond)
	cfg.startGroup(0)
	cfg.startGroup(1)
	cfg.startGroup(2)

	time.Sleep(100 * time.Millisecond)
	cfg.join(0)
	cfg.leave(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(1)

	time.Sleep(time.Second)

	stop()
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// Appends during many configuration changes, plus whole-group restarts.
func TestConcurrent2_5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, -1)
	ck := cfg.makeClient()

	cfg.join(1)
	cfg.join(0)
	cfg.join(2)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(1)
		cfg.put(ck, ka[i], va[i], 0)
	}

	stop := appendWorkers(cfg, ka, va, func() time.Duration { return 50 * time.Millisecond })

	cfg.leave(0)
	cfg.leave(2)
	time.Sleep(3000 * time.Millisecond)
	cfg.join(0)
	cfg.join(2)
	cfg.leave(1)
	time.Sleep(3000 * time.Millisecond)
	cfg.join(1)
	cfg.leave(0)
	cfg.leave(2)
	time.Sleep(3000 * time.Millisecond)

	cfg.shutdownGroup(1)
	cfg.shutdownGroup(2)
	time.Sleep(1000 * time.Millisecond)
	cfg.startGroup(1)
	cfg.startGroup(2)

	time.Sleep(2 * time.Second)

	stop()
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// Snapshots on, repeated join/leave/crash-all cycles for 12 seconds.
func TestConcurrent3_5B(t *testing.T) {
	cfg := makeConfig(t, 3, false, 300)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(1)
		cfg.put(ck, ka[i], va[i], 0)
	}

	stop := appendWorkers(cfg, ka, va, func() time.Duration { return time.Duration(rand.Intn(7)) * time.Millisecond })

	t0 := time.Now()
	for time.Since(t0) < 12*time.Second {
		cfg.join(2)
		cfg.join(1)
		time.Sleep(time.Duration(rand.Intn(900)) * time.Millisecond)
		cfg.shutdownGroup(0)
		cfg.shutdownGroup(1)
		cfg.shutdownGroup(2)
		cfg.startGroup(0)
		cfg.startGroup(1)
		cfg.startGroup(2)

		time.Sleep(time.Duration(rand.Intn(900)) * time.Millisecond)
		cfg.leave(1)
		cfg.leave(2)
		time.Sleep(time.Duration(rand.Intn(900)) * time.Millisecond)
	}

	time.Sleep(2 * time.Second)

	stop()
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// unreliableCommon: appends (and, if mixed, random Gets and Puts on
// random keys) on a lossy network while groups join and leave.
func unreliableCommon(t *testing.T, mixed bool) {
	cfg := makeConfig(t, 3, true, 100)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(5)
		cfg.put(ck, ka[i], va[i], 0)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ck1 := cfg.makeClient()
			id := cfg.newClientID()
			for !stop.Load() {
				if !mixed {
					x := randString(5)
					cfg.appendOp(ck1, ka[i], x, id)
					va[i] += x
					continue
				}
				// Random ops on random keys: only the linearizability
				// check can judge the results.
				k := ka[rand.Intn(n)]
				switch r := rand.Intn(100); {
				case r < 40:
					cfg.appendOp(ck1, k, randString(3), id)
				case r < 60:
					cfg.put(ck1, k, randString(3), id)
				default:
					cfg.get(ck1, k, id)
				}
			}
		}(i)
	}

	time.Sleep(150 * time.Millisecond)
	cfg.join(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(2)
	time.Sleep(500 * time.Millisecond)
	cfg.leave(0)
	time.Sleep(500 * time.Millisecond)
	cfg.leave(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(1)
	cfg.join(0)

	time.Sleep(2 * time.Second)

	stop.Store(true)
	cfg.net.Reliable(true)
	wg.Wait()

	if !mixed {
		for i := 0; i < n; i++ {
			cfg.check(ck, ka[i], va[i])
		}
	}
	cfg.checkLinearizable()
}

func TestUnreliable1_5B(t *testing.T) { unreliableCommon(t, false) }

// Same as above with a second round of configuration changes while the
// network stays unreliable.
func TestUnreliable2_5B(t *testing.T) {
	cfg := makeConfig(t, 3, true, 100)
	ck := cfg.makeClient()

	cfg.join(0)

	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(5)
		cfg.put(ck, ka[i], va[i], 0)
	}

	stop := appendWorkers(cfg, ka, va, func() time.Duration { return 0 })

	time.Sleep(150 * time.Millisecond)
	cfg.join(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(2)
	time.Sleep(500 * time.Millisecond)
	cfg.leave(0)
	time.Sleep(500 * time.Millisecond)
	cfg.leave(1)
	time.Sleep(500 * time.Millisecond)
	cfg.join(1)
	cfg.join(0)

	time.Sleep(2 * time.Second)

	stop()
	cfg.net.Reliable(true)
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
	cfg.checkLinearizable()
}

// Random Get/Put/Append on shared keys, checked only by linearizability.
func TestUnreliable3_5B(t *testing.T) { unreliableCommon(t, true) }

// ---- challenges --------------------------------------------------------

// Challenge 1: shards a group has handed off must be deleted. After many
// moves of 30 KB of data, total storage across all servers should be about
// one copy per replica, not one per move.
func TestChallenge1Delete(t *testing.T) {
	// "1" means force snapshot after every log entry.
	cfg := makeConfig(t, 3, false, 1)
	ck := cfg.makeClient()

	cfg.join(0)

	// 30,000 bytes of total values.
	n := 30
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = randString(1000)
		cfg.put(ck, ka[i], va[i], 0)
	}
	checkSome := func() {
		for i := 0; i < 3; i++ {
			cfg.check(ck, ka[i], va[i])
		}
	}
	checkSome()

	for iters := 0; iters < 2; iters++ {
		cfg.join(1)
		cfg.leave(0)
		cfg.join(2)
		time.Sleep(3 * time.Second)
		checkSome()
		cfg.leave(1)
		cfg.join(0)
		cfg.leave(2)
		time.Sleep(3 * time.Second)
		checkSome()
	}

	cfg.join(1)
	cfg.join(2)
	time.Sleep(time.Second)
	checkSome()
	time.Sleep(time.Second)
	checkSome()
	time.Sleep(time.Second)

	total := cfg.totalStorage()
	// All 30 values stored once per replica (3 replicas in each of the
	// groups that own shards, i.e. 3 copies in total), plus slop for the
	// configs, duplicate tables and encoding.
	expected := 3 * (n*1000 + 6000)
	t.Logf("total storage %d bytes (limit %d; data alone is %d)", total, expected, 3*n*1000)
	if total > expected {
		t.Fatalf("snapshot + persisted Raft state are too big: %v > %v", total, expected)
	}
	for i := 0; i < n; i++ {
		cfg.check(ck, ka[i], va[i])
	}
}

// Challenge 2a: shards that do not move keep being served even while
// another part of a reconfiguration is stuck (here: on a dead group).
func TestChallenge2Unaffected(t *testing.T) {
	cfg := makeConfig(t, 3, true, 100)
	ck := cfg.makeClient()

	// JOIN 100
	cfg.join(0)

	// Do a bunch of puts to keys in all shards.
	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = "100"
		cfg.put(ck, ka[i], va[i], 0)
	}

	// JOIN 101
	cfg.join(1)

	// QUERY to find shards now owned by 101.
	c := cfg.mck.Query(-1)
	owned := ownedBy(c, cfg.groups[1].gid)

	// Wait for migration to the new config to complete, and for clients
	// to start using it.
	time.Sleep(time.Second)
	for i := 0; i < n; i++ {
		if owned[key2shard(ka[i])] {
			va[i] = "101"
			cfg.put(ck, ka[i], va[i], 0)
		}
	}

	// KILL 100, then LEAVE 100: 101 cannot pull 100's shards.
	cfg.shutdownGroup(0)
	cfg.leave(0)

	// Wait to make sure clients see the new config.
	time.Sleep(time.Second)

	// Gets/puts for keys 101 already owned must still complete.
	for i := 0; i < n; i++ {
		if owned[key2shard(ka[i])] {
			cfg.check(ck, ka[i], va[i])
			cfg.put(ck, ka[i], va[i]+"-1", 0)
			cfg.check(ck, ka[i], va[i]+"-1")
		}
	}
}

// Challenge 2b: shards that have arrived are served even while other
// shards of the same reconfiguration are still missing.
func TestChallenge2Partial(t *testing.T) {
	cfg := makeConfig(t, 3, true, 100)
	ck := cfg.makeClient()

	// JOIN 100 + 101 + 102
	cfg.joinm([]int{0, 1, 2})

	// Give the implementation some time to reconfigure.
	time.Sleep(time.Second)

	// Do a bunch of puts to keys in all shards.
	n := 10
	ka := keys(n)
	va := make([]string, n)
	for i := 0; i < n; i++ {
		va[i] = "100"
		cfg.put(ck, ka[i], va[i], 0)
	}

	// QUERY to find shards owned by 102.
	c := cfg.mck.Query(-1)
	owned := ownedBy(c, cfg.groups[2].gid)

	// KILL 100, then LEAVE 100 + 102. 101 can get old shards from 102 but
	// not from 100, and should serve 102's former shards as soon as it has
	// them.
	cfg.shutdownGroup(0)
	cfg.leavem([]int{0, 2})

	// Give the implementation some time to migrate 102 -> 101.
	time.Sleep(time.Second)

	for i := 0; i < n; i++ {
		if owned[key2shard(ka[i])] {
			cfg.check(ck, ka[i], va[i])
			cfg.put(ck, ka[i], va[i]+"-2", 0)
			cfg.check(ck, ka[i], va[i]+"-2")
		}
	}
}

func ownedBy(c shardctrler.Config, gid int) map[int]bool {
	owned := map[int]bool{}
	for s, g := range c.Shards {
		owned[s] = g == gid
	}
	return owned
}

// The state machine on its own: a shard and its duplicate table move
// together, so a retried append that the old owner already applied is
// recognised by the new owner.
func TestDuplicateTableMovesWithShard(t *testing.T) {
	old := &ShardKV{gid: 1}
	nu := &ShardKV{gid: 2}
	c1 := shardctrler.Config{Num: 1, Groups: map[int][]string{1: {"a"}}}
	for s := range c1.Shards {
		c1.Shards[s] = 1
	}
	c2 := cloneConfig(c1)
	c2.Num = 2
	c2.Groups[2] = []string{"b"}
	s := key2shard("k")
	c2.Shards[s] = 2

	old.DoOp(ConfigOp{Config: c1})
	nu.DoOp(ConfigOp{Config: c1})
	op := ClientOp{Kind: "Append", Key: "k", Value: "x", ClientID: 9, Seq: 1}
	if r := old.DoOp(op).(opResult); r.Err != OK {
		t.Fatalf("append on owner: %v", r.Err)
	}

	old.DoOp(ConfigOp{Config: c2})
	nu.DoOp(ConfigOp{Config: c2})
	if old.shards[s].State != Sending || nu.shards[s].State != Pulling {
		t.Fatalf("states after config 2: old %v, new %v", old.shards[s].State, nu.shards[s].State)
	}
	// The frozen shard refuses writes on the old owner.
	if r := old.DoOp(ClientOp{Kind: "Append", Key: "k", Value: "y", ClientID: 9, Seq: 2}).(opResult); r.Err != ErrWrongGroup {
		t.Fatalf("frozen shard accepted a write: %v", r.Err)
	}

	var reply PullShardsReply
	old.PullShards(&PullShardsArgs{ConfigNum: 2, Shards: []int{s}}, &reply)
	if reply.Err != OK {
		t.Fatalf("PullShards: %v", reply.Err)
	}
	nu.DoOp(InsertShardsOp{ConfigNum: 2, Shards: reply.Shards})

	// The retry of seq 1 at the new owner is a duplicate.
	nu.DoOp(op)
	if r := nu.DoOp(ClientOp{Kind: "Get", Key: "k"}).(opResult); r.Value != "x" {
		t.Fatalf("after migration and retry, k = %q; want %q", r.Value, "x")
	}
	// Garbage collection.
	old.DoOp(DeleteShardsOp{ConfigNum: 2, Shards: []int{s}})
	nu.DoOp(GCDoneOp{ConfigNum: 2, Shards: []int{s}})
	if old.shards[s].State != NotOwned || old.shards[s].Data != nil || nu.shards[s].State != Serving {
		t.Fatalf("after GC: old %v (data %v), new %v", old.shards[s].State, old.shards[s].Data, nu.shards[s].State)
	}
	// Snapshot round trip keeps the state.
	fresh := &ShardKV{gid: 2}
	fresh.Restore(nu.Snapshot())
	if fresh.shards[s].State != Serving || fresh.shards[s].Data["k"] != "x" || fresh.shards[s].LastSeq[9] != 1 {
		t.Fatalf("snapshot lost state: %+v", fresh.shards[s])
	}
}
