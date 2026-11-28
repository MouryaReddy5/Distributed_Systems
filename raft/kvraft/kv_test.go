package kvraft

// Tests for the key/value service. The scenarios follow the MIT 6.5840
// kvraft suite (4A: no snapshots, 4B: snapshots); the code is written from
// scratch. Every generic test also runs the recorded history through the
// linearizability checker.

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/raft"
)

// electionTimeout is how long tests wait for an election to settle.
const electionTimeout = 1 * time.Second

// iterations of each generic test, each lasting about iterationLength.
const (
	iterations      = 3
	iterationLength = 5 * time.Second
)

// checkClientAppends checks that client clnt's appends 0..count-1 all appear
// in v exactly once and in order.
func checkClientAppends(t *testing.T, clnt int, v string, count int) {
	t.Helper()
	lastoff := -1
	for j := 0; j < count; j++ {
		wanted := "x " + strconv.Itoa(clnt) + " " + strconv.Itoa(j) + " y"
		off := strings.Index(v, wanted)
		if off < 0 {
			t.Fatalf("%v missing element %v in Append result %v", clnt, wanted, v)
		}
		if off1 := strings.LastIndex(v, wanted); off1 != off {
			t.Fatalf("duplicate element %v in Append result", wanted)
		}
		if off <= lastoff {
			t.Fatalf("wrong order for element %v in Append result", wanted)
		}
		lastoff = off
	}
}

// checkConcurrentAppends checks that every client's appends to one shared
// key appear exactly once and, per client, in order.
func checkConcurrentAppends(t *testing.T, v string, counts []int) {
	t.Helper()
	for i := 0; i < len(counts); i++ {
		lastoff := -1
		for j := 0; j < counts[i]; j++ {
			wanted := "x " + strconv.Itoa(i) + " " + strconv.Itoa(j) + " y"
			off := strings.Index(v, wanted)
			if off < 0 {
				t.Fatalf("%v missing element %v in Append result %v", i, wanted, v)
			}
			if off1 := strings.LastIndex(v, wanted); off1 != off {
				t.Fatalf("duplicate element %v in Append result", wanted)
			}
			if off <= lastoff {
				t.Fatalf("wrong order for element %v in Append result", wanted)
			}
			lastoff = off
		}
	}
}

// runClients starts ncli client goroutines, each with its own clerk
// connected to all servers, and returns when all have finished.
func runClients(cfg *config, ncli int, fn func(cli int, ck *Clerk)) {
	var wg sync.WaitGroup
	for cli := 0; cli < ncli; cli++ {
		wg.Add(1)
		go func(cli int) {
			defer wg.Done()
			ck := cfg.makeClient(cfg.all())
			defer cfg.deleteClient(ck)
			fn(cli, ck)
		}(cli)
	}
	wg.Wait()
}

// partitioner repeatedly splits the servers into two random groups until
// done is set.
func partitioner(cfg *config, done *atomic.Bool, finished chan<- struct{}) {
	defer close(finished)
	for !done.Load() {
		var a [2][]int
		for i := 0; i < cfg.n; i++ {
			side := rand.Intn(2)
			a[side] = append(a[side], i)
		}
		cfg.partition(a[0], a[1])
		time.Sleep(electionTimeout + time.Duration(rand.Int63n(200))*time.Millisecond)
	}
}

// genericTest is the workhorse. Clients repeatedly append to (and read)
// their own key, or random keys, while the test optionally makes the
// network unreliable, partitions the servers, and crashes and restarts
// them all. After each round every client's appends must be present
// exactly once and in order; with snapshots on, the Raft state must stay
// small; and at the end the whole history must be linearizable.
func genericTest(t *testing.T, part string, nclients, nservers int, unreliable, crash, partitions bool, maxraftstate int, randomkeys bool) {
	title := "Test: "
	if unreliable {
		title += "unreliable net, "
	}
	if crash {
		title += "restarts, "
	}
	if partitions {
		title += "partitions, "
	}
	if maxraftstate != -1 {
		title += "snapshots, "
	}
	if randomkeys {
		title += "random keys, "
	}
	if nclients > 1 {
		title += "many clients"
	} else {
		title += "one client"
	}
	title += " (" + part + ")"

	cfg := makeConfig(t, nservers, unreliable, maxraftstate)
	cfg.begin(title)
	opsDone := 0

	ck := cfg.makeClient(cfg.all())

	for i := 0; i < iterations; i++ {
		var doneClients, donePartitioner atomic.Bool
		counts := make([]int, nclients)
		clientsDone := make(chan struct{})
		go func() {
			defer close(clientsDone)
			runClients(cfg, nclients, func(cli int, myck *Clerk) {
				j := 0
				last := "" // expected value of this client's key
				key := strconv.Itoa(cli)
				if !randomkeys {
					cfg.put(myck, key, last, cli)
				}
				for !doneClients.Load() {
					if randomkeys {
						key = strconv.Itoa(rand.Intn(nclients))
					}
					nv := "x " + strconv.Itoa(cli) + " " + strconv.Itoa(j) + " y"
					switch r := rand.Intn(1000); {
					case r < 500:
						cfg.appendOp(myck, key, nv, cli)
						if !randomkeys {
							last += nv
						}
						j++
					case randomkeys && r < 600:
						cfg.put(myck, key, nv, cli)
						j++
					default:
						v := cfg.get(myck, key, cli)
						if !randomkeys && v != last {
							t.Errorf("get wrong value, key %v, wanted:\n%v\n, got\n%v", key, last, v)
							return
						}
					}
				}
				counts[cli] = j
			})
		}()

		partitionerDone := make(chan struct{})
		if partitions {
			// Let the clients get going before the partitions start.
			time.Sleep(time.Second)
			go partitioner(cfg, &donePartitioner, partitionerDone)
		} else {
			close(partitionerDone)
		}
		time.Sleep(iterationLength)

		doneClients.Store(true)
		donePartitioner.Store(true)

		if partitions {
			<-partitionerDone
			// Heal, and give the clerks time to finish their requests
			// (a request stuck at an old minority leader needs a new
			// leader before it can complete).
			cfg.connectAll()
			time.Sleep(electionTimeout)
		}

		if crash {
			for s := 0; s < nservers; s++ {
				cfg.shutdownServer(s)
			}
			// Wait for a while for servers to shut down, since shutdown
			// isn't a real crash and isn't instantaneous.
			time.Sleep(electionTimeout)
			for s := 0; s < nservers; s++ {
				cfg.startServer(s)
			}
			cfg.connectAll()
		}

		<-clientsDone
		if t.Failed() {
			return
		}

		for cli := 0; cli < nclients; cli++ {
			opsDone += counts[cli]
			if !randomkeys {
				key := strconv.Itoa(cli)
				v := cfg.get(ck, key, -1)
				checkClientAppends(t, cli, v, counts[cli])
			}
		}

		if maxraftstate > 0 {
			// Check maximum after the servers have processed all client
			// requests and had time to checkpoint.
			if sz := cfg.logSize(); sz > 8*maxraftstate {
				t.Fatalf("logs were not trimmed (%v > 8*%v)", sz, maxraftstate)
			}
		}
		if maxraftstate < 0 {
			if ssz := cfg.snapshotSize(); ssz > 0 {
				t.Fatalf("snapshot too large (%v), should not be used when maxraftstate = %d", ssz, maxraftstate)
			}
		}
	}

	cfg.checkLinearizable()
	cfg.end()
}

// genericTestSpeed checks that operations commit about as fast as one
// Raft round trip, not one per heartbeat.
func genericTestSpeed(t *testing.T, part string, maxraftstate int) {
	const nservers = 3
	const numOps = 1000
	cfg := makeConfig(t, nservers, false, maxraftstate)
	cfg.begin(fmt.Sprintf("Test: ops complete fast enough (%s)", part))

	ck := cfg.makeClient(cfg.all())

	// Wait until the first op completes, so we know a leader is elected
	// and the KV servers are ready to process client requests.
	ck.Get("x")

	start := time.Now()
	for i := 0; i < numOps; i++ {
		ck.Append("x", "x 0 "+strconv.Itoa(i)+" y")
	}
	dur := time.Since(start)

	v := ck.Get("x")
	checkClientAppends(t, 0, v, numOps)
	cfg.ops.Add(numOps + 2)

	// Heartbeats are 100ms apart; an op must be much faster than that.
	const limit = raft.HeartbeatInterval / 3
	perOp := dur / numOps
	t.Logf("%d sequential appends took %v (%v per op)", numOps, dur.Round(time.Millisecond), perOp.Round(time.Microsecond))
	if perOp > limit {
		t.Fatalf("operations completed too slowly %v/op > %v/op", perOp, limit)
	}
	cfg.end()
}

// ---- 4A: no snapshots --------------------------------------------------

func TestBasic4A(t *testing.T) { genericTest(t, "4A", 1, 5, false, false, false, -1, false) }

func TestSpeed4A(t *testing.T) { genericTestSpeed(t, "4A", -1) }

func TestConcurrent4A(t *testing.T) { genericTest(t, "4A", 5, 5, false, false, false, -1, false) }

func TestUnreliable4A(t *testing.T) { genericTest(t, "4A", 5, 5, true, false, false, -1, false) }

// Many clients append to the same key on an unreliable network: lost
// replies cause retries, and each append must still appear exactly once.
func TestUnreliableOneKey4A(t *testing.T) {
	const nservers = 3
	cfg := makeConfig(t, nservers, true, -1)
	ck := cfg.makeClient(cfg.all())
	cfg.begin("Test: concurrent append to same key, unreliable (4A)")

	cfg.put(ck, "k", "", -1)

	const nclient = 5
	const upto = 10
	runClients(cfg, nclient, func(me int, myck *Clerk) {
		for n := 0; n < upto; n++ {
			cfg.appendOp(myck, "k", "x "+strconv.Itoa(me)+" "+strconv.Itoa(n)+" y", me)
		}
	})

	counts := make([]int, nclient)
	for i := range counts {
		counts[i] = upto
	}
	vx := cfg.get(ck, "k", -1)
	checkConcurrentAppends(t, vx, counts)
	// No linearizability check here: 50 concurrent appends to one key with
	// a single read at the end is the checker's exponential worst case
	// (appends never fail a Step, so nothing prunes the search before the
	// final Get), and it times out without a verdict. The exactly-once and
	// per-client order checks above are the point of this test.
	cfg.end()
}

// Submit a request in the minority partition and check that the request
// does not go through until the partition heals. The leader in the
// original network ends up in the minority partition.
func TestOnePartition4A(t *testing.T) {
	const nservers = 5
	cfg := makeConfig(t, nservers, false, -1)
	ck := cfg.makeClient(cfg.all())

	cfg.put(ck, "1", "13", -1)

	cfg.begin("Test: progress in majority (4A)")

	p1, p2 := cfg.makePartition()
	cfg.partition(p1, p2)

	ckp1 := cfg.makeClient(p1)  // connect ckp1 to p1
	ckp2a := cfg.makeClient(p2) // connect ckp2a to p2
	ckp2b := cfg.makeClient(p2) // connect ckp2b to p2

	cfg.put(ckp1, "1", "14", -1)
	if v := cfg.get(ckp1, "1", -1); v != "14" {
		t.Fatalf("get %q, expected 14", v)
	}
	cfg.end()

	done0 := make(chan bool)
	done1 := make(chan bool)

	cfg.begin("Test: no progress in minority (4A)")
	go func() {
		cfg.put(ckp2a, "1", "15", -1)
		done0 <- true
	}()
	go func() {
		cfg.get(ckp2b, "1", -1) // different clerk in p2
		done1 <- true
	}()

	select {
	case <-done0:
		t.Fatalf("Put in minority completed")
	case <-done1:
		t.Fatalf("Get in minority completed")
	case <-time.After(time.Second):
	}

	if v := cfg.get(ckp1, "1", -1); v != "14" {
		t.Fatalf("get %q, expected 14", v)
	}
	cfg.put(ckp1, "1", "16", -1)
	if v := cfg.get(ckp1, "1", -1); v != "16" {
		t.Fatalf("get %q, expected 16", v)
	}
	cfg.end()

	cfg.begin("Test: completion after heal (4A)")

	cfg.connectAll()
	cfg.connectClient(ckp2a, cfg.all())
	cfg.connectClient(ckp2b, cfg.all())

	time.Sleep(electionTimeout)

	select {
	case <-done0:
	case <-time.After(30 * 100 * time.Millisecond):
		t.Fatalf("Put did not complete")
	}
	select {
	case <-done1:
	case <-time.After(30 * 100 * time.Millisecond):
		t.Fatalf("Get did not complete")
	}

	// The minority Put of 15 may or may not have been applied before or
	// after 16 depending on timing, but must have been applied exactly
	// once, which the linearizability check below verifies.
	cfg.get(ck, "1", -1)
	cfg.checkLinearizable()
	cfg.end()
}

func TestManyPartitionsOneClient4A(t *testing.T) {
	genericTest(t, "4A", 1, 5, false, false, true, -1, false)
}

func TestManyPartitionsManyClients4A(t *testing.T) {
	genericTest(t, "4A", 5, 5, false, false, true, -1, false)
}

func TestPersistOneClient4A(t *testing.T) { genericTest(t, "4A", 1, 5, false, true, false, -1, false) }

func TestPersistConcurrent4A(t *testing.T) { genericTest(t, "4A", 5, 5, false, true, false, -1, false) }

func TestPersistConcurrentUnreliable4A(t *testing.T) {
	genericTest(t, "4A", 5, 5, true, true, false, -1, false)
}

func TestPersistPartition4A(t *testing.T) { genericTest(t, "4A", 5, 5, false, true, true, -1, false) }

func TestPersistPartitionUnreliable4A(t *testing.T) {
	genericTest(t, "4A", 5, 5, true, true, true, -1, false)
}

func TestPersistPartitionUnreliableLinearizable4A(t *testing.T) {
	genericTest(t, "4A", 15, 7, true, true, true, -1, true)
}

// ---- 4B: snapshots -----------------------------------------------------

// Force a follower to catch up through InstallSnapshot, at the service
// level: it must load the snapshot into its key/value state.
func TestSnapshotRPC4B(t *testing.T) {
	const nservers = 3
	maxraftstate := 1000
	cfg := makeConfig(t, nservers, false, maxraftstate)
	ck := cfg.makeClient(cfg.all())

	cfg.begin("Test: InstallSnapshot RPC (4B)")

	cfg.put(ck, "a", "A", -1)
	if v := cfg.get(ck, "a", -1); v != "A" {
		t.Fatalf("got %q, want A", v)
	}

	// A bunch of puts into the majority partition.
	cfg.partition([]int{0, 1}, []int{2})
	{
		ck1 := cfg.makeClient([]int{0, 1})
		for i := 0; i < 50; i++ {
			cfg.put(ck1, strconv.Itoa(i), strconv.Itoa(i), -1)
		}
		time.Sleep(electionTimeout)
		cfg.put(ck1, "b", "B", -1)
	}

	// Check that the majority partition has thrown away most of its log
	// entries.
	if sz := cfg.logSize(); sz > 8*maxraftstate {
		t.Fatalf("logs were not trimmed (%v > 8*%v)", sz, maxraftstate)
	}

	// Now make a group that requires participation of the lagging server,
	// so that it has to catch up.
	cfg.partition([]int{0, 2}, []int{1})
	{
		ck1 := cfg.makeClient([]int{0, 2})
		cfg.put(ck1, "c", "C", -1)
		cfg.put(ck1, "d", "D", -1)
		for k, want := range map[string]string{"a": "A", "b": "B", "1": "1", "49": "49"} {
			if v := cfg.get(ck1, k, -1); v != want {
				t.Fatalf("key %s: got %q, want %q", k, v, want)
			}
		}
	}

	// Now everybody.
	cfg.partition([]int{0, 1, 2}, []int{})
	cfg.put(ck, "e", "E", -1)
	for k, want := range map[string]string{"c": "C", "e": "E", "1": "1"} {
		if v := cfg.get(ck, k, -1); v != want {
			t.Fatalf("key %s: got %q, want %q", k, v, want)
		}
	}
	cfg.checkLinearizable()
	cfg.end()
}

// Are the snapshots not too huge? 500 bytes is a generous bound for the
// operations in this test; the Raft state must stay under 8*maxraftstate.
func TestSnapshotSize4B(t *testing.T) {
	const nservers = 3
	maxraftstate := 1000
	maxsnapshotstate := 500
	cfg := makeConfig(t, nservers, false, maxraftstate)
	ck := cfg.makeClient(cfg.all())

	cfg.begin("Test: snapshot size is reasonable (4B)")

	for i := 0; i < 200; i++ {
		cfg.put(ck, "x", "0", -1)
		if v := cfg.get(ck, "x", -1); v != "0" {
			t.Fatalf("got %q, want 0", v)
		}
		cfg.put(ck, "x", "1", -1)
		if v := cfg.get(ck, "x", -1); v != "1" {
			t.Fatalf("got %q, want 1", v)
		}
	}

	// Check that the servers have thrown away most of their log entries.
	if sz := cfg.logSize(); sz > 8*maxraftstate {
		t.Fatalf("logs were not trimmed (%v > 8*%v)", sz, maxraftstate)
	}
	// Check that the snapshots are not unreasonably large.
	if ssz := cfg.snapshotSize(); ssz > maxsnapshotstate {
		t.Fatalf("snapshot too large (%v > %v)", ssz, maxsnapshotstate)
	}
	t.Logf("max raft state %d bytes, max snapshot %d bytes", cfg.logSize(), cfg.snapshotSize())
	cfg.end()
}

func TestSpeed4B(t *testing.T) { genericTestSpeed(t, "4B", 1000) }

func TestSnapshotRecover4B(t *testing.T) { genericTest(t, "4B", 1, 5, false, true, false, 1000, false) }

func TestSnapshotRecoverManyClients4B(t *testing.T) {
	genericTest(t, "4B", 20, 5, false, true, false, 1000, false)
}

func TestSnapshotUnreliable4B(t *testing.T) {
	genericTest(t, "4B", 5, 5, true, false, false, 1000, false)
}

func TestSnapshotUnreliableRecover4B(t *testing.T) {
	genericTest(t, "4B", 5, 5, true, true, false, 1000, false)
}

func TestSnapshotUnreliableRecoverConcurrentPartition4B(t *testing.T) {
	genericTest(t, "4B", 5, 5, true, true, true, 1000, false)
}

func TestSnapshotUnreliableRecoverConcurrentPartitionLinearizable4B(t *testing.T) {
	genericTest(t, "4B", 15, 7, true, true, true, 1000, true)
}

// The duplicate table must be part of the snapshot. This drives the state
// machine directly: apply an append, snapshot, restore into a fresh
// server (as after a crash, or on a follower that catches up by
// InstallSnapshot), then re-apply the same request as a retry would.
func TestDuplicateDetectionSurvivesSnapshot(t *testing.T) {
	kv := &KVServer{data: map[string]string{}, lastSeq: map[int64]int64{}}
	op := Op{Kind: "Append", Key: "k", Value: "v", ClientID: 7, Seq: 1}
	kv.DoOp(op)

	fresh := &KVServer{data: map[string]string{}, lastSeq: map[int64]int64{}}
	fresh.Restore(kv.Snapshot())
	fresh.DoOp(op) // the retry
	if got := fresh.data["k"]; got != "v" {
		t.Fatalf("after snapshot+retry, k = %q; want %q (append applied twice?)", got, "v")
	}
	// A new request from the same client is still applied.
	fresh.DoOp(Op{Kind: "Append", Key: "k", Value: "w", ClientID: 7, Seq: 2})
	if got := fresh.data["k"]; got != "vw" {
		t.Fatalf("k = %q, want vw", got)
	}

	// And the snapshot really carries the table (not just the data).
	var s kvSnapshot
	if err := gob.NewDecoder(bytes.NewReader(fresh.Snapshot())).Decode(&s); err != nil {
		t.Fatal(err)
	}
	if s.LastSeq[7] != 2 {
		t.Fatalf("snapshot LastSeq[7] = %d, want 2", s.LastSeq[7])
	}
}
