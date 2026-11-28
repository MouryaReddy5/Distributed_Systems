package rsm

import (
	"bytes"
	"encoding/gob"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

// counter is a minimal state machine: each op adds its value and returns
// the new total.
type counter struct {
	mu    sync.Mutex
	total int
	ops   int
}

type Inc struct{ N int }

func (c *counter) DoOp(op any) any {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total += op.(Inc).N
	c.ops++
	return c.total
}

func (c *counter) Snapshot() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var buf bytes.Buffer
	gob.NewEncoder(&buf).Encode([2]int{c.total, c.ops})
	return buf.Bytes()
}

func (c *counter) Restore(b []byte) {
	var v [2]int
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&v); err != nil {
		panic(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total, c.ops = v[0], v[1]
}

func (c *counter) get() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total, c.ops
}

type cluster struct {
	t        *testing.T
	net      *labnet.Network
	n        int
	rsms     []*RSM
	sms      []*counter
	saved    []*labnet.Persister
	endnames [][]string
}

func makeCluster(t *testing.T, n, maxraftstate int) *cluster {
	gob.Register(Inc{})
	c := &cluster{t: t, net: labnet.MakeNetwork(), n: n, rsms: make([]*RSM, n), sms: make([]*counter, n),
		saved: make([]*labnet.Persister, n), endnames: make([][]string, n)}
	for i := 0; i < n; i++ {
		c.saved[i] = labnet.MakePersister()
		c.start(i, maxraftstate)
	}
	t.Cleanup(func() {
		for _, r := range c.rsms {
			if r != nil {
				r.Kill()
			}
		}
		c.net.Cleanup()
	})
	return c
}

func (c *cluster) start(i, maxraftstate int) {
	c.endnames[i] = make([]string, c.n)
	ends := make([]*labnet.ClientEnd, c.n)
	for j := 0; j < c.n; j++ {
		c.endnames[i][j] = "e" + strconv.Itoa(i) + "-" + strconv.Itoa(j) + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
		ends[j] = c.net.MakeEnd(c.endnames[i][j])
		c.net.Connect(c.endnames[i][j], strconv.Itoa(j))
		c.net.Enable(c.endnames[i][j], true)
	}
	c.sms[i] = &counter{}
	c.rsms[i] = MakeRSM(ends, i, c.saved[i], maxraftstate, c.sms[i])
	srv := labnet.MakeServer()
	srv.AddService(labnet.MakeService(c.rsms[i].Raft()))
	c.net.AddServer(strconv.Itoa(i), srv)
}

func (c *cluster) setConnected(i int, on bool) {
	for j := 0; j < c.n; j++ {
		c.net.Enable(c.endnames[i][j], on)
		c.net.Enable(c.endnames[j][i], on)
	}
}

func (c *cluster) leader() int {
	c.t.Helper()
	for try := 0; try < 100; try++ {
		for i, r := range c.rsms {
			if r != nil {
				if _, isLeader := r.Raft().GetState(); isLeader {
					return i
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return -1
}

func TestSubmitAppliesOnEveryReplica(t *testing.T) {
	c := makeCluster(t, 3, -1)
	l := c.leader()

	const k = 50
	var wg sync.WaitGroup
	results := make(chan int, k)
	for i := 0; i < k; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err, v := c.rsms[l].Submit(Inc{N: 1})
			if err != OK {
				t.Errorf("Submit on a stable leader: %v", err)
				return
			}
			results <- v.(int)
		}()
	}
	wg.Wait()
	close(results)
	// Each Submit gets the total right after its own op: 1..k, each once.
	seen := map[int]bool{}
	for v := range results {
		if seen[v] || v < 1 || v > k {
			t.Fatalf("unexpected or repeated result %d", v)
		}
		seen[v] = true
	}
	// Every replica applies every op, waiting or not.
	deadline := time.Now().Add(3 * time.Second)
	for i := 0; i < c.n; i++ {
		for {
			if total, _ := c.sms[i].get(); total == k {
				break
			}
			if time.Now().After(deadline) {
				total, _ := c.sms[i].get()
				t.Fatalf("replica %d total %d, want %d", i, total, k)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestFollowerRejectsAtOnce(t *testing.T) {
	c := makeCluster(t, 3, -1)
	f := (c.leader() + 1) % c.n
	start := time.Now()
	if err, _ := c.rsms[f].Submit(Inc{N: 1}); err != ErrWrongLeader {
		t.Fatalf("follower Submit = %v, want ErrWrongLeader", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("follower took too long to reject")
	}
}

// A leader cut off from the majority must not keep its caller waiting
// forever; and its op must not be reported as committed.
func TestPartitionedLeaderGivesUp(t *testing.T) {
	c := makeCluster(t, 3, -1)
	l := c.leader()
	c.setConnected(l, false)
	start := time.Now()
	err, _ := c.rsms[l].Submit(Inc{N: 1})
	if err != ErrWrongLeader {
		t.Fatalf("partitioned leader Submit = %v, want ErrWrongLeader", err)
	}
	if d := time.Since(start); d > SubmitTimeout+500*time.Millisecond {
		t.Fatalf("partitioned leader took %v to give up", d)
	}
}

// With maxraftstate set, the Raft state stays bounded, and a restarted
// replica recovers its state from snapshot + log.
func TestSnapshotsBoundLogAndRestore(t *testing.T) {
	const maxraftstate = 500
	c := makeCluster(t, 3, maxraftstate)
	l := c.leader()
	for i := 0; i < 200; i++ {
		if err, _ := c.rsms[l].Submit(Inc{N: 2}); err != OK {
			l = c.leader()
			i--
		}
	}
	for i := 0; i < c.n; i++ {
		if sz := c.saved[i].RaftStateSize(); sz > 8*maxraftstate {
			t.Fatalf("replica %d Raft state %d bytes > 8*%d", i, sz, maxraftstate)
		}
		if c.saved[i].SnapshotSize() == 0 {
			t.Fatalf("replica %d never snapshotted", i)
		}
	}

	// Crash and restart a follower.
	f := (l + 1) % c.n
	c.net.DeleteServer(strconv.Itoa(f))
	c.rsms[f].Kill()
	c.saved[f] = c.saved[f].Copy()
	c.start(f, maxraftstate)
	// One more op so the restarted replica learns the commit index.
	for {
		if err, _ := c.rsms[c.leader()].Submit(Inc{N: 2}); err == OK {
			break
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if total, _ := c.sms[f].get(); total == 402 {
			return
		}
		if time.Now().After(deadline) {
			total, ops := c.sms[f].get()
			t.Fatalf("restarted replica total %d (ops %d), want 402", total, ops)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
