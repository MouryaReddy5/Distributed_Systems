package labnet

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

type EchoArgs struct{ X int }
type EchoReply struct{ X int }

// Echo is a tiny service used by these tests.
type Echo struct {
	mu    sync.Mutex
	calls int
	block chan struct{} // if non-nil, Slow waits on it
}

func (e *Echo) Double(args *EchoArgs, reply *EchoReply) {
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	reply.X = 2 * args.X
}

func (e *Echo) Slow(args *EchoArgs, reply *EchoReply) {
	<-e.block
	reply.X = args.X
}

// NotHandler has the wrong shape and must not be registered.
func (e *Echo) NotHandler(x int) int { return x }

func (e *Echo) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func setup(t *testing.T) (*Network, *ClientEnd, *Echo) {
	t.Helper()
	n := MakeNetwork()
	t.Cleanup(n.Cleanup)
	echo := &Echo{}
	srv := MakeServer()
	srv.AddService(MakeService(echo))
	n.AddServer("s", srv)
	e := n.MakeEnd("e")
	n.Connect("e", "s")
	n.Enable("e", true)
	return n, e, echo
}

func TestBasicCall(t *testing.T) {
	n, e, echo := setup(t)
	var reply EchoReply
	if !e.Call("Echo.Double", &EchoArgs{X: 21}, &reply) {
		t.Fatal("call on a reliable, connected network failed")
	}
	if reply.X != 42 {
		t.Fatalf("reply = %d, want 42", reply.X)
	}
	if echo.count() != 1 || n.GetCount("s") != 1 || n.GetTotalCount() != 1 {
		t.Fatalf("counts: handler %d, server %d, total %d; want 1 each",
			echo.count(), n.GetCount("s"), n.GetTotalCount())
	}
	if n.GetTotalBytes() <= 0 {
		t.Fatal("byte count not recorded")
	}
}

func TestOnlyHandlersRegistered(t *testing.T) {
	svc := MakeService(&Echo{})
	if _, ok := svc.methods["NotHandler"]; ok {
		t.Fatal("method with the wrong signature was registered")
	}
	if _, ok := svc.methods["Double"]; !ok {
		t.Fatal("handler Double not registered")
	}
}

func TestDisabledEndFails(t *testing.T) {
	n, e, echo := setup(t)
	n.Enable("e", false)
	var reply EchoReply
	if e.Call("Echo.Double", &EchoArgs{X: 1}, &reply) {
		t.Fatal("call on a disabled end succeeded")
	}
	if echo.count() != 0 {
		t.Fatal("handler ran although the end was disabled")
	}
	n.Enable("e", true)
	if !e.Call("Echo.Double", &EchoArgs{X: 1}, &reply) {
		t.Fatal("call failed after re-enabling the end")
	}
}

func TestDeletedServerFails(t *testing.T) {
	n, e, _ := setup(t)
	n.DeleteServer("s")
	var reply EchoReply
	if e.Call("Echo.Double", &EchoArgs{X: 1}, &reply) {
		t.Fatal("call to a deleted server succeeded")
	}
}

// A server that is deleted while a handler is running must not be able to
// reply: the client sees the crash, not the result.
func TestCrashDuringHandlerDropsReply(t *testing.T) {
	n, e, echo := setup(t)
	echo.block = make(chan struct{})
	result := make(chan bool)
	go func() {
		var reply EchoReply
		result <- e.Call("Echo.Slow", &EchoArgs{X: 1}, &reply)
	}()
	time.Sleep(50 * time.Millisecond)
	n.DeleteServer("s")
	select {
	case ok := <-result:
		if ok {
			t.Fatal("got a reply from a server deleted mid-call")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("caller still blocked 2s after its server was deleted")
	}
	close(echo.block)
}

// A replaced server (crash + restart under the same name) must not deliver
// replies to calls made to the old instance.
func TestReplacedServerDropsReply(t *testing.T) {
	n, e, echo := setup(t)
	echo.block = make(chan struct{})
	result := make(chan bool)
	go func() {
		var reply EchoReply
		result <- e.Call("Echo.Slow", &EchoArgs{X: 1}, &reply)
	}()
	time.Sleep(50 * time.Millisecond)
	srv := MakeServer()
	srv.AddService(MakeService(&Echo{}))
	n.AddServer("s", srv)
	close(echo.block)
	if <-result {
		t.Fatal("old incarnation's reply was delivered after a restart")
	}
}

func TestUnreliableDropsSome(t *testing.T) {
	n, e, echo := setup(t)
	n.Reliable(false)
	const calls = 400
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var reply EchoReply
			if e.Call("Echo.Double", &EchoArgs{X: i}, &reply) {
				if reply.X != 2*i {
					t.Errorf("wrong reply %d for %d", reply.X, i)
				}
				mu.Lock()
				ok++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	// Expected success rate is 0.9*0.9 = 81%; the bounds are loose enough
	// that a correct implementation essentially never fails them.
	if ok < calls*65/100 || ok > calls*95/100 {
		t.Fatalf("%d/%d calls succeeded; expected about 81%%", ok, calls)
	}
	// Some handlers ran but their reply was dropped.
	if echo.count() <= ok {
		t.Fatalf("handler ran %d times, %d replies: expected some dropped replies", echo.count(), ok)
	}
}

func TestGobCopiesNotShares(t *testing.T) {
	_, e, _ := setup(t)
	args := &EchoArgs{X: 5}
	var reply EchoReply
	e.Call("Echo.Double", args, &reply)
	if args.X != 5 {
		t.Fatal("handler mutated the caller's arguments")
	}
}

func TestCleanupUnblocksLongDelay(t *testing.T) {
	n, e, _ := setup(t)
	n.LongDelays(true)
	n.Enable("e", false)
	start := time.Now()
	done := make(chan struct{})
	go func() {
		var reply EchoReply
		e.Call("Echo.Double", &EchoArgs{}, &reply)
		close(done)
	}()
	time.Sleep(10 * time.Millisecond)
	n.Cleanup()
	<-done
	if time.Since(start) > time.Second {
		t.Fatal("Cleanup did not cut the simulated timeout short")
	}
}

func TestManyEndsManyServers(t *testing.T) {
	n := MakeNetwork()
	defer n.Cleanup()
	const k = 5
	for i := 0; i < k; i++ {
		srv := MakeServer()
		srv.AddService(MakeService(&Echo{}))
		n.AddServer(strconv.Itoa(i), srv)
	}
	var wg sync.WaitGroup
	for c := 0; c < k; c++ {
		for s := 0; s < k; s++ {
			name := "c" + strconv.Itoa(c) + "s" + strconv.Itoa(s)
			end := n.MakeEnd(name)
			n.Connect(name, strconv.Itoa(s))
			n.Enable(name, true)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 10; j++ {
					var reply EchoReply
					if !end.Call("Echo.Double", &EchoArgs{X: j}, &reply) || reply.X != 2*j {
						t.Errorf("bad call on %s", name)
					}
				}
			}()
		}
	}
	wg.Wait()
	for s := 0; s < k; s++ {
		if got := n.GetCount(strconv.Itoa(s)); got != k*10 {
			t.Fatalf("server %d executed %d RPCs, want %d", s, got, k*10)
		}
	}
}

func TestPersisterCopyIsolation(t *testing.T) {
	p := MakePersister()
	state := []byte("state-1")
	p.Save(state, []byte("snap-1"))
	state[0] = 'X' // caller's buffer must not alias the stored one
	if string(p.ReadRaftState()) != "state-1" {
		t.Fatal("Save did not copy its input")
	}
	c := p.Copy()
	p.Save([]byte("state-2"), nil) // the "dead" incarnation keeps writing
	if string(c.ReadRaftState()) != "state-1" || string(c.ReadSnapshot()) != "snap-1" {
		t.Fatal("writes to the original leaked into the copy")
	}
	if c.RaftStateSize() != len("state-1") || c.SnapshotSize() != len("snap-1") {
		t.Fatal("size accessors disagree with contents")
	}
}
