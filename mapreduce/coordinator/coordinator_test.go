package coordinator

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/protocol"
)

// fakeClock lets tests move time forward explicitly, so timeout behaviour is
// tested deterministically instead of with sleeps.
type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time          { return f.t }
func (f *fakeClock) advance(d time.Duration) { f.t = f.t.Add(d) }

func newTestCoordinator(t *testing.T, nInputs, nReduce int) (*Coordinator, *fakeClock) {
	t.Helper()
	dir := t.TempDir()
	var inputs []string
	for i := 0; i < nInputs; i++ {
		p := filepath.Join(dir, "in"+string(rune('a'+i))+".txt")
		if err := os.WriteFile(p, []byte("hello world\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, p)
	}
	c, err := New(Config{App: "wordcount", Inputs: inputs, NReduce: nReduce, Dir: filepath.Join(dir, "job"), TaskTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	c.now = clk.now
	return c, clk
}

func report(task protocol.Task, ok bool) *protocol.ReportArgs {
	return &protocol.ReportArgs{
		WorkerID: "test", JobID: task.JobID, AttemptID: task.AttemptID,
		Kind: task.Kind, Index: task.Index, OK: ok,
		Stats: protocol.TaskStats{EmittedPairs: 10, WrittenPairs: 5},
	}
}

func mustKind(t *testing.T, got protocol.Task, kind protocol.Kind, index int) {
	t.Helper()
	if got.Kind != kind || (kind != protocol.KindWait && kind != protocol.KindExit && got.Index != index) {
		t.Fatalf("got %v task %d, want %v task %d", got.Kind, got.Index, kind, index)
	}
}

func mustAccept(t *testing.T, c *Coordinator, r *protocol.ReportArgs, want bool) {
	t.Helper()
	got := c.reportTask(r)
	if got.Accepted != want {
		t.Fatalf("report attempt %d ok=%v: accepted=%v (%s), want %v", r.AttemptID, r.OK, got.Accepted, got.Reason, want)
	}
}

// Walks one job through timeouts, stale failures, late and duplicate
// successes, and forged reports, checking each is handled as documented on
// reportTask.
func TestLateAndDuplicateReports(t *testing.T) {
	c, clk := newTestCoordinator(t, 2, 1)

	a1 := c.requestTask("w1")
	mustKind(t, a1, protocol.KindMap, 0)
	a2 := c.requestTask("w2")
	mustKind(t, a2, protocol.KindMap, 1)
	mustKind(t, c.requestTask("w3"), protocol.KindWait, 0)

	// Both workers go quiet past the timeout: both tasks are re-issued with
	// new attempt IDs.
	clk.advance(11 * time.Second)
	a3 := c.requestTask("w3")
	mustKind(t, a3, protocol.KindMap, 0)
	a4 := c.requestTask("w4")
	mustKind(t, a4, protocol.KindMap, 1)
	if a3.AttemptID == a1.AttemptID || a4.AttemptID == a2.AttemptID {
		t.Fatal("reassigned task reused an attempt ID")
	}
	if s := c.Stats(); s.TimedOut != 2 {
		t.Fatalf("TimedOut = %d, want 2", s.TimedOut)
	}

	// A failure from the superseded attempt must not cancel attempt 3.
	mustAccept(t, c, report(a1, false), false)
	mustKind(t, c.requestTask("w5"), protocol.KindWait, 0)

	// Attempt 3 finishes map 0. The straggler a1 then also succeeds, and a3
	// repeats its report (e.g. a retried RPC): both are ignored.
	mustAccept(t, c, report(a3, true), true)
	mustAccept(t, c, report(a1, true), false)
	mustAccept(t, c, report(a3, true), false)

	// For map 1, the timed-out attempt a2 turns out to be merely slow and
	// finishes first. First finisher wins; the replacement a4 is ignored.
	mustAccept(t, c, report(a2, true), true)
	mustAccept(t, c, report(a4, true), false)

	// Reducers must be pointed at exactly the accepted attempts' files.
	r := c.requestTask("w1")
	mustKind(t, r, protocol.KindReduce, 0)
	if want := []uint64{a3.AttemptID, a2.AttemptID}; !reflect.DeepEqual(r.MapAttempts, want) {
		t.Fatalf("reduce MapAttempts = %v, want %v", r.MapAttempts, want)
	}

	// Forged or confused reports are ignored.
	forged := report(r, true)
	forged.JobID = "some-other-job"
	mustAccept(t, c, forged, false)
	forged = report(r, true)
	forged.AttemptID = 999
	mustAccept(t, c, forged, false)
	forged = report(r, true)
	forged.Kind, forged.Index = protocol.KindMap, 0
	mustAccept(t, c, forged, false)

	select {
	case <-c.Done():
		t.Fatal("done before reduce reported")
	default:
	}
	mustAccept(t, c, report(r, true), true)
	select {
	case <-c.Done():
	default:
		t.Fatal("not done after last reduce")
	}
	mustKind(t, c.requestTask("w1"), protocol.KindExit, 0)
	mustAccept(t, c, report(r, true), false)

	s := c.Stats()
	// Stats come from accepted reports only: two maps x 10 emitted pairs.
	if s.EmittedPairs != 20 || s.IntermediatePairs != 10 {
		t.Fatalf("stats double-counted: emitted=%d written=%d", s.EmittedPairs, s.IntermediatePairs)
	}
	if s.IgnoredReports != 8 {
		t.Fatalf("IgnoredReports = %d, want 8", s.IgnoredReports)
	}
}

// A failure reported by the current attempt makes the task immediately
// available again, without waiting for the timeout.
func TestFailureReportReassignsImmediately(t *testing.T) {
	c, _ := newTestCoordinator(t, 1, 1)
	a1 := c.requestTask("w1")
	mustAccept(t, c, report(a1, false), true)
	a2 := c.requestTask("w2")
	mustKind(t, a2, protocol.KindMap, 0)
	if a2.AttemptID == a1.AttemptID {
		t.Fatal("attempt ID reused")
	}
}

// Reduce tasks must not be handed out while any map task is unfinished.
func TestReduceWaitsForAllMaps(t *testing.T) {
	c, _ := newTestCoordinator(t, 3, 2)
	var maps []protocol.Task
	for i := 0; i < 3; i++ {
		maps = append(maps, c.requestTask("w"))
	}
	for _, m := range maps[:2] {
		mustAccept(t, c, report(m, true), true)
		mustKind(t, c.requestTask("w"), protocol.KindWait, 0)
	}
	mustAccept(t, c, report(maps[2], true), true)
	mustKind(t, c.requestTask("w"), protocol.KindReduce, 0)
	mustKind(t, c.requestTask("w"), protocol.KindReduce, 1)
}

// The same rules hold end to end over a real Unix socket with net/rpc.
func TestDuplicateReportOverRPC(t *testing.T) {
	sockDir, err := os.MkdirTemp("", "mrc")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(sockDir)
	c, _ := newTestCoordinator(t, 1, 1)
	c.now = time.Now
	c.cfg.Address = filepath.Join(sockDir, "c.sock")
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	cl := protocol.NewClient("unix", c.cfg.Address, 5*time.Second)
	defer cl.Close()
	var task protocol.Task
	if err := cl.Call("RequestTask", &protocol.RequestTaskArgs{WorkerID: "manual"}, &task); err != nil {
		t.Fatal(err)
	}
	mustKind(t, task, protocol.KindMap, 0)
	for i, want := range []bool{true, false} {
		var reply protocol.ReportReply
		if err := cl.Call("ReportTask", report(task, true), &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Accepted != want {
			t.Fatalf("report #%d accepted=%v, want %v", i+1, reply.Accepted, want)
		}
	}

	c.Close()
	if _, err := os.Stat(c.cfg.Address); !os.IsNotExist(err) {
		t.Fatal("socket file not removed on Close")
	}
	var after protocol.Task
	if err := cl.Call("RequestTask", &protocol.RequestTaskArgs{WorkerID: "manual"}, &after); err == nil {
		t.Fatal("call succeeded after Close")
	}
}
