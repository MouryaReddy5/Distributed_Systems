// Package coordinator implements the MapReduce master (paper §3.1-3.3): it
// splits the input into map tasks, hands tasks to workers that ask for them,
// re-issues tasks whose workers stop responding, and declares the job done
// once every reduce task has committed its output.
//
// All scheduling state lives behind a single mutex. The coordinator does
// very little work per RPC, so a single lock is simple and nowhere near a
// bottleneck at this scale; it also makes every state transition easy to
// reason about, which matters more here than throughput.
package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/input"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/protocol"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/shuffle"
)

// Config describes one job.
type Config struct {
	App     string   // registered app name; workers look it up in their registry
	Inputs  []string // input files
	NReduce int      // R, the number of reduce tasks and output files
	Dir     string   // job directory for intermediate and output files

	// SplitBytes caps the size of a map task's input. 0 means one map task
	// per input file.
	SplitBytes int64
	// DisableCombiner turns off the app's combiner even if it has one,
	// which is useful for measuring what the combiner saves.
	DisableCombiner bool

	// TaskTimeout is how long an attempt may run before the coordinator
	// assumes its worker has failed and makes the task available again.
	TaskTimeout time.Duration
	// PollInterval is how long workers are told to wait when no task is
	// assignable.
	PollInterval time.Duration
	// ExitLinger is how long Run keeps answering "exit" after the job is
	// done, so that polling workers learn the job finished instead of
	// discovering an unreachable coordinator.
	ExitLinger time.Duration

	Network string // "unix" (default) or "tcp"
	Address string // socket path or host:port

	Logger *log.Logger // nil discards logs
}

// Defaults used for zero-valued Config fields.
const (
	DefaultTaskTimeout  = 10 * time.Second
	DefaultPollInterval = 100 * time.Millisecond
	DefaultExitLinger   = time.Second
)

// DefaultSocket returns a per-user Unix socket path. It lives in /tmp
// rather than $TMPDIR because macOS limits socket paths to 104 bytes and
// $TMPDIR there is already long.
func DefaultSocket() string { return fmt.Sprintf("/tmp/mapreduce-%d.sock", os.Getuid()) }

type phase int

const (
	mapPhase phase = iota
	reducePhase
	donePhase
)

// state is the per-task state machine (see the README):
//
//	idle --assign--> inProgress --first successful report--> completed
//	  ^                  |
//	  +--timeout/failure-+
type state int

const (
	idle state = iota
	inProgress
	completed
)

// task is one map or reduce task.
//
// Why attempt IDs? A task can be executing several times at once: the
// original attempt may merely be slow, not dead, when its timeout fires and
// a second attempt is issued. Every assignment therefore gets a job-wide
// unique attempt ID, which the worker echoes in its report. That lets the
// coordinator (1) recognise reports for attempts it never issued, (2) ignore
// failure reports from attempts that have already been superseded, and
// (3) record exactly which attempt's map output reducers must read. Without
// IDs, "task 3 is done" from a straggler would be indistinguishable from the
// same message from the current attempt.
type task struct {
	kind  protocol.Kind
	index int
	split input.Split // map tasks only

	state     state
	current   uint64    // most recently issued attempt
	deadline  time.Time // when the current attempt is presumed dead
	committed uint64    // attempt whose output is authoritative, once completed
	attempts  int       // number of attempts issued
}

// Stats summarise a job. Pair and byte counts come only from accepted
// reports, i.e. from exactly one attempt per task.
type Stats struct {
	MapTasks, ReduceTasks       int
	MapAttempts, ReduceAttempts int
	TimedOut                    int // attempts presumed dead after TaskTimeout
	FailedReports               int // attempts that reported an error
	IgnoredReports              int // late, duplicate or unknown reports

	MapInputBytes     int64
	EmittedPairs      int64 // pairs produced by Map functions
	IntermediatePairs int64 // pairs written to intermediate files (after combining)
	IntermediateBytes int64 // bytes written to intermediate files
	OutputRecords     int64
	OutputBytes       int64

	MapPhase, ReducePhase time.Duration
}

// Coordinator schedules one job.
type Coordinator struct {
	cfg   Config
	jobID string
	log   *log.Logger
	now   func() time.Time // replaced in tests to control timeouts

	mu          sync.Mutex
	phase       phase
	maps        []*task
	reduces     []*task
	attempts    map[uint64]*task // every attempt ever issued
	nextAttempt uint64
	stats       Stats
	started     time.Time
	mapsDone    time.Time
	done        chan struct{}

	ln        net.Listener
	closed    bool
	conns     map[net.Conn]struct{}
	serving   sync.WaitGroup
	closeOnce sync.Once
}

// New validates cfg, plans the map tasks and prepares the job directory.
// It does not start listening; call Start or Run.
func New(cfg Config) (*Coordinator, error) {
	if _, err := apps.Lookup(cfg.App); err != nil {
		return nil, err
	}
	if len(cfg.Inputs) == 0 {
		return nil, errors.New("no input files")
	}
	if cfg.NReduce < 1 {
		return nil, errors.New("NReduce must be at least 1")
	}
	if cfg.Dir == "" {
		cfg.Dir = "."
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = DefaultTaskTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.ExitLinger < 0 {
		cfg.ExitLinger = 0
	}
	if cfg.Network == "" {
		cfg.Network = "unix"
	}
	if cfg.Address == "" && cfg.Network == "unix" {
		cfg.Address = DefaultSocket()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}

	dir, err := absDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = dir
	if err := os.MkdirAll(shuffle.IntermediateDir(dir), 0o755); err != nil {
		return nil, err
	}

	splits, err := input.Plan(cfg.Inputs, cfg.SplitBytes)
	if err != nil {
		return nil, err
	}

	c := &Coordinator{
		cfg:         cfg,
		jobID:       newJobID(),
		log:         logger,
		now:         time.Now,
		attempts:    make(map[uint64]*task),
		nextAttempt: 1, // 0 means "no attempt" in task.committed
		done:        make(chan struct{}),
		conns:       make(map[net.Conn]struct{}),
	}
	c.started = c.now()
	for i, s := range splits {
		c.maps = append(c.maps, &task{kind: protocol.KindMap, index: i, split: s})
	}
	for r := 0; r < cfg.NReduce; r++ {
		c.reduces = append(c.reduces, &task{kind: protocol.KindReduce, index: r})
	}
	c.stats.MapTasks, c.stats.ReduceTasks = len(c.maps), len(c.reduces)
	return c, nil
}

// absDir creates dir if needed and returns its absolute path. Workers get
// the absolute path so their own working directory does not matter.
func absDir(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return filepath.Abs(dir)
}

func newJobID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// Start begins accepting worker connections.
func (c *Coordinator) Start() error {
	if c.cfg.Network == "unix" {
		if err := removeStaleSocket(c.cfg.Address); err != nil {
			return err
		}
	}
	ln, err := net.Listen(c.cfg.Network, c.cfg.Address)
	if err != nil {
		return err
	}
	srv := rpc.NewServer() // not rpc.DefaultServer, so tests can run several coordinators
	if err := srv.RegisterName(protocol.ServiceName, &service{c}); err != nil {
		ln.Close()
		return err
	}

	c.mu.Lock()
	c.ln = ln
	c.started = c.now()
	c.mu.Unlock()
	c.log.Printf("job %s: app=%s maps=%d reduces=%d timeout=%v listening on %s %s",
		c.jobID, c.cfg.App, len(c.maps), len(c.reduces), c.cfg.TaskTimeout, c.cfg.Network, ln.Addr())

	c.serving.Add(1)
	go func() {
		defer c.serving.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // listener closed
			}
			c.mu.Lock()
			if c.closed {
				// Close already ran; it could not have seen this conn.
				c.mu.Unlock()
				conn.Close()
				continue
			}
			c.conns[conn] = struct{}{}
			c.mu.Unlock()
			c.serving.Add(1)
			go func() {
				defer c.serving.Done()
				srv.ServeConn(conn)
				c.mu.Lock()
				delete(c.conns, conn)
				c.mu.Unlock()
			}()
		}
	}()
	return nil
}

// removeStaleSocket deletes a socket file left by a coordinator that died
// without cleaning up, but refuses to steal the address from a live one.
func removeStaleSocket(path string) error {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil
	}
	if conn, err := net.DialTimeout("unix", path, time.Second); err == nil {
		conn.Close()
		return fmt.Errorf("another coordinator is already listening on %s", path)
	}
	return os.Remove(path)
}

// Addr returns the listening address (useful with "tcp" and port 0).
func (c *Coordinator) Addr() net.Addr {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ln == nil {
		return nil
	}
	return c.ln.Addr()
}

// JobDir returns the absolute job directory.
func (c *Coordinator) JobDir() string { return c.cfg.Dir }

// Done is closed once every reduce task has committed its output.
func (c *Coordinator) Done() <-chan struct{} { return c.done }

// Stats returns a snapshot of the job counters.
func (c *Coordinator) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

// Run starts the coordinator if needed, waits for the job to finish (or ctx
// to be cancelled), keeps telling workers to exit for ExitLinger, and closes.
func (c *Coordinator) Run(ctx context.Context) error {
	c.mu.Lock()
	started := c.ln != nil
	c.mu.Unlock()
	if !started {
		if err := c.Start(); err != nil {
			return err
		}
	}
	defer c.Close()
	select {
	case <-c.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	s := c.Stats()
	c.log.Printf("job %s done: map phase %v, reduce phase %v", c.jobID, s.MapPhase, s.ReducePhase)
	select {
	case <-time.After(c.cfg.ExitLinger):
	case <-ctx.Done():
	}
	return nil
}

// Close stops serving and drops worker connections, so workers still
// connected observe an unreachable coordinator and exit.
func (c *Coordinator) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		ln := c.ln
		c.closed = true
		for conn := range c.conns {
			conn.Close()
		}
		c.mu.Unlock()
		if ln != nil {
			ln.Close()
			c.serving.Wait()
			if c.cfg.Network == "unix" {
				os.Remove(c.cfg.Address)
			}
		}
	})
	return nil
}

// service exposes only the RPC methods; keeping them off Coordinator
// prevents net/rpc from considering every exported Coordinator method.
type service struct{ c *Coordinator }

func (s *service) RequestTask(args *protocol.RequestTaskArgs, reply *protocol.Task) error {
	*reply = s.c.requestTask(args.WorkerID)
	return nil
}

func (s *service) ReportTask(args *protocol.ReportArgs, reply *protocol.ReportReply) error {
	*reply = s.c.reportTask(args)
	return nil
}

// requestTask assigns the next idle task of the current phase.
func (c *Coordinator) requestTask(worker string) protocol.Task {
	c.mu.Lock()
	defer c.mu.Unlock()

	var tasks []*task
	switch c.phase {
	case mapPhase:
		tasks = c.maps
	case reducePhase:
		// Reduce cannot start earlier: a reducer needs its partition from
		// every map task, and any map task might still emit to it.
		tasks = c.reduces
	case donePhase:
		return protocol.Task{Kind: protocol.KindExit, JobID: c.jobID}
	}

	now := c.now()
	c.expire(tasks, now)
	for _, t := range tasks {
		if t.state == idle {
			return c.assign(t, worker, now)
		}
	}
	return protocol.Task{Kind: protocol.KindWait, JobID: c.jobID, RetryAfter: c.cfg.PollInterval}
}

// expire returns attempts that have run past their deadline to idle.
//
// The coordinator cannot distinguish a crashed worker from a slow one or
// from a network partition; the timeout treats all three as failures
// (paper §3.3, "Worker Failure"). Expiry is checked lazily when a worker
// asks for work, because that is the only moment the result matters.
func (c *Coordinator) expire(tasks []*task, now time.Time) {
	for _, t := range tasks {
		if t.state == inProgress && now.After(t.deadline) {
			t.state = idle
			c.stats.TimedOut++
			c.log.Printf("%s task %d attempt %d timed out after %v; reassigning",
				t.kind, t.index, t.current, c.cfg.TaskTimeout)
		}
	}
}

func (c *Coordinator) assign(t *task, worker string, now time.Time) protocol.Task {
	id := c.nextAttempt
	c.nextAttempt++
	t.state = inProgress
	t.current = id
	t.deadline = now.Add(c.cfg.TaskTimeout)
	t.attempts++
	c.attempts[id] = t

	reply := protocol.Task{
		Kind:        t.kind,
		JobID:       c.jobID,
		AttemptID:   id,
		Index:       t.index,
		App:         c.cfg.App,
		Dir:         c.cfg.Dir,
		NMap:        len(c.maps),
		NReduce:     len(c.reduces),
		UseCombiner: !c.cfg.DisableCombiner,
	}
	if t.kind == protocol.KindMap {
		c.stats.MapAttempts++
		reply.Split = t.split
	} else {
		c.stats.ReduceAttempts++
		reply.MapAttempts = make([]uint64, len(c.maps))
		for i, m := range c.maps {
			reply.MapAttempts[i] = m.committed
		}
	}
	c.log.Printf("assign %s task %d attempt %d to %s", t.kind, t.index, id, worker)
	return reply
}

// reportTask applies a worker's report. The rules, in order:
//
//  1. Reports from another job, or for attempts never issued, are ignored.
//  2. Once a task is completed, every later report for it is ignored. This
//     covers duplicates and stragglers finishing after a replacement did.
//  3. A success from any issued attempt completes the task, even if that
//     attempt had already timed out and been superseded: its files were
//     committed atomically under attempt-specific names (map) or under the
//     final name with identical deterministic content (reduce), so its
//     output is as good as anyone's, and accepting it finishes sooner. This
//     "first finisher wins" rule is also what makes backup tasks (§3.6) safe.
//  4. A failure only matters if it comes from the current attempt; a stale
//     attempt's failure says nothing about the attempt now running.
func (c *Coordinator) reportTask(r *protocol.ReportArgs) protocol.ReportReply {
	c.mu.Lock()
	defer c.mu.Unlock()

	ignore := func(reason string) protocol.ReportReply {
		c.stats.IgnoredReports++
		c.log.Printf("ignoring report from %s for %s task %d attempt %d: %s",
			r.WorkerID, r.Kind, r.Index, r.AttemptID, reason)
		return protocol.ReportReply{Accepted: false, Reason: reason}
	}

	if r.JobID != c.jobID {
		return ignore("unknown job " + r.JobID)
	}
	t, ok := c.attempts[r.AttemptID]
	if !ok || t.kind != r.Kind || t.index != r.Index {
		return ignore("unknown attempt")
	}
	if t.state == completed {
		return ignore(fmt.Sprintf("task already completed by attempt %d", t.committed))
	}

	if !r.OK {
		c.stats.FailedReports++
		if t.state == inProgress && t.current == r.AttemptID {
			t.state = idle
			c.log.Printf("%s task %d attempt %d failed: %s; reassigning", t.kind, t.index, r.AttemptID, r.Error)
			return protocol.ReportReply{Accepted: true}
		}
		return ignore("failure from superseded attempt: " + r.Error)
	}

	t.state = completed
	t.committed = r.AttemptID
	if r.AttemptID != t.current {
		c.log.Printf("%s task %d completed by earlier attempt %d (attempt %d still running)",
			t.kind, t.index, r.AttemptID, t.current)
	}
	c.addStats(t.kind, r.Stats)
	c.advance()
	return protocol.ReportReply{Accepted: true}
}

func (c *Coordinator) addStats(kind protocol.Kind, s protocol.TaskStats) {
	if kind == protocol.KindMap {
		c.stats.MapInputBytes += s.InputBytes
		c.stats.EmittedPairs += s.EmittedPairs
		c.stats.IntermediatePairs += s.WrittenPairs
		c.stats.IntermediateBytes += s.WrittenBytes
	} else {
		c.stats.OutputRecords += s.OutputRecords
		c.stats.OutputBytes += s.WrittenBytes
	}
}

// advance moves to the next phase once every task of the current one is done.
func (c *Coordinator) advance() {
	switch c.phase {
	case mapPhase:
		if allCompleted(c.maps) {
			c.phase = reducePhase
			c.mapsDone = c.now()
			c.stats.MapPhase = c.mapsDone.Sub(c.started)
			c.log.Printf("all %d map tasks complete; starting reduce phase", len(c.maps))
		}
	case reducePhase:
		if allCompleted(c.reduces) {
			c.phase = donePhase
			c.stats.ReducePhase = c.now().Sub(c.mapsDone)
			c.log.Printf("all %d reduce tasks complete", len(c.reduces))
			close(c.done)
		}
	}
}

func allCompleted(tasks []*task) bool {
	for _, t := range tasks {
		if t.state != completed {
			return false
		}
	}
	return true
}
