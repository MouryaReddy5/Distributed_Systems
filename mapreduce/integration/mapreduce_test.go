package integration

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/coordinator"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/worker"
)

func init() {
	apps.Register("probe", func() apps.App { return &probeApp{} })
	apps.Register("slowcount", func() apps.App { return &slowCount{} })
}

// ---- test-only apps ----

// probe records, across all in-process workers, how many map and reduce
// tasks are executing at the same moment, and when the phases start/end.
var probe struct {
	mu                    sync.Mutex
	activeMaps, maxMaps   int
	activeReds, maxReds   int
	lastMapEnd, firstRed  time.Time
	mapCalls, reduceTasks int
}

const probeWork = 200 * time.Millisecond

// probeApp is word count whose map calls and the first reduce call of each
// reduce task are slowed down, so that concurrency is easy to observe.
type probeApp struct {
	apps.WordCount
	firstReduceCall bool
}

func (p *probeApp) BeginTask(info apps.TaskInfo) { p.firstReduceCall = info.Kind == apps.ReduceTask }

func (p *probeApp) Map(name, contents string, emit apps.Emit) {
	probe.mu.Lock()
	probe.activeMaps++
	probe.mapCalls++
	probe.maxMaps = max(probe.maxMaps, probe.activeMaps)
	probe.mu.Unlock()

	time.Sleep(probeWork)
	p.WordCount.Map(name, contents, emit)

	probe.mu.Lock()
	probe.activeMaps--
	probe.lastMapEnd = time.Now()
	probe.mu.Unlock()
}

func (p *probeApp) Reduce(key string, values []string) string {
	if p.firstReduceCall {
		p.firstReduceCall = false
		probe.mu.Lock()
		probe.activeReds++
		probe.reduceTasks++
		probe.maxReds = max(probe.maxReds, probe.activeReds)
		if probe.firstRed.IsZero() {
			probe.firstRed = time.Now()
		}
		probe.mu.Unlock()

		time.Sleep(probeWork)

		probe.mu.Lock()
		probe.activeReds--
		probe.mu.Unlock()
	}
	return p.WordCount.Reduce(key, values)
}

// slowCount is word count with random delays, so that tasks finish at
// unpredictable times. Used to catch processes that exit too early.
type slowCount struct {
	apps.WordCount
	delayNext bool
}

func (s *slowCount) BeginTask(apps.TaskInfo) { s.delayNext = true }

func (s *slowCount) Map(name, contents string, emit apps.Emit) {
	time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond)
	s.WordCount.Map(name, contents, emit)
}

func (s *slowCount) Reduce(key string, values []string) string {
	if s.delayNext {
		s.delayNext = false
		time.Sleep(time.Duration(rand.IntN(800)) * time.Millisecond)
	}
	return s.WordCount.Reduce(key, values)
}

// ---- correctness ----

func mixedInputs(t *testing.T) []string {
	return append(sampleInputs(t), generateCorpus(t, t.TempDir(), 3, 2000, 1)...)
}

func TestWordCountMatchesSequential(t *testing.T) {
	inputs := mixedInputs(t)
	want := expected(t, "wordcount", inputs)
	dir := t.TempDir()
	c := runInProcess(t, coordinator.Config{
		App: "wordcount", Inputs: inputs, NReduce: 5, Dir: dir,
		SplitBytes: 32 << 10, // cut the generated files into several map tasks
	}, 4)
	compareLines(t, outputs(t, dir, 5), want)
	s := c.Stats()
	t.Logf("%d map tasks, %d reduce tasks, %d distinct words", s.MapTasks, s.ReduceTasks, len(want))
}

func TestInvertedIndexMatchesSequential(t *testing.T) {
	inputs := mixedInputs(t)
	want := expected(t, "invindex", inputs)
	dir := t.TempDir()
	runInProcess(t, coordinator.Config{
		App: "invindex", Inputs: inputs, NReduce: 3, Dir: dir,
		SplitBytes: 32 << 10, // several splits per file: Reduce must de-duplicate documents
	}, 3)
	compareLines(t, outputs(t, dir, 3), want)
}

// The combiner must not change the output, and must shrink the shuffle.
func TestCombinerShrinksShuffle(t *testing.T) {
	inputs := mixedInputs(t)
	want := expected(t, "wordcount", inputs)
	var stats [2]coordinator.Stats
	for i, disable := range []bool{true, false} {
		dir := t.TempDir()
		c := runInProcess(t, coordinator.Config{
			App: "wordcount", Inputs: inputs, NReduce: 4, Dir: dir, DisableCombiner: disable,
		}, 3)
		compareLines(t, outputs(t, dir, 4), want)
		stats[i] = c.Stats()
	}
	without, with := stats[0], stats[1]
	t.Logf("without combiner: %d pairs, %d bytes shuffled", without.IntermediatePairs, without.IntermediateBytes)
	t.Logf("with combiner:    %d pairs, %d bytes shuffled (%.1f%% of bytes)",
		with.IntermediatePairs, with.IntermediateBytes, 100*float64(with.IntermediateBytes)/float64(without.IntermediateBytes))
	if with.EmittedPairs != without.EmittedPairs {
		t.Fatalf("map emitted %d vs %d pairs", with.EmittedPairs, without.EmittedPairs)
	}
	if with.IntermediateBytes*2 > without.IntermediateBytes {
		t.Fatalf("combiner saved too little: %d vs %d bytes", with.IntermediateBytes, without.IntermediateBytes)
	}
}

// ---- parallelism and phase ordering ----

func TestTasksRunInParallel(t *testing.T) {
	probe.mu.Lock()
	probe.activeMaps, probe.maxMaps, probe.activeReds, probe.maxReds = 0, 0, 0, 0
	probe.lastMapEnd, probe.firstRed = time.Time{}, time.Time{}
	probe.mapCalls, probe.reduceTasks = 0, 0
	probe.mu.Unlock()

	inputs := generateCorpus(t, t.TempDir(), 8, 50, 2)
	want := expected(t, "wordcount", inputs)
	dir := t.TempDir()
	start := time.Now()
	runInProcess(t, coordinator.Config{App: "probe", Inputs: inputs, NReduce: 4, Dir: dir}, 4)
	elapsed := time.Since(start)
	compareLines(t, outputs(t, dir, 4), want)

	probe.mu.Lock()
	defer probe.mu.Unlock()
	t.Logf("max concurrent maps %d, max concurrent reduces %d, %d map calls, %d reduce tasks, elapsed %v",
		probe.maxMaps, probe.maxReds, probe.mapCalls, probe.reduceTasks, elapsed.Round(time.Millisecond))
	if probe.maxMaps < 2 {
		t.Errorf("map tasks never overlapped (max %d concurrent)", probe.maxMaps)
	}
	if probe.maxReds < 2 {
		t.Errorf("reduce tasks never overlapped (max %d concurrent)", probe.maxReds)
	}
	if !probe.firstRed.After(probe.lastMapEnd) {
		t.Errorf("a reduce task started at %v, before the last map ended at %v", probe.firstRed, probe.lastMapEnd)
	}
	// 8 maps + 4 reduces of 200ms each would take at least 2.4s serially.
	if serial := 12 * probeWork; elapsed >= serial {
		t.Errorf("job took %v, no faster than running every task serially (%v)", elapsed, serial)
	}
}

// ---- fault tolerance ----

// Workers run the "faulty" app as separate processes that randomly exit
// mid-task or hang past the timeout. A supervisor keeps replacing dead
// workers, like a cluster scheduler would. The output must still match the
// sequential word count exactly.
func TestCrashedAndHungWorkersDoNotCorruptOutput(t *testing.T) {
	inputs := sampleInputs(t)
	want := expected(t, "wordcount", inputs) // faulty computes word count
	dir := t.TempDir()
	sock := socketPath(t)
	c, err := coordinator.New(coordinator.Config{
		App: "faulty", Inputs: inputs, NReduce: 4, Dir: dir,
		TaskTimeout: time.Second, // the faulty app hangs for 3s
		Network:     "unix", Address: sock, Logger: testLogger("coordinator: "),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	const nWorkers = 4
	exited := make(chan *proc, 64)
	running := map[*proc]bool{}
	spawn := func() {
		p := startProc(t, "worker", roleArgs{Socket: sock})
		running[p] = true
		go func() { <-p.done; exited <- p }()
	}
	for i := 0; i < nWorkers; i++ {
		spawn()
	}
	defer func() {
		for p := range running {
			p.kill()
		}
	}()

	crashes := 0
	deadline := time.After(3 * time.Minute)
supervise:
	for {
		select {
		case <-c.Done():
			break supervise
		case p := <-exited:
			delete(running, p)
			switch code := p.exitCode(); code {
			case apps.CrashExitCode:
				crashes++
			default:
				select {
				case <-c.Done():
					// Finished just now; a clean exit is expected.
					break supervise
				default:
				}
				t.Fatalf("worker exited with status %d before the job was done", code)
			}
			spawn()
		case <-deadline:
			t.Fatalf("job did not finish; stats %+v", c.Stats())
		}
	}

	compareLines(t, outputs(t, dir, 4), want)

	// Workers still hanging wake up, finish their stale attempts (renaming
	// identical reduce output over the committed file, or writing map output
	// under their own attempt's names) and report late. The coordinator must
	// ignore those reports and tell the workers to exit; the output must be
	// unchanged afterwards.
	stragglers := time.After(2 * apps.DefaultFaultConfig().HangFor)
	for len(running) > 0 {
		select {
		case p := <-exited:
			delete(running, p)
			if code := p.exitCode(); code != 0 {
				t.Errorf("worker exited with status %d after the job was done", code)
			}
		case <-stragglers:
			t.Fatalf("%d workers did not exit after the job was done", len(running))
		}
	}
	compareLines(t, outputs(t, dir, 4), want)

	s := c.Stats()
	partial, _ := filepath.Glob(filepath.Join(dir, ".mr-out-*"))
	t.Logf("%d injected crashes, %d timed-out attempts, %d ignored reports; map attempts %d/%d tasks, reduce attempts %d/%d tasks; %d partial temp outputs left by dead attempts (never visible as mr-out-*)",
		crashes, s.TimedOut, s.IgnoredReports, s.MapAttempts, s.MapTasks, s.ReduceAttempts, s.ReduceTasks, len(partial))
	if crashes == 0 && s.TimedOut == 0 {
		t.Fatal("no faults were injected; the test proved nothing")
	}
}

// No process may exit before every output file is complete: when the first
// of the coordinator and three workers exits, the output must already be
// correct. Afterwards, every process must exit cleanly.
func TestNoProcessExitsBeforeOutputIsComplete(t *testing.T) {
	inputs := append(sampleInputs(t), generateCorpus(t, t.TempDir(), 2, 500, 3)...)
	want := expected(t, "wordcount", inputs)
	dir := t.TempDir()
	sock := socketPath(t)

	exited := make(chan *proc, 4)
	watch := func(p *proc) *proc { go func() { <-p.done; exited <- p }(); return p }
	procs := []*proc{watch(startProc(t, "coordinator", roleArgs{
		Socket: sock, App: "slowcount", Inputs: inputs, NReduce: 5, Dir: dir,
		Timeout: 10 * time.Second, Linger: 500 * time.Millisecond,
	}))}
	defer func() {
		for _, p := range procs {
			p.kill()
		}
	}()
	waitForSocket(t, sock)
	for i := 0; i < 3; i++ {
		procs = append(procs, watch(startProc(t, "worker", roleArgs{Socket: sock})))
	}

	var first *proc
	select {
	case first = <-exited:
	case <-time.After(2 * time.Minute):
		t.Fatal("no process exited")
	}
	// Check immediately, before anything else can finish writing.
	compareLines(t, outputs(t, dir, 5), want)
	t.Logf("first process to exit was the %s (status %d); output was already complete", first.name, first.exitCode())

	timeout := time.After(30 * time.Second)
	for remaining := len(procs) - 1; remaining > 0; remaining-- {
		select {
		case <-exited:
		case <-timeout:
			t.Fatal("processes did not exit after the job finished")
		}
	}
	for _, p := range procs {
		if code := p.exitCode(); code != 0 {
			t.Errorf("%s exited with status %d", p.name, code)
		}
	}
}

func waitForSocket(t *testing.T, path string) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(path); err == nil {
			return
		}
	}
	t.Fatalf("coordinator socket %s never appeared", path)
}

// ---- worker lifecycle ----

func TestWorkerGivesUpWithoutCoordinator(t *testing.T) {
	err := worker.Run(context.Background(), worker.Config{
		Network: "unix", Address: socketPath(t), ConnectTimeout: 300 * time.Millisecond,
	})
	if !errors.Is(err, worker.ErrNoCoordinator) {
		t.Fatalf("got %v, want ErrNoCoordinator", err)
	}
}

// If the coordinator goes away mid-job, a worker that had been talking to it
// exits cleanly instead of retrying forever.
func TestWorkerExitsWhenCoordinatorDisappears(t *testing.T) {
	sock := socketPath(t)
	c, err := coordinator.New(coordinator.Config{
		App: "slowcount", Inputs: sampleInputs(t), NReduce: 2, Dir: t.TempDir(),
		Network: "unix", Address: sock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- worker.Run(context.Background(), worker.Config{Network: "unix", Address: sock}) }()

	for c.Stats().MapAttempts == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	c.Close()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("worker returned %v, want clean exit", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("worker kept running after the coordinator disappeared")
	}
}
