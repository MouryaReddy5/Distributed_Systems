package apps

import (
	"math/rand/v2"
	"os"
	"sync"
	"time"
)

// FaultConfig controls how often the Faulty app misbehaves.
type FaultConfig struct {
	CrashProb float64       // chance that an attempt kills the worker process
	HangProb  float64       // chance that an attempt stalls for HangFor
	HangFor   time.Duration // long enough to exceed the coordinator's timeout in tests
	// MaxReduceCalls bounds how many Reduce calls a faulty reduce attempt
	// makes before crashing or hanging. Failing part-way through a reduce
	// leaves a partially written temporary output file behind, which is
	// exactly the situation atomic rename has to protect against.
	MaxReduceCalls int
}

// DefaultFaultConfig is what the registered "faulty" app uses. With six in
// ten attempts misbehaving, a job of a dozen tasks is all but certain to see
// several crashes and hangs, yet each task still succeeds after a few tries.
func DefaultFaultConfig() FaultConfig {
	return FaultConfig{CrashProb: 0.4, HangProb: 0.2, HangFor: 3 * time.Second, MaxReduceCalls: 200}
}

// CrashExitCode is the status a Faulty worker exits with, so tests can tell
// injected crashes apart from real failures.
const CrashExitCode = 42

type faultMode int

const (
	behave faultMode = iota
	crash
	hang
)

// Faulty computes exactly what WordCount computes, but when run by a worker
// it randomly kills the process (os.Exit, no deferred cleanup, like a machine
// losing power) or stalls (like a slow or partitioned machine) in the middle
// of a task. Faults are armed only by BeginTask, which only the worker calls,
// so the sequential reference can run Faulty and get WordCount's output.
type Faulty struct {
	WordCount
	cfg FaultConfig

	mu        sync.Mutex
	mode      faultMode
	countdown int // reduce calls left before the fault fires
}

// NewFaulty returns a Faulty app with the given configuration.
func NewFaulty(cfg FaultConfig) *Faulty { return &Faulty{cfg: cfg} }

// BeginTask decides, once per attempt, whether this attempt will misbehave.
func (f *Faulty) BeginTask(info TaskInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := rand.Float64()
	switch {
	case r < f.cfg.CrashProb:
		f.mode = crash
	case r < f.cfg.CrashProb+f.cfg.HangProb:
		f.mode = hang
	default:
		f.mode = behave
	}
	f.countdown = 0
	if info.Kind == ReduceTask && f.cfg.MaxReduceCalls > 0 {
		f.countdown = rand.IntN(f.cfg.MaxReduceCalls)
	}
}

// fire triggers the armed fault, if any. A hang fires once and then the
// attempt carries on normally, so the coordinator later receives a late
// completion report from it.
func (f *Faulty) fire() {
	f.mu.Lock()
	mode := f.mode
	if mode == hang {
		f.mode = behave
	}
	f.mu.Unlock()
	switch mode {
	case crash:
		os.Exit(CrashExitCode)
	case hang:
		time.Sleep(f.cfg.HangFor)
	}
}

// Map fires the fault (if armed) halfway through emitting.
func (f *Faulty) Map(name, contents string, emit Emit) {
	words := Words(contents)
	for i, w := range words {
		if i == len(words)/2 {
			f.fire()
		}
		emit(w, "1")
	}
	if len(words) == 0 {
		f.fire()
	}
}

// Reduce fires the fault (if armed) after a random number of calls.
func (f *Faulty) Reduce(key string, values []string) string {
	f.mu.Lock()
	due := f.countdown == 0
	if f.countdown > 0 {
		f.countdown--
	}
	f.mu.Unlock()
	if due {
		f.fire()
	}
	return f.WordCount.Reduce(key, values)
}
