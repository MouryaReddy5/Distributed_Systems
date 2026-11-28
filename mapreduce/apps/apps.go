// Package apps defines the interface a MapReduce application implements and
// a registry of named applications that are compiled into the worker binary.
//
// The paper's model (§2.2) is:
//
//	map    (k1, v1)       -> list(k2, v2)
//	reduce (k2, list(v2)) -> list(v2)
//
// Here k1 is an input document name, v1 its contents, and k2/v2 are strings.
//
// Why a registry instead of Go plugins? Go's plugin package requires the
// plugin and the host to be built with exactly the same toolchain and
// dependency versions, and it is poorly supported on macOS. Compiling every
// application into the worker and selecting one by name keeps the worker a
// single static binary while still letting the coordinator choose the job.
package apps

import (
	"fmt"
	"sort"
	"sync"
)

// Emit is how a Map function hands an intermediate key/value pair to the
// framework (the paper's EmitIntermediate). Using a callback instead of
// returning a slice lets the framework partition pairs as they are produced.
type Emit func(key, value string)

// App is a MapReduce application.
type App interface {
	// Map is called once per input split. name identifies the document the
	// split came from; contents is the split's text (always whole lines).
	Map(name, contents string, emit Emit)

	// Reduce is called once per distinct intermediate key with every value
	// emitted for that key, and returns the value written to the output.
	Reduce(key string, values []string) string
}

// Combiner is optionally implemented by an App whose reduce operation is
// associative and commutative (paper §4.3). The framework then
// runs Combine on each map task's output before writing it, so the data sent
// to reducers contains one pair per key per map task instead of one pair per
// occurrence. Combine's output must be a valid input value for Reduce.
type Combiner interface {
	Combine(key string, values []string) string
}

// TaskKind tells a TaskAware app which phase a task belongs to.
type TaskKind string

const (
	MapTask    TaskKind = "map"
	ReduceTask TaskKind = "reduce"
)

// TaskInfo describes the task attempt a worker is about to run.
type TaskInfo struct {
	Kind    TaskKind
	Index   int
	Attempt uint64
}

// TaskAware is optionally implemented by apps that want to know when a new
// task attempt starts. Ordinary apps do not need it; the fault-injection app
// uses it to decide, once per attempt, whether that attempt should misbehave.
type TaskAware interface {
	BeginTask(info TaskInfo)
}

// Factory creates a fresh App instance. Each worker creates its own instance,
// so apps with per-worker state (such as the fault injector) stay isolated.
type Factory func() App

var (
	mu       sync.RWMutex
	registry = map[string]Factory{}
)

// Register makes an app available under name. It panics on duplicates
// because that is always a programming error discovered at startup.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := registry[name]; dup {
		panic(fmt.Sprintf("apps: Register called twice for %q", name))
	}
	registry[name] = f
}

// Lookup returns a new instance of the named app.
func Lookup(name string) (App, error) {
	mu.RLock()
	f, ok := registry[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown app %q (registered: %v)", name, Names())
	}
	return f(), nil
}

// Names lists registered apps in sorted order.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	names := make([]string, 0, len(registry))
	for n := range registry {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func init() {
	Register("wordcount", func() App { return WordCount{} })
	Register("invindex", func() App { return InvertedIndex{} })
	Register("faulty", func() App { return NewFaulty(DefaultFaultConfig()) })
}
