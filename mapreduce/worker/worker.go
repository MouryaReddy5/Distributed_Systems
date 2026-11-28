// Package worker implements a MapReduce worker: it repeatedly asks the
// coordinator for a task, runs it, commits the output files, and reports
// back. A worker holds no state that outlives a task, which is what lets the
// coordinator recover from a worker failure by simply re-running its task.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/input"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/protocol"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/shuffle"
)

// Config configures a worker.
type Config struct {
	Network string // "unix" (default) or "tcp"
	Address string // coordinator socket path or host:port
	ID      string // name used in coordinator logs; defaults to host-pid

	// RPCTimeout bounds each call to the coordinator.
	RPCTimeout time.Duration
	// ConnectTimeout is how long a new worker keeps trying to reach a
	// coordinator that may still be starting up.
	ConnectTimeout time.Duration
	// MaxFailures is how many consecutive failed calls, after the worker has
	// talked to the coordinator at least once, mean the coordinator is gone.
	// The coordinator only shuts down after the job completes, so a worker
	// that loses it treats the job as finished and exits cleanly.
	MaxFailures int

	Logger *log.Logger // nil discards logs
}

const (
	defaultRPCTimeout     = 5 * time.Second
	defaultConnectTimeout = 5 * time.Second
	defaultMaxFailures    = 3
	retryDelay            = 200 * time.Millisecond
)

// ErrNoCoordinator is returned when no coordinator answered within
// ConnectTimeout of startup.
var ErrNoCoordinator = errors.New("coordinator unreachable")

type worker struct {
	cfg    Config
	log    *log.Logger
	client *protocol.Client
	apps   map[string]apps.App
}

// Run executes tasks until the job is done, the coordinator disappears, or
// ctx is cancelled. It returns nil on a clean exit.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Network == "" {
		cfg.Network = "unix"
	}
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = defaultConnectTimeout
	}
	if cfg.MaxFailures <= 0 {
		cfg.MaxFailures = defaultMaxFailures
	}
	w := &worker{
		cfg:    cfg,
		log:    cfg.Logger,
		client: protocol.NewClient(cfg.Network, cfg.Address, cfg.RPCTimeout),
		apps:   make(map[string]apps.App),
	}
	if w.log == nil {
		w.log = log.New(io.Discard, "", 0)
	}
	defer w.client.Close()
	return w.loop(ctx)
}

func (w *worker) loop(ctx context.Context) error {
	connected := false
	failures := 0
	giveUpAt := time.Now().Add(w.cfg.ConnectTimeout)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var t protocol.Task // fresh value per call; see protocol.Client.Call
		err := w.client.Call("RequestTask", &protocol.RequestTaskArgs{WorkerID: w.cfg.ID}, &t)
		if err != nil {
			if !connected {
				if time.Now().After(giveUpAt) {
					return fmt.Errorf("%w at %s %s: %v", ErrNoCoordinator, w.cfg.Network, w.cfg.Address, err)
				}
			} else if failures++; failures >= w.cfg.MaxFailures {
				w.log.Printf("coordinator unreachable (%v); assuming the job is finished", err)
				return nil
			}
			sleep(ctx, retryDelay)
			continue
		}
		connected, failures = true, 0

		switch t.Kind {
		case protocol.KindExit:
			w.log.Printf("job complete; exiting")
			return nil
		case protocol.KindWait:
			sleep(ctx, t.RetryAfter)
		case protocol.KindMap, protocol.KindReduce:
			w.execute(t)
		default:
			w.log.Printf("unexpected task kind %v", t.Kind)
			sleep(ctx, retryDelay)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// execute runs one attempt and reports the outcome.
func (w *worker) execute(t protocol.Task) {
	stats, err := w.runAttempt(t)
	report := &protocol.ReportArgs{
		WorkerID:  w.cfg.ID,
		JobID:     t.JobID,
		AttemptID: t.AttemptID,
		Kind:      t.Kind,
		Index:     t.Index,
		OK:        err == nil,
		Stats:     stats,
	}
	if err != nil {
		report.Error = err.Error()
		w.log.Printf("%s task %d attempt %d failed: %v", t.Kind, t.Index, t.AttemptID, err)
	}
	var reply protocol.ReportReply
	if cerr := w.client.Call("ReportTask", report, &reply); cerr != nil {
		// Nothing to undo: the files are committed (or not) either way, and
		// if the coordinator never hears from us it will time the task out.
		w.log.Printf("report for %s task %d attempt %d not delivered: %v", t.Kind, t.Index, t.AttemptID, cerr)
		return
	}
	if !reply.Accepted {
		w.log.Printf("coordinator ignored report for %s task %d attempt %d: %s", t.Kind, t.Index, t.AttemptID, reply.Reason)
	}
}

// runAttempt converts a panic in application code into a reported failure,
// so one bad record does not take the whole worker down.
func (w *worker) runAttempt(t protocol.Task) (stats protocol.TaskStats, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	app, err := w.app(t.App)
	if err != nil {
		return stats, err
	}
	if ta, ok := app.(apps.TaskAware); ok {
		kind := apps.MapTask
		if t.Kind == protocol.KindReduce {
			kind = apps.ReduceTask
		}
		ta.BeginTask(apps.TaskInfo{Kind: kind, Index: t.Index, Attempt: t.AttemptID})
	}
	if t.Kind == protocol.KindMap {
		return doMap(app, t)
	}
	return doReduce(app, t)
}

func (w *worker) app(name string) (apps.App, error) {
	if a, ok := w.apps[name]; ok {
		return a, nil
	}
	a, err := apps.Lookup(name)
	if err != nil {
		return nil, err
	}
	w.apps[name] = a
	return a, nil
}

// doMap reads the split, runs Map, partitions the pairs into NReduce
// buckets, optionally combines each bucket, and commits one file per bucket.
//
// If writing fails half-way, some buckets may already be committed. That is
// harmless: they carry this attempt's ID in their names, and since this
// attempt reports failure it never becomes the one reducers are told to read.
func doMap(app apps.App, t protocol.Task) (protocol.TaskStats, error) {
	var st protocol.TaskStats
	contents, err := input.Read(t.Split)
	if err != nil {
		return st, err
	}
	st.InputBytes = int64(len(contents))

	buckets := make([][]shuffle.KeyValue, t.NReduce)
	app.Map(t.Split.Name, contents, func(k, v string) {
		p := shuffle.Partition(k, t.NReduce)
		buckets[p] = append(buckets[p], shuffle.KeyValue{Key: k, Value: v})
		st.EmittedPairs++
	})

	combiner, hasCombiner := app.(apps.Combiner)
	for r, kvs := range buckets {
		if hasCombiner && t.UseCombiner {
			kvs = combine(combiner, kvs)
		}
		// Every bucket file is written, even when empty, so a reducer can
		// treat a missing file as an error rather than as "no data".
		n, err := shuffle.WriteKVs(shuffle.IntermediatePath(t.Dir, t.Index, t.AttemptID, r), kvs)
		if err != nil {
			return st, err
		}
		st.WrittenPairs += int64(len(kvs))
		st.WrittenBytes += n
	}
	return st, nil
}

// combine collapses each key's values within one bucket into a single value.
func combine(c apps.Combiner, kvs []shuffle.KeyValue) []shuffle.KeyValue {
	shuffle.SortByKey(kvs)
	var out []shuffle.KeyValue
	shuffle.GroupByKey(kvs, func(k string, vs []string) error {
		out = append(out, shuffle.KeyValue{Key: k, Value: c.Combine(k, vs)})
		return nil
	})
	return out
}

// doReduce gathers partition t.Index from the committed attempt of every map
// task, sorts by key, calls Reduce once per key and commits mr-out-<r>.
func doReduce(app apps.App, t protocol.Task) (protocol.TaskStats, error) {
	var st protocol.TaskStats
	if len(t.MapAttempts) != t.NMap {
		return st, fmt.Errorf("got %d map attempts for %d map tasks", len(t.MapAttempts), t.NMap)
	}
	var kvs []shuffle.KeyValue
	for m, attempt := range t.MapAttempts {
		path := shuffle.IntermediatePath(t.Dir, m, attempt, t.Index)
		if info, err := os.Stat(path); err == nil {
			st.InputBytes += info.Size()
		}
		var err error
		if kvs, err = shuffle.ReadKVs(path, kvs); err != nil {
			return st, err
		}
	}
	// An in-memory sort; the paper falls back to an external sort when the
	// data does not fit in memory (§3.1 step 5), which this does not do.
	shuffle.SortByKey(kvs)

	out, err := shuffle.CreateAtomic(shuffle.OutputPath(t.Dir, t.Index))
	if err != nil {
		return st, err
	}
	// Abort is a no-op after a successful Commit, and on any error or panic
	// it removes the temporary file so nothing partial is left visible.
	defer out.Abort()

	err = shuffle.GroupByKey(kvs, func(k string, vs []string) error {
		_, err := fmt.Fprintf(out, "%s %s\n", k, app.Reduce(k, vs))
		st.OutputRecords++
		return err
	})
	if err != nil {
		return st, err
	}
	st.WrittenBytes = out.Size()
	return st, out.Commit()
}
