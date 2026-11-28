# Distributed Systems

This repository holds two projects, both written from scratch in Go using only the
standard library:

| Part | Directory | What it is |
|---|---|---|
| MapReduce | [`mapreduce/`](mapreduce) | A MapReduce framework after Dean and Ghemawat (OSDI 2004): a coordinator, crash-tolerant workers, atomic output commits. Described in the rest of this file. |
| Raft and replicated key/value stores | [`raft/`](raft) | Raft consensus (leader election, log replication, persistence, snapshots) after Ongaro and Ousterhout; a linearizable, fault-tolerant key/value service on top of it; and a sharded key/value store with a replicated configuration service and shard migration between replica groups. Includes a simulated RPC network and a linearizability checker. See [`raft/README.md`](raft/README.md). |

The papers both projects follow are in [`Papers/`](Papers).

---

# Distributed Systems: MapReduce in Go

A MapReduce framework written from scratch in Go (standard library only). It follows
the design in Dean and Ghemawat, *MapReduce: Simplified Data Processing on Large
Clusters* (OSDI 2004), a copy of which is in [`Papers/mapreduce-osdi04.pdf`](Papers/mapreduce-osdi04.pdf).

One coordinator process hands out map and reduce tasks over `net/rpc`. Any number of
worker processes pull tasks, run the user's Map and Reduce functions, and commit their
output files atomically. Tasks whose workers crash or stall are detected with timeouts
and re-executed. Late or duplicate reports from those workers are recognised by attempt
ID and ignored, so the output is the same as a single sequential run would produce.

- **Applications:** word count (with a combiner), inverted index, and a fault-injection
  app that makes workers exit or hang mid-task.
- **Tests:** the distributed output is compared with a sequential reference
  implementation. The fault-tolerance tests use real worker processes that crash. The
  whole suite passes under `go test -race`.
- **Code:** about 1,900 lines of non-test Go (roughly a quarter of them comments) and
  1,100 lines of tests. The comments explain *why* each mechanism exists.

## Contents

- [Architecture](#architecture)
- [Task state machine](#task-state-machine)
- [Fault tolerance and how it maps to the paper](#fault-tolerance-and-how-it-maps-to-the-paper)
- [The combiner](#the-combiner)
- [Repository layout](#repository-layout)
- [Build, run, test](#build-run-test)
- [Observed test results](#observed-test-results)
- [Design decisions](#design-decisions)
- [Limitations](#limitations)

## Architecture

```mermaid
flowchart LR
    subgraph Inputs [Input files]
        I1[data/harbor.txt]
        I2[data/library.txt]
        I3[...]
    end

    C[Coordinator<br/>task table, timeouts,<br/>attempt IDs]

    subgraph Workers [Workers]
        W1[Worker 1]
        W2[Worker 2]
        W3[Worker 3]
    end

    subgraph JobDir [Job directory]
        M["mr-intermediate/<br/>mr-{map}-{reduce}-a{attempt}.jsonl"]
        O["mr-out-0 … mr-out-(R-1)"]
    end

    W1 & W2 & W3 -- "RequestTask / ReportTask<br/>(net/rpc over Unix socket or TCP)" --> C
    Inputs -- map tasks read splits --> Workers
    Workers -- "map: R files per attempt<br/>(temp file + rename)" --> M
    M -- "reduce r reads bucket r<br/>of every committed map attempt" --> Workers
    Workers -- "reduce: temp file + rename" --> O
```

A job runs like this (the steps match §3.1 of the paper):

1. **Split.** The coordinator divides the inputs into M splits. By default each file is
   one split. With `-split-bytes N`, files are cut into byte ranges of at most N bytes.
   A split owns every line that *starts* inside its range, so each line goes to exactly
   one map task (§4.4).
2. **Pull scheduling.** Idle workers call `Coordinator.RequestTask`. Each call returns a
   map task, a reduce task, `Wait` (nothing can be assigned yet), or `Exit` (the job is
   done).
3. **Map.** The worker reads its split and calls `Map(name, contents, emit)`. Each
   emitted pair goes into bucket `fnv32a(key) mod R` (§4.1). If the app has a combiner,
   the worker runs it on each bucket (§4.3). Each bucket is then written as JSON lines
   to `mr-<m>-<r>-a<attempt>.jsonl`.
4. **Barrier.** No reduce task is handed out until every map task has completed,
   because any map task could still emit a key for any partition.
5. **Reduce.** Reduce task `r` is told which attempt of each map task is authoritative.
   It reads bucket `r` from each of those attempts, sorts by key, calls `Reduce` once per
   key, and commits `mr-out-<r>`. Each output file is sorted by key (§4.2).
6. **Finish.** Once every reduce task has reported success, the coordinator answers
   `Exit` to any worker that asks for a task, waits a short linger period (default 1s),
   and shuts down. A worker that cannot reach the coordinator after having talked to it
   assumes the job is over and exits cleanly.

## Task state machine

The coordinator keeps one record per task (§3.2): its state, the latest attempt ID,
that attempt's deadline, and the attempt whose output was committed.

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> InProgress: assigned (new attempt ID, deadline)
    InProgress --> Idle: deadline passed (worker presumed dead)
    InProgress --> Idle: failure report from the current attempt
    InProgress --> Completed: first success from any issued attempt
    Idle --> Completed: late success from a timed-out attempt
    Completed --> Completed: every later report ignored
```

The job has three phases: `map` → `reduce` → `done`. The coordinator moves to the next
phase when every task in the current one is `Completed`.

Rules for handling reports (from `coordinator.reportTask`):

| Report | Action |
|---|---|
| Wrong job ID (a worker left over from an earlier run) | ignored |
| Attempt ID never issued, or kind/index don't match it | ignored |
| Task already `Completed` (a duplicate, or a straggler finishing after its replacement) | ignored |
| Success from any issued attempt of an unfinished task | **accepted**; that attempt becomes the committed one |
| Failure from the current attempt | task goes back to `Idle` straight away |
| Failure from a superseded attempt | ignored; the newer attempt keeps running |

## Fault tolerance and how it maps to the paper

| Mechanism | Paper | Where in the code |
|---|---|---|
| A task not reported done within the timeout (default 10s, `-timeout`) is reassigned | §3.3 *Worker Failure* | `coordinator.expire` |
| Each output is written to a private temp file, fsynced, then `rename(2)`d into place | §3.3 *Semantics in the Presence of Failures*, §4.5 | `shuffle.AtomicFile` |
| Completion messages for already-completed tasks are ignored | §3.3 | `coordinator.reportTask` |
| Reducers read only the map attempt the coordinator recorded as committed | §3.2, §3.3 | `protocol.Task.MapAttempts`, `shuffle.IntermediatePath` |
| Duplicate executions are safe if Map and Reduce are deterministic | §3.3 | the crash test checks this |
| A panic in user code becomes a failure report, not a dead worker | (related to §4.6) | `worker.runAttempt` |

**Why atomic rename?** A worker can die at any instant, including half-way through
writing `mr-out-2`. If it wrote to the final name directly, the crash would leave a
truncated file that looks like real output. Two attempts writing the same name could
also interleave their bytes. Writing to `.mr-out-2.tmp-XXXX` and renaming means readers
see either no file or one complete file from a single attempt. The temp name starts
with a dot, so an `mr-out-*` glob never matches a partial file. The crash test logs how
many such partial files dead attempts left behind (between 0 and 4 per run in the runs
observed). None of them ever showed up as output.

**Why attempt IDs?** When the coordinator times a task out, it cannot tell whether the
worker crashed or is just slow. If it is slow, there are now two live executions of the
same task. Each assignment gets a job-wide unique attempt ID, and the worker returns
that ID in its report. This lets the coordinator:

- discard failure reports from superseded attempts,
- discard duplicate successes,
- tell reducers exactly whose map output to read. Map output file names include the
  attempt ID, so a straggler can never overwrite the files a reducer was told to read.

A random job ID is checked on every report as well. It stops a worker left over from an
earlier run on the same socket from completing tasks in a new job.

**First finisher wins.** A success from an attempt that has already timed out is still
accepted if the task is not yet complete. Its files were committed atomically under its
own name (map) or with the same content as any other attempt (deterministic reduce), so
its output is as good as anyone's. The coordinator logs this when it happens, e.g.
`map task 1 completed by earlier attempt 8 (attempt 13 still running)`. The same rule
would make backup tasks (§3.6) safe, but they are not implemented (see
[Limitations](#limitations)).

**Differences from the paper's environment.**

- The paper's master pings workers. Here workers pull tasks and the coordinator relies
  only on per-task deadlines. A crashed worker is detected when its task's deadline
  passes.
- The paper re-executes *completed* map tasks when a worker fails, because their output
  lived on that worker's local disk. All processes here share one file system, so
  completed map output survives a worker crash and is not re-executed.
- If the coordinator fails, the job is lost, which matches the paper's implementation:
  "our current implementation aborts the MapReduce computation if the master fails"
  (§3.3).

## The combiner

Word frequencies follow a Zipf distribution, so every map task emits thousands of
`(the, 1)` pairs, and all of them would be shuffled to a single reducer. If an app
implements the optional `Combiner` interface and its reduce operation is associative and
commutative, the worker sorts and groups each bucket inside the map task. It then
replaces each key's values with a single `Combine` result before writing the
intermediate file (§4.3). Word count uses its `Reduce` (summing) as the combiner. The
reducer then adds partial sums instead of ones, and gets the same total.

Measured in `TestCombinerShrinksShuffle`, on the six sample files plus three generated
files of 2,000 lines of Zipf-distributed text each (9 map tasks, R = 4):

| | intermediate pairs | intermediate bytes |
|---|---:|---:|
| `-no-combiner` | 64,588 | 1,397,506 |
| with combiner | 4,234 | 98,708 (7.1%) |

The final output is identical in both runs; the test checks both against the
sequential reference. On the small sample data alone (`make demo`), the combiner cuts
1,364 emitted pairs to 798 shuffled pairs. The saving is smaller there because each
sample document is short.

## Repository layout

```
Papers/mapreduce-osdi04.pdf      the paper this project follows
mapreduce/
  go.mod                         module github.com/MouryaReddy5/Distributed_Systems/mapreduce (go 1.23.12)
  Makefile                       build / test / vet / demo targets
  scripts/demo.sh                coordinator + 3 workers on data/, diffed against sequential
  apps/                          App, Combiner and TaskAware interfaces; app registry
    wordcount.go                 word count with combiner (paper §2.1)
    invindex.go                  inverted index: word -> "N doc1,doc2,..." (paper §2.3)
    faulty.go                    word count that randomly os.Exit()s or hangs mid-task
  coordinator/                   scheduling, task state machine, timeouts, RPC server
  worker/                        task loop, map (partition/combine/write), reduce (read/sort/group/write)
  sequential/                    single-process reference implementation
  internal/protocol/             RPC message types; net/rpc client with timeouts and reconnect
  internal/shuffle/              partitioning, file naming, JSON-lines encoding, atomic files
  internal/input/                input splitting on line boundaries
  integration/                   end-to-end tests (in-process and multi-process)
  cmd/coordinator, cmd/worker, cmd/sequential   command-line programs
  data/                          six short original texts used by the demo and tests
```

Applications are compiled into the worker binary and chosen by name, instead of being
loaded as Go plugins. The coordinator picks the app (`-app`), and every worker
already contains all registered apps.

## Build, run, test

You need Go 1.23 or newer. No third-party modules are used. Every command below was
run on macOS (Apple Silicon) with go1.23.12, from the `mapreduce/` directory. If `go`
is not on your `PATH`, pass its location to make with `make GO=/path/to/go …`.

```sh
cd mapreduce

go vet ./...                 # static checks
gofmt -l .                   # prints nothing when formatting is clean
go test -race ./...          # full test suite with the race detector (about 20 s here)

make demo                    # word count: coordinator + 3 workers, diffed against sequential
make demo-invindex           # same, inverted index
make demo-tcp                # same as demo, over TCP 127.0.0.1:7777
make demo-faulty             # workers randomly crash/hang; a shell loop restarts them
make clean                   # remove bin/ and out/
```

Output of `make demo` and `make demo-faulty` from one run (the fault counts change from
run to run because faults are random):

```
coordinator summary:
  map tasks 6 (attempts 6), reduce tasks 3 (attempts 3), timed out 0, failed 0, ignored reports 0
  map input 7216 bytes; map emitted 1364 pairs; shuffled 798 pairs / 17387 bytes; output 531 records
output files: mr-out-0 mr-out-1 mr-out-2
PASS: wordcount output (531 lines) matches the sequential reference

coordinator summary:
  map tasks 6 (attempts 14), reduce tasks 3 (attempts 8), timed out 13, failed 0, ignored reports 2
  map input 7216 bytes; map emitted 1364 pairs; shuffled 798 pairs / 17387 bytes; output 531 records
output files: mr-out-0 mr-out-1 mr-out-2
worker restarts after injected crashes: 11
PASS: faulty output (531 lines) matches the sequential reference
```

To run the processes by hand in separate terminals:

```sh
make build
bin/coordinator -app wordcount -nreduce 3 -dir out/manual data/*.txt
bin/worker            # start as many as you like, in other terminals
bin/worker
bin/sequential -app wordcount -out out/expected.txt data/*.txt
```

Coordinator flags: `-app`, `-nreduce`, `-dir`, `-socket` (default
`/tmp/mapreduce-<uid>.sock`), `-tcp host:port`, `-timeout` (default `10s`),
`-split-bytes`, `-no-combiner`, `-linger`. Worker flags: `-socket`, `-tcp`, `-id`,
`-quiet`. Set `MR_TEST_LOG=1` when running tests to see coordinator and worker logs.

## Observed test results

`go test -race -count=1 ./...` was run three times in a row after the last code change,
and every package passed each time (wall-clock time of the whole command: 19s, 17s, 19s):

| run | apps | coordinator | integration | internal/input | internal/shuffle |
|---|---|---|---|---|---|
| 1 | ok 1.13s | ok 1.38s | ok 17.96s | ok 1.34s | ok 1.10s |
| 2 | ok 1.07s | ok 1.11s | ok 17.24s | ok 1.09s | ok 1.09s |
| 3 | ok 1.07s | ok 1.09s | ok 18.68s | ok 1.06s | ok 1.37s |

During development, the two multi-process fault-tolerance tests were also run 6 times in
a row (`-count=6`), and the whole integration package 5 times (`-count=5`), with no
failures.

What each test checks, with the figures one `-v` run printed:

| Test | What it shows | Observed |
|---|---|---|
| `TestWordCountMatchesSequential` | 4 workers, R=5, input split into 32 KiB map tasks; output equals sequential | 18 map tasks, 2,052 distinct words |
| `TestInvertedIndexMatchesSequential` | 3 workers, R=3; documents de-duplicated across splits of the same file | pass |
| `TestCombinerShrinksShuffle` | identical output with/without combiner; shuffle at least halved | 7.1% of bytes |
| `TestTasksRunInParallel` | map tasks overlap, reduce tasks overlap, no reduce starts before the last map ends, job faster than serial | max 4 concurrent maps, 4 concurrent reduces; 1.11s vs. ≥2.4s serial |
| `TestCrashedAndHungWorkersDoNotCorruptOutput` | 4 worker **processes** running `faulty` (40% of attempts `os.Exit`, 20% hang 3s), timeout 1s, dead workers restarted; output equals sequential, both when the job finishes and after the hung workers wake, report late and exit | 5 crashes, 9 timed-out attempts, 4 ignored reports, 11 map / 8 reduce attempts for 6 / 4 tasks |
| `TestNoProcessExitsBeforeOutputIsComplete` | coordinator + 3 workers as separate processes, random task delays; when the *first* process exits the output is already complete and correct; all exit with status 0 | pass |
| `TestWorkerGivesUpWithoutCoordinator` | a worker with no coordinator returns an error after its connect timeout | pass |
| `TestWorkerExitsWhenCoordinatorDisappears` | a worker whose coordinator vanishes mid-job exits cleanly | pass |
| `TestLateAndDuplicateReports` | fake clock: timeouts reassign with new IDs; stale failure ignored; late, duplicate and forged reports ignored; "first finisher wins"; reducers get the committed attempts; stats counted once | pass |
| `TestFailureReportReassignsImmediately`, `TestReduceWaitsForAllMaps`, `TestDuplicateReportOverRPC` | failure handling, map→reduce barrier, the same rules over a real socket | pass |
| `internal/input`, `internal/shuffle`, `apps` unit tests | every line lands in exactly one split for every split size; atomic file never visible before commit; round-trip encoding; app logic | pass |

The fault-tolerance tests run the test binary itself as a worker or coordinator
subprocess (see `integration/helpers_test.go`). The subprocesses are therefore built with
`-race` too, and a race report in a worker (exit status 66) fails the test.

## Design decisions

- **Pull-based RPC.** Workers ask for work, so the coordinator never needs worker
  addresses, and a worker that disappears simply stops asking. There is a `Wait` reply
  (with a retry interval) for the period when maps are still running and reduce cannot
  start.
- **One mutex in the coordinator.** Each RPC does very little work, so a single lock is
  simple and nowhere near a bottleneck at this scale. It also makes every state
  transition easy to reason about.
- **Timeouts are checked lazily** inside `RequestTask`, because that is the only moment
  an expired task matters. Tests swap in a fake clock to make timeout behaviour
  deterministic.
- **`net/rpc` details.** The RPC server uses `rpc.NewServer()` instead of the default
  server, so several coordinators can run in one test process. The client wraps
  `net/rpc` with a per-call timeout and reconnect, because plain `net/rpc` blocks
  forever on a hung server. It also always decodes into a fresh reply value, because
  gob does not send zero-valued fields, so a reused reply struct can keep stale data
  from the previous call.
- **JSON lines** for intermediate data: simple, human-readable, and safe for keys or
  values that contain spaces or newlines. Short field names (`k`, `v`) keep the files
  small.
- **FNV-1a for partitioning**, because it is deterministic across processes. Go's
  built-in map hashing is randomised per process.
- **Every map attempt writes all R files**, even empty ones. A missing file can then be
  treated as an error instead of being mistaken for "no data".
- **Fault injection is armed per attempt** through an optional `TaskAware.BeginTask`
  hook that only the worker calls. When the sequential reference runs `faulty`, it never
  misbehaves and computes plain word count.
- **Sockets live in `/tmp`.** The default Unix socket path is under `/tmp`, not
  `$TMPDIR`, because macOS limits socket paths to 104 bytes and its `$TMPDIR` is already
  long. Tests create short socket directories for the same reason.

## Limitations

These are deliberate simplifications. Several of them match the paper's own stated
limitations.

- **Single coordinator, no checkpointing.** If the coordinator dies, the job is lost and
  must be rerun. This is a single point of failure, as in the paper's implementation
  (§3.3).
- **Shared local file system instead of GFS.** All processes must see the same job
  directory. There is no distributed file system, no data locality (§3.4), and no
  re-execution of completed map tasks after a worker failure (none is needed when the
  storage is shared).
- **No worker heartbeats.** Failure detection is purely per-task deadlines. A crashed
  worker's task is recovered only after its timeout expires.
- **No backup tasks** (§3.6). Stragglers are handled only by the timeout. The "first
  finisher wins" rule would make backup tasks safe to add.
- **In-memory processing.** Map output is buffered in memory until the task ends, and
  reduce sorts in memory. The paper spills map output to disk periodically and uses an
  external sort for large partitions (§3.1).
- **Determinism is assumed.** The output equals a sequential run only for deterministic
  Map/Reduce functions. A late reduce attempt renames identical content over the
  committed file. With non-deterministic functions you get the weaker semantics
  described in §3.3.
- **Garbage is not collected.** Temp files from crashed attempts (`.mr-out-*.tmp-*`) and
  intermediate files from losing attempts stay in the job directory.
- **No security.** The RPC endpoint is unauthenticated. The TCP option is meant for
  localhost or trusted networks only.
- **Scale.** This has been run only on one machine with a few processes and inputs of
  up to about 1 MB, not on a cluster.

## Reference

Jeffrey Dean and Sanjay Ghemawat. *MapReduce: Simplified Data Processing on Large
Clusters.* OSDI 2004. Local copy: [`Papers/mapreduce-osdi04.pdf`](Papers/mapreduce-osdi04.pdf).
