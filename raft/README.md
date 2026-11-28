# Raft, a replicated key/value store, and a sharded key/value store

This is a Go module, standard library only, that implements the distributed-systems labs
in the style of MIT 6.5840, written from scratch:

1. **Raft** ([`raft/`](raft)): the consensus algorithm from Ongaro and Ousterhout, *In
   Search of an Understandable Consensus Algorithm (Extended Version)*, local copy at
   [`../Papers/raft-extended.pdf`](../Papers/raft-extended.pdf). It covers leader
   election, log replication, persistence, fast log backtracking, and log compaction
   with InstallSnapshot.
2. **kvraft** ([`kvraft/`](kvraft)): a linearizable, fault-tolerant key/value service
   (Get/Put/Append) on Raft, with exactly-once semantics for retried requests and
   snapshots.
3. **shardctrler + shardkv** ([`shardctrler/`](shardctrler), [`shardkv/`](shardkv)):
   a sharded store. A Raft-replicated configuration service assigns shards to replica
   groups, and groups hand shards to each other when the configuration changes. The
   handoff carries the data and its duplicate-detection state, and handed-off copies
   are garbage collected.

Supporting packages, also written for this module:

- [`labnet/`](labnet): an in-process simulated RPC network. It can partition the
  network, drop and delay messages, reorder replies by seconds, and crash servers. It
  also provides the `Persister` that stands in for disk.
- [`linearizability/`](linearizability): a linearizability checker using the
  Wing–Gong/Lowe search, with per-key partitioning and memoization. The kvraft and
  shardkv tests run every recorded client history through it.
- [`rsm/`](rsm): the "replicated state machine" glue that kvraft, shardctrler and
  shardkv share. It submits an operation to Raft, waits for it to be applied, detects a
  lost leadership, and triggers snapshots.

Size: about 3,900 lines of non-test Go (about 900 of them comment lines) and 5,500 lines
of tests, which make up 101 test functions.

## Contents

- [Architecture](#architecture)
- [Raft: how Figure 2 maps to the code](#raft-how-figure-2-maps-to-the-code)
- [Tricky cases and how they are handled](#tricky-cases-and-how-they-are-handled)
- [kvraft: linearizability and exactly-once](#kvraft-linearizability-and-exactly-once)
- [Sharded store: configuration and shard migration](#sharded-store-configuration-and-shard-migration)
- [The linearizability checker](#the-linearizability-checker)
- [The simulated network](#the-simulated-network)
- [Tests](#tests)
- [Measured results](#measured-results)
- [Build and run](#build-and-run)
- [Design decisions](#design-decisions)
- [Limitations](#limitations)

## Architecture

```mermaid
flowchart TB
    subgraph clients [Clients]
        KC[kvraft.Clerk]
        SC[shardkv.Clerk]
    end

    subgraph services [Services: rsm.StateMachine implementations]
        KV[kvraft.KVServer<br/>data + per-client dedup table]
        CTRL[shardctrler.ShardCtrler<br/>numbered configs + dedup table]
        SKV[shardkv.ShardKV<br/>per-shard data + dedup,<br/>shard states, migration loops]
    end

    RSM[rsm.RSM<br/>Submit / wait for apply / snapshot trigger]
    RAFT[raft.Raft<br/>election, replication, persistence, snapshots]
    NET[labnet.Network + Persister<br/>simulated RPC, faults, stable storage]

    KC -- Get/PutAppend --> KV
    SC -- Query --> CTRL
    SC -- Get/PutAppend --> SKV
    SKV -- Query --> CTRL
    SKV -- PullShards / DeleteShards --> SKV
    KV --> RSM
    CTRL --> RSM
    SKV --> RSM
    RSM -- Start / applyCh / Snapshot --> RAFT
    RAFT -- RequestVote / AppendEntries / InstallSnapshot --> NET
```

Every replica of every service has the same structure. An RPC handler calls
`rsm.Submit(op)`, which calls `raft.Start(op)` and waits. Raft replicates the entry,
and once it is committed every replica's `rsm` applier passes it to the state
machine's `DoOp`. The handler that proposed it gets `DoOp`'s result back. Replicas
that nobody is waiting on still apply every entry, in log order, and that keeps them
identical.

### Package layout

```
raft/                       module github.com/MouryaReddy5/Distributed_Systems/raft (go 1.23.12)
  Makefile                  vet / test / race / unit / stress targets
  scripts/stress.sh         run a package's suite N times, P in parallel, count failures
  labnet/                   simulated network (network.go) and Persister (persister.go)
  raft/                     Raft
    raft.go                 state, Make/Start/GetState/Kill, timers, persistence
    log.go                  log with snapshot offset: all index translation lives here
    election.go             RequestVote
    replication.go          AppendEntries, per-peer replicators, commit rule
    snapshot.go             Snapshot, InstallSnapshot
    apply.go                the applier goroutine (sole writer of applyCh)
    config_test.go          test harness with continuous safety checks
    raft_test.go            end-to-end tests (3A-3D)
    unit_test.go            deterministic tests of individual rules
  rsm/                      replicated-state-machine layer shared by the services
  kvraft/                   key/value service, clerk, harness, tests
  linearizability/          checker (checker.go) and models (models.go)
  shardctrler/              configuration service; rebalance.go is the shard assignment
  shardkv/                  sharded store; migration.go is the shard handoff protocol
```

## Raft: how Figure 2 maps to the code

Line numbers refer to the files as committed.

| Figure 2 rule | Where |
|---|---|
| Persistent state `currentTerm`, `votedFor`, `log[]`, saved before replying to RPCs | `raft.go` fields; `persist()` raft.go:308; called before every reply that changed them, e.g. election.go:49, replication.go:49 |
| All servers: if RPC request or response has term T > currentTerm, adopt T and become follower | `stepDownIfNewer` raft.go:251, called in all three handlers and both reply handlers |
| All servers: apply committed entries in order (`lastApplied < commitIndex`) | `applier` apply.go:12 |
| Followers: start an election if the election timeout passes without AppendEntries from the current leader or a granted vote | `ticker` raft.go:276; timer reset only at replication.go:45, election.go:43, election.go:60, snapshot.go:54 |
| Candidates: increment term, vote for self, reset the timer, send RequestVote; win with a majority; step down on AppendEntries from a new leader | `startElection` election.go:55; stale-reply guard in the vote callback; replication.go:44 (`rf.role = follower`) |
| Leaders: heartbeats on election and periodically | `becomeLeader` raft.go:261, `broadcastHeartbeat` replication.go:134 |
| Leaders: send entries from `nextIndex`; on success update `nextIndex`/`matchIndex`; on log mismatch decrement `nextIndex` and retry | `sendTo` replication.go:178, `handleAppendEntriesReply` replication.go:227 (with the fast-backtracking variant, below) |
| Leaders: commit N if a majority has `matchIndex ≥ N` **and `log[N].term == currentTerm`** | `advanceCommitIndex` replication.go:285; the term test is at replication.go:290 |
| RequestVote receiver 1–2, including the "at least as up-to-date" check (§5.4.1) | election.go:18–51; `upToDate` at election.go:37 |
| AppendEntries receiver 1–5 | replication.go:29–117; the rules are labelled in comments |
| InstallSnapshot receiver (Figure 13) | snapshot.go:45 |

### Fast log backtracking

Figure 2 has the leader back up `nextIndex` one entry per rejected AppendEntries. That
costs one round trip per divergent entry. Following the suggestion at the end of §5.3,
a rejection carries three extra fields:

- `XTerm`: the term of the follower's conflicting entry at `prevLogIndex`, or -1 if its
  log is too short.
- `XIndex`: the first index of `XTerm` in the follower's log.
- `XLen`: the index to try next when the log is too short.

The leader then skips a whole term per round trip (replication.go:253–273). If it has
entries of `XTerm`, it resumes after its last one, because by Log Matching the logs
agree up to there. If it has none, it resumes at `XIndex`. `TestBackup3B` (50
divergent entries on each side, twice) and the table-driven `TestLeaderBacktracking` /
`TestAppendEntriesConflictInfo` exercise this.

## Tricky cases and how they are handled

**Figure 8 (committing entries from earlier terms).** A leader only counts replicas
for entries of its *own* term (replication.go:290). An older entry can sit on a
majority and still be overwritten by a leader elected without it (the paper's
Figure 8). Such an entry becomes committed only indirectly, when an entry of the
current term after it commits. `TestCommitRuleFigure8` builds that exact situation and
checks that `commitIndex` does not move until a current-term entry is on a majority.
`TestFigure83C` and `TestFigure8Unreliable3C` crash or partition leaders 1,000 times
each while the harness compares every applied command across peers.

**Stale and reordered RPC replies.** The lock is released during every RPC, and the
network may reorder replies by seconds, so any reply can be arbitrarily old. Every
reply handler first checks that it is still leader (or candidate) *in the term the
request was sent in* (election.go:91, replication.go:232, snapshot.go:93). Within a
term, `matchIndex` only grows: a late, shorter success cannot lower it. A rejection is
ignored if `nextIndex` has moved since the request was sent (replication.go:253).
`TestLeaderBacktracking` checks both properties directly.

**Not truncating on a matching prefix.** A delayed AppendEntries can carry entries the
follower already has. The follower truncates only at the first entry whose *term
differs*, never just because the RPC is shorter than its log. Otherwise it could drop
entries it already acknowledged, which the leader may have counted toward commitment
(replication.go:83–106, `TestAppendEntriesKeepsMatchingSuffix`). A follower also only
commits up to the last entry the current RPC covered, not up to the end of its own log
(rule 5, `TestAppendEntriesCommitBoundedByLastNew`).

**Snapshot and log index translation.** After compaction, absolute index `i` lives at
slice position `i - Base`. All such arithmetic is inside `raftLog` (log.go), and the
protocol code only uses `term(i)`, `entry(i)`, `from(i)`, `lastIndex()` and so on.
`Entries[0]` is a sentinel that holds the snapshot's last included term, so
`term(Base)` still works after compaction. The AppendEntries consistency check needs
this when the leader sends entries that start right after its snapshot. An access to
a compacted index panics with both numbers instead of reading the wrong slot
(`TestLogIndexTranslation`).

**AppendEntries that overlaps a snapshot.** If `prevLogIndex` is below the follower's
snapshot, the follower drops the entries its snapshot already covers and checks
consistency at `Base` (replication.go:60). Those entries are committed, so they must
match. This happens when an old AppendEntries arrives after a newer InstallSnapshot
(`TestAppendEntriesAfterSnapshot`).

**InstallSnapshot ordering.** The follower ignores a snapshot that is not ahead of its
`commitIndex` (snapshot.go:61). Installing it could roll the state machine back. If the
follower's log contains the snapshot's last entry with the same term, it keeps the
entries after it (Figure 13, step 6). The snapshot reaches the service through
`applyCh`, and only the applier goroutine writes to that channel. Before sending any
further command, the applier delivers a pending snapshot (apply.go:17). The service
therefore sees commands and snapshots in log order, and `lastApplied` never moves
backwards.

**Applying without deadlock.** The applier sends on `applyCh` without holding `rf.mu`.
The service may call `Snapshot` (which needs `rf.mu`) while processing a message. If
the applier held the lock while sending, the two would deadlock.

**Persisting before acting.** A vote is saved before the reply that grants it.
Appended entries are saved before the success reply. A candidate's new term and
self-vote are saved before any RequestVote is sent. The persister writes the Raft
state and the snapshot in one `Save`, so a crash never pairs a compacted log with an
older snapshot. Crash tests restart a peer from a *copy* of its persister. Goroutines
of the killed instance can keep writing to the old copy, but the restarted peer never
sees those writes.

## kvraft: linearizability and exactly-once

- **Reads go through the log.** A Get is answered only after its log entry commits
  (kvraft/server.go:56). A leader that answered from local state could have been
  deposed without knowing it and return stale data.
- **Was the committed entry ours?** A handler waits on the index that `Start`
  returned. When an entry is applied at that index, the handler compares the entry's
  term with the term `Start` returned (rsm/rsm.go:231). Only the leader of term T
  creates entries in term T, so the pair (index, term) identifies the entry. If the
  terms differ, a new leader overwrote the slot, and the client gets `ErrWrongLeader`
  and retries.
- **Partitioned leaders.** A leader cut off from the majority never commits and may
  never hear of a newer term. `Submit` polls the Raft term every 30ms and gives up
  after 800ms either way (rsm/rsm.go:147).
- **Duplicate detection.** Each clerk has a random 63-bit ID and numbers its requests
  1, 2, 3, …, with one request outstanding at a time. Every retry reuses the same
  number. The state machine keeps, per client, the highest number it has applied, and
  skips any Put/Append that is not newer (kvraft/server.go:95). The check happens at
  apply time: if a client retried before its first attempt committed, both copies can
  be in the log, and only the apply order decides which one counts.
- **Duplicate detection across snapshots.** The per-client table is part of the
  replicated state. It is included in every snapshot (kvraft/server.go:115) and
  restored with it. Without it, a request applied before a snapshot and retried after
  a restart (or by a follower that caught up via InstallSnapshot) would run twice.
  `TestDuplicateDetectionSurvivesSnapshot` checks this directly, and the
  unreliable+restart+snapshot tests check it end to end through the exactly-once
  append check.
- **Snapshots.** After applying an entry, the replica checks Raft's persisted size. If
  it is at least `maxraftstate` bytes, the replica snapshots its state machine and
  tells Raft to discard the log prefix (rsm/rsm.go:238). `TestSnapshotSize4B` measured
  a maximum Raft state of 942 bytes for `maxraftstate = 1000`, and snapshots of 201
  bytes.

## Sharded store: configuration and shard migration

### Shard controller

The controller keeps a list of numbered configurations (shard → GID, GID →
servers). Join, Leave and Move each append a new configuration. Query returns any
configuration, current or historical. Every operation, Query included, goes through
the controller's own Raft log, with the same duplicate detection as kvraft.

Rebalancing (`rebalance`, shardctrler/rebalance.go:28) gives each of the *n* groups
⌊10/n⌋ shards, and 10 mod *n* groups one more. It moves as few shards as possible:

- The +1 targets go to the groups that currently hold the most shards, with ties broken
  by GID.
- Groups give up only their excess.
- Only excess shards and shards of departed groups are reassigned.

Each controller replica runs `rebalance` independently while applying the same log
entry. The function therefore never depends on Go's randomized map iteration order:
it sorts GIDs first. `TestRebalanceProperties` checks 3,000 random cases (0 to 12
groups, including groups that just left). In each case the result must be balanced
and valid, identical whatever order the GIDs are given in, and move exactly as many
shards as a brute-force optimum. The end-to-end tests also compare the configuration
histories of all replicas.

### Shard states and the migration protocol

Each group keeps, for every shard, a state, the data, and the duplicate table for that
shard's keys:

```mermaid
stateDiagram-v2
    [*] --> NotOwned
    NotOwned --> Serving: config N assigns it to us, previous owner GID 0 (new shard)
    NotOwned --> Pulling: config N assigns it to us, previous owner G
    Pulling --> Confirming: InsertShardsOp (data + dedup table pulled from G)
    Confirming --> Serving: GCDoneOp (G deleted its copy)
    Serving --> Sending: config N assigns it elsewhere (frozen)
    Sending --> NotOwned: DeleteShardsOp (new owner confirmed)
```

`Serving` and `Confirming` accept client operations. A group proposes configuration
N+1 only when every shard is `Serving` or `NotOwned`, which means it processes
configurations one at a time.

```mermaid
sequenceDiagram
    participant C as Shard controller
    participant G1 as Group 1 (old owner)
    participant G2 as Group 2 (new owner)
    G1->>C: Query(N)
    G2->>C: Query(N)
    Note over G1: ConfigOp N via Raft: shard s -> Sending (frozen)
    Note over G2: ConfigOp N via Raft: shard s -> Pulling
    G2->>G1: PullShards(N, [s])
    G1-->>G2: ErrNotReady if G1 is still at N-1, else data + dedup table
    Note over G2: InsertShardsOp via Raft: s -> Confirming (served from now on)
    G2->>G1: DeleteShards(N, [s])
    Note over G1: DeleteShardsOp via Raft: s -> NotOwned, data dropped
    G1-->>G2: OK
    Note over G2: GCDoneOp via Raft: s -> Serving
```

Why this is safe (the argument is also in the comment at the top of
shardkv/migration.go):

- **Ownership is checked at apply time.** Client operations are checked against the
  configuration and shard state when they are *applied* (shardkv/server.go:209), not
  only in the RPC handler. On every replica of the old owner, writes ordered before
  ConfigOp N in the log are applied and writes ordered after it are refused. From
  ConfigOp N's position in the log on, the shard's contents are final.
- **Any replica can serve a pull.** Any replica that has applied ConfigOp N, and not
  yet the matching DeleteShardsOp, holds exactly those final contents. `PullShards`
  can therefore be answered by any such replica, leader or not (shardkv/migration.go:130).
- **The old owner never runs ahead.** It cannot apply configuration N+1 while it still
  has `Sending` shards (shardkv/server.go:254). A puller at configuration N therefore
  finds its source at N, or at N-1 (`ErrNotReady`, retry).
- **Data is never lost.** The old copy is deleted only after the new owner has
  committed InsertShardsOp in its own log, so the data always exists durably in at
  least one group.
- **Every replica makes the same decision.** Every migration log entry carries the
  configuration number it belongs to, and is ignored unless the replica is at that
  configuration and the shard is in the expected state. A duplicated or stale proposal
  therefore has no effect, and all replicas of a group make the same decision about
  it.
- **Duplicate tables move with the shards.** A client whose Put was executed by the
  old owner, but whose reply was lost, retries at the new owner, and the new owner
  recognizes the retry. `TestDuplicateTableMovesWithShard` walks one shard through
  the whole cycle at the state machine level.

**Garbage collection.** `TestChallenge1Delete` moves 30 values of 1,000 bytes (30,000
bytes) through 15 configurations with a snapshot after every log entry. Afterwards it
measured total storage across all 9 servers of 99,504 bytes. The data alone is 90,000
bytes (3 replicas × 30,000), and the test's limit is 108,000. If handed-off shards
were kept, the total would grow with every move.

Shards that do not move keep being served during a reconfiguration
(`TestChallenge2Unaffected`). Shards that have arrived are served while others from
the same configuration are still missing (`TestChallenge2Partial`).

## The linearizability checker

`linearizability.CheckOperationsTimeout(model, history, timeout)` takes operations
with call/return timestamps and decides whether some ordering of them is consistent
with both real time and a sequential model:

- **Search.** It uses Wing and Gong's search in the form described by Lowe (2017) and
  used by Porcupine. The call and return events are kept in one time-ordered doubly
  linked list. The search repeatedly tries to linearize the next pending call. When it
  reaches the return of an operation that is not yet linearized, it backtracks.
- **Memoization.** It caches (set of linearized operations, model state) pairs. A
  branch that reaches a cached pair is pruned.
- **Partitioning.** The model may split the history into independent parts. The KV
  model splits by key, which is valid because linearizability is a local property
  (Herlihy and Wing). The parts are checked in parallel, and one illegal part stops
  the rest.
- **Result.** The result is `Ok`, `Illegal` (with a printout of the failing
  partition), or `Unknown` if the timeout hit first. Tests log `Unknown` instead of
  failing, because a timeout says nothing about correctness.
- **Timestamp ties.** When a call and a return have the same timestamp, the checker
  treats the two operations as overlapping. This is the permissive choice, so clock
  granularity can never cause a false alarm.

The checker is tested against:

- hand-written register and KV histories with known answers;
- a brute-force oracle that enumerates every real-time-respecting order. On 5,000
  random small register histories the checker and the oracle agreed on all of them
  (1,855 linearizable, 3,145 not);
- histories recorded from a mutex-protected map (linearizable by construction), which
  must pass;
- the same histories with one Get result corrupted, which must fail;
- a pathological history, which must return `Unknown` within the timeout.

On the service tests, the checks are fast. The largest history, 17,173 operations over
20 keys (`TestSnapshotRecoverManyClients4B`), took 14ms under `-race`.

## The simulated network

`labnet` runs every server in the test process. RPC arguments and replies always go
through `encoding/gob`, so handlers and callers never share memory, and the byte
counts that tests check are real encoded sizes. Faults:

| Setting | Effect |
|---|---|
| `Enable(end, false)` | link down. With `LongDelays(true)` (Raft tests) a call waits up to 7s before failing, like a real timeout. Without it (service tests) it fails within 100ms, because clerks try servers in turn |
| `Reliable(false)` | 0–27ms delay; 10% of requests dropped before the handler runs; 10% of replies dropped after it ran |
| `LongReordering(true)` | about 2/3 of replies held back 200ms–2.2s |
| `DeleteServer(name)` | crash: calls in progress fail, and a reply produced after the crash is discarded |

A call that returns false means "no reply". The handler may or may not have run, which
is exactly the ambiguity that makes duplicate detection necessary. Byte counts
(`GetTotalBytes`) include request arguments only, not replies.

## Tests

`go test -race ./...` runs 101 test functions. The table says what each group of tests
checks. Every end-to-end Raft test also runs under the harness's continuous checks
(raft/config_test.go):

- **State Machine Safety.** Each applied command is compared with what every other
  peer applied at that index.
- **In-order delivery.** Each command must have index `lastApplied+1`.
- **Election Safety.** A goroutine samples `GetState` on every peer every 3ms and fails
  the test if two peers claim leadership of the same term. Sampling can miss a very
  short-lived violation. It can find bugs but cannot prove their absence.

### Raft (`raft/`)

| Test | What it checks |
|---|---|
| `TestInitialElection3A` | one leader is elected; the term stays stable with no failures |
| `TestReElection3A` | a new leader after the leader is cut off; no leader without a quorum; recovery when the quorum returns |
| `TestManyElections3A` | 7 peers, 10 rounds of 3 random peers cut off; always exactly one leader |
| `TestBasicAgree3B` | commands commit at the expected consecutive indices |
| `TestRPCBytes3B` | each 5,000-byte command is sent to each follower about once (bytes ≤ 3 × payload + 50 KB) |
| `TestFollowerFailure3B`, `TestLeaderFailure3B` | progress with a majority; nothing commits when the leader is alone |
| `TestFailAgree3B` | a reconnected follower catches up |
| `TestFailNoAgree3B` | no commit with 3 of 5 followers gone; agreement resumes after repair |
| `TestConcurrentStarts3B` | concurrent `Start`s all commit |
| `TestRejoin3B` | a partitioned old leader's uncommitted entries are overwritten when it rejoins |
| `TestBackup3B` | fast catch-up over 50-entry divergent logs on both sides (exercises XTerm/XIndex/XLen) |
| `TestCount3B` | ≤ 30 RPCs per election, ≤ 42 RPCs to agree on 12 commands, ≤ 60 RPCs per idle second |
| `TestPersist13C`, `TestPersist23C`, `TestPersist33C` | crash/restart of single peers, all peers, and leader+follower; state comes back from the persister |
| `TestFigure83C` | 1,000 rounds of crashing the leader at random moments (Figure 8 scenario) |
| `TestUnreliableAgree3C` | concurrent agreement on a lossy network |
| `TestFigure8Unreliable3C` | Figure 8 with drops, delays and seconds-long reply reordering |
| `TestReliableChurn3C`, `TestUnreliableChurn3C` | 3 clients submitting while peers are disconnected, crashed and restarted at random; every value a client saw committed is in the final log |
| `TestSnapshotBasic3D` | the log stays under 2,000 bytes with a snapshot every 10 commands |
| `TestSnapshotInstall3D`, `…Unreliable3D`, `…Crash3D`, `…UnCrash3D` | a disconnected or crashed peer catches up via InstallSnapshot (reliable/unreliable network) |
| `TestSnapshotAllCrash3D`, `TestSnapshotInit3D` | all peers restart from snapshot + log; indices continue correctly |
| `unit_test.go` (9 tests) | deterministic checks of single rules: index translation, Figure 8 commit rule, matching-suffix truncation, rule 5 commit bound, conflict fields, leader backtracking and stale replies, AppendEntries overlapping a snapshot, InstallSnapshot suffix retention/ignore, vote rules and vote persistence |

### kvraft (`kvraft/`)

Most tests share one generic test with three rounds of about 5 seconds each. In each
round, clients append to and read their own key, or random keys, with optional
unreliable network, random partitions every ~1s, and crash+restart of all servers at
the end of each round. Each round checks that every client's appends are present
exactly once and in order. With snapshots on, the Raft state must stay ≤ 8 ×
`maxraftstate`. At the end the full history must be linearizable.

| Test | Variant |
|---|---|
| `TestBasic4A`, `TestConcurrent4A`, `TestUnreliable4A` | 1 client / 5 clients / 5 clients on a lossy network |
| `TestUnreliableOneKey4A` | 5 clients append concurrently to one key on a lossy network; exactly-once and per-client order (no linearizability check, see Limitations) |
| `TestOnePartition4A` | progress in the majority partition; no progress in the minority; the minority's requests complete after healing |
| `TestManyPartitions{OneClient,ManyClients}4A` | random partitions |
| `TestPersist{OneClient,Concurrent,ConcurrentUnreliable,Partition,PartitionUnreliable}4A` | crash+restart of all servers each round |
| `TestPersistPartitionUnreliableLinearizable4A` | 15 clients, 7 servers, random keys with Puts; only the linearizability checker can judge the results |
| `TestSpeed4A`, `TestSpeed4B` | 1,000 sequential appends; must average under 33ms per op (one third of a heartbeat interval) |
| `TestSnapshotRPC4B` | a lagging server must catch up through InstallSnapshot at the service level |
| `TestSnapshotSize4B` | Raft state ≤ 8,000 bytes and snapshot ≤ 500 bytes after 800 ops |
| `TestSnapshot{Recover,RecoverManyClients,Unreliable,UnreliableRecover,UnreliableRecoverConcurrentPartition,UnreliableRecoverConcurrentPartitionLinearizable}4B` | the generic test with `maxraftstate = 1000` |
| `TestDuplicateDetectionSurvivesSnapshot` | the duplicate table is in the snapshot; a retry after restore is ignored |

### rsm, shardctrler, shardkv, checker, network

| Test | What it checks |
|---|---|
| `rsm`: `TestSubmitAppliesOnEveryReplica`, `TestFollowerRejectsAtOnce`, `TestPartitionedLeaderGivesUp`, `TestSnapshotsBoundLogAndRestore` | each Submit gets its own result; all replicas apply everything; followers reject at once; a partitioned leader gives up after the timeout; snapshots bound the log and restore after restart |
| `shardctrler`: `TestBasic`, `TestMulti` | join/leave/move/query; historical queries survive replica restarts; concurrent joins/leaves; minimal movement on join and leave; `Query(-1)` never goes backwards for one client; all replicas hold identical configuration histories |
| `shardctrler`: `TestCrash`, `TestUnreliableExactlyOnce` | configurations survive restarts; on a lossy network each Join/Leave creates exactly one configuration |
| `shardctrler`: `TestRebalanceProperties` | 3,000 random cases: balanced, valid, order-independent, and moves exactly the brute-force minimum |
| `shardkv`: `TestStaticShards5A` | with one of two groups down, exactly the keys on the live group's shards are reachable |
| `shardkv`: `TestJoinLeave5B`, `TestSnapshot5B`, `TestMissChange5B` | data follows its shards through joins and leaves; full restart from snapshots; servers that were down during several reconfigurations catch up |
| `shardkv`: `TestConcurrent{1,2,3}_5B` | concurrent appends during joins/leaves and whole-group crash/restart cycles (3: snapshots on, 12s of random cycles); exact final values + linearizability |
| `shardkv`: `TestUnreliable{1,2,3}_5B` | the same on a lossy network; 3 uses random Get/Put/Append on shared keys and relies on the checker |
| `shardkv`: `TestChallenge1Delete` | handed-off shards are garbage collected (storage bound above) |
| `shardkv`: `TestChallenge2Unaffected`, `TestChallenge2Partial` | non-moving shards keep being served; arrived shards are served while others are still missing |
| `shardkv`: `TestDuplicateTableMovesWithShard` | one shard through config change, freeze, pull, insert, retry-as-duplicate, delete, GC, snapshot round trip |
| `linearizability` (6 tests) | see [The linearizability checker](#the-linearizability-checker) |
| `labnet` (11 tests) | delivery and counts; only correctly shaped methods are handlers; disabled ends and deleted servers fail; a crash or restart during a handler drops its reply; about 81% success when unreliable, with some replies lost after the handler ran; gob copy semantics; Cleanup cuts simulated timeouts short; Persister copies are isolated |

## Measured results

### Stress runs

Concurrency bugs often show up only under particular timings, so each test package was run many times with `scripts/stress.sh`. The machine was a MacBook (Apple M5, 10 cores). It was also running unrelated ML training jobs, so timings are pessimistic and the scheduling was noisy, which is good for shaking out races.

| Package | Runs | Failed | Mode | Wall time |
|---|---|---|---|---|
| whole module | 1 | 0 | `go test -race -p 2 ./...` | 484 s |
| `labnet` | 30 | 0 | 1 at a time | 10 s |
| `linearizability` | 30 | 0 | 1 at a time | 9 s |
| `rsm` | 30 | 0 | 1 at a time | 80 s |
| `shardctrler` | 30 | 0 | 1 at a time | 121 s |
| `raft` | 20 | 0 | 3 in parallel | 2,584 s |
| `raft` | 5 | 0 | `-race`, 2 in parallel | 1,115 s |
| `kvraft` | 20 | 0 | 3 in parallel | 2,646 s |
| `kvraft` | 5 | 0 | `-race`, 2 in parallel | 1,158 s |
| `shardkv`, before the `NoOp` fix | 20 | **2** | 3 in parallel | 2,085 s |
| `shardkv`, after the fix | 20 | 0 | 3 in parallel | 670 s |
| `shardkv` `TestConcurrent3_5B` only, after the fix | 50 | 0 | 3 in parallel | 273 s |
| `shardkv`, after the fix | 5 | 0 | `-race`, 2 in parallel | 292 s |

**What failed.** Both `shardkv` failures before the fix were the same hang: `TestConcurrent3_5B` stopped making progress and hit the 30-minute test timeout. The cause I found and the fix are described under "No no-op entry in Raft itself; shardkv adds one" in the design notes. Before the fix the hang happened in 2 of 20 full runs. After it there were 0 failures in 70 runs that include that test (20 full + 50 targeted). If the old rate of 1 in 10 still held, 70 clean runs would happen by chance with probability 0.9^70 ≈ 0.06%.

### Other numbers from the test logs

- **Latency:** 1,000 sequential appends from one client (`TestSpeed4A`/`4B`, without `-race`) took 69 µs to 1.5 ms per operation, median 451 µs, over 40 measurements. An operation commits as soon as the leader's replicators reach a majority; it does not wait for the next heartbeat.
- **Linearizability checking:** the largest histories, about 63,000 operations on a single key, were checked in 4–7 s.

## Build and run

You need Go 1.23 or newer. No third-party modules are used. Commands are run from
this `raft/` directory. If `go` is not on your `PATH`, pass it to make with
`make GO=/path/to/go …`.

```sh
make check                  # go vet + gofmt check
make unit                   # fast tests only (a few seconds)
make race                   # full suite with the race detector (about 20 minutes)
make test                   # full suite without it
go test -race -run 'Figure8' -v ./raft          # one family of tests, verbose
make stress PKG=./raft RUNS=30 PAR=3            # repeat a suite, count failures
make stress-race PKG=./kvraft RUNS=5 PAR=2      # same, with -race
```

`-v` output includes a line per test such as
`... Passed --  29.6s  5 peers  915 RPCs  86785 bytes  50 cmds`: elapsed time, peers,
RPCs sent, request bytes, and the number of log indices committed.

## Design decisions

- **One mutex per Raft peer, never held across an RPC or a channel send.** This is
  simple to reason about. The price is that every reply handler must re-check its term
  and role, and those checks are explicit in the code.
- **One replicator goroutine per peer, plus periodic heartbeats.** `Start` wakes the
  replicators, so a command is sent at once rather than at the next heartbeat. Each
  replicator keeps at most one RPC in flight, so commands that arrive meanwhile are
  batched into the next RPC. Heartbeats carry any missing entries too, so they double
  as the retry path. A replicator stuck on a slow or partitioned peer therefore never
  holds up the others. `TestCount3B` measures the batching.
- **Timing.** Heartbeats every 100ms (at most 10/s). Election timeouts are random in
  [300ms, 600ms). The ticker polls every 10ms instead of using resettable timers.
- **No no-op entry in Raft itself; shardkv adds one.** Raft does not append a no-op on
  election, so the log indices the Raft tests expect stay exact. kvraft and shardctrler
  don't need one: every client request goes through the log, so a fresh entry always
  arrives and commits the earlier terms' entries. shardkv did need one. The stress test
  found a hang (`TestConcurrent3_5B`, 1 run in 20). In the goroutine dump every server
  was alive and every client was retrying. The code allows this sequence, which fits
  the dump, though I did not reproduce it deterministically:
  - A whole group restarted while its applied state had a shard still `Pulling`, but
    its log already held the `InsertShardsOp` that finished the pull.
  - The old owner had since deleted its copy, so `PullShards` returned `ErrNotReady`.
  - Client requests for the shard were refused before reaching the log, and config
    polling waited for the migration to end.
  - So nothing was ever proposed, and the inherited entry never committed (Figure 8 rule).

  Now each new shardkv leader commits a `NoOp` in its own term (`commitNoOp` in
  `shardkv/migration.go`), as the Raft paper's §8 recommends.
- **Reads through the log** (see kvraft). This is simple and obviously linearizable,
  at the cost of one replication round trip per Get.
- **A shared `rsm` layer.** The three services implement only
  `DoOp`/`Snapshot`/`Restore`. Matching a committed entry to the waiting handler,
  timeouts, snapshot triggering and stale-snapshot handling are written and tested
  once.
- **Pull-based shard migration with explicit GC acknowledgement.** The new owner pulls
  and then tells the old owner to delete. Shards are grouped per source group, and
  source groups are contacted in parallel, which is what makes partial serving
  possible.
- **Per-shard duplicate tables** in shardkv, so a shard's dedup state moves with its
  data. This is sufficient because each client has one request outstanding and
  numbers requests globally.

## Limitations

- **Raft cluster membership changes** (joint consensus, §6) are not implemented. Each
  group's membership is fixed when it starts. Shard reconfiguration moves *shards*
  between fixed groups.
- **No read optimizations** (leader leases or ReadIndex, §8). Every Get costs a log
  round trip.
- **InstallSnapshot sends the whole snapshot in one RPC.** There is no chunking
  (`offset`/`done` in Figure 13).
- **Persistence is simulated.** The `Persister` is in memory. There is no file I/O,
  no fsync, and no torn writes. Every persist re-encodes the whole log, which is fine
  at this scale but O(log size).
- **Election Safety is checked by sampling**, as described above. The other two
  invariants are checked on every applied message.
- **The linearizability checker is exponential in the worst case.** Many concurrent
  writes to one key with few reads give it little to prune. `TestUnreliableOneKey4A`
  (50 concurrent appends to one key, one read) timed out after 10s, so that test
  checks exactly-once and per-client order directly instead. Every other history the
  tests record was checked in under 20ms.
- **Liveness depends on old owners.** A shard whose previous owner is permanently
  down cannot be migrated, because the data exists only there. The new owner waits
  for it, and the group cannot move to later configurations until it arrives.
  `TestChallenge2Unaffected` shows that other shards keep working meanwhile.
- **Removing every group is not supported.** If a configuration has no groups, all
  shards go to GID 0. The last owner keeps them frozen (`Sending`), because nobody
  pulls them. It then cannot apply later configurations, and a group that joins later
  would start those shards empty. The tests never remove all groups.
- **Clerks are single-threaded.** Each must be used by one goroutine, since duplicate
  detection assumes one outstanding request per client ID. Client IDs are random
  63-bit numbers, and collisions are assumed not to happen.
- **Tests are timing-dependent.** Like the 6.5840 suites, many tests assume
  operations finish within seconds. On a heavily overloaded machine a correct
  implementation can still fail a timing bound. The stress results above show how
  often that happened here.
- **Everything has run in one process on one machine,** over a simulated network.
  There is no real RPC transport, no security, and no deployment tooling.

## References

- Diego Ongaro and John Ousterhout. *In Search of an Understandable Consensus
  Algorithm (Extended Version).* 2014. [`../Papers/raft-extended.pdf`](../Papers/raft-extended.pdf), from
  [raft.github.io](https://raft.github.io/raft.pdf).
- Maurice Herlihy and Jeannette Wing. *Linearizability: A Correctness Condition for
  Concurrent Objects.* TOPLAS 1990.
- Gavin Lowe. *Testing for linearizability.* Concurrency and Computation: Practice and
  Experience, 2017.
- MIT 6.5840 (Distributed Systems) lab descriptions, which the test scenarios follow.
