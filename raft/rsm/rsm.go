// Package rsm turns a deterministic state machine into a replicated one,
// using Raft.
//
// kvraft, shardctrler and shardkv all have the same skeleton: an RPC
// handler proposes an operation to Raft, waits until that operation comes
// back out of applyCh, applies it to local state, and replies with the
// result. Getting this skeleton right has a few traps, so it lives here
// once:
//
//   - The handler must learn whether the entry that committed at "its" index
//     is really its own. A leader can lose leadership after Start, and a
//     new leader can put a different entry at that index. An entry is
//     identified by (index, term): only the leader of term T creates entries
//     with term T, so if the applied entry at index i has the term that
//     Start returned, it is ours. Otherwise the handler answers
//     ErrWrongLeader and the client retries elsewhere.
//   - A handler on a leader that has been partitioned away would wait
//     forever, because its entry never commits and it never hears of a
//     newer term. Handlers therefore poll the Raft term and also give up
//     after a timeout.
//   - Snapshots: after applying an entry, if Raft's persisted state has
//     reached maxraftstate bytes, the state machine is snapshotted and
//     Raft is told to discard the log prefix. A snapshot received from
//     Raft (sent by the leader through InstallSnapshot) replaces the state
//     machine wholesale.
//
// Every server applies every committed operation, in log order, whether or
// not anyone is waiting for it. That is what keeps the replicas identical.
package rsm

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/raft"
)

// StateMachine is the application on top of the log. All three methods are
// called only from the RSM's single apply goroutine, one at a time, so the
// state machine needs no locking of its own unless other goroutines of the
// application also read its state.
type StateMachine interface {
	// DoOp applies one committed operation and returns its result. It must
	// be deterministic: every replica applies the same operations in the
	// same order and must end in the same state.
	DoOp(op any) any
	// Snapshot serialises the whole state, including any duplicate-
	// detection tables (those are state too: losing them in a snapshot
	// would let a retried request execute twice after a restart).
	Snapshot() []byte
	// Restore replaces the state with a snapshot's contents.
	Restore(snapshot []byte)
}

// Err is the outcome of Submit.
type Err string

const (
	OK Err = "OK"
	// ErrWrongLeader means the operation was not (known to be) committed
	// through this server. It may still commit later; clients must retry
	// with duplicate detection.
	ErrWrongLeader Err = "ErrWrongLeader"
)

// SubmitTimeout bounds how long Submit waits for an operation to commit.
// It only matters for a leader that cannot reach a majority and has not
// heard of a newer term; normally the term check returns much sooner.
var SubmitTimeout = 800 * time.Millisecond

const termPollInterval = 30 * time.Millisecond

// RSM is one replica.
type RSM struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	persister    *labnet.Persister
	maxraftstate int // snapshot when Raft state reaches this many bytes; -1 = never
	sm           StateMachine

	lastApplied int
	waiters     map[int]*waiter // log index -> handler waiting for it

	dead atomic.Bool
	done chan struct{}
}

type waiter struct {
	term int // term returned by Start
	ch   chan result
}

type result struct {
	err   Err
	value any
}

// snapshotEnvelope wraps the state machine's snapshot with the log index it
// reflects, so a replica can tell a stale snapshot from a new one.
type snapshotEnvelope struct {
	Index int
	State []byte
}

// MakeRSM starts a replica. It loads the latest snapshot from persister
// into sm before starting Raft. Callers must gob.Register every concrete
// operation type they will Submit.
func MakeRSM(servers []*labnet.ClientEnd, me int, persister *labnet.Persister, maxraftstate int, sm StateMachine) *RSM {
	r := &RSM{
		me:           me,
		applyCh:      make(chan raft.ApplyMsg),
		persister:    persister,
		maxraftstate: maxraftstate,
		sm:           sm,
		waiters:      map[int]*waiter{},
		done:         make(chan struct{}),
	}
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		r.restore(snap)
	}
	r.rf = raft.Make(servers, me, persister, r.applyCh)
	go r.applier()
	return r
}

// Raft returns the underlying Raft peer (the test harness registers it as
// an RPC service).
func (r *RSM) Raft() *raft.Raft { return r.rf }

// Kill stops the replica and its Raft peer.
func (r *RSM) Kill() {
	if r.dead.CompareAndSwap(false, true) {
		close(r.done)
		r.rf.Kill()
	}
}

// Submit proposes op and waits for it to be applied. On OK, value is what
// DoOp returned for it on this replica.
func (r *RSM) Submit(op any) (Err, any) {
	if r.dead.Load() {
		return ErrWrongLeader, nil
	}
	// Hold r.mu across Start and the waiter registration: otherwise the
	// entry could commit and be applied before the waiter exists, and its
	// result would be lost. (Lock order is always r.mu, then Raft's lock.)
	r.mu.Lock()
	index, term, isLeader := r.rf.Start(op)
	if !isLeader {
		r.mu.Unlock()
		return ErrWrongLeader, nil
	}
	w := &waiter{term: term, ch: make(chan result, 1)}
	if old, ok := r.waiters[index]; ok {
		// A handler from an earlier term is waiting on the same index; our
		// newer entry at this index means its entry was overwritten.
		old.ch <- result{err: ErrWrongLeader}
	}
	r.waiters[index] = w
	r.mu.Unlock()

	timeout := time.NewTimer(SubmitTimeout)
	defer timeout.Stop()
	poll := time.NewTicker(termPollInterval)
	defer poll.Stop()
	for {
		select {
		case res := <-w.ch:
			return res.err, res.value
		case <-poll.C:
			if t, leader := r.rf.GetState(); t != term || !leader {
				r.forget(index, w)
				return ErrWrongLeader, nil
			}
		case <-timeout.C:
			r.forget(index, w)
			return ErrWrongLeader, nil
		case <-r.done:
			return ErrWrongLeader, nil
		}
	}
}

func (r *RSM) forget(index int, w *waiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waiters[index] == w {
		delete(r.waiters, index)
	}
}

func (r *RSM) applier() {
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-r.applyCh:
		case <-r.done:
			return
		}
		r.mu.Lock()
		switch {
		case msg.SnapshotValid:
			r.installSnapshot(msg)
		case msg.CommandValid:
			r.apply(msg)
		}
		r.mu.Unlock()
	}
}

// apply is called with r.mu held.
func (r *RSM) apply(msg raft.ApplyMsg) {
	if msg.CommandIndex <= r.lastApplied {
		return // already reflected in a snapshot we installed
	}
	if msg.CommandIndex != r.lastApplied+1 {
		panic(fmt.Sprintf("rsm %d: applied index %d after %d", r.me, msg.CommandIndex, r.lastApplied))
	}
	value := r.sm.DoOp(msg.Command)
	r.lastApplied = msg.CommandIndex

	if w, ok := r.waiters[msg.CommandIndex]; ok {
		delete(r.waiters, msg.CommandIndex)
		if w.term == msg.CommandTerm {
			w.ch <- result{err: OK, value: value}
		} else {
			w.ch <- result{err: ErrWrongLeader}
		}
	}

	if r.maxraftstate >= 0 && r.persister.RaftStateSize() >= r.maxraftstate {
		r.rf.Snapshot(msg.CommandIndex, r.encodeSnapshot())
	}
}

// installSnapshot is called with r.mu held.
func (r *RSM) installSnapshot(msg raft.ApplyMsg) {
	if msg.SnapshotIndex <= r.lastApplied {
		return
	}
	r.restore(msg.Snapshot)
	// Handlers waiting on indexes the snapshot covers cannot learn whether
	// their entry is in it, so they get ErrWrongLeader; their clients retry
	// and duplicate detection makes the retry harmless.
	for index, w := range r.waiters {
		if index <= r.lastApplied {
			w.ch <- result{err: ErrWrongLeader}
			delete(r.waiters, index)
		}
	}
}

func (r *RSM) encodeSnapshot() []byte {
	var buf bytes.Buffer
	env := snapshotEnvelope{Index: r.lastApplied, State: r.sm.Snapshot()}
	if err := gob.NewEncoder(&buf).Encode(env); err != nil {
		panic(fmt.Sprintf("rsm: cannot encode snapshot: %v", err))
	}
	return buf.Bytes()
}

func (r *RSM) restore(snap []byte) {
	var env snapshotEnvelope
	if err := gob.NewDecoder(bytes.NewReader(snap)).Decode(&env); err != nil {
		panic(fmt.Sprintf("rsm: cannot decode snapshot: %v", err))
	}
	r.sm.Restore(env.State)
	r.lastApplied = env.Index
}
