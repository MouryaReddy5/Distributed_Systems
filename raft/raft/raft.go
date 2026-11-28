// Package raft implements the Raft consensus protocol as specified in
// Figure 2 of Ongaro and Ousterhout, "In Search of an Understandable
// Consensus Algorithm (Extended Version)", including log compaction with
// InstallSnapshot (§7) and the fast log-backtracking optimisation sketched
// at the end of §5.3.
//
// A service (for example a key/value server) creates one Raft peer per
// replica with Make, proposes commands with Start, and receives every
// committed command, in log order, as an ApplyMsg on the channel it passed
// to Make. Raft never interprets commands.
//
// # Concurrency
//
// Each peer has one mutex, rf.mu, which guards all of its state. It is never
// held while sending an RPC or while sending on applyCh: an RPC can take
// seconds to fail, and the service reading applyCh may call back into Raft
// (Snapshot, Start), so holding the lock across either would stall or
// deadlock the peer. Every piece of code that reacquires the lock after an
// RPC therefore re-checks that the term and role it based the RPC on are
// still current before acting on the reply.
//
// Background goroutines per peer:
//
//   - ticker: starts elections when the election timer expires, and sends
//     heartbeats while leader.
//   - one replicator per other peer: sends AppendEntries / InstallSnapshot
//     as soon as there is something new to send to that peer.
//   - applier: the only goroutine that writes to applyCh, which is what
//     guarantees in-order delivery.
//
// # Files
//
//	raft.go         state, Make/Start/GetState/Kill, roles, timers, persistence
//	log.go          the log with its snapshot offset (index translation)
//	election.go     RequestVote (Figure 2, §5.2, §5.4.1)
//	replication.go  AppendEntries, replicators, commitment (§5.3, §5.4.2)
//	snapshot.go     Snapshot and InstallSnapshot (§7)
//	apply.go        the applier goroutine
package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

// Timing. The tests require a new leader within a few seconds of a failure
// and at most ~10 heartbeats per second per peer (to keep RPC counts
// bounded), so heartbeats go out every 100ms and election timeouts are
// drawn from [300ms, 600ms). The spread is wide enough that two candidates
// rarely time out together (split votes, §5.2), and the minimum is
// comfortably above a heartbeat interval plus the simulated network's 27ms
// of jitter, so a healthy leader is not deposed by an unlucky delay.
const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 600 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

// ApplyMsg is what Raft sends on applyCh. Exactly one of CommandValid and
// SnapshotValid is set.
//
// Commands arrive with CommandIndex = 1, 2, 3, ... with no gaps, except that
// a snapshot message may jump the sequence forward: after a snapshot with
// SnapshotIndex = s, the next command has index s+1. A service must install
// the snapshot and then continue from there.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int
	// CommandTerm is the term of the entry. Services use it to notice that
	// the entry at an index they were waiting on was written by a different
	// leader than the one they asked.
	CommandTerm int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type role int

const (
	follower role = iota
	candidate
	leader
)

// Raft is one peer.
type Raft struct {
	mu        sync.Mutex
	peers     []*labnet.ClientEnd // peers[me] is unused
	persister *labnet.Persister
	me        int
	dead      atomic.Bool
	killCh    chan struct{} // closed by Kill; unblocks the applier
	killOnce  sync.Once

	// Persistent state on all servers (Figure 2). Saved by persist() before
	// this peer replies to an RPC or sends one that depends on it.
	currentTerm int
	votedFor    int // candidate voted for in currentTerm, or -1
	log         raftLog
	snapshot    []byte // state machine snapshot covering log.Base

	// Volatile state on all servers.
	commitIndex int // highest index known to be committed
	lastApplied int // highest index delivered on applyCh (owned by the applier)
	role        role
	// electionDeadline is when a follower or candidate gives up waiting for
	// a leader and starts an election.
	electionDeadline time.Time
	// pendingSnapshot is set when InstallSnapshot replaced the log with a
	// snapshot that the service has not been given yet. The applier delivers
	// it before any further command so that delivery order stays intact.
	pendingSnapshot bool

	// Volatile state on leaders, reinitialised after each election.
	nextIndex     []int // next log index to send to each peer
	matchIndex    []int // highest index known to be replicated on each peer
	lastHeartbeat time.Time

	applyCh   chan ApplyMsg
	applyCond *sync.Cond // signalled when commitIndex grows or a snapshot is pending

	// replicateCond[p] wakes the replicator for peer p; kick[p] says why.
	replicateCond []*sync.Cond
	kick          []bool
}

// Make creates a Raft peer. peers holds an RPC end for every peer in the
// cluster (including this one, at index me; it is never called). The peer
// resumes from whatever persister holds, so a crashed peer is restarted by
// calling Make again with a copy of its old persister. Committed commands
// and snapshots are delivered on applyCh. Make returns quickly; all work
// happens in background goroutines.
//
// On restart the peer does not resend its snapshot on applyCh: the service
// is expected to read persister.ReadSnapshot() itself before calling Make.
func Make(peers []*labnet.ClientEnd, me int, persister *labnet.Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:         peers,
		persister:     persister,
		me:            me,
		killCh:        make(chan struct{}),
		votedFor:      -1,
		log:           newLog(),
		role:          follower,
		nextIndex:     make([]int, len(peers)),
		matchIndex:    make([]int, len(peers)),
		applyCh:       applyCh,
		replicateCond: make([]*sync.Cond, len(peers)),
		kick:          make([]bool, len(peers)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	for i := range peers {
		rf.replicateCond[i] = sync.NewCond(&rf.mu)
	}

	rf.readPersist(persister.ReadRaftState())
	rf.snapshot = persister.ReadSnapshot()
	// Everything in the snapshot is committed and already reflected in the
	// service's state (the service loads the snapshot before calling Make).
	rf.commitIndex = rf.log.Base
	rf.lastApplied = rf.log.Base
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	for p := range peers {
		if p != me {
			go rf.replicator(p)
		}
	}
	return rf
}

// GetState returns the current term and whether this peer believes it is
// the leader. A peer can believe it is leader after it has been deposed
// (for example while partitioned); callers must not treat this as proof.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == leader
}

// Start proposes cmd for the log. If this peer is not the leader it returns
// false and does nothing. Otherwise it appends cmd to its own log and
// returns at once with the index the command will have if it is ever
// committed, and the current term. There is no guarantee it will commit: the
// leader may lose leadership before replicating it, in which case another
// command may end up at that index. Services detect this by comparing the
// command (or its term) that is eventually applied at index.
func (rf *Raft) Start(cmd any) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	rf.log.append(LogEntry{Term: rf.currentTerm, Command: cmd})
	rf.persist()
	index = rf.log.lastIndex()
	rf.matchIndex[rf.me] = index
	rf.kickReplicators()
	rf.advanceCommitIndex() // a one-peer cluster commits immediately
	return index, rf.currentTerm, true
}

// Kill stops the peer. Its goroutines exit soon afterwards; RPC handlers
// that are already running may still finish, but the test network discards
// their replies. A killed peer must not be used again.
func (rf *Raft) Kill() {
	rf.dead.Store(true)
	rf.killOnce.Do(func() { close(rf.killCh) })
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	for _, c := range rf.replicateCond {
		c.Broadcast()
	}
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool { return rf.dead.Load() }

// --- roles and timers --------------------------------------------------

func randomElectionTimeout() time.Duration {
	return ElectionTimeoutMin + time.Duration(rand.Int63n(int64(ElectionTimeoutMax-ElectionTimeoutMin)))
}

// resetElectionTimer is called only on the three events Figure 2 lists:
// receiving AppendEntries (or InstallSnapshot) from the current leader,
// granting a vote, and starting an election. Resetting it on other events,
// such as any RPC with a higher term, can let a peer with a stale log keep
// delaying the peers that could actually win.
func (rf *Raft) resetElectionTimer() {
	rf.electionDeadline = time.Now().Add(randomElectionTimeout())
}

// stepDownIfNewer handles the rule "if RPC request or response contains
// term T > currentTerm: set currentTerm = T, convert to follower". It
// returns true if the term changed, in which case the caller must persist.
func (rf *Raft) stepDownIfNewer(term int) bool {
	if term <= rf.currentTerm {
		return false
	}
	rf.currentTerm = term
	rf.votedFor = -1
	rf.role = follower
	return true
}

func (rf *Raft) becomeLeader() {
	rf.role = leader
	last := rf.log.lastIndex()
	for p := range rf.peers {
		rf.nextIndex[p] = last + 1 // optimistic; backed off on rejection
		rf.matchIndex[p] = 0       // nothing is known to be replicated yet
	}
	rf.matchIndex[rf.me] = last
	// Announce leadership at once so that other peers stop their elections.
	rf.lastHeartbeat = time.Now()
	rf.broadcastHeartbeat()
}

// ticker drives elections and heartbeats. Polling every 10ms is simpler than
// juggling resettable timers, and its cost is negligible.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		now := time.Now()
		switch {
		case rf.role == leader:
			if now.Sub(rf.lastHeartbeat) >= HeartbeatInterval {
				rf.lastHeartbeat = now
				rf.broadcastHeartbeat()
			}
		case now.After(rf.electionDeadline):
			rf.startElection()
		}
		rf.mu.Unlock()
		time.Sleep(tickInterval)
	}
}

// --- persistence ---------------------------------------------------------

// persistentState is the on-"disk" form of Figure 2's persistent state. The
// log includes its sentinel, so the snapshot's lastIncludedIndex/Term are
// saved together with the entries that follow them.
type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         raftLog
}

// persist saves the persistent state together with the current snapshot.
// Save writes both in one step, so a crash can never pair a compacted log
// with an older snapshot.
func (rf *Raft) persist() {
	var buf bytes.Buffer
	ps := persistentState{CurrentTerm: rf.currentTerm, VotedFor: rf.votedFor, Log: rf.log}
	if err := gob.NewEncoder(&buf).Encode(ps); err != nil {
		panic(fmt.Sprintf("raft: cannot encode state: %v", err))
	}
	rf.persister.Save(buf.Bytes(), rf.snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return // fresh peer
	}
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		panic(fmt.Sprintf("raft: cannot decode persisted state: %v", err))
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.log = ps.Log
}
