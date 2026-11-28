package raft

// Deterministic unit tests for individual rules. They build a Raft value
// directly (no goroutines, no network) and call handlers and helpers
// synchronously, so each edge case is exercised on purpose rather than by
// luck in the randomized end-to-end tests.

import (
	"sync"
	"testing"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

// newBareRaft returns a peer with the given log terms (index 1..len) and
// no background goroutines.
func newBareRaft(n, me int, terms ...int) *Raft {
	rf := &Raft{
		peers:         make([]*labnet.ClientEnd, n),
		persister:     labnet.MakePersister(),
		me:            me,
		killCh:        make(chan struct{}),
		votedFor:      -1,
		log:           newLog(),
		nextIndex:     make([]int, n),
		matchIndex:    make([]int, n),
		replicateCond: make([]*sync.Cond, n),
		kick:          make([]bool, n),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	for i := range rf.replicateCond {
		rf.replicateCond[i] = sync.NewCond(&rf.mu)
	}
	for i, t := range terms {
		rf.log.append(LogEntry{Term: t, Command: 100 + i + 1})
	}
	if len(terms) > 0 {
		rf.currentTerm = terms[len(terms)-1]
	}
	return rf
}

func termsOf(l raftLog) []int {
	var ts []int
	for i := l.Base + 1; i <= l.lastIndex(); i++ {
		ts = append(ts, l.term(i))
	}
	return ts
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestLogIndexTranslation(t *testing.T) {
	l := newLog()
	for i := 1; i <= 10; i++ {
		l.append(LogEntry{Term: (i + 2) / 3, Command: i}) // terms 1,1,1,2,2,2,3,3,3,4
	}
	if l.lastIndex() != 10 || l.lastTerm() != 4 {
		t.Fatalf("last = (%d,%d), want (10,4)", l.lastIndex(), l.lastTerm())
	}

	l.compactTo(5, l.term(5))
	if l.Base != 5 || l.term(5) != 2 || l.lastIndex() != 10 {
		t.Fatalf("after compactTo(5): base %d term(base) %d last %d", l.Base, l.term(5), l.lastIndex())
	}
	if got := l.entry(6).Command; got != 6 {
		t.Fatalf("entry(6) = %v after compaction, want 6", got)
	}
	if got := l.from(9); len(got) != 2 || got[0].Command != 9 || got[1].Command != 10 {
		t.Fatalf("from(9) = %v", got)
	}
	// firstIndexOfTerm must not walk into the snapshot: index 6 has term 2
	// like 4 and 5, but only 6 is still in the log.
	if got := l.firstIndexOfTerm(6); got != 6 {
		t.Fatalf("firstIndexOfTerm(6) = %d, want 6", got)
	}
	if got := l.firstIndexOfTerm(9); got != 7 {
		t.Fatalf("firstIndexOfTerm(9) = %d, want 7", got)
	}
	if got := l.lastIndexOfTerm(3); got != 9 {
		t.Fatalf("lastIndexOfTerm(3) = %d, want 9", got)
	}
	if got := l.lastIndexOfTerm(1); got != -1 {
		t.Fatalf("lastIndexOfTerm(1) = %d, want -1 (compacted)", got)
	}

	// Compacting past the end leaves only the sentinel.
	l.compactTo(20, 7)
	if l.Base != 20 || l.lastIndex() != 20 || l.lastTerm() != 7 || len(l.Entries) != 1 {
		t.Fatalf("after compactTo(20): %+v", l)
	}

	// The between copy must not alias the log.
	l.append(LogEntry{Term: 7, Command: "a"})
	c := l.from(21)
	c[0].Command = "changed"
	if l.entry(21).Command != "a" {
		t.Fatal("from() returned a slice aliasing the log")
	}

	mustPanic(t, "index inside snapshot", func() { l.term(19) })
	mustPanic(t, "index past end", func() { l.term(22) })
	mustPanic(t, "entry at base", func() { l.entry(20) })
}

func mustPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: expected a panic", what)
		}
	}()
	f()
}

// Figure 8 (§5.4.2): an entry from an earlier term that is on a majority
// must not be committed by counting; once an entry of the current term is
// on a majority, both commit.
func TestCommitRuleFigure8(t *testing.T) {
	// S1 is leader of term 4 with log [1, 2]: entry 2 came from its own
	// earlier reign in term 2.
	rf := newBareRaft(5, 0, 1, 2)
	rf.currentTerm = 4
	rf.role = leader
	rf.commitIndex = 1
	rf.matchIndex = []int{2, 2, 2, 1, 1} // entry 2 on a majority (S1, S2, S3)

	rf.advanceCommitIndex()
	if rf.commitIndex != 1 {
		t.Fatalf("committed old-term entry 2 by counting replicas (commitIndex %d)", rf.commitIndex)
	}

	// A term-4 entry reaches the same majority: now 2 and 3 commit.
	rf.log.append(LogEntry{Term: 4, Command: "x"})
	rf.matchIndex = []int{3, 3, 3, 1, 1}
	rf.advanceCommitIndex()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3", rf.commitIndex)
	}
}

func TestAppendEntriesKeepsMatchingSuffix(t *testing.T) {
	// A follower holds [1,1,1]. A delayed AppendEntries carrying only
	// entry 2 must not truncate entry 3.
	rf := newBareRaft(3, 1, 1, 1, 1)
	args := &AppendEntriesArgs{Term: 1, LeaderID: 0, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []LogEntry{{Term: 1, Command: 102}}, LeaderCommit: 0}
	var reply AppendEntriesReply
	rf.AppendEntries(args, &reply)
	if !reply.Success || rf.log.lastIndex() != 3 {
		t.Fatalf("success=%v lastIndex=%d; want true, 3", reply.Success, rf.log.lastIndex())
	}
}

func TestAppendEntriesCommitBoundedByLastNew(t *testing.T) {
	// Follower has [1,1,2,2] where the term-2 entries are stale. The
	// leader (term 3) has verified only index 2 in this RPC; even though
	// LeaderCommit is 4, the follower may only commit through 2.
	rf := newBareRaft(3, 1, 1, 1, 2, 2)
	rf.currentTerm = 3
	args := &AppendEntriesArgs{Term: 3, LeaderID: 0, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 4}
	var reply AppendEntriesReply
	rf.AppendEntries(args, &reply)
	if !reply.Success || rf.commitIndex != 2 {
		t.Fatalf("success=%v commitIndex=%d; want true, 2", reply.Success, rf.commitIndex)
	}
}

func TestAppendEntriesConflictInfo(t *testing.T) {
	cases := []struct {
		name                string
		follower            []int
		prevIndex, prevTerm int
		wantXTerm, wantXIdx int
		wantXLen            int
	}{
		{"log too short", []int{1, 1}, 5, 3, -1, 0, 3},
		{"conflicting term run", []int{1, 2, 2, 2}, 4, 3, 2, 2, 0},
		{"conflict at first entry", []int{2}, 1, 3, 2, 1, 0},
	}
	for _, c := range cases {
		rf := newBareRaft(3, 1, c.follower...)
		rf.currentTerm = 3
		var reply AppendEntriesReply
		rf.AppendEntries(&AppendEntriesArgs{Term: 3, PrevLogIndex: c.prevIndex, PrevLogTerm: c.prevTerm}, &reply)
		if reply.Success {
			t.Fatalf("%s: unexpected success", c.name)
		}
		if reply.XTerm != c.wantXTerm || (c.wantXTerm != -1 && reply.XIndex != c.wantXIdx) ||
			(c.wantXTerm == -1 && reply.XLen != c.wantXLen) {
			t.Fatalf("%s: got XTerm=%d XIndex=%d XLen=%d", c.name, reply.XTerm, reply.XIndex, reply.XLen)
		}
	}
}

// The leader's use of the conflict information: skip a whole term per
// round trip.
func TestLeaderBacktracking(t *testing.T) {
	// Leader log terms [1,1,1,4,4,5,5,6,6,6] (Figure 7's leader).
	rf := newBareRaft(3, 0, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
	rf.currentTerm = 8
	rf.role = leader
	p := 1

	try := func(prev int, reply AppendEntriesReply) int {
		rf.nextIndex[p] = prev + 1
		reply.Term = 8
		rf.handleAppendEntriesReply(p, &AppendEntriesArgs{Term: 8, PrevLogIndex: prev}, &reply)
		return rf.nextIndex[p]
	}
	// Follower has XTerm 4 too (leader has it): resume after leader's last 4.
	if got := try(9, AppendEntriesReply{XTerm: 4, XIndex: 4}); got != 6 {
		t.Fatalf("XTerm known to leader: nextIndex %d, want 6", got)
	}
	// Follower has term 2 (leader does not): jump to the follower's first 2.
	if got := try(9, AppendEntriesReply{XTerm: 2, XIndex: 2}); got != 2 {
		t.Fatalf("XTerm unknown to leader: nextIndex %d, want 2", got)
	}
	// Follower too short.
	if got := try(9, AppendEntriesReply{XTerm: -1, XLen: 4}); got != 4 {
		t.Fatalf("short follower: nextIndex %d, want 4", got)
	}
	// A stale rejection (nextIndex has moved since) is ignored.
	rf.nextIndex[p] = 7
	reply := AppendEntriesReply{Term: 8, XTerm: -1, XLen: 1}
	rf.handleAppendEntriesReply(p, &AppendEntriesArgs{Term: 8, PrevLogIndex: 9}, &reply)
	if rf.nextIndex[p] != 7 {
		t.Fatalf("stale rejection moved nextIndex to %d", rf.nextIndex[p])
	}
	// A late, shorter success must not lower matchIndex.
	rf.matchIndex[p] = 8
	ok := AppendEntriesReply{Term: 8, Success: true}
	rf.handleAppendEntriesReply(p, &AppendEntriesArgs{Term: 8, PrevLogIndex: 3, Entries: make([]LogEntry, 2)}, &ok)
	if rf.matchIndex[p] != 8 {
		t.Fatalf("late success lowered matchIndex to %d", rf.matchIndex[p])
	}
}

func TestAppendEntriesAfterSnapshot(t *testing.T) {
	// Follower snapshotted through 5; a delayed AppendEntries from before
	// that starts at prev=3. Entries 4 and 5 are inside the snapshot; 6 and
	// 7 are new.
	rf := newBareRaft(3, 1, 1, 1, 1, 1, 1)
	rf.commitIndex = 5
	rf.log.compactTo(5, 1)
	args := &AppendEntriesArgs{Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 7,
		Entries: []LogEntry{{Term: 1, Command: 4}, {Term: 1, Command: 5}, {Term: 1, Command: 6}, {Term: 1, Command: 7}}}
	var reply AppendEntriesReply
	rf.AppendEntries(args, &reply)
	if !reply.Success || rf.log.lastIndex() != 7 || rf.log.entry(6).Command != 6 || rf.commitIndex != 7 {
		t.Fatalf("success=%v last=%d commit=%d", reply.Success, rf.log.lastIndex(), rf.commitIndex)
	}
}

func TestInstallSnapshotKeepsConsistentSuffix(t *testing.T) {
	rf := newBareRaft(3, 1, 1, 1, 2, 2, 2)
	rf.currentTerm = 2
	var reply InstallSnapshotReply
	rf.InstallSnapshot(&InstallSnapshotArgs{Term: 2, LastIncludedIndex: 3, LastIncludedTerm: 2, Data: []byte("s")}, &reply)
	if rf.log.Base != 3 || rf.log.lastIndex() != 5 || !rf.pendingSnapshot || rf.commitIndex != 3 {
		t.Fatalf("base=%d last=%d pending=%v commit=%d", rf.log.Base, rf.log.lastIndex(), rf.pendingSnapshot, rf.commitIndex)
	}
	if !equalInts(termsOf(rf.log), []int{2, 2}) {
		t.Fatalf("kept terms %v, want [2 2]", termsOf(rf.log))
	}

	// A snapshot whose last entry conflicts with ours replaces the log.
	rf2 := newBareRaft(3, 1, 1, 1, 1, 1)
	rf2.currentTerm = 3
	rf2.InstallSnapshot(&InstallSnapshotArgs{Term: 3, LastIncludedIndex: 3, LastIncludedTerm: 3, Data: []byte("s")}, &reply)
	if rf2.log.Base != 3 || rf2.log.lastIndex() != 3 {
		t.Fatalf("conflicting snapshot: base=%d last=%d, want 3,3", rf2.log.Base, rf2.log.lastIndex())
	}

	// A snapshot that covers no more than what is committed is ignored.
	rf3 := newBareRaft(3, 1, 1, 1, 1, 1)
	rf3.commitIndex = 4
	rf3.InstallSnapshot(&InstallSnapshotArgs{Term: 1, LastIncludedIndex: 3, LastIncludedTerm: 1, Data: []byte("s")}, &reply)
	if rf3.log.Base != 0 || rf3.pendingSnapshot {
		t.Fatal("stale snapshot was installed")
	}
}

func TestVoteRules(t *testing.T) {
	rf := newBareRaft(3, 1, 1, 2) // last entry (2, term 2)
	rf.currentTerm = 2
	var r RequestVoteReply

	// Candidate with an older last term is refused even with a longer log.
	rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateID: 0, LastLogIndex: 9, LastLogTerm: 1}, &r)
	if r.VoteGranted {
		t.Fatal("voted for a candidate whose log is less up-to-date")
	}
	if rf.currentTerm != 3 || rf.votedFor != -1 {
		t.Fatalf("higher term not adopted: term %d votedFor %d", rf.currentTerm, rf.votedFor)
	}
	// Same last term, at least as long: granted.
	r = RequestVoteReply{}
	rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateID: 2, LastLogIndex: 2, LastLogTerm: 2}, &r)
	if !r.VoteGranted || rf.votedFor != 2 {
		t.Fatal("refused an up-to-date candidate")
	}
	// A second candidate in the same term is refused...
	r = RequestVoteReply{}
	rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateID: 0, LastLogIndex: 5, LastLogTerm: 2}, &r)
	if r.VoteGranted {
		t.Fatal("voted twice in one term")
	}
	// ...and the vote survives a restart.
	rf2 := newBareRaft(3, 1)
	rf2.persister = rf.persister
	rf2.readPersist(rf.persister.ReadRaftState())
	if rf2.currentTerm != 3 || rf2.votedFor != 2 || rf2.log.lastIndex() != 2 {
		t.Fatalf("restored term %d votedFor %d last %d", rf2.currentTerm, rf2.votedFor, rf2.log.lastIndex())
	}
}
