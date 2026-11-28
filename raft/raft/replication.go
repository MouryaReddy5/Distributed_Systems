package raft

import "fmt"

// AppendEntriesArgs is the AppendEntries RPC request (Figure 2).
type AppendEntriesArgs struct {
	Term         int // leader's term
	LeaderID     int
	PrevLogIndex int // index of the entry immediately preceding Entries
	PrevLogTerm  int // term of the entry at PrevLogIndex
	Entries      []LogEntry
	LeaderCommit int // leader's commitIndex
}

// AppendEntriesReply is the AppendEntries RPC reply. XTerm, XIndex and XLen
// implement the fast backtracking described at the end of §5.3: on a
// rejection they tell the leader enough to skip a whole conflicting term
// (or the whole missing suffix) per round trip, instead of one entry.
type AppendEntriesReply struct {
	Term    int
	Success bool

	XTerm  int // term of the conflicting entry at PrevLogIndex, or -1 if there is none
	XIndex int // first index the follower holds with term XTerm
	XLen   int // if XTerm == -1: the index the leader should try next
}

// AppendEntries is the RPC handler for log replication and heartbeats.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Receiver rule 1: reject a leader from an older term. Its Term in the
	// reply makes it step down.
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	dirty := rf.stepDownIfNewer(args.Term)
	// args.Term == currentTerm now. There is at most one leader per term,
	// so this is the legitimate leader; a candidate in the same term gives
	// up its candidacy ("if AppendEntries RPC received from new leader:
	// convert to follower").
	rf.role = follower
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm
	defer func() {
		if dirty {
			rf.persist()
		}
	}()

	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries

	// Our snapshot already covers prevIndex. Everything up to log.Base is
	// committed, and committed entries are identical on every peer, so the
	// overlapping entries must match ours; drop them and check consistency
	// at Base instead. This happens when an AppendEntries is delayed and
	// arrives after an InstallSnapshot that was sent later.
	if prevIndex < rf.log.Base {
		skip := rf.log.Base - prevIndex
		if skip >= len(entries) {
			reply.Success = true // nothing new; everything is in the snapshot
			return
		}
		entries = entries[skip:]
		prevIndex, prevTerm = rf.log.Base, rf.log.term(rf.log.Base)
	}

	// Receiver rule 2: reply false if the log has no entry at prevIndex
	// whose term matches prevTerm.
	if prevIndex > rf.log.lastIndex() {
		reply.XTerm = -1
		reply.XLen = rf.log.lastIndex() + 1
		return
	}
	if t := rf.log.term(prevIndex); t != prevTerm {
		reply.XTerm = t
		reply.XIndex = rf.log.firstIndexOfTerm(prevIndex)
		return
	}

	// Rules 3 and 4: delete a conflicting entry and everything after it,
	// then append the entries we do not have. Entries that already match
	// are left alone. Truncating unconditionally would be wrong: a delayed
	// AppendEntries carrying a prefix of what we already have would then
	// erase later entries this peer has acknowledged, and the leader may
	// have counted those acknowledgements toward commitment.
	for i, e := range entries {
		index := prevIndex + 1 + i
		if index <= rf.log.lastIndex() {
			if rf.log.term(index) == e.Term {
				continue
			}
			if index <= rf.commitIndex {
				// Impossible if Raft is correct: a committed entry can never
				// conflict with the current leader's log (Leader Completeness).
				panic(fmt.Sprintf("raft: peer %d asked to overwrite committed entry %d (commitIndex %d)",
					rf.me, index, rf.commitIndex))
			}
			rf.log.truncateAfter(index - 1)
		}
		rf.log.append(entries[i:]...)
		dirty = true
		break
	}

	// Rule 5: advance commitIndex, but only up to the last entry this RPC
	// covered. Our log may extend further with entries from an old term
	// that the leader has not verified yet; those are not known to match.
	lastNew := prevIndex + len(entries)
	if newCommit := min(args.LeaderCommit, lastNew); newCommit > rf.commitIndex {
		rf.commitIndex = newCommit
		rf.applyCond.Signal()
	}
	reply.Success = true
}

// kickReplicators asks every replicator to send what it has. Called with
// rf.mu held.
func (rf *Raft) kickReplicators() {
	for p := range rf.peers {
		if p != rf.me {
			rf.kick[p] = true
			rf.replicateCond[p].Signal()
		}
	}
}

// broadcastHeartbeat sends one AppendEntries (or InstallSnapshot) to every
// peer, each in its own goroutine. A heartbeat carries whatever entries the
// peer is missing, so heartbeats double as the retry mechanism for lost
// replication RPCs. Called with rf.mu held.
func (rf *Raft) broadcastHeartbeat() {
	for p := range rf.peers {
		if p != rf.me {
			go rf.sendTo(p)
		}
	}
}

// replicator sends new entries to one peer as soon as they exist, so that
// a command does not wait for the next heartbeat to start replicating.
//
// It sends one RPC at a time and waits for the reply. While an RPC is in
// flight, further Starts only set kick[p]; the next RPC then carries all of
// them. That batching is what keeps the RPC count per command low. If a
// reply never arrives the replicator just waits for the next kick; the
// periodic heartbeat retries in the meantime, so a slow or partitioned peer
// cannot make it spin.
func (rf *Raft) replicator(p int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		if !rf.kick[p] {
			rf.replicateCond[p].Wait()
			continue
		}
		rf.kick[p] = false
		if rf.role != leader || rf.matchIndex[p] >= rf.log.lastIndex() {
			continue // nothing to do
		}
		rf.mu.Unlock()
		gotReply := rf.sendTo(p)
		rf.mu.Lock()
		if gotReply {
			// Either the peer is still behind (it rejected, or new entries
			// arrived meanwhile) and we should continue right away, or it is
			// caught up and the check above will put us back to sleep.
			rf.kick[p] = true
		}
	}
}

// sendTo sends peer p the RPC it needs next: InstallSnapshot if the entries
// it needs have been compacted away, AppendEntries otherwise. It returns
// whether a reply arrived. Must be called without rf.mu.
func (rf *Raft) sendTo(p int) bool {
	rf.mu.Lock()
	if rf.role != leader || rf.killed() {
		rf.mu.Unlock()
		return false
	}
	if rf.nextIndex[p] <= rf.log.Base {
		args := InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderID:          rf.me,
			LastIncludedIndex: rf.log.Base,
			LastIncludedTerm:  rf.log.term(rf.log.Base),
			Data:              rf.snapshot, // never mutated in place, so sharing is safe
		}
		rf.mu.Unlock()
		var reply InstallSnapshotReply
		if !rf.peers[p].Call("Raft.InstallSnapshot", &args, &reply) {
			return false
		}
		rf.mu.Lock()
		rf.handleInstallSnapshotReply(p, &args, &reply)
		rf.mu.Unlock()
		return true
	}

	prev := rf.nextIndex[p] - 1
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  rf.log.term(prev),
		Entries:      rf.log.from(prev + 1),
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()
	var reply AppendEntriesReply
	if !rf.peers[p].Call("Raft.AppendEntries", &args, &reply) {
		return false
	}
	rf.mu.Lock()
	rf.handleAppendEntriesReply(p, &args, &reply)
	rf.mu.Unlock()
	return true
}

// handleAppendEntriesReply updates leader state from a reply. Called with
// rf.mu held. Replies can be arbitrarily old and arrive in any order (the
// heartbeat and the replicator may both have RPCs in flight), so every
// update is either guarded against staleness or monotonic.
func (rf *Raft) handleAppendEntriesReply(p int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if rf.stepDownIfNewer(reply.Term) {
		rf.persist()
		return
	}
	if rf.role != leader || rf.currentTerm != args.Term {
		return // reply to an RPC from an earlier term or reign
	}
	if reply.Success {
		// The peer's log matches ours through prev+len(entries). Take the
		// max: an older, shorter success arriving late must not lower
		// matchIndex, which only ever grows within a term.
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[p] {
			rf.matchIndex[p] = match
		}
		if rf.nextIndex[p] < rf.matchIndex[p]+1 {
			rf.nextIndex[p] = rf.matchIndex[p] + 1
		}
		rf.advanceCommitIndex()
		return
	}

	// Rejected because of a log mismatch. Ignore the rejection if nextIndex
	// has moved since this RPC was sent: a newer reply has already
	// repositioned it, and applying this one would undo that.
	if rf.nextIndex[p] != args.PrevLogIndex+1 {
		return
	}
	next := reply.XLen // follower's log is too short
	if reply.XTerm != -1 {
		if last := rf.log.lastIndexOfTerm(reply.XTerm); last != -1 {
			// We have entries of XTerm: the logs agree up to our last one
			// of them (Log Matching), so resume just after it.
			next = last + 1
		} else {
			// We have no entry of XTerm: the follower's whole run of XTerm
			// is wrong, so resume at its start.
			next = reply.XIndex
		}
	}
	// Never back up past what the peer is known to hold, and never point
	// beyond our own log.
	next = max(next, rf.matchIndex[p]+1, 1)
	next = min(next, rf.log.lastIndex()+1)
	rf.nextIndex[p] = next
}

// advanceCommitIndex implements the leader's commitment rule: "If there
// exists an N such that N > commitIndex, a majority of matchIndex[i] ≥ N,
// and log[N].term == currentTerm: set commitIndex = N".
//
// The term condition is the Figure 8 rule (§5.4.2). An entry from an earlier
// term can be stored on a majority and still be overwritten later, by a
// leader elected without it. So the leader never commits old-term entries
// by counting replicas. It commits an entry of its own term instead, and
// that commits everything before it, by the Log Matching property. Called
// with rf.mu held.
func (rf *Raft) advanceCommitIndex() {
	if rf.role != leader {
		return
	}
	for n := rf.log.lastIndex(); n > rf.commitIndex; n-- {
		if rf.log.term(n) != rf.currentTerm {
			// Terms only decrease as n decreases, so no lower index
			// can satisfy the rule either.
			return
		}
		count := 0
		for p := range rf.peers {
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count*2 > len(rf.peers) {
			rf.commitIndex = n
			rf.applyCond.Signal()
			return
		}
	}
}
