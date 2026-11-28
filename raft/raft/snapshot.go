package raft

// Snapshot tells Raft that the service has saved a snapshot reflecting every
// command up to and including index. Raft discards those log entries and
// stores the snapshot alongside its state, so the log no longer grows
// without bound (§7).
//
// The service calls this from the goroutine that reads applyCh, typically
// right after applying the command at index. It must not hold any lock that
// that goroutine needs, but it may call Snapshot while Raft's applier is
// blocked sending the next message: the applier never holds rf.mu while
// sending.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Ignore a snapshot that is no newer than what we already have (an
	// InstallSnapshot from the leader may have overtaken it), or that claims
	// to cover entries that are not committed (a service bug, but discarding
	// uncommitted entries would be a safety violation, so refuse).
	if index <= rf.log.Base || index > rf.commitIndex {
		return
	}
	rf.log.compactTo(index, rf.log.term(index))
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.persist()
}

// InstallSnapshotArgs is the InstallSnapshot RPC request (Figure 13). The
// whole snapshot is sent in one RPC, so there are no offset/done fields.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int // the snapshot replaces all entries up to and including this index
	LastIncludedTerm  int // term of LastIncludedIndex
	Data              []byte
}

// InstallSnapshotReply is the InstallSnapshot RPC reply.
type InstallSnapshotReply struct {
	Term int
}

// InstallSnapshot is the RPC handler a leader uses to bring a follower up
// to date when the entries the follower needs have been compacted away.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	dirty := rf.stepDownIfNewer(args.Term)
	rf.role = follower
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	// If we have already committed everything the snapshot covers, it has
	// nothing to offer, and installing it could move the state machine
	// backwards (it would replace state that already includes later
	// commands). This also discards duplicate and reordered RPCs.
	if args.LastIncludedIndex <= rf.commitIndex {
		if dirty {
			rf.persist()
		}
		return
	}

	// Figure 13, steps 6-7: if we hold the snapshot's last entry (same
	// index and term), our entries after it are consistent with the leader
	// and are kept. Otherwise the whole log is superseded.
	if args.LastIncludedIndex <= rf.log.lastIndex() &&
		rf.log.term(args.LastIncludedIndex) == args.LastIncludedTerm {
		rf.log.compactTo(args.LastIncludedIndex, args.LastIncludedTerm)
	} else {
		rf.log = raftLog{Base: args.LastIncludedIndex, Entries: []LogEntry{{Term: args.LastIncludedTerm}}}
	}
	rf.snapshot = args.Data
	rf.commitIndex = args.LastIncludedIndex
	rf.persist()

	// The service learns about the snapshot through applyCh, in order with
	// the commands around it; the applier delivers it next.
	rf.pendingSnapshot = true
	rf.applyCond.Signal()
}

// handleInstallSnapshotReply is called with rf.mu held.
func (rf *Raft) handleInstallSnapshotReply(p int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	if rf.stepDownIfNewer(reply.Term) {
		rf.persist()
		return
	}
	if rf.role != leader || rf.currentTerm != args.Term {
		return
	}
	// The peer now has everything through LastIncludedIndex (either from
	// this snapshot or because it had already committed further).
	if args.LastIncludedIndex > rf.matchIndex[p] {
		rf.matchIndex[p] = args.LastIncludedIndex
	}
	if rf.nextIndex[p] < rf.matchIndex[p]+1 {
		rf.nextIndex[p] = rf.matchIndex[p] + 1
	}
	rf.advanceCommitIndex()
}
