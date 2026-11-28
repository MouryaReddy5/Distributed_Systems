package raft

// RequestVoteArgs is the RequestVote RPC request (Figure 2).
type RequestVoteArgs struct {
	Term         int // candidate's term
	CandidateID  int
	LastLogIndex int // index of candidate's last log entry (§5.4)
	LastLogTerm  int // term of candidate's last log entry (§5.4)
}

// RequestVoteReply is the RequestVote RPC reply.
type RequestVoteReply struct {
	Term        int // currentTerm, for the candidate to update itself
	VoteGranted bool
}

// RequestVote is the RPC handler for vote requests.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Receiver rule 1: reply false if term < currentTerm.
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	dirty := rf.stepDownIfNewer(args.Term)
	reply.Term = rf.currentTerm

	// Receiver rule 2: grant the vote if we have not voted for someone
	// else this term and the candidate's log is at least as up-to-date as
	// ours. "Up-to-date" (§5.4.1) compares the last entries: the later term
	// wins; with equal terms, the longer log wins. This is what guarantees
	// that a winner holds every committed entry (Leader Completeness): a
	// committed entry is on a majority, and the candidate needs a majority,
	// so at least one voter has the entry and refuses a candidate without it.
	upToDate := args.LastLogTerm > rf.log.lastTerm() ||
		(args.LastLogTerm == rf.log.lastTerm() && args.LastLogIndex >= rf.log.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		dirty = true
		rf.resetElectionTimer()
	}
	// The vote must be on stable storage before the candidate can count it;
	// otherwise a crash and restart could let this peer vote twice in one
	// term.
	if dirty {
		rf.persist()
	}
}

// startElection implements "on conversion to candidate". Called with rf.mu
// held.
func (rf *Raft) startElection() {
	rf.role = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimer()

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: rf.log.lastIndex(),
		LastLogTerm:  rf.log.lastTerm(),
	}
	votes := 1 // our own
	if votes*2 > len(rf.peers) {
		rf.becomeLeader() // single-peer cluster
		return
	}
	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		go func(p int) {
			var reply RequestVoteReply
			if !rf.peers[p].Call("Raft.RequestVote", &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.stepDownIfNewer(reply.Term) {
				rf.persist()
				return
			}
			// Stale reply: we have since won, lost, or moved to a later
			// term. Counting it could make us leader of a term we are no
			// longer a candidate in.
			if rf.role != candidate || rf.currentTerm != args.Term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes*2 > len(rf.peers) {
					rf.becomeLeader()
				}
			}
		}(p)
	}
}
