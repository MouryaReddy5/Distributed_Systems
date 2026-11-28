package raft

import "fmt"

// applier is the only goroutine that sends on applyCh, which is what makes
// delivery ordered: commands go out strictly by index, and a snapshot
// installed by InstallSnapshot goes out before any command that follows it.
//
// It copies a batch of committed entries under rf.mu and sends them with the
// lock released, so the service can call Snapshot or Start while handling
// a message without deadlocking against Raft.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		switch {
		case rf.pendingSnapshot:
			rf.pendingSnapshot = false
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.snapshot,
				SnapshotTerm:  rf.log.term(rf.log.Base),
				SnapshotIndex: rf.log.Base,
			}
			rf.mu.Unlock()
			ok := rf.deliver(msg)
			rf.mu.Lock()
			if !ok {
				return
			}
			rf.lastApplied = max(rf.lastApplied, msg.SnapshotIndex)

		case rf.lastApplied < rf.commitIndex:
			start, end := rf.lastApplied+1, rf.commitIndex
			// Invariant: entries are only compacted once the service has
			// seen them (Snapshot) or once a pending snapshot covers them
			// (InstallSnapshot, handled above). Violating it would mean
			// silently skipping commands.
			if start <= rf.log.Base {
				panic(fmt.Sprintf("raft: peer %d must apply %d but log starts after %d",
					rf.me, start, rf.log.Base))
			}
			batch := rf.log.between(start, end)
			rf.mu.Unlock()
			for i, e := range batch {
				msg := ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: start + i, CommandTerm: e.Term}
				if !rf.deliver(msg) {
					rf.mu.Lock()
					return
				}
			}
			rf.mu.Lock()
			// An InstallSnapshot may have arrived meanwhile; it can only be
			// for an index beyond end (it is ignored unless it is beyond
			// commitIndex), so this never moves lastApplied backwards.
			rf.lastApplied = max(rf.lastApplied, end)

		default:
			rf.applyCond.Wait()
		}
	}
}

// deliver sends one message, giving up if the peer is killed while the
// service is not reading (otherwise this goroutine would leak).
func (rf *Raft) deliver(msg ApplyMsg) bool {
	select {
	case rf.applyCh <- msg:
		return true
	case <-rf.killCh:
		return false
	}
}
