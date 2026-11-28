package raft

import "fmt"

// LogEntry is one slot of the replicated log.
type LogEntry struct {
	Term    int // term in which a leader created this entry
	Command any // opaque to Raft; must be gob-encodable (and gob.Register'ed)
}

// raftLog is the part of the log that has not been compacted into a
// snapshot, plus a sentinel for the snapshot itself.
//
// Raft indexes entries from 1 for the lifetime of the cluster, but after a
// snapshot the entries up to the snapshot's last included index are gone.
// All translation between those two numbering schemes lives in this type, so
// the protocol code never subtracts offsets by hand:
//
//	absolute index:   Base   Base+1  Base+2  ...  lastIndex()
//	Entries slice:    [0]    [1]     [2]     ...  [len-1]
//
// Entries[0] is a sentinel standing for the last entry covered by the
// snapshot (lastIncludedIndex = Base, lastIncludedTerm = Entries[0].Term).
// Its Command is always nil. Keeping it means term(Base) is still answerable
// after compaction, which the AppendEntries consistency check needs when a
// leader sends entries starting right after its snapshot. Before any
// snapshot, Base is 0 and the sentinel plays the role of the empty entry at
// index 0 that Figure 2 implicitly assumes (term 0).
//
// Fields are exported only so that encoding/gob can persist them.
type raftLog struct {
	Base    int
	Entries []LogEntry
}

func newLog() raftLog { return raftLog{Base: 0, Entries: []LogEntry{{Term: 0}}} }

func (l *raftLog) lastIndex() int { return l.Base + len(l.Entries) - 1 }
func (l *raftLog) lastTerm() int  { return l.Entries[len(l.Entries)-1].Term }

// pos converts an absolute index into a slice position. Asking for an index
// that has been compacted away or does not exist yet is a bug in the caller,
// so it panics with both numbers rather than returning garbage.
func (l *raftLog) pos(index int) int {
	if index < l.Base || index > l.lastIndex() {
		panic(fmt.Sprintf("raft: log index %d outside [%d, %d]", index, l.Base, l.lastIndex()))
	}
	return index - l.Base
}

// term returns the term of the entry at index, which may be Base.
func (l *raftLog) term(index int) int { return l.Entries[l.pos(index)].Term }

// entry returns the entry at index; index must be > Base.
func (l *raftLog) entry(index int) LogEntry {
	if index == l.Base {
		panic(fmt.Sprintf("raft: entry %d is compacted into the snapshot", index))
	}
	return l.Entries[l.pos(index)]
}

// between returns a copy of the entries in [from, to]. The copy matters:
// the result is handed to an RPC that is encoded after rf.mu is released,
// while the log's backing array may be overwritten by a later truncation.
func (l *raftLog) between(from, to int) []LogEntry {
	if from > to {
		return nil
	}
	if from <= l.Base {
		panic(fmt.Sprintf("raft: entries from %d requested, but log starts after %d", from, l.Base))
	}
	out := make([]LogEntry, to-from+1)
	copy(out, l.Entries[l.pos(from):l.pos(to)+1])
	return out
}

// from returns a copy of every entry from index on.
func (l *raftLog) from(index int) []LogEntry { return l.between(index, l.lastIndex()) }

func (l *raftLog) append(es ...LogEntry) { l.Entries = append(l.Entries, es...) }

// truncateAfter removes every entry with an index greater than index.
func (l *raftLog) truncateAfter(index int) {
	l.Entries = l.Entries[:l.pos(index)+1]
}

// compactTo discards every entry up to and including index, which becomes
// the new Base with the given term. Entries after index are kept. The kept
// entries are copied into a fresh slice so the discarded prefix can be
// garbage collected (re-slicing would keep the whole backing array alive).
//
// index may be beyond lastIndex (an InstallSnapshot that is ahead of us);
// then the log becomes just the sentinel.
func (l *raftLog) compactTo(index, term int) {
	var kept []LogEntry
	if index < l.lastIndex() {
		kept = l.Entries[l.pos(index)+1:]
	}
	entries := make([]LogEntry, 1, 1+len(kept))
	entries[0] = LogEntry{Term: term}
	l.Entries = append(entries, kept...)
	l.Base = index
}

// firstIndexOfTerm returns the smallest index i in (Base, at] such that every
// entry from i to at has the same term as the entry at at. Used by a
// follower to tell the leader where a conflicting term starts, so the
// leader can skip the whole term in one round trip.
func (l *raftLog) firstIndexOfTerm(at int) int {
	t := l.term(at)
	i := at
	for i-1 > l.Base && l.term(i-1) == t {
		i--
	}
	return i
}

// lastIndexOfTerm returns the largest index > Base holding term t, or -1.
func (l *raftLog) lastIndexOfTerm(t int) int {
	for i := l.lastIndex(); i > l.Base; i-- {
		switch lt := l.term(i); {
		case lt == t:
			return i
		case lt < t:
			return -1 // terms are non-decreasing along the log
		}
	}
	return -1
}
