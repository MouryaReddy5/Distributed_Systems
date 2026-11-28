package labnet

import "sync"

// Persister stands in for stable storage. A Raft peer saves its persistent
// state (and its latest snapshot) here, and a restarted peer reads it back.
//
// Save replaces both blobs in one step, which models an atomic write of
// state and snapshot together: a crash can never leave a new snapshot next
// to an old log or the other way round. Every method copies byte slices on
// the way in and out, so the caller and the persister never share memory.
//
// Tests model a crash by calling Copy and handing the copy to the restarted
// peer. The killed peer may still hold the old Persister and keep writing
// to it from goroutines that have not noticed it is dead; because the new
// peer has its own copy, those late writes cannot leak into the new
// incarnation.
type Persister struct {
	mu        sync.Mutex
	raftstate []byte
	snapshot  []byte
}

// MakePersister returns an empty persister.
func MakePersister() *Persister { return &Persister{} }

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// Copy returns an independent persister with the same contents.
func (ps *Persister) Copy() *Persister {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return &Persister{raftstate: clone(ps.raftstate), snapshot: clone(ps.snapshot)}
}

// Save atomically replaces the Raft state and the snapshot.
func (ps *Persister) Save(raftstate, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftstate = clone(raftstate)
	ps.snapshot = clone(snapshot)
}

// ReadRaftState returns a copy of the saved Raft state (nil if none).
func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.raftstate)
}

// RaftStateSize returns the size in bytes of the saved Raft state. Services
// compare it with their maxraftstate to decide when to snapshot.
func (ps *Persister) RaftStateSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.raftstate)
}

// ReadSnapshot returns a copy of the saved snapshot (nil if none).
func (ps *Persister) ReadSnapshot() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.snapshot)
}

// SnapshotSize returns the size in bytes of the saved snapshot.
func (ps *Persister) SnapshotSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.snapshot)
}
