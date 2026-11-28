// Package kvraft is a fault-tolerant, linearizable key/value service
// replicated with Raft.
//
// Clients (Clerk) send Get, Put and Append RPCs to whichever server they
// believe is the leader. The server proposes the operation to Raft through
// package rsm and replies once it has been committed and applied. Every
// replica applies every committed operation in log order, so all replicas
// hold the same data, and the service keeps working as long as a majority
// of servers can talk to each other.
//
// Linearizability. Every operation, reads included, goes through the log.
// A Get is answered only after its log entry commits, at which point the
// value it returns reflects exactly the operations ordered before it in the
// log. Serving reads from a leader's local state without that round trip
// would be faster but could return stale data from a leader that has been
// deposed without knowing it.
//
// Exactly-once semantics. A client that gets no reply cannot tell whether
// its operation was executed, so it retries, possibly at another server.
// Each Clerk therefore has a random 63-bit ID and numbers its requests
// 1, 2, 3, ...; a Clerk has at most one request outstanding. Each server
// remembers, per client, the highest sequence number it has applied, and
// skips a Put or Append whose number is not higher. That table is part of
// the replicated state: it is updated by applying log entries (so all
// replicas agree on it) and it is included in snapshots (so it survives
// restarts and reaches followers that catch up by InstallSnapshot).
// Gets are not deduplicated; re-executing a Get is harmless, and a retried
// Get's result is still a legal linearizable answer because the retry
// happens inside the original call's interval.
package kvraft

// Err is the status in an RPC reply.
type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongLeader Err = "ErrWrongLeader"
)

// PutAppendArgs is the request for Put and Append.
type PutAppendArgs struct {
	Key      string
	Value    string
	Op       string // "Put" or "Append"
	ClientID int64
	Seq      int64 // per-client request number, starting at 1
}

// PutAppendReply is the reply for Put and Append.
type PutAppendReply struct {
	Err Err
}

// GetArgs is the request for Get.
type GetArgs struct {
	Key string
}

// GetReply is the reply for Get. A missing key is ErrNoKey with Value "".
type GetReply struct {
	Err   Err
	Value string
}
