// Package shardkv is a sharded, linearizable key/value store. The key space
// is split into shardctrler.NShards shards, and each shard is served by one
// replica group at a time. A group is a set of servers replicated with Raft
// (exactly like kvraft), and the shard controller (package shardctrler)
// decides which group serves which shard.
//
// When the controller produces a new configuration, shards move between
// groups. Moving a shard means moving its data and its duplicate-detection
// table, and doing so without ever letting two groups accept writes for the
// same shard. The protocol, in short (details in migration.go):
//
//  1. Each group's leader polls the controller and proposes configurations
//     to its own Raft log strictly in order: N+1 only once every shard
//     movement of N has finished.
//  2. Applying configuration N freezes the shards the group is losing
//     (state Sending) and marks the shards it is gaining (state Pulling).
//     Client operations are checked against the configuration and shard
//     state when they are applied, so from configuration N's position in
//     the log on, no replica of the old owner applies a write to a frozen
//     shard.
//  3. The new owner pulls each shard from the group that owned it in N-1,
//     and proposes the data as a log entry, so all its replicas install it
//     at the same point. It then serves the shard (state Confirming).
//  4. The new owner tells the old owner to delete its frozen copy (garbage
//     collection). Once that delete is committed in the old owner's log,
//     the new owner marks the shard plain Serving.
//
// A shard thus has exactly one owner that accepts operations for it at any
// point in each group's log, and its contents (data plus duplicate table)
// are carried across intact, which keeps operations linearizable and
// exactly-once across reconfigurations.
package shardkv

import "github.com/MouryaReddy5/Distributed_Systems/raft/shardctrler"

// Err is the status in an RPC reply.
type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongGroup  Err = "ErrWrongGroup"  // this group does not serve the key's shard (now)
	ErrWrongLeader Err = "ErrWrongLeader" // try another server of the group
	ErrNotReady    Err = "ErrNotReady"    // migration RPC: the other group has not reached that config yet
)

// key2shard maps a key to its shard: the first byte modulo NShards. It is
// deliberately simple so that tests can choose keys that land on known
// shards.
func key2shard(key string) int {
	shard := 0
	if len(key) > 0 {
		shard = int(key[0])
	}
	return shard % shardctrler.NShards
}

// PutAppendArgs is the request for Put and Append.
type PutAppendArgs struct {
	Key      string
	Value    string
	Op       string // "Put" or "Append"
	ClientID int64
	Seq      int64
}

// PutAppendReply is the reply for Put and Append.
type PutAppendReply struct {
	Err Err
}

// GetArgs is the request for Get.
type GetArgs struct {
	Key string
}

// GetReply is the reply for Get.
type GetReply struct {
	Err   Err
	Value string
}

// ShardData is the migratable content of one shard: the key/value pairs and
// the duplicate table for operations on those keys.
type ShardData struct {
	Data    map[string]string
	LastSeq map[int64]int64 // client ID -> highest Put/Append seq applied to this shard
}

func (d ShardData) clone() ShardData {
	out := ShardData{Data: make(map[string]string, len(d.Data)), LastSeq: make(map[int64]int64, len(d.LastSeq))}
	for k, v := range d.Data {
		out.Data[k] = v
	}
	for c, s := range d.LastSeq {
		out.LastSeq[c] = s
	}
	return out
}

// PullShardsArgs asks the previous owner for shards. ConfigNum is the
// configuration in which the requester gained them.
type PullShardsArgs struct {
	ConfigNum int
	Shards    []int
}

// PullShardsReply carries the requested shards.
type PullShardsReply struct {
	Err    Err
	Shards map[int]ShardData
}

// DeleteShardsArgs tells the previous owner that the requester has
// installed the shards it gained in ConfigNum, so the old copies can go.
type DeleteShardsArgs struct {
	ConfigNum int
	Shards    []int
}

// DeleteShardsReply is the reply to DeleteShards.
type DeleteShardsReply struct {
	Err Err
}
