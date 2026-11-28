// Package shardctrler is the configuration service of the sharded key/value
// store (package shardkv).
//
// The key space is split into NShards shards. A configuration says which
// replica group (identified by a GID) serves each shard, and which servers
// make up each group. Configurations are numbered; configuration 0 is the
// initial one with no groups and every shard assigned to GID 0 (meaning
// "nobody"). Every change produces a new configuration with the next
// number, and old configurations stay queryable, which shardkv relies on
// to move shards one configuration at a time.
//
// Operations:
//
//   - Join(servers): add groups and rebalance.
//   - Leave(gids): remove groups and rebalance their shards onto the rest.
//   - Move(shard, gid): assign one shard to a group, without rebalancing
//     (for tests and manual tuning; a later Join or Leave may move it again).
//   - Query(num): return configuration num, or the latest if num is -1 or
//     larger than the latest.
//
// The controller is itself a Raft-replicated state machine (via package
// rsm), with the same client-ID/sequence-number duplicate detection as
// kvraft, so a retried Join cannot create two configurations.
package shardctrler

import "sort"

// NShards is the number of shards.
const NShards = 10

// Config is one configuration.
type Config struct {
	Num    int              // configuration number
	Shards [NShards]int     // shard -> GID (0: unassigned)
	Groups map[int][]string // GID -> server names
}

// clone returns a deep copy, so stored configurations never share maps or
// slices with ones handed to callers or being built.
func (c Config) clone() Config {
	out := Config{Num: c.Num, Shards: c.Shards, Groups: make(map[int][]string, len(c.Groups))}
	for gid, servers := range c.Groups {
		out.Groups[gid] = append([]string(nil), servers...)
	}
	return out
}

// GIDs returns the configuration's group IDs in increasing order.
func (c Config) GIDs() []int {
	gids := make([]int, 0, len(c.Groups))
	for gid := range c.Groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)
	return gids
}

// Err is the status in an RPC reply.
type Err string

const (
	OK             Err = "OK"
	ErrWrongLeader Err = "ErrWrongLeader"
)

// JoinArgs adds new groups.
type JoinArgs struct {
	Servers  map[int][]string // new GID -> servers
	ClientID int64
	Seq      int64
}

// JoinReply is the reply to Join.
type JoinReply struct{ Err Err }

// LeaveArgs removes groups.
type LeaveArgs struct {
	GIDs     []int
	ClientID int64
	Seq      int64
}

// LeaveReply is the reply to Leave.
type LeaveReply struct{ Err Err }

// MoveArgs assigns a shard to a group.
type MoveArgs struct {
	Shard    int
	GID      int
	ClientID int64
	Seq      int64
}

// MoveReply is the reply to Move.
type MoveReply struct{ Err Err }

// QueryArgs asks for a configuration.
type QueryArgs struct {
	Num int // desired config number; -1 for the latest
}

// QueryReply is the reply to Query.
type QueryReply struct {
	Err    Err
	Config Config
}
