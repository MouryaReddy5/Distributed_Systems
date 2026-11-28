package shardctrler

import (
	"crypto/rand"
	"encoding/binary"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

const retryPause = 50 * time.Millisecond

// Clerk is a client of the configuration service. Like kvraft.Clerk, it
// must be used by one goroutine at a time.
type Clerk struct {
	servers  []*labnet.ClientEnd
	leader   int
	clientID int64
	seq      int64
}

func nrand() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return int64(binary.LittleEndian.Uint64(b[:]) >> 1)
}

// MakeClerk returns a client for the given controller replicas.
func MakeClerk(servers []*labnet.ClientEnd) *Clerk {
	return &Clerk{servers: servers, clientID: nrand()}
}

// call tries every server, starting with the last known leader, until one
// answers OK. newReply must return a fresh reply each time (gob does not
// overwrite fields whose transmitted value is zero).
func (ck *Clerk) call(method string, args any, newReply func() any, ok func(reply any) bool) any {
	for {
		for i := 0; i < len(ck.servers); i++ {
			s := (ck.leader + i) % len(ck.servers)
			reply := newReply()
			if ck.servers[s].Call(method, args, reply) && ok(reply) {
				ck.leader = s
				return reply
			}
		}
		time.Sleep(retryPause)
	}
}

// Query returns configuration num, or the latest if num is -1 or too large.
func (ck *Clerk) Query(num int) Config {
	r := ck.call("ShardCtrler.Query", &QueryArgs{Num: num},
		func() any { return &QueryReply{} },
		func(r any) bool { return r.(*QueryReply).Err == OK }).(*QueryReply)
	if r.Config.Groups == nil {
		r.Config.Groups = map[int][]string{}
	}
	return r.Config
}

// Join adds groups (GID -> server names).
func (ck *Clerk) Join(servers map[int][]string) {
	ck.seq++
	ck.call("ShardCtrler.Join", &JoinArgs{Servers: servers, ClientID: ck.clientID, Seq: ck.seq},
		func() any { return &JoinReply{} },
		func(r any) bool { return r.(*JoinReply).Err == OK })
}

// Leave removes groups.
func (ck *Clerk) Leave(gids []int) {
	ck.seq++
	ck.call("ShardCtrler.Leave", &LeaveArgs{GIDs: gids, ClientID: ck.clientID, Seq: ck.seq},
		func() any { return &LeaveReply{} },
		func(r any) bool { return r.(*LeaveReply).Err == OK })
}

// Move assigns shard to group gid.
func (ck *Clerk) Move(shard, gid int) {
	ck.seq++
	ck.call("ShardCtrler.Move", &MoveArgs{Shard: shard, GID: gid, ClientID: ck.clientID, Seq: ck.seq},
		func() any { return &MoveReply{} },
		func(r any) bool { return r.(*MoveReply).Err == OK })
}

// TryQuery is Query, but it asks each server at most once and reports
// whether any answered. Long-running background loops use it so that a
// killed server's loop can notice it was killed instead of retrying
// forever inside Query.
func (ck *Clerk) TryQuery(num int) (Config, bool) {
	for i := 0; i < len(ck.servers); i++ {
		s := (ck.leader + i) % len(ck.servers)
		var reply QueryReply
		if ck.servers[s].Call("ShardCtrler.Query", &QueryArgs{Num: num}, &reply) && reply.Err == OK {
			ck.leader = s
			if reply.Config.Groups == nil {
				reply.Config.Groups = map[int][]string{}
			}
			return reply.Config, true
		}
	}
	return Config{}, false
}
