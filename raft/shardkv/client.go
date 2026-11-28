package shardkv

import (
	"crypto/rand"
	"encoding/binary"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/shardctrler"
)

const retryPause = 100 * time.Millisecond

// Clerk is a client of the sharded store. It caches the latest
// configuration and refreshes it from the controller whenever a group says
// ErrWrongGroup or no server of the right group answers. Like the other
// clerks, a Clerk must be used by one goroutine at a time.
type Clerk struct {
	ctrler   *shardctrler.Clerk
	config   shardctrler.Config
	makeEnd  func(string) *labnet.ClientEnd
	ends     map[string]*labnet.ClientEnd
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

// MakeClerk returns a client. ctrlers are ends to the shard controller;
// makeEnd turns a server name from a configuration into an RPC end.
func MakeClerk(ctrlers []*labnet.ClientEnd, makeEnd func(string) *labnet.ClientEnd) *Clerk {
	return &Clerk{
		ctrler:   shardctrler.MakeClerk(ctrlers),
		makeEnd:  makeEnd,
		ends:     map[string]*labnet.ClientEnd{},
		clientID: nrand(),
	}
}

func (ck *Clerk) end(name string) *labnet.ClientEnd {
	e, ok := ck.ends[name]
	if !ok {
		e = ck.makeEnd(name)
		ck.ends[name] = e
	}
	return e
}

// do sends one request to the group that serves key, retrying (and
// refreshing the configuration) until some server returns a final answer.
// try performs one RPC and returns (done, wrongGroup).
func (ck *Clerk) do(key string, try func(end *labnet.ClientEnd) (done, wrongGroup bool)) {
	for {
		gid := ck.config.Shards[key2shard(key)]
		if servers, ok := ck.config.Groups[gid]; ok {
			for _, name := range servers {
				done, wrongGroup := try(ck.end(name))
				if done {
					return
				}
				if wrongGroup {
					break
				}
			}
		}
		time.Sleep(retryPause)
		ck.config = ck.ctrler.Query(-1)
	}
}

// Get returns the value of key, or "" if it does not exist.
func (ck *Clerk) Get(key string) string {
	args := GetArgs{Key: key}
	var value string
	ck.do(key, func(e *labnet.ClientEnd) (bool, bool) {
		var reply GetReply
		if !e.Call("ShardKV.Get", &args, &reply) {
			return false, false
		}
		switch reply.Err {
		case OK, ErrNoKey:
			value = reply.Value
			return true, false
		case ErrWrongGroup:
			return false, true
		}
		return false, false
	})
	return value
}

func (ck *Clerk) putAppend(key, value, op string) {
	ck.seq++
	args := PutAppendArgs{Key: key, Value: value, Op: op, ClientID: ck.clientID, Seq: ck.seq}
	ck.do(key, func(e *labnet.ClientEnd) (bool, bool) {
		var reply PutAppendReply
		if !e.Call("ShardKV.PutAppend", &args, &reply) {
			return false, false
		}
		switch reply.Err {
		case OK:
			return true, false
		case ErrWrongGroup:
			return false, true
		}
		return false, false
	})
}

// Put sets key to value.
func (ck *Clerk) Put(key, value string) { ck.putAppend(key, value, "Put") }

// Append appends value to key's value.
func (ck *Clerk) Append(key, value string) { ck.putAppend(key, value, "Append") }
