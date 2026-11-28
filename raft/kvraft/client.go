package kvraft

import (
	"crypto/rand"
	"encoding/binary"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

// retryPause is how long a Clerk waits after every server has failed to
// answer, before trying them all again. Elections take hundreds of
// milliseconds, so retrying faster would only add load.
const retryPause = 50 * time.Millisecond

// Clerk is a client of the key/value service. A Clerk must be used by one
// goroutine at a time: duplicate detection assumes each client has at most
// one request outstanding.
type Clerk struct {
	servers  []*labnet.ClientEnd
	leader   int // index of the server that last answered; tried first
	clientID int64
	seq      int64
}

// nrand returns a random 63-bit client ID. With 2^63 possibilities,
// collisions between the few clients of a test are not a practical concern.
func nrand() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return int64(binary.LittleEndian.Uint64(b[:]) >> 1)
}

// MakeClerk returns a client that talks to the given servers.
func MakeClerk(servers []*labnet.ClientEnd) *Clerk {
	return &Clerk{servers: servers, clientID: nrand()}
}

// Get returns the current value for key, or "" if it does not exist. It
// keeps trying until it succeeds.
func (ck *Clerk) Get(key string) string {
	args := GetArgs{Key: key}
	for {
		for i := 0; i < len(ck.servers); i++ {
			s := (ck.leader + i) % len(ck.servers)
			var reply GetReply // fresh each time: gob leaves zero fields untouched
			if ck.servers[s].Call("KVServer.Get", &args, &reply) &&
				(reply.Err == OK || reply.Err == ErrNoKey) {
				ck.leader = s
				return reply.Value
			}
		}
		time.Sleep(retryPause)
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	ck.seq++
	// The same Seq is reused for every retry of this request; that is what
	// lets the servers recognise a retry of an operation they already did.
	args := PutAppendArgs{Key: key, Value: value, Op: op, ClientID: ck.clientID, Seq: ck.seq}
	for {
		for i := 0; i < len(ck.servers); i++ {
			s := (ck.leader + i) % len(ck.servers)
			var reply PutAppendReply
			if ck.servers[s].Call("KVServer.PutAppend", &args, &reply) && reply.Err == OK {
				ck.leader = s
				return
			}
		}
		time.Sleep(retryPause)
	}
}

// Put sets key to value.
func (ck *Clerk) Put(key, value string) { ck.putAppend(key, value, "Put") }

// Append appends value to key's current value (a missing key counts as "").
func (ck *Clerk) Append(key, value string) { ck.putAppend(key, value, "Append") }
