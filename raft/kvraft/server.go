package kvraft

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/rsm"
)

// Op is the command stored in the Raft log.
type Op struct {
	Kind     string // "Get", "Put" or "Append"
	Key      string
	Value    string
	ClientID int64 // Put/Append only
	Seq      int64 // Put/Append only
}

// opResult is what DoOp returns to the waiting RPC handler.
type opResult struct {
	Err   Err
	Value string
}

// KVServer is one replica of the key/value service.
type KVServer struct {
	me  int
	rsm *rsm.RSM

	// Replicated state. Touched only by the rsm apply goroutine (through
	// DoOp, Snapshot and Restore), so it needs no lock.
	data    map[string]string
	lastSeq map[int64]int64 // client ID -> highest Put/Append seq applied
}

// StartKVServer starts a replica. servers are RPC ends to the Raft peers of
// all replicas (servers[me] is unused). The replica snapshots once Raft's
// persisted state reaches maxraftstate bytes; -1 disables snapshots.
func StartKVServer(servers []*labnet.ClientEnd, me int, persister *labnet.Persister, maxraftstate int) *KVServer {
	gob.Register(Op{})
	kv := &KVServer{me: me, data: map[string]string{}, lastSeq: map[int64]int64{}}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	return kv
}

// RSM exposes the replication layer; the test harness registers its Raft
// peer as an RPC service.
func (kv *KVServer) RSM() *rsm.RSM { return kv.rsm }

// Kill stops the replica.
func (kv *KVServer) Kill() { kv.rsm.Kill() }

// Get is the RPC handler for Get.
func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	err, v := kv.rsm.Submit(Op{Kind: "Get", Key: args.Key})
	if err != rsm.OK {
		reply.Err = ErrWrongLeader
		return
	}
	res := v.(opResult)
	reply.Err, reply.Value = res.Err, res.Value
}

// PutAppend is the RPC handler for Put and Append.
func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	if args.Op != "Put" && args.Op != "Append" {
		panic(fmt.Sprintf("kvraft: bad PutAppend op %q", args.Op))
	}
	op := Op{Kind: args.Op, Key: args.Key, Value: args.Value, ClientID: args.ClientID, Seq: args.Seq}
	err, v := kv.rsm.Submit(op)
	if err != rsm.OK {
		reply.Err = ErrWrongLeader
		return
	}
	reply.Err = v.(opResult).Err
}

// DoOp applies one committed operation (rsm.StateMachine).
func (kv *KVServer) DoOp(cmd any) any {
	op := cmd.(Op)
	switch op.Kind {
	case "Get":
		v, ok := kv.data[op.Key]
		if !ok {
			return opResult{Err: ErrNoKey}
		}
		return opResult{Err: OK, Value: v}
	case "Put", "Append":
		// The duplicate check happens here, when the entry is applied,
		// not in the RPC handler: two copies of the same request can both
		// be in the log (the client retried before the first committed),
		// and only the apply order decides which one counts.
		if op.Seq <= kv.lastSeq[op.ClientID] {
			return opResult{Err: OK} // duplicate: already applied
		}
		if op.Kind == "Put" {
			kv.data[op.Key] = op.Value
		} else {
			kv.data[op.Key] += op.Value
		}
		kv.lastSeq[op.ClientID] = op.Seq
		return opResult{Err: OK}
	}
	panic(fmt.Sprintf("kvraft: unknown op %q", op.Kind))
}

type kvSnapshot struct {
	Data    map[string]string
	LastSeq map[int64]int64
}

// Snapshot serialises the data and the duplicate table (rsm.StateMachine).
func (kv *KVServer) Snapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(kvSnapshot{Data: kv.data, LastSeq: kv.lastSeq}); err != nil {
		panic(fmt.Sprintf("kvraft: cannot encode snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore replaces the state with a snapshot (rsm.StateMachine).
func (kv *KVServer) Restore(snap []byte) {
	var s kvSnapshot
	if err := gob.NewDecoder(bytes.NewReader(snap)).Decode(&s); err != nil {
		panic(fmt.Sprintf("kvraft: cannot decode snapshot: %v", err))
	}
	// gob decodes an empty map as nil; keep them writable.
	if s.Data == nil {
		s.Data = map[string]string{}
	}
	if s.LastSeq == nil {
		s.LastSeq = map[int64]int64{}
	}
	kv.data, kv.lastSeq = s.Data, s.LastSeq
}
