package shardctrler

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sync"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/rsm"
)

// Op is the command stored in the controller's Raft log.
type Op struct {
	Kind     string // "Join", "Leave", "Move", "Query"
	Servers  map[int][]string
	GIDs     []int
	Shard    int
	GID      int
	Num      int
	ClientID int64
	Seq      int64
}

// ShardCtrler is one replica of the configuration service.
type ShardCtrler struct {
	me  int
	rsm *rsm.RSM

	// Replicated state. Written only by the rsm apply goroutine; mu lets
	// tests read it from outside that goroutine.
	mu      sync.Mutex
	configs []Config        // indexed by config number
	lastSeq map[int64]int64 // client ID -> highest mutating seq applied
}

// StartServer starts a controller replica (maxraftstate -1: no snapshots).
func StartServer(servers []*labnet.ClientEnd, me int, persister *labnet.Persister, maxraftstate int) *ShardCtrler {
	gob.Register(Op{})
	sc := &ShardCtrler{
		me:      me,
		configs: []Config{{Num: 0, Groups: map[int][]string{}}},
		lastSeq: map[int64]int64{},
	}
	sc.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, sc)
	return sc
}

// RSM exposes the replication layer (the harness registers its Raft peer).
func (sc *ShardCtrler) RSM() *rsm.RSM { return sc.rsm }

// Kill stops the replica.
func (sc *ShardCtrler) Kill() { sc.rsm.Kill() }

func (sc *ShardCtrler) submit(op Op) (Err, any) {
	err, v := sc.rsm.Submit(op)
	if err != rsm.OK {
		return ErrWrongLeader, nil
	}
	return OK, v
}

// Join is the RPC handler for Join.
func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	reply.Err, _ = sc.submit(Op{Kind: "Join", Servers: args.Servers, ClientID: args.ClientID, Seq: args.Seq})
}

// Leave is the RPC handler for Leave.
func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	reply.Err, _ = sc.submit(Op{Kind: "Leave", GIDs: args.GIDs, ClientID: args.ClientID, Seq: args.Seq})
}

// Move is the RPC handler for Move.
func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	reply.Err, _ = sc.submit(Op{Kind: "Move", Shard: args.Shard, GID: args.GID, ClientID: args.ClientID, Seq: args.Seq})
}

// Query is the RPC handler for Query. It goes through the log like every
// other operation, so a client never sees a configuration older than one
// whose creation it has already observed.
func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	err, v := sc.submit(Op{Kind: "Query", Num: args.Num})
	reply.Err = err
	if err == OK {
		reply.Config = v.(Config)
	}
}

// DoOp applies one committed operation (rsm.StateMachine).
func (sc *ShardCtrler) DoOp(cmd any) any {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	op := cmd.(Op)
	if op.Kind == "Query" {
		if op.Num < 0 || op.Num >= len(sc.configs) {
			return sc.configs[len(sc.configs)-1].clone()
		}
		return sc.configs[op.Num].clone()
	}
	if op.Seq <= sc.lastSeq[op.ClientID] {
		return nil // duplicate of a request already applied
	}
	sc.lastSeq[op.ClientID] = op.Seq

	next := sc.configs[len(sc.configs)-1].clone()
	next.Num++
	switch op.Kind {
	case "Join":
		for gid, servers := range op.Servers {
			next.Groups[gid] = append([]string(nil), servers...)
		}
		next.Shards = rebalance(next.Shards, next.GIDs())
	case "Leave":
		for _, gid := range op.GIDs {
			delete(next.Groups, gid)
		}
		next.Shards = rebalance(next.Shards, next.GIDs())
	case "Move":
		if _, ok := next.Groups[op.GID]; !ok || op.Shard < 0 || op.Shard >= NShards {
			// Ignore an invalid move rather than create a config that
			// assigns a shard to a group that does not exist. Still
			// counted as applied, so a retry is a no-op too.
			return nil
		}
		next.Shards[op.Shard] = op.GID
	default:
		panic(fmt.Sprintf("shardctrler: unknown op %q", op.Kind))
	}
	sc.configs = append(sc.configs, next)
	return nil
}

type ctrlerSnapshot struct {
	Configs []Config
	LastSeq map[int64]int64
}

// Snapshot serialises all configurations and the duplicate table.
func (sc *ShardCtrler) Snapshot() []byte {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(ctrlerSnapshot{Configs: sc.configs, LastSeq: sc.lastSeq}); err != nil {
		panic(fmt.Sprintf("shardctrler: cannot encode snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore replaces the state with a snapshot.
func (sc *ShardCtrler) Restore(snap []byte) {
	var s ctrlerSnapshot
	if err := gob.NewDecoder(bytes.NewReader(snap)).Decode(&s); err != nil {
		panic(fmt.Sprintf("shardctrler: cannot decode snapshot: %v", err))
	}
	for i := range s.Configs {
		if s.Configs[i].Groups == nil { // gob turns empty maps into nil
			s.Configs[i].Groups = map[int][]string{}
		}
	}
	if s.LastSeq == nil {
		s.LastSeq = map[int64]int64{}
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.configs, sc.lastSeq = s.Configs, s.LastSeq
}
