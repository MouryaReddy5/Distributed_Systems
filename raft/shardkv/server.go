package shardkv

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/rsm"
	"github.com/MouryaReddy5/Distributed_Systems/raft/shardctrler"
)

// shardState is where a shard is in its life cycle on this group.
//
//	NotOwned --config N gives it to us, previous owner 0--> Serving
//	NotOwned --config N gives it to us, previous owner G--> Pulling
//	Pulling  --data installed (InsertShardsOp)-----------> Confirming
//	Confirming --old owner deleted its copy (GCDoneOp)---> Serving
//	Serving  --config N takes it away--------------------> Sending
//	Sending  --new owner installed it (DeleteShardsOp)----> NotOwned
//
// Serving and Confirming accept client operations. A group proposes the
// next configuration only when every shard is Serving or NotOwned.
type shardState int

const (
	NotOwned shardState = iota
	Serving
	Pulling
	Confirming
	Sending
)

func (s shardState) String() string {
	return [...]string{"NotOwned", "Serving", "Pulling", "Confirming", "Sending"}[s]
}

// Shard is one shard's state on this group.
type Shard struct {
	State shardState
	ShardData
}

// Log entry types. Each is applied by DoOp on every replica of the group.
type (
	// ClientOp is a Get, Put or Append from a client.
	ClientOp struct {
		Kind     string // "Get", "Put", "Append"
		Key      string
		Value    string
		ClientID int64
		Seq      int64
	}
	// ConfigOp moves the group to the next configuration.
	ConfigOp struct {
		Config shardctrler.Config
	}
	// InsertShardsOp installs shards pulled from their previous owner.
	InsertShardsOp struct {
		ConfigNum int
		Shards    map[int]ShardData
	}
	// DeleteShardsOp drops shards the new owner has confirmed it holds.
	DeleteShardsOp struct {
		ConfigNum int
		Shards    []int
	}
	// GCDoneOp records that the previous owner has deleted its copies.
	GCDoneOp struct {
		ConfigNum int
		Shards    []int
	}
	// NoOp changes no state. Each new leader commits one in its own term
	// (see commitNoOp in migration.go) so that entries left over from
	// earlier terms commit even when nothing else is being proposed.
	NoOp struct{}
)

type opResult struct {
	Err   Err
	Value string
}

// ShardKV is one server of one replica group.
type ShardKV struct {
	me      int
	gid     int
	makeEnd func(string) *labnet.ClientEnd
	ctrler  *shardctrler.Clerk
	rsm     *rsm.RSM
	dead    atomic.Bool

	// Replicated state. Written only by DoOp/Restore (on the rsm apply
	// goroutine). mu lets RPC handlers and the background loops read it.
	mu         sync.Mutex
	config     shardctrler.Config // current configuration
	prevConfig shardctrler.Config // the one before; says where Pulling shards come from
	shards     [shardctrler.NShards]Shard

	// Client ends to other groups' servers, by name. Owned by the
	// background loops; see endFor.
	endsMu sync.Mutex
	ends   map[string]*labnet.ClientEnd

	noOpTerm int // last term in which this server committed a NoOp as leader
}

// StartServer starts one server of group gid. servers are RPC ends to the
// Raft peers of this group; ctrlers are ends to the shard controller;
// makeEnd turns a server name from a configuration into an RPC end.
func StartServer(servers []*labnet.ClientEnd, me int, persister *labnet.Persister, maxraftstate int,
	gid int, ctrlers []*labnet.ClientEnd, makeEnd func(string) *labnet.ClientEnd) *ShardKV {
	gob.Register(ClientOp{})
	gob.Register(ConfigOp{})
	gob.Register(InsertShardsOp{})
	gob.Register(DeleteShardsOp{})
	gob.Register(GCDoneOp{})
	gob.Register(NoOp{})

	kv := &ShardKV{
		me:         me,
		gid:        gid,
		makeEnd:    makeEnd,
		ctrler:     shardctrler.MakeClerk(ctrlers),
		config:     shardctrler.Config{Groups: map[int][]string{}},
		prevConfig: shardctrler.Config{Groups: map[int][]string{}},
		ends:       map[string]*labnet.ClientEnd{},
	}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	go kv.background(kv.pollConfig)
	go kv.background(kv.pullShards)
	go kv.background(kv.collectGarbage)
	go kv.background(kv.commitNoOp)
	return kv
}

// RSM exposes the replication layer (the harness registers its Raft peer).
func (kv *ShardKV) RSM() *rsm.RSM { return kv.rsm }

// Kill stops the server.
func (kv *ShardKV) Kill() {
	kv.dead.Store(true)
	kv.rsm.Kill()
}

func (kv *ShardKV) killed() bool { return kv.dead.Load() }

// servable reports whether this group currently accepts operations on
// shard. Called with kv.mu held.
func (kv *ShardKV) servable(shard int) bool {
	st := kv.shards[shard].State
	return kv.config.Shards[shard] == kv.gid && (st == Serving || st == Confirming)
}

// ---- client RPCs -----------------------------------------------------

func (kv *ShardKV) submitClientOp(op ClientOp) opResult {
	// Fast rejection of keys we clearly do not serve, to avoid a pointless
	// trip through the log. It is only a hint: the authoritative check is
	// in DoOp, at the operation's position in the log.
	kv.mu.Lock()
	ok := kv.servable(key2shard(op.Key))
	kv.mu.Unlock()
	if !ok {
		return opResult{Err: ErrWrongGroup}
	}
	err, v := kv.rsm.Submit(op)
	if err != rsm.OK {
		return opResult{Err: ErrWrongLeader}
	}
	return v.(opResult)
}

// Get is the RPC handler for Get.
func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	res := kv.submitClientOp(ClientOp{Kind: "Get", Key: args.Key})
	reply.Err, reply.Value = res.Err, res.Value
}

// PutAppend is the RPC handler for Put and Append.
func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	if args.Op != "Put" && args.Op != "Append" {
		panic(fmt.Sprintf("shardkv: bad op %q", args.Op))
	}
	res := kv.submitClientOp(ClientOp{Kind: args.Op, Key: args.Key, Value: args.Value, ClientID: args.ClientID, Seq: args.Seq})
	reply.Err = res.Err
}

// ---- the state machine -----------------------------------------------

// DoOp applies one committed log entry (rsm.StateMachine).
func (kv *ShardKV) DoOp(cmd any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch op := cmd.(type) {
	case ClientOp:
		return kv.applyClientOp(op)
	case ConfigOp:
		kv.applyConfig(op.Config)
	case InsertShardsOp:
		kv.applyInsert(op)
	case DeleteShardsOp:
		kv.applyDelete(op)
	case GCDoneOp:
		kv.applyGCDone(op)
	case NoOp:
	default:
		panic(fmt.Sprintf("shardkv: unknown log entry %T", cmd))
	}
	return nil
}

func (kv *ShardKV) applyClientOp(op ClientOp) opResult {
	s := key2shard(op.Key)
	if !kv.servable(s) {
		// The configuration changed between the RPC and this point in the
		// log. Refusing here is what makes the freeze in applyConfig
		// effective on every replica.
		return opResult{Err: ErrWrongGroup}
	}
	sh := &kv.shards[s]
	switch op.Kind {
	case "Get":
		v, ok := sh.Data[op.Key]
		if !ok {
			return opResult{Err: ErrNoKey}
		}
		return opResult{Err: OK, Value: v}
	case "Put", "Append":
		if op.Seq <= sh.LastSeq[op.ClientID] {
			return opResult{Err: OK} // duplicate
		}
		if op.Kind == "Put" {
			sh.Data[op.Key] = op.Value
		} else {
			sh.Data[op.Key] += op.Value
		}
		sh.LastSeq[op.ClientID] = op.Seq
		return opResult{Err: OK}
	}
	panic(fmt.Sprintf("shardkv: unknown client op %q", op.Kind))
}

// migrating reports whether any shard is in a transitional state. Called
// with kv.mu held.
func (kv *ShardKV) migrating() bool {
	for _, sh := range kv.shards {
		if sh.State != Serving && sh.State != NotOwned {
			return true
		}
	}
	return false
}

func (kv *ShardKV) applyConfig(c shardctrler.Config) {
	// Configurations are applied strictly one at a time, and only once
	// the previous one's migrations are complete. The leader's poller
	// already checks both, but a stale or duplicated proposal can reach
	// the log, and every replica must make the same decision about it.
	if c.Num != kv.config.Num+1 || kv.migrating() {
		return
	}
	for s := range kv.shards {
		oldGID, newGID := kv.config.Shards[s], c.Shards[s]
		sh := &kv.shards[s]
		switch {
		case newGID == kv.gid && oldGID != kv.gid:
			if oldGID == 0 {
				// A brand-new shard (first configuration it is assigned
				// in): nobody to pull from.
				sh.State = Serving
				sh.ShardData = ShardData{Data: map[string]string{}, LastSeq: map[int64]int64{}}
			} else {
				sh.State = Pulling
			}
		case newGID != kv.gid && oldGID == kv.gid:
			sh.State = Sending // frozen; kept until the new owner confirms
		}
	}
	kv.prevConfig = kv.config
	kv.config = cloneConfig(c)
}

func (kv *ShardKV) applyInsert(op InsertShardsOp) {
	if op.ConfigNum != kv.config.Num {
		return // pulled for a configuration we are no longer in (a duplicate)
	}
	for s, data := range op.Shards {
		if kv.shards[s].State == Pulling {
			// Copy: the op value is also held by the Raft log, which may
			// encode it concurrently, so it must never be mutated.
			kv.shards[s].ShardData = data.clone()
			kv.shards[s].State = Confirming
		}
	}
}

func (kv *ShardKV) applyDelete(op DeleteShardsOp) {
	if op.ConfigNum != kv.config.Num {
		return
	}
	for _, s := range op.Shards {
		if kv.shards[s].State == Sending {
			kv.shards[s] = Shard{State: NotOwned}
		}
	}
}

func (kv *ShardKV) applyGCDone(op GCDoneOp) {
	if op.ConfigNum != kv.config.Num {
		return
	}
	for _, s := range op.Shards {
		if kv.shards[s].State == Confirming {
			kv.shards[s].State = Serving
		}
	}
}

func cloneConfig(c shardctrler.Config) shardctrler.Config {
	out := c
	out.Groups = make(map[int][]string, len(c.Groups))
	for g, ss := range c.Groups {
		out.Groups[g] = append([]string(nil), ss...)
	}
	return out
}

type kvSnapshot struct {
	Config     shardctrler.Config
	PrevConfig shardctrler.Config
	Shards     [shardctrler.NShards]Shard
}

// Snapshot serialises configurations and all shards, including their
// states and duplicate tables (rsm.StateMachine).
func (kv *ShardKV) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	var buf bytes.Buffer
	s := kvSnapshot{Config: kv.config, PrevConfig: kv.prevConfig, Shards: kv.shards}
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		panic(fmt.Sprintf("shardkv: cannot encode snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore replaces the state with a snapshot (rsm.StateMachine).
func (kv *ShardKV) Restore(snap []byte) {
	var s kvSnapshot
	if err := gob.NewDecoder(bytes.NewReader(snap)).Decode(&s); err != nil {
		panic(fmt.Sprintf("shardkv: cannot decode snapshot: %v", err))
	}
	// gob decodes empty maps as nil; make the ones we write to non-nil.
	if s.Config.Groups == nil {
		s.Config.Groups = map[int][]string{}
	}
	if s.PrevConfig.Groups == nil {
		s.PrevConfig.Groups = map[int][]string{}
	}
	for i := range s.Shards {
		if st := s.Shards[i].State; st == Serving || st == Confirming || st == Sending {
			if s.Shards[i].Data == nil {
				s.Shards[i].Data = map[string]string{}
			}
			if s.Shards[i].LastSeq == nil {
				s.Shards[i].LastSeq = map[int64]int64{}
			}
		}
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.config, kv.prevConfig, kv.shards = s.Config, s.PrevConfig, s.Shards
}
