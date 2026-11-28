package shardkv

import (
	"sort"
	"sync"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
	"github.com/MouryaReddy5/Distributed_Systems/raft/rsm"
)

// Shard migration.
//
// Three background loops run on every server, but each acts only while its
// server is the group's Raft leader (the others would only duplicate the
// work; any proposals they made would be harmless because DoOp re-checks
// everything, but they would waste log space):
//
//	pollConfig      propose configuration N+1 once N is fully settled
//	pullShards      fetch Pulling shards from their previous owner, then
//	                propose InsertShardsOp
//	collectGarbage  for Confirming shards, ask the previous owner to delete
//	                its copy, then propose GCDoneOp
//
// Why it is safe:
//
//   - A shard's data is final once the old owner applies configuration N:
//     every client write ordered before ConfigOp N in its log has been
//     applied, and every one ordered after is refused (applyClientOp checks
//     ownership at apply time). So any replica of the old owner that has
//     applied ConfigOp N, and not yet the matching DeleteShardsOp, holds
//     exactly the final contents. PullShards can therefore be answered by
//     any such replica, leader or not.
//   - The old owner cannot move past configuration N while it still has
//     Sending shards (applyConfig refuses while migrating), so a puller in
//     configuration N always finds its source in configuration N exactly,
//     or still in N-1 (ErrNotReady, retry later).
//   - The old copy is deleted only after the new owner has committed
//     InsertShardsOp in its own log, so the data always exists durably in
//     at least one group.
//   - Duplicate tables travel with the data, so a client that retries an
//     operation at the new owner after the old owner executed it is
//     recognised as a duplicate.

const (
	pollInterval = 100 * time.Millisecond
)

// background runs step every pollInterval while this server is leader,
// until the server is killed.
func (kv *ShardKV) background(step func()) {
	for !kv.killed() {
		if _, isLeader := kv.rsm.Raft().GetState(); isLeader {
			step()
		}
		time.Sleep(pollInterval)
	}
}

// commitNoOp makes sure a leader has committed an entry from its own term.
//
// Raft lets a leader count replicas only for entries of its current term
// (Figure 8): entries it inherited from earlier terms commit only once a
// newer entry commits after them. Usually some client request or config poll
// provides that entry, but not always. Take a group whose servers all restart
// while its last applied state has shards Pulling, although the log already
// holds the InsertShardsOp that finished the pull (and the old owner has since
// deleted its copy). The new leader re-applies only up to its commit index,
// so it is stuck in Pulling: client requests for those shards are refused
// before reaching the log, pollConfig waits for the migration to end, and the
// old owner answers PullShards with ErrNotReady. Nothing is ever proposed, so
// the InsertShardsOp never commits. This liveness bug was found by the stress
// test (TestConcurrent3_5B hung in 1 run of 20); this sequence fits its
// goroutine dump, though it was not reproduced deterministically.
//
// The fix is the one in the Raft paper (section 8): a new leader commits a
// no-op. It lives here rather than in Raft so that the Raft tests, which check
// exact log indices, are unaffected.
func (kv *ShardKV) commitNoOp() {
	term, isLeader := kv.rsm.Raft().GetState()
	if !isLeader || term == kv.noOpTerm {
		return
	}
	if err, _ := kv.rsm.Submit(NoOp{}); err == rsm.OK {
		kv.noOpTerm = term // only this goroutine reads or writes noOpTerm
	}
}

// endFor returns a cached RPC end for a server name.
func (kv *ShardKV) endFor(name string) *labnet.ClientEnd {
	kv.endsMu.Lock()
	defer kv.endsMu.Unlock()
	e, ok := kv.ends[name]
	if !ok {
		e = kv.makeEnd(name)
		kv.ends[name] = e
	}
	return e
}

// pollConfig proposes the next configuration once the current one is
// settled.
func (kv *ShardKV) pollConfig() {
	kv.mu.Lock()
	busy, num := kv.migrating(), kv.config.Num
	kv.mu.Unlock()
	if busy {
		return
	}
	c, ok := kv.ctrler.TryQuery(num + 1)
	if !ok || c.Num != num+1 {
		return // controller unreachable, or no newer configuration yet
	}
	kv.rsm.Submit(ConfigOp{Config: c})
}

// shardsByPrevOwner groups the shards in state st by the GID that owned
// them in the previous configuration, and returns the current config
// number and each such group's servers. Called with kv.mu held.
func (kv *ShardKV) shardsByPrevOwner(st shardState) (int, map[int][]int, map[int][]string) {
	byGID := map[int][]int{}
	servers := map[int][]string{}
	for s := range kv.shards {
		if kv.shards[s].State == st {
			g := kv.prevConfig.Shards[s]
			byGID[g] = append(byGID[g], s)
			servers[g] = kv.prevConfig.Groups[g]
		}
	}
	return kv.config.Num, byGID, servers
}

// pullShards fetches every Pulling shard, one RPC per source group, all
// source groups in parallel.
func (kv *ShardKV) pullShards() {
	kv.mu.Lock()
	num, byGID, servers := kv.shardsByPrevOwner(Pulling)
	kv.mu.Unlock()

	var wg sync.WaitGroup
	for gid, shards := range byGID {
		wg.Add(1)
		go func(names []string, shards []int) {
			defer wg.Done()
			args := PullShardsArgs{ConfigNum: num, Shards: shards}
			for _, name := range names {
				var reply PullShardsReply
				if kv.endFor(name).Call("ShardKV.PullShards", &args, &reply) && reply.Err == OK {
					kv.rsm.Submit(InsertShardsOp{ConfigNum: num, Shards: reply.Shards})
					return
				}
			}
		}(servers[gid], shards)
	}
	wg.Wait()
}

// PullShards is the RPC handler a new owner uses to fetch shards.
func (kv *ShardKV) PullShards(args *PullShardsArgs, reply *PullShardsReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.config.Num != args.ConfigNum {
		// Behind: we have not frozen the shards yet. Ahead: we already
		// deleted them, which means the requester already has them and
		// this request is stale. Either way there is nothing to hand out.
		reply.Err = ErrNotReady
		return
	}
	reply.Shards = map[int]ShardData{}
	for _, s := range args.Shards {
		if kv.shards[s].State != Sending {
			reply.Err = ErrNotReady
			reply.Shards = nil
			return
		}
		// Copy: gob encodes the reply after we release kv.mu.
		reply.Shards[s] = kv.shards[s].ShardData.clone()
	}
	reply.Err = OK
}

// collectGarbage asks previous owners to delete the copies of shards this
// group has installed, and records when they have.
func (kv *ShardKV) collectGarbage() {
	kv.mu.Lock()
	num, byGID, servers := kv.shardsByPrevOwner(Confirming)
	kv.mu.Unlock()

	var wg sync.WaitGroup
	for gid, shards := range byGID {
		wg.Add(1)
		go func(names []string, shards []int) {
			defer wg.Done()
			sort.Ints(shards)
			args := DeleteShardsArgs{ConfigNum: num, Shards: shards}
			for _, name := range names {
				var reply DeleteShardsReply
				if kv.endFor(name).Call("ShardKV.DeleteShards", &args, &reply) && reply.Err == OK {
					kv.rsm.Submit(GCDoneOp{ConfigNum: num, Shards: shards})
					return
				}
			}
		}(servers[gid], shards)
	}
	wg.Wait()
}

// DeleteShards is the RPC handler a new owner uses to say it has installed
// shards, so the frozen copies here can be dropped.
func (kv *ShardKV) DeleteShards(args *DeleteShardsArgs, reply *DeleteShardsReply) {
	kv.mu.Lock()
	num := kv.config.Num
	kv.mu.Unlock()
	switch {
	case num > args.ConfigNum:
		// We could only have moved past ConfigNum after deleting every
		// shard we were sending in it, so this is a duplicate request.
		reply.Err = OK
		return
	case num < args.ConfigNum:
		reply.Err = ErrNotReady // cannot happen if pulls work as designed
		return
	}
	if err, _ := kv.rsm.Submit(DeleteShardsOp{ConfigNum: args.ConfigNum, Shards: args.Shards}); err != rsm.OK {
		reply.Err = ErrWrongLeader
		return
	}
	reply.Err = OK
}
