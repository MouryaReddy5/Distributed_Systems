package shardctrler

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"
)

// check verifies that the latest configuration contains exactly the groups
// in want, that every shard is assigned to one of them, and that the
// assignment is balanced (counts differ by at most one).
func check(t *testing.T, want []int, ck *Clerk) Config {
	t.Helper()
	c := ck.Query(-1)
	if len(c.Groups) != len(want) {
		t.Fatalf("config %d has %d groups, want %d (%v)", c.Num, len(c.Groups), len(want), want)
	}
	for _, g := range want {
		if _, ok := c.Groups[g]; !ok {
			t.Fatalf("missing group %d in config %d", g, c.Num)
		}
	}
	if len(want) > 0 {
		for s, g := range c.Shards {
			if _, ok := c.Groups[g]; !ok {
				t.Fatalf("shard %d assigned to non-existent group %d", s, g)
			}
		}
	}
	checkBalanced(t, c.Shards, c.GIDs())
	return c
}

func checkBalanced(t *testing.T, shards [NShards]int, gids []int) {
	t.Helper()
	if len(gids) == 0 {
		for s, g := range shards {
			if g != 0 {
				t.Fatalf("no groups, but shard %d is on %d", s, g)
			}
		}
		return
	}
	counts := map[int]int{}
	for _, g := range gids {
		counts[g] = 0
	}
	for _, g := range shards {
		counts[g]++
	}
	lo, hi := NShards+1, -1
	for _, c := range counts {
		lo, hi = min(lo, c), max(hi, c)
	}
	if hi-lo > 1 {
		t.Fatalf("unbalanced: %v", counts)
	}
}

// configsSnapshot copies a replica's configuration history.
func (sc *ShardCtrler) configsSnapshot() []Config {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	out := make([]Config, len(sc.configs))
	for i, c := range sc.configs {
		out[i] = c.clone()
	}
	return out
}

func checkSameConfig(t *testing.T, c1, c2 Config) {
	t.Helper()
	if c1.Num != c2.Num || c1.Shards != c2.Shards || len(c1.Groups) != len(c2.Groups) {
		t.Fatalf("configs differ:\n%+v\n%+v", c1, c2)
	}
	for gid, sa := range c1.Groups {
		sa1, ok := c2.Groups[gid]
		if !ok || fmt.Sprint(sa) != fmt.Sprint(sa1) {
			t.Fatalf("group %d differs: %v vs %v", gid, sa, sa1)
		}
	}
}

func TestBasic(t *testing.T) {
	const nservers = 3
	cfg := makeConfig(t, nservers, false)
	ck := cfg.makeClient()

	t.Log("basic leave/join")
	var cfa []Config
	cfa = append(cfa, ck.Query(-1))
	check(t, []int{}, ck)

	gid1 := 1
	ck.Join(map[int][]string{gid1: {"x", "y", "z"}})
	check(t, []int{gid1}, ck)
	cfa = append(cfa, ck.Query(-1))

	gid2 := 2
	ck.Join(map[int][]string{gid2: {"a", "b", "c"}})
	check(t, []int{gid1, gid2}, ck)
	cfa = append(cfa, ck.Query(-1))

	if sa1 := ck.Query(-1).Groups[gid1]; fmt.Sprint(sa1) != fmt.Sprint([]string{"x", "y", "z"}) {
		t.Fatalf("wrong servers for gid %d: %v", gid1, sa1)
	}

	ck.Leave([]int{gid1})
	check(t, []int{gid2}, ck)
	cfa = append(cfa, ck.Query(-1))

	ck.Leave([]int{gid2})
	cfa = append(cfa, ck.Query(-1))
	check(t, []int{}, ck)

	t.Log("historical queries")
	for s := 0; s < nservers; s++ {
		cfg.shutdownServer(s)
		for i := 0; i < len(cfa); i++ {
			checkSameConfig(t, cfa[i], ck.Query(cfa[i].Num))
		}
		cfg.startServer(s)
		cfg.connectAll()
	}

	t.Log("move")
	{
		gid3, gid4 := 503, 504
		ck.Join(map[int][]string{gid3: {"3a", "3b", "3c"}})
		ck.Join(map[int][]string{gid4: {"4a", "4b", "4c"}})
		for i := 0; i < NShards; i++ {
			if i < NShards/2 {
				ck.Move(i, gid3)
			} else {
				ck.Move(i, gid4)
			}
		}
		c := ck.Query(-1)
		for i := 0; i < NShards; i++ {
			want := gid4
			if i < NShards/2 {
				want = gid3
			}
			if c.Shards[i] != want {
				t.Fatalf("shard %d on %d after Move, want %d", i, c.Shards[i], want)
			}
		}
		// A move to a group that does not exist is ignored.
		ck.Move(0, 999)
		if c2 := ck.Query(-1); c2.Shards[0] != gid3 {
			t.Fatalf("invalid Move took effect")
		}
		ck.Leave([]int{gid3})
		ck.Leave([]int{gid4})
	}

	t.Log("concurrent leave/join")
	const npara = 10
	gids := make([]int, npara)
	var wg sync.WaitGroup
	for xi := 0; xi < npara; xi++ {
		gids[xi] = xi*10 + 100
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cka := cfg.makeClient()
			gid := gids[i]
			cka.Join(map[int][]string{gid + 1000: {"a", "b", "c"}})
			cka.Join(map[int][]string{gid: {"a", "b", "c"}})
			cka.Leave([]int{gid + 1000})
		}(xi)
	}
	wg.Wait()
	check(t, gids, ck)

	t.Log("minimal transfers after joins")
	c1 := ck.Query(-1)
	for i := 0; i < 5; i++ {
		ck.Join(map[int][]string{npara*10 + 100 + i: {"a", "b", "c"}})
	}
	c2 := ck.Query(-1)
	// The joins may only have moved shards onto the new groups.
	for j := 0; j < NShards; j++ {
		if c1.Shards[j] != c2.Shards[j] && c2.Shards[j] < npara*10+100 {
			t.Fatalf("shard %d moved between old groups (%d -> %d) on Join", j, c1.Shards[j], c2.Shards[j])
		}
	}

	t.Log("minimal transfers after leaves")
	for i := 0; i < 5; i++ {
		ck.Leave([]int{npara*10 + 100 + i})
	}
	c3 := ck.Query(-1)
	for j := 0; j < NShards; j++ {
		if c2.Shards[j] < npara*10+100 && c3.Shards[j] != c2.Shards[j] {
			t.Fatalf("shard %d of a remaining group moved (%d -> %d) on Leave", j, c2.Shards[j], c3.Shards[j])
		}
	}
	checkReplicasAgree(t, cfg)
}

func TestMulti(t *testing.T) {
	const nservers = 3
	cfg := makeConfig(t, nservers, false)
	ck := cfg.makeClient()

	t.Log("multi-group join/leave")
	gid1, gid2, gid3 := 1, 2, 3
	ck.Join(map[int][]string{gid1: {"x", "y", "z"}, gid2: {"a", "b", "c"}, gid3: {"j", "k", "l"}})
	check(t, []int{gid1, gid2, gid3}, ck)
	ck.Leave([]int{gid1, gid3})
	check(t, []int{gid2}, ck)

	t.Log("concurrent multi leave/join")
	const npara = 10
	gids := make([]int, npara)
	var wg sync.WaitGroup
	for xi := 0; xi < npara; xi++ {
		gids[xi] = xi + 1000
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cka := cfg.makeClient()
			gid := gids[i]
			cka.Join(map[int][]string{gid: {"a", "b", "c"}, gid + 1000: {"d"}, gid + 2000: {"e"}})
			cka.Leave([]int{gid + 1000, gid + 2000})
		}(xi)
	}
	wg.Wait()
	check(t, append(gids, gid2), ck)

	t.Log("minimal transfers after multijoins")
	c1 := ck.Query(-1)
	m := map[int][]string{}
	for i := 0; i < 5; i++ {
		m[npara+1+i] = []string{"a", "b", "c"}
	}
	ck.Join(m)
	c2 := ck.Query(-1)
	for j := 0; j < NShards; j++ {
		if c1.Shards[j] != c2.Shards[j] && c2.Shards[j] > npara+5 {
			t.Fatalf("shard %d moved between old groups on multi-Join", j)
		}
	}

	t.Log("minimal transfers after multileaves")
	var l []int
	for i := 0; i < 5; i++ {
		l = append(l, npara+1+i)
	}
	ck.Leave(l)
	c3 := ck.Query(-1)
	for j := 0; j < NShards; j++ {
		if c2.Shards[j] > npara+5 && c3.Shards[j] != c2.Shards[j] {
			t.Fatalf("shard %d of a remaining group moved on multi-Leave", j)
		}
	}

	t.Log("check Query(-1) with concurrent Join")
	{
		var wg sync.WaitGroup
		ck2 := cfg.makeClient()
		var mu sync.Mutex
		var queried []Config
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				c := ck2.Query(-1)
				mu.Lock()
				queried = append(queried, c)
				mu.Unlock()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				ck.Join(map[int][]string{5000 + i: {"q"}})
			}
		}()
		wg.Wait()
		// One client's successive Query(-1) results never go backwards.
		for i := 1; i < len(queried); i++ {
			if queried[i].Num < queried[i-1].Num {
				t.Fatalf("Query(-1) went backwards: %d after %d", queried[i].Num, queried[i-1].Num)
			}
		}
	}
	checkReplicasAgree(t, cfg)
}

// Configurations survive crashes of a minority, and of all replicas.
func TestCrash(t *testing.T) {
	const nservers = 3
	cfg := makeConfig(t, nservers, false)
	ck := cfg.makeClient()
	ck.Join(map[int][]string{1: {"a"}, 2: {"b"}})
	before := ck.Query(-1)

	cfg.shutdownServer(0)
	ck.Join(map[int][]string{3: {"c"}})
	check(t, []int{1, 2, 3}, ck)

	for i := 0; i < nservers; i++ {
		if cfg.servers[i] != nil {
			cfg.shutdownServer(i)
		}
	}
	for i := 0; i < nservers; i++ {
		cfg.startServer(i)
	}
	cfg.connectAll()
	check(t, []int{1, 2, 3}, ck)
	checkSameConfig(t, before, ck.Query(before.Num))
	checkReplicasAgree(t, cfg)
}

// Join/Leave/Move from several clients on an unreliable network: lost
// replies cause retries, which duplicate detection must absorb (each
// Join/Leave must create exactly one configuration).
func TestUnreliableExactlyOnce(t *testing.T) {
	const nservers = 3
	cfg := makeConfig(t, nservers, true)
	const nclients = 4
	const opsEach = 6 // join, leave, join, leave, ... of the client's own group
	var wg sync.WaitGroup
	for c := 0; c < nclients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck := cfg.makeClient()
			gid := 10 + c
			for i := 0; i < opsEach/2; i++ {
				ck.Join(map[int][]string{gid: {"s"}})
				ck.Leave([]int{gid})
			}
		}(c)
	}
	wg.Wait()
	cfg.net.Reliable(true)
	c := cfg.makeClient().Query(-1)
	if want := nclients * opsEach; c.Num != want {
		t.Fatalf("latest config is %d after %d mutations; duplicates applied or lost", c.Num, want)
	}
	if len(c.Groups) != 0 {
		t.Fatalf("groups left over: %v", c.Groups)
	}
	checkReplicasAgree(t, cfg)
}

// checkReplicasAgree waits for all live replicas to apply the same number
// of configurations, then checks they hold identical histories. This is
// the test that rebalancing is deterministic: each replica computed its
// configurations independently.
func checkReplicasAgree(t *testing.T, cfg *config) {
	t.Helper()
	// Commit one more operation so that followers learn the commit index.
	cfg.makeClient().Query(-1)
	deadline := time.Now().Add(5 * time.Second)
	for {
		var histories [][]Config
		for _, s := range cfg.servers {
			if s == nil {
				continue
			}
			// Read each replica's local state directly: a Query would be
			// answered by the leader only.
			histories = append(histories, s.configsSnapshot())
		}
		same := true
		for _, h := range histories[1:] {
			if len(h) != len(histories[0]) {
				same = false
			}
		}
		if same {
			for _, h := range histories[1:] {
				for i := range h {
					checkSameConfig(t, histories[0][i], h[i])
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not converge on the same number of configs")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ---- rebalance unit tests ------------------------------------------------

// optimalMoves computes, by brute force over which groups receive the +1
// targets, the minimum number of shards any balanced assignment must move.
func optimalMoves(shards [NShards]int, gids []int) int {
	n := len(gids)
	if n == 0 {
		return 0 // everything goes to GID 0, where (after normalise) it already is
	}
	count := map[int]int{}
	for _, g := range shards {
		count[g]++
	}
	base, extra := NShards/n, NShards%n
	best := -1
	for mask := 0; mask < 1<<n; mask++ {
		bits := 0
		for i := 0; i < n; i++ {
			if mask&(1<<i) != 0 {
				bits++
			}
		}
		if bits != extra {
			continue
		}
		kept := 0
		for i, g := range gids {
			target := base
			if mask&(1<<i) != 0 {
				target++
			}
			kept += min(count[g], target)
		}
		best = max(best, kept)
	}
	return NShards - best
}

func TestRebalanceProperties(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for trial := 0; trial < 3000; trial++ {
		ngroups := rng.Intn(13) // includes 0 groups and more groups than shards
		gidSet := map[int]bool{}
		for len(gidSet) < ngroups {
			gidSet[1+rng.Intn(30)] = true
		}
		var gids []int
		for g := range gidSet {
			gids = append(gids, g)
		}
		var shards [NShards]int
		for s := range shards {
			// Some shards on current groups, some on departed or no group.
			if len(gids) > 0 && rng.Intn(4) != 0 {
				shards[s] = gids[rng.Intn(len(gids))]
			} else {
				shards[s] = rng.Intn(40)
			}
		}

		got := rebalance(shards, gids)
		sorted := append([]int(nil), gids...)
		sort.Ints(sorted)

		// Valid and balanced.
		for s, g := range got {
			if len(gids) > 0 && !gidSet[g] {
				t.Fatalf("trial %d: shard %d assigned to %d, not a group", trial, s, g)
			}
		}
		checkBalanced(t, got, sorted)

		// Deterministic, whatever order the GIDs are given in.
		rng.Shuffle(len(gids), func(i, j int) { gids[i], gids[j] = gids[j], gids[i] })
		if again := rebalance(shards, gids); again != got {
			t.Fatalf("trial %d: rebalance not deterministic: %v vs %v", trial, got, again)
		}

		// Minimal movement. Shards on departed groups must move, so they
		// count; optimalMoves sees them as on a GID outside the set.
		norm := normalise(shards, gidSet)
		moves := 0
		for s := range norm {
			if norm[s] != got[s] {
				moves++
			}
		}
		if len(sorted) <= 12 {
			want := optimalMoves(norm, sorted)
			if moves != want {
				t.Fatalf("trial %d: %d shards moved, optimum is %d\nfrom %v\nto   %v groups %v",
					trial, moves, want, shards, got, sorted)
			}
		}
	}
}

// normalise maps shards on non-member GIDs to GID 0 (unassigned), so that
// the brute force counts them as orphans that must move.
func normalise(shards [NShards]int, member map[int]bool) [NShards]int {
	for s, g := range shards {
		if !member[g] {
			shards[s] = 0
		}
	}
	return shards
}
