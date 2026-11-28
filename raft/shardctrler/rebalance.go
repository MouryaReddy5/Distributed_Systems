package shardctrler

import "sort"

// rebalance assigns shards to the given groups so that
//
//  1. the assignment is balanced: shard counts differ by at most one
//     between any two groups (when there are more groups than shards, the
//     extra groups get none);
//  2. as few shards as possible change group, since every move costs a
//     data transfer between replica groups;
//  3. the result depends only on the inputs. Every controller replica runs
//     this independently while applying the same log entry, so any
//     dependence on Go's randomised map iteration order would make
//     replicas disagree about the configuration.
//
// shards is the current assignment; entries naming a GID not in gids
// (a group that just left, or 0) are treated as unassigned.
//
// Why this is minimal: with n groups, a balanced assignment gives every
// group base = NShards/n shards and extra = NShards%n groups one more. A
// shard stays put only if its group is not over its target, so the number
// of shards that can stay is the sum over groups of min(count, target).
// That sum is largest when the +1 targets go to the groups that currently
// hold the most shards, which is the order used below (ties broken by GID
// for determinism). Groups give up only their excess, and only orphaned or
// excess shards are handed out.
func rebalance(shards [NShards]int, gids []int) [NShards]int {
	var out [NShards]int
	if len(gids) == 0 {
		return out // all shards unassigned (GID 0)
	}
	gids = append([]int(nil), gids...)
	sort.Ints(gids)

	owned := make(map[int][]int, len(gids)) // GID -> shards it keeps, ascending
	for _, g := range gids {
		owned[g] = nil
	}
	var free []int
	for s, g := range shards {
		if _, ok := owned[g]; ok {
			owned[g] = append(owned[g], s)
		} else {
			free = append(free, s)
		}
	}

	// Rank groups: most shards first, then lowest GID.
	order := append([]int(nil), gids...)
	sort.SliceStable(order, func(i, j int) bool {
		ci, cj := len(owned[order[i]]), len(owned[order[j]])
		if ci != cj {
			return ci > cj
		}
		return order[i] < order[j]
	})
	base, extra := NShards/len(gids), NShards%len(gids)
	target := make(map[int]int, len(gids))
	for rank, g := range order {
		target[g] = base
		if rank < extra {
			target[g]++
		}
	}

	// Release excess shards (highest-numbered first, so what stays is
	// predictable), then fill groups that are short, lowest shard first.
	for _, g := range order {
		for len(owned[g]) > target[g] {
			last := owned[g][len(owned[g])-1]
			owned[g] = owned[g][:len(owned[g])-1]
			free = append(free, last)
		}
	}
	sort.Ints(free)
	for _, g := range order {
		for len(owned[g]) < target[g] {
			owned[g] = append(owned[g], free[0])
			free = free[1:]
		}
	}

	for g, ss := range owned {
		for _, s := range ss {
			out[s] = g
		}
	}
	return out
}
