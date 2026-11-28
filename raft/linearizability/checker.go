// Package linearizability checks whether a recorded history of concurrent
// operations is linearizable with respect to a sequential model.
//
// A history is linearizable if every operation can be assigned a single
// instant, somewhere between the moment it was called and the moment it
// returned, such that executing the operations one at a time in the order
// of those instants, against the sequential model, produces exactly the
// outputs that were observed (Herlihy and Wing, 1990).
//
// The search is the Wing-Gong algorithm with the two improvements described
// by Lowe ("Testing for linearizability", 2017) and used by the Porcupine
// checker:
//
//  1. Events are kept in one doubly linked list in time order. The search
//     walks the list trying to linearize a pending call next. It may only
//     pick calls that appear before the first return still in the list:
//     reaching a return means that operation must already have been
//     linearized, so the search backtracks.
//  2. Memoization: the pair (set of linearized operations, model state) is
//     cached. Reaching the same pair along a different path cannot lead
//     anywhere new, so that branch is pruned. This is what turns the
//     exponential worst case into something that finishes on real test
//     histories.
//
// Before searching, the model's Partition function may split the history
// into independent sub-histories (for a key/value store: one per key).
// Linearizability is compositional (it is a local property, Herlihy and
// Wing, Theorem 1), so the whole history is linearizable exactly when each
// part is, and the parts are checked in parallel.
//
// This package was written from scratch for this repository and has no
// dependencies outside the standard library.
package linearizability

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Operation is one completed call: who made it, what was passed and
// returned, and when it started and finished. Call and Return are
// timestamps on any common monotonic clock (tests use nanoseconds since the
// test began). Call must not be after Return.
type Operation struct {
	ClientID int
	Input    any
	Call     int64
	Output   any
	Return   int64
}

// Model is a sequential specification.
type Model struct {
	// Partition optionally splits a history into independent parts. Nil
	// means the history is checked as a whole.
	Partition func(history []Operation) [][]Operation
	// Init returns the initial state.
	Init func() any
	// Step applies input to state. It returns whether output is a legal
	// result of doing so, and the resulting state. It must not modify
	// state in place, because the search keeps old states for
	// backtracking.
	Step func(state, input, output any) (bool, any)
	// Equal reports whether two states are the same. Nil means ==, which
	// is fine for comparable states such as strings and ints.
	Equal func(a, b any) bool
	// DescribeOperation formats an operation for error reports. Optional.
	DescribeOperation func(input, output any) string
}

// Result is the outcome of a check.
type Result int

const (
	// Ok: the history is linearizable.
	Ok Result = iota
	// Illegal: the history is not linearizable.
	Illegal
	// Unknown: the check timed out before reaching a verdict.
	Unknown
)

func (r Result) String() string {
	switch r {
	case Ok:
		return "Ok"
	case Illegal:
		return "Illegal"
	default:
		return "Unknown"
	}
}

// Report is a check result plus, for Illegal results, a description of the
// smallest failing partition to help debugging.
type Report struct {
	Result      Result
	Partitions  int
	Explanation string
}

// CheckOperations reports whether history is linearizable under model,
// with no time limit.
func CheckOperations(model Model, history []Operation) bool {
	return CheckOperationsTimeout(model, history, 0).Result == Ok
}

// CheckOperationsTimeout checks history and gives up after timeout (0 means
// no limit), in which case the result is Unknown unless some partition was
// already found Illegal.
func CheckOperationsTimeout(model Model, history []Operation, timeout time.Duration) Report {
	model = fillDefaults(model)
	for _, op := range history {
		if op.Call > op.Return {
			panic(fmt.Sprintf("linearizability: operation %+v returns before it is called", op))
		}
	}
	parts := [][]Operation{history}
	if model.Partition != nil {
		parts = model.Partition(history)
	}

	var kill atomic.Bool // set to abort all searches (timeout or a failure)
	results := make([]bool, len(parts))
	finished := make([]bool, len(parts))
	var wg sync.WaitGroup
	for i, part := range parts {
		wg.Add(1)
		go func(i int, part []Operation) {
			defer wg.Done()
			ok, done := checkSingle(model, part, &kill)
			results[i], finished[i] = ok, done
			if done && !ok {
				kill.Store(true) // one illegal part settles the answer
			}
		}(i, part)
	}

	allDone := make(chan struct{})
	go func() { wg.Wait(); close(allDone) }()
	if timeout > 0 {
		select {
		case <-allDone:
		case <-time.After(timeout):
			kill.Store(true)
			<-allDone
		}
	} else {
		<-allDone
	}

	rep := Report{Result: Ok, Partitions: len(parts)}
	for i := range parts {
		if finished[i] && !results[i] {
			rep.Result = Illegal
			rep.Explanation = describe(model, parts[i])
			return rep
		}
	}
	for i := range parts {
		if !finished[i] {
			rep.Result = Unknown
		}
	}
	return rep
}

func fillDefaults(m Model) Model {
	if m.Equal == nil {
		m.Equal = func(a, b any) bool { return a == b }
	}
	if m.DescribeOperation == nil {
		m.DescribeOperation = func(in, out any) string { return fmt.Sprintf("%v -> %v", in, out) }
	}
	return m
}

func describe(m Model, part []Operation) string {
	ops := append([]Operation(nil), part...)
	sort.Slice(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
	var b strings.Builder
	fmt.Fprintf(&b, "no linearization exists for these %d operations (sorted by call time):\n", len(ops))
	const limit = 40
	for i, op := range ops {
		if i == limit {
			fmt.Fprintf(&b, "  ... and %d more\n", len(ops)-limit)
			break
		}
		fmt.Fprintf(&b, "  client %d  [%d, %d]  %s\n", op.ClientID, op.Call, op.Return, m.DescribeOperation(op.Input, op.Output))
	}
	return b.String()
}

// ---- the search -----------------------------------------------------------

// node is one event (a call or a return) in the time-ordered list. A call's
// match points at its return; a return's match is nil.
type node struct {
	id         int // operation index within the partition
	isCall     bool
	input      any
	output     any // copied onto the call node so Step can see it
	match      *node
	prev, next *node
}

type event struct {
	id     int
	isCall bool
	time   int64
}

// buildList converts operations into the linked list of events, sorted by
// time. When a call and a return have the same timestamp the call is put
// first, which treats the two operations as overlapping. That is the
// permissive choice: it can only make more histories linearizable, so a
// tie in the clock can never cause a false alarm.
func buildList(ops []Operation) *node {
	events := make([]event, 0, 2*len(ops))
	for i, op := range ops {
		events = append(events, event{i, true, op.Call}, event{i, false, op.Return})
	}
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].time != events[j].time {
			return events[i].time < events[j].time
		}
		return events[i].isCall && !events[j].isCall
	})

	head := &node{}
	returns := make([]*node, len(ops))
	calls := make([]*node, len(ops))
	tail := head
	for _, e := range events {
		n := &node{id: e.id, isCall: e.isCall}
		if e.isCall {
			n.input = ops[e.id].Input
			n.output = ops[e.id].Output
			calls[e.id] = n
		} else {
			returns[e.id] = n
		}
		n.prev = tail
		tail.next = n
		tail = n
	}
	for i := range ops {
		calls[i].match = returns[i]
	}
	return head
}

// lift removes a call and its return from the list (the operation has been
// linearized). unlift restores them; because nodes keep their own prev/next
// pointers, restoring in reverse order of removal is exact.
func lift(call *node) {
	call.prev.next = call.next
	if call.next != nil {
		call.next.prev = call.prev
	}
	ret := call.match
	ret.prev.next = ret.next
	if ret.next != nil {
		ret.next.prev = ret.prev
	}
}

func unlift(call *node) {
	ret := call.match
	ret.prev.next = ret
	if ret.next != nil {
		ret.next.prev = ret
	}
	call.prev.next = call
	if call.next != nil {
		call.next.prev = call
	}
}

// bitset records which operations have been linearized.
type bitset []uint64

func newBitset(n int) bitset { return make(bitset, (n+63)/64) }

func (b bitset) set(i int) bitset   { b[i/64] |= 1 << (uint(i) % 64); return b }
func (b bitset) clear(i int) bitset { b[i/64] &^= 1 << (uint(i) % 64); return b }

func (b bitset) clone() bitset { return append(bitset(nil), b...) }

func (b bitset) equals(o bitset) bool {
	for i := range b {
		if b[i] != o[i] {
			return false
		}
	}
	return true
}

func (b bitset) hash() uint64 {
	h := uint64(14695981039346656037) // FNV-1a over the words
	for _, w := range b {
		h ^= w
		h *= 1099511628211
	}
	return h
}

type cacheEntry struct {
	linearized bitset
	state      any
}

type frame struct {
	call  *node
	state any // state before call was linearized
}

// checkSingle searches one partition. It returns (linearizable, finished);
// finished is false if kill was set before a verdict.
func checkSingle(m Model, ops []Operation, kill *atomic.Bool) (bool, bool) {
	if len(ops) == 0 {
		return true, true
	}
	head := buildList(ops)
	state := m.Init()
	linearized := newBitset(len(ops))
	cache := map[uint64][]cacheEntry{}
	seen := func(e cacheEntry) bool {
		for _, c := range cache[e.linearized.hash()] {
			if c.linearized.equals(e.linearized) && m.Equal(c.state, e.state) {
				return true
			}
		}
		return false
	}
	var stack []frame

	entry := head.next
	steps := 0
	for head.next != nil {
		if steps++; steps%1024 == 0 && kill.Load() {
			return false, false
		}
		if entry.isCall {
			ok, newState := m.Step(state, entry.input, entry.output)
			if ok {
				next := cacheEntry{linearized.clone().set(entry.id), newState}
				if !seen(next) {
					h := next.linearized.hash()
					cache[h] = append(cache[h], next)
					stack = append(stack, frame{entry, state})
					state = newState
					linearized.set(entry.id)
					lift(entry)
					entry = head.next
					continue
				}
			}
			entry = entry.next
			continue
		}
		// entry is a return: its operation is not yet linearized, and
		// every later candidate started after it returned, so this path
		// is dead. Undo the most recent choice and try the next option.
		if len(stack) == 0 {
			return false, true
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized.clear(top.call.id)
		unlift(top.call)
		entry = top.call.next
	}
	return true, true
}
