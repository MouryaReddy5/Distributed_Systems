package linearizability

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func reg(client int, op, value int, call int64, out int, ret int64) Operation {
	return Operation{ClientID: client, Input: RegisterInput{Op: op, Value: value}, Call: call, Output: out, Return: ret}
}

func kv(client int, op int, key, value string, call int64, out string, ret int64) Operation {
	return Operation{ClientID: client, Input: KVInput{Op: op, Key: key, Value: value}, Call: call,
		Output: KVOutput{Value: out}, Return: ret}
}

func TestRegisterHandWritten(t *testing.T) {
	cases := []struct {
		name string
		ok   bool
		h    []Operation
	}{
		{"empty", true, nil},
		{"sequential write then read", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 10),
			reg(1, RegRead, 0, 20, 1, 30),
		}},
		{"stale read after write returned", false, []Operation{
			reg(0, RegWrite, 1, 0, 0, 10),
			reg(1, RegRead, 0, 20, 0, 30),
		}},
		{"read concurrent with write may see either value (old)", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 100),
			reg(1, RegRead, 0, 10, 0, 20),
		}},
		{"read concurrent with write may see either value (new)", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 100),
			reg(1, RegRead, 0, 10, 1, 20),
		}},
		// Two reads during one write: once one read has seen the new value,
		// a read that starts after it returned cannot see the old one.
		{"new-old inversion", false, []Operation{
			reg(0, RegWrite, 1, 0, 0, 100),
			reg(1, RegRead, 0, 10, 1, 20),
			reg(2, RegRead, 0, 30, 0, 40),
		}},
		{"old-new is fine", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 100),
			reg(1, RegRead, 0, 10, 0, 20),
			reg(2, RegRead, 0, 30, 1, 40),
		}},
		{"value never written", false, []Operation{
			reg(0, RegWrite, 1, 0, 0, 10),
			reg(1, RegRead, 0, 0, 7, 10),
		}},
		// Concurrent writes 1 and 2; reads must agree on which was last.
		{"writes ordered consistently", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 50),
			reg(1, RegWrite, 2, 0, 0, 50),
			reg(2, RegRead, 0, 60, 2, 70),
			reg(3, RegRead, 0, 80, 2, 90),
		}},
		{"writes ordered inconsistently", false, []Operation{
			reg(0, RegWrite, 1, 0, 0, 50),
			reg(1, RegWrite, 2, 0, 0, 50),
			reg(2, RegRead, 0, 60, 2, 70),
			reg(3, RegRead, 0, 80, 1, 90),
		}},
		// A call and a return with the same timestamp count as overlapping.
		{"timestamp tie is permissive", true, []Operation{
			reg(0, RegWrite, 1, 0, 0, 10),
			reg(1, RegRead, 0, 10, 0, 20),
		}},
	}
	for _, c := range cases {
		if got := CheckOperations(RegisterModel, c.h); got != c.ok {
			t.Errorf("%s: linearizable = %v, want %v", c.name, got, c.ok)
		}
	}
}

func TestKVHandWritten(t *testing.T) {
	ok := []Operation{
		kv(0, KVPut, "x", "a", 0, "", 10),
		kv(1, KVAppend, "x", "b", 5, "", 25),
		kv(2, KVGet, "x", "", 20, "ab", 30),
		kv(0, KVGet, "y", "", 11, "", 12), // missing key reads as ""
	}
	if !CheckOperations(KVModel, ok) {
		t.Fatal("linearizable KV history rejected")
	}

	// Append concurrent with a get that sees it, then a later get that
	// does not: impossible.
	bad := []Operation{
		kv(0, KVPut, "x", "a", 0, "", 10),
		kv(1, KVAppend, "x", "b", 20, "", 100),
		kv(2, KVGet, "x", "", 30, "ab", 40),
		kv(3, KVGet, "x", "", 50, "a", 60),
		kv(4, KVPut, "other", "z", 0, "", 1000), // independent key, fine
	}
	rep := CheckOperationsTimeout(KVModel, bad, 0)
	if rep.Result != Illegal {
		t.Fatalf("non-linearizable KV history accepted: %v", rep.Result)
	}
	if rep.Partitions != 2 {
		t.Fatalf("expected 2 partitions (keys x and other), got %d", rep.Partitions)
	}
	if rep.Explanation == "" {
		t.Fatal("no explanation for an illegal history")
	}

	// A duplicated append (executed twice) is caught.
	dup := []Operation{
		kv(0, KVAppend, "k", "1", 0, "", 10),
		kv(1, KVGet, "k", "", 20, "11", 30),
	}
	if CheckOperations(KVModel, dup) {
		t.Fatal("history with a duplicated append accepted")
	}
}

// bruteForce decides linearizability by trying every order of the
// operations that respects real time. It is exponential and only usable
// for tiny histories, which is the point: it is too simple to be wrong.
func bruteForce(m Model, ops []Operation) bool {
	m = fillDefaults(m)
	n := len(ops)
	used := make([]bool, n)
	var try func(state any, done int) bool
	try = func(state any, done int) bool {
		if done == n {
			return true
		}
		for i := 0; i < n; i++ {
			if used[i] {
				continue
			}
			// i can go next only if no unused op returned strictly before
			// i was called (ties count as overlapping, as in the checker).
			minimal := true
			for j := 0; j < n; j++ {
				if !used[j] && j != i && ops[j].Return < ops[i].Call {
					minimal = false
					break
				}
			}
			if !minimal {
				continue
			}
			if ok, next := m.Step(state, ops[i].Input, ops[i].Output); ok {
				used[i] = true
				if try(next, done+1) {
					return true
				}
				used[i] = false
			}
		}
		return false
	}
	return try(m.Init(), 0)
}

// The checker and the brute-force oracle must agree on thousands of random
// small register histories, a mix of linearizable and not.
func TestAgreesWithBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	agreeOk, agreeBad := 0, 0
	for trial := 0; trial < 5000; trial++ {
		n := 1 + rng.Intn(7)
		ops := make([]Operation, n)
		for i := range ops {
			call := int64(rng.Intn(20))
			ret := call + int64(rng.Intn(8))
			if rng.Intn(2) == 0 {
				ops[i] = reg(i, RegWrite, rng.Intn(3), call, 0, ret)
			} else {
				ops[i] = reg(i, RegRead, 0, call, rng.Intn(3), ret)
			}
		}
		want := bruteForce(RegisterModel, ops)
		if got := CheckOperations(RegisterModel, ops); got != want {
			t.Fatalf("trial %d: checker says %v, brute force says %v for %+v", trial, got, want, ops)
		}
		if want {
			agreeOk++
		} else {
			agreeBad++
		}
	}
	// Make sure the generator produced both kinds, or the test proves little.
	if agreeOk < 500 || agreeBad < 500 {
		t.Fatalf("unbalanced sample: %d linearizable, %d not", agreeOk, agreeBad)
	}
	t.Logf("agreed on %d linearizable and %d non-linearizable histories", agreeOk, agreeBad)
}

// recordRealKV runs clients against a mutex-protected map (which is
// linearizable by construction) and records the history with a logical
// clock. Each operation's linearization point (inside the lock) lies
// strictly between its recorded call and return.
func recordRealKV(clients, opsPerClient, keys int, seed int64) []Operation {
	var clock atomic.Int64
	var mu sync.Mutex
	data := map[string]string{}
	var hmu sync.Mutex
	var history []Operation
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(c)))
			for i := 0; i < opsPerClient; i++ {
				key := fmt.Sprint(rng.Intn(keys))
				in := KVInput{Op: rng.Intn(3), Key: key, Value: fmt.Sprintf("[%d.%d]", c, i)}
				call := clock.Add(1)
				mu.Lock()
				var out KVOutput
				switch in.Op {
				case KVGet:
					out.Value = data[key]
				case KVPut:
					data[key] = in.Value
				case KVAppend:
					data[key] += in.Value
				}
				mu.Unlock()
				ret := clock.Add(1)
				hmu.Lock()
				history = append(history, Operation{ClientID: c, Input: in, Call: call, Output: out, Return: ret})
				hmu.Unlock()
			}
		}(c)
	}
	wg.Wait()
	return history
}

func TestRealObjectHistoriesAreLinearizable(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		h := recordRealKV(8, 200, 3, seed*100)
		if rep := CheckOperationsTimeout(KVModel, h, 10*time.Second); rep.Result != Ok {
			t.Fatalf("seed %d: history from a linearizable object judged %v\n%s", seed, rep.Result, rep.Explanation)
		}
	}
}

// Corrupting one Get result in a real history must (almost always) be
// caught. A corrupted value that never existed for that key is caught
// with certainty, so that is what the test injects.
func TestCorruptedHistoriesAreRejected(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for seed := int64(0); seed < 20; seed++ {
		h := recordRealKV(6, 100, 2, seed*100)
		var gets []int
		for i, op := range h {
			if op.Input.(KVInput).Op == KVGet {
				gets = append(gets, i)
			}
		}
		if len(gets) == 0 {
			continue
		}
		i := gets[rng.Intn(len(gets))]
		h[i].Output = KVOutput{Value: h[i].Output.(KVOutput).Value + "[never-written]"}
		if rep := CheckOperationsTimeout(KVModel, h, 10*time.Second); rep.Result != Illegal {
			t.Fatalf("seed %d: corrupted history judged %v", seed, rep.Result)
		}
	}
}

// A pathological history (many fully concurrent writes and reads of one
// register) must hit the timeout and say Unknown rather than hang or guess.
func TestTimeoutGivesUnknown(t *testing.T) {
	var h []Operation
	for i := 0; i < 400; i++ {
		h = append(h, reg(i, RegWrite, i, 0, 0, 1000))
	}
	for i := 0; i < 400; i++ {
		h = append(h, reg(1000+i, RegRead, 0, 0, (i*7919)%400, 1000))
	}
	h = append(h, reg(9999, RegRead, 0, 2000, -1, 2001)) // impossible, forces exhaustive search
	start := time.Now()
	rep := CheckOperationsTimeout(RegisterModel, h, 200*time.Millisecond)
	if rep.Result != Unknown {
		t.Fatalf("expected Unknown, got %v", rep.Result)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("timeout not honoured: took %v", time.Since(start))
	}
}
