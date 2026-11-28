package linearizability

import "fmt"

// KV operation kinds.
const (
	KVGet = iota
	KVPut
	KVAppend
)

// KVInput is the input of one key/value operation.
type KVInput struct {
	Op    int // KVGet, KVPut or KVAppend
	Key   string
	Value string // for Put and Append
}

// KVOutput is the output of one key/value operation.
type KVOutput struct {
	Value string // for Get: the value read ("" for a missing key)
}

// KVModel is the sequential specification of a key/value store with Get,
// Put and Append, where a missing key reads as "". Histories are
// partitioned by key: operations on different keys never constrain each
// other, so each key's history is checked on its own (the state is just
// that key's string).
var KVModel = Model{
	Partition: func(history []Operation) [][]Operation {
		byKey := map[string][]Operation{}
		var order []string // deterministic partition order
		for _, op := range history {
			k := op.Input.(KVInput).Key
			if _, ok := byKey[k]; !ok {
				order = append(order, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		parts := make([][]Operation, 0, len(order))
		for _, k := range order {
			parts = append(parts, byKey[k])
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		s := state.(string)
		in := input.(KVInput)
		switch in.Op {
		case KVGet:
			return output.(KVOutput).Value == s, s
		case KVPut:
			return true, in.Value
		case KVAppend:
			return true, s + in.Value
		}
		panic(fmt.Sprintf("linearizability: unknown KV op %d", in.Op))
	},
	DescribeOperation: func(input, output any) string {
		in := input.(KVInput)
		switch in.Op {
		case KVGet:
			return fmt.Sprintf("get(%q) -> %q", in.Key, output.(KVOutput).Value)
		case KVPut:
			return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
		default:
			return fmt.Sprintf("append(%q, %q)", in.Key, in.Value)
		}
	},
}

// Register operation kinds.
const (
	RegRead = iota
	RegWrite
)

// RegisterInput is the input of one register operation; Value is the
// value written (ignored for reads).
type RegisterInput struct {
	Op    int
	Value int
}

// RegisterModel is a single integer register starting at 0. Output of a
// read is the int read; output of a write is ignored. It is used by the
// checker's own tests.
var RegisterModel = Model{
	Init: func() any { return 0 },
	Step: func(state, input, output any) (bool, any) {
		in := input.(RegisterInput)
		if in.Op == RegWrite {
			return true, in.Value
		}
		return output.(int) == state.(int), state
	},
	DescribeOperation: func(input, output any) string {
		in := input.(RegisterInput)
		if in.Op == RegWrite {
			return fmt.Sprintf("write(%d)", in.Value)
		}
		return fmt.Sprintf("read() -> %v", output)
	},
}
