// Package protocol defines the RPC messages exchanged between workers and
// the coordinator, plus a small client that adds timeouts and reconnection
// to net/rpc.
//
// The protocol is pull-based, as in the paper: idle workers ask the
// coordinator for work, so the coordinator never needs to know worker
// addresses and a worker that disappears simply stops asking.
//
//	Worker                               Coordinator
//	  |--- Coordinator.RequestTask ------->|  assign an idle task, start its timer
//	  |<-- Task{Map|Reduce|Wait|Exit} -----|
//	  |    ... run task, commit files ...  |
//	  |--- Coordinator.ReportTask -------->|  accept the first success, ignore the rest
//	  |<-- ReportReply{Accepted} ----------|
package protocol

import (
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/input"
)

// ServiceName is the name the coordinator registers with net/rpc.
const ServiceName = "Coordinator"

// Kind says what a worker should do next.
type Kind int

const (
	// KindWait: nothing is assignable right now (e.g. the last map tasks
	// are still running, and reduce cannot start until they finish).
	KindWait Kind = iota + 1
	KindMap
	KindReduce
	// KindExit: the job is complete; the worker should exit.
	KindExit
)

func (k Kind) String() string {
	switch k {
	case KindWait:
		return "wait"
	case KindMap:
		return "map"
	case KindReduce:
		return "reduce"
	case KindExit:
		return "exit"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// RequestTaskArgs is sent by a worker that wants work.
type RequestTaskArgs struct {
	WorkerID string
}

// Task is the coordinator's answer to RequestTask.
type Task struct {
	Kind Kind

	// JobID is random per coordinator run. Reports carry it back, so a
	// worker left over from a previous run on the same socket cannot
	// complete a task in this run.
	JobID string
	// AttemptID is unique across the whole job and identifies this
	// particular execution of the task. See coordinator.task for why.
	AttemptID uint64
	Index     int

	App         string
	Dir         string // job directory holding intermediate and output files
	NMap        int
	NReduce     int
	UseCombiner bool

	Split       input.Split // map tasks: the input to process
	MapAttempts []uint64    // reduce tasks: which attempt of each map task to read

	RetryAfter time.Duration // wait tasks: how long to sleep before asking again
}

// TaskStats are counters a worker reports with a successful task. The
// coordinator only aggregates stats from accepted reports, so duplicates
// do not inflate the totals.
type TaskStats struct {
	InputBytes    int64 // bytes of input read (map) or intermediate data read (reduce)
	EmittedPairs  int64 // pairs produced by Map before combining
	WrittenPairs  int64 // pairs written to intermediate files (after combining)
	WrittenBytes  int64 // bytes written to intermediate files (map) or output (reduce)
	OutputRecords int64 // lines written to mr-out-* (reduce)
}

// ReportArgs is sent when an attempt finishes, successfully or not.
type ReportArgs struct {
	WorkerID  string
	JobID     string
	AttemptID uint64
	Kind      Kind
	Index     int
	OK        bool
	Error     string
	Stats     TaskStats
}

// ReportReply tells the worker whether its report changed the job state.
type ReportReply struct {
	Accepted bool
	Reason   string // why a report was ignored, for logs and tests
}

// ErrTimeout is returned when the coordinator does not answer in time.
var ErrTimeout = errors.New("rpc timed out")

// Client is a net/rpc client that reconnects lazily and bounds every call
// with a timeout. net/rpc itself has neither: a call on a broken connection
// fails forever, and a call to a hung server blocks forever.
type Client struct {
	network, address string
	timeout          time.Duration

	mu sync.Mutex
	c  *rpc.Client
}

// NewClient returns a client; no connection is made until the first call.
func NewClient(network, address string, timeout time.Duration) *Client {
	return &Client{network: network, address: address, timeout: timeout}
}

// Call invokes method on the coordinator. reply must be a pointer to a
// freshly zeroed value: gob omits zero-valued fields on the wire, so
// decoding into a reused struct can leave stale fields from the previous
// reply in place.
func (cl *Client) Call(method string, args, reply any) error {
	c, err := cl.conn()
	if err != nil {
		return err
	}
	call := c.Go(ServiceName+"."+method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			// Errors returned by the handler arrive as rpc.ServerError and
			// leave the connection usable; anything else (EOF, reset,
			// ErrShutdown) means the connection is dead.
			var se rpc.ServerError
			if !errors.As(call.Error, &se) {
				cl.drop(c)
			}
		}
		return call.Error
	case <-time.After(cl.timeout):
		cl.drop(c)
		return ErrTimeout
	}
}

func (cl *Client) conn() (*rpc.Client, error) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.c != nil {
		return cl.c, nil
	}
	conn, err := net.DialTimeout(cl.network, cl.address, cl.timeout)
	if err != nil {
		return nil, err
	}
	cl.c = rpc.NewClient(conn)
	return cl.c, nil
}

func (cl *Client) drop(c *rpc.Client) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.c == c {
		cl.c.Close()
		cl.c = nil
	}
}

// Close releases the connection, if any.
func (cl *Client) Close() {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.c != nil {
		cl.c.Close()
		cl.c = nil
	}
}
