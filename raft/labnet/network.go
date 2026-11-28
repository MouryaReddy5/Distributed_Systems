// Package labnet is a simulated RPC network for testing distributed
// protocols inside one process.
//
// Real networks lose, delay and reorder messages, and real servers crash.
// Reproducing those faults with real sockets is slow and hard to control, so
// the tests in this module run every server in the same process and connect
// them through this package instead. A test can:
//
//   - connect and disconnect individual client ends (to build partitions),
//   - make the network unreliable (drop about 10% of requests and 10% of
//     replies, and add up to 27ms of random delay),
//   - make it reorder replies by holding some of them back for up to ~2.2s,
//   - make calls to unreachable servers take up to 7s to fail, like a real
//     RPC timeout, instead of failing at once,
//   - remove a server entirely, which models a crash: any reply it produces
//     afterwards is thrown away.
//
// Arguments and replies are always encoded with encoding/gob and decoded on
// the other side, even though both ends share an address space. That keeps
// the simulation honest: a caller and a handler never share memory, fields
// that gob cannot carry (unexported ones) are lost exactly as they would be
// over a wire, and the byte counts that tests check are the real encoded
// sizes.
//
// A call returns true only if a reply arrived. False means "no reply": the
// request may or may not have been executed, which is precisely the
// ambiguity a real RPC client faces and the reason the services built on
// top need duplicate detection.
package labnet

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Fault-injection parameters. They match the behaviour the MIT 6.5840 test
// suites were tuned against, so the timing assumptions in the Raft tests
// (election within ~5s, heartbeats ≤10/s) carry over.
const (
	maxShortDelay     = 27 * time.Millisecond // unreliable mode: delay before delivery
	dropPerMille      = 100                   // unreliable mode: P(drop request) = P(drop reply) = 10%
	maxLongDelay      = 7000                  // ms; call to an unreachable server with long delays on
	maxShortTimeout   = 100                   // ms; call to an unreachable server with long delays off
	reorderPerMille   = 600                   // out of 900: share of replies held back when reordering
	reorderBaseDelay  = 200                   // ms
	reorderExtraDelay = 2000                  // ms, upper bound of the random extra
	deathPollInterval = 100 * time.Millisecond
)

// Network connects ClientEnds to Servers and injects faults.
type Network struct {
	mu             sync.Mutex
	reliable       bool
	longDelays     bool // unreachable servers time out slowly (up to 7s)
	longReordering bool // hold some replies back for a long time
	ends           map[string]*ClientEnd
	enabled        map[string]bool // end name -> may this end send?
	servers        map[string]*Server
	connections    map[string]string // end name -> server name

	done     chan struct{} // closed by Cleanup
	doneOnce sync.Once

	rngMu sync.Mutex
	rng   *rand.Rand

	totalCount atomic.Int64 // RPCs attempted, delivered or not
	totalBytes atomic.Int64 // encoded bytes of request arguments that were sent
}

// MakeNetwork returns a reliable network with no ends or servers.
func MakeNetwork() *Network {
	return &Network{
		reliable:    true,
		ends:        map[string]*ClientEnd{},
		enabled:     map[string]bool{},
		servers:     map[string]*Server{},
		connections: map[string]string{},
		done:        make(chan struct{}),
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Seed resets the fault-injection random source. The faults a run sees
// still depend on goroutine scheduling, so a seed does not make a run
// reproducible; it only removes one source of variation.
func (n *Network) Seed(seed int64) {
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	n.rng = rand.New(rand.NewSource(seed))
}

func (n *Network) randIntn(k int) int {
	n.rngMu.Lock()
	defer n.rngMu.Unlock()
	return n.rng.Intn(k)
}

// Cleanup makes every pending and future call fail quickly. Tests call it at
// the end so that goroutines sleeping in a simulated long delay exit.
func (n *Network) Cleanup() {
	n.doneOnce.Do(func() { close(n.done) })
}

// Reliable turns fault injection (drops and short delays) off or on.
func (n *Network) Reliable(yes bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reliable = yes
}

// LongReordering makes the network hold back a share of replies for
// 200ms–2.2s, so replies arrive long after newer ones.
func (n *Network) LongReordering(yes bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.longReordering = yes
}

// LongDelays makes calls to disconnected or missing servers wait up to 7s
// before failing, like a real RPC timeout.
func (n *Network) LongDelays(yes bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.longDelays = yes
}

// MakeEnd creates a new, disabled and unconnected client end. Names must be
// unique; tests use random names so a restarted server gets fresh ends and
// cannot receive replies addressed to its previous incarnation.
func (n *Network) MakeEnd(name string) *ClientEnd {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.ends[name]; ok {
		panic(fmt.Sprintf("labnet: MakeEnd: %q already exists", name))
	}
	e := &ClientEnd{name: name, net: n}
	n.ends[name] = e
	n.enabled[name] = false
	n.connections[name] = ""
	return e
}

// DeleteEnd removes a client end. Calls on it fail like calls on a
// disabled end.
func (n *Network) DeleteEnd(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.ends, name)
	delete(n.enabled, name)
	delete(n.connections, name)
}

// AddServer registers (or replaces) the server reachable under name.
func (n *Network) AddServer(name string, s *Server) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.servers[name] = s
}

// DeleteServer removes a server. Calls in progress to it fail, and any reply
// it produces later is discarded, which is how tests model a crash.
func (n *Network) DeleteServer(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.servers[name] = nil
}

// Connect routes an end to a server. The server need not exist yet.
func (n *Network) Connect(endName, serverName string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connections[endName] = serverName
}

// Enable allows (true) or blocks (false) traffic from an end. Disabling an
// end is how tests cut a link without touching either server.
func (n *Network) Enable(endName string, enabled bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled[endName] = enabled
}

// GetCount returns how many RPCs the named server has executed.
func (n *Network) GetCount(serverName string) int {
	n.mu.Lock()
	s := n.servers[serverName]
	n.mu.Unlock()
	if s == nil {
		return 0
	}
	return s.GetCount()
}

// GetTotalCount returns the number of calls made on any end, including
// calls that were dropped or never reached a server.
func (n *Network) GetTotalCount() int { return int(n.totalCount.Load()) }

// GetTotalBytes returns the encoded size of all request arguments that the
// network delivered to a server.
func (n *Network) GetTotalBytes() int64 { return n.totalBytes.Load() }

// sleep waits for d or until Cleanup, whichever comes first.
func (n *Network) sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-n.done:
	}
}

func (n *Network) closed() bool {
	select {
	case <-n.done:
		return true
	default:
		return false
	}
}

// route reads everything call needs about an end in one critical section.
func (n *Network) route(endName string) (enabled bool, serverName string, s *Server, reliable, reordering, longDelays bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	serverName = n.connections[endName]
	if serverName != "" {
		s = n.servers[serverName]
	}
	return n.enabled[endName], serverName, s, n.reliable, n.longReordering, n.longDelays
}

// serverDead reports whether the path from endName to s has gone away since
// the call started: the end was disabled, or the server was deleted or
// replaced (crashed and restarted).
func (n *Network) serverDead(endName, serverName string, s *Server) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.enabled[endName] || n.servers[serverName] != s
}

// call delivers one RPC. It runs in the caller's goroutine; the handler runs
// in a goroutine of its own so that the caller can give up if the server
// dies while the handler is still executing (a handler may block for a long
// time, for example while waiting for a Raft log entry to commit).
func (n *Network) call(endName, svcMeth string, args, reply any) bool {
	if n.closed() {
		return false
	}
	n.totalCount.Add(1)

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(args); err != nil {
		panic(fmt.Sprintf("labnet: cannot encode arguments of %s: %v", svcMeth, err))
	}
	argBytes := buf.Bytes()

	enabled, serverName, s, reliable, reordering, longDelays := n.route(endName)

	if !enabled || s == nil {
		// Nobody will answer. A real client would wait for its timeout
		// before concluding that, so wait a random while too.
		ms := n.randIntn(maxShortTimeout)
		if longDelays {
			ms = n.randIntn(maxLongDelay)
		}
		n.sleep(time.Duration(ms) * time.Millisecond)
		return false
	}

	if !reliable {
		n.sleep(time.Duration(n.randIntn(int(maxShortDelay/time.Millisecond)+1)) * time.Millisecond)
		if n.randIntn(1000) < dropPerMille {
			return false // request lost; the handler never runs
		}
	}
	n.totalBytes.Add(int64(len(argBytes)))

	// Buffered so the handler goroutine never blocks if we stop waiting.
	ch := make(chan []byte, 1)
	go func() { ch <- s.dispatch(svcMeth, argBytes) }()

	var replyBytes []byte
	replied := false
	poll := time.NewTicker(deathPollInterval)
	defer poll.Stop()
	for !replied {
		select {
		case replyBytes = <-ch:
			replied = true
		case <-poll.C:
			if n.serverDead(endName, serverName, s) {
				return false
			}
		case <-n.done:
			return false
		}
	}

	// A server that crashed (or was cut off) while executing must not be
	// able to answer: the reply would otherwise reveal effects of a request
	// that, from the client's point of view, died with the server.
	if n.serverDead(endName, serverName, s) {
		return false
	}
	if !reliable && n.randIntn(1000) < dropPerMille {
		return false // reply lost; the handler did run
	}
	if reordering && n.randIntn(900) < reorderPerMille {
		ms := reorderBaseDelay + n.randIntn(1+n.randIntn(reorderExtraDelay))
		n.sleep(time.Duration(ms) * time.Millisecond)
	}

	if err := gob.NewDecoder(bytes.NewReader(replyBytes)).Decode(reply); err != nil {
		panic(fmt.Sprintf("labnet: cannot decode reply of %s: %v", svcMeth, err))
	}
	return true
}

// ClientEnd is one end of a point-to-point link to a server.
type ClientEnd struct {
	name string
	net  *Network
}

// Call sends an RPC and waits for the reply. svcMeth is "Service.Method";
// args and reply must be pointers to gob-encodable values of the types the
// handler expects. It returns true if a reply was received and decoded into
// reply, and false if no reply arrived for any reason (request dropped,
// reply dropped, link down, server crashed). False does not mean the
// handler did not run.
func (e *ClientEnd) Call(svcMeth string, args, reply any) bool {
	return e.net.call(e.name, svcMeth, args, reply)
}

// Server is a set of services reachable under one network name.
type Server struct {
	mu       sync.Mutex
	services map[string]*Service
	count    int
}

// MakeServer returns a server with no services.
func MakeServer() *Server { return &Server{services: map[string]*Service{}} }

// AddService registers a service; its methods become callable as
// "<TypeName>.<Method>".
func (s *Server) AddService(svc *Service) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.services[svc.name] = svc
}

// GetCount returns how many RPCs this server has executed.
func (s *Server) GetCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

func (s *Server) dispatch(svcMeth string, args []byte) []byte {
	dot := strings.LastIndex(svcMeth, ".")
	if dot < 0 {
		panic(fmt.Sprintf("labnet: bad method name %q (want Service.Method)", svcMeth))
	}
	svcName, methName := svcMeth[:dot], svcMeth[dot+1:]

	s.mu.Lock()
	s.count++
	svc, ok := s.services[svcName]
	s.mu.Unlock()
	if !ok {
		// A call to an unknown service is a bug in the caller, not a
		// network fault, so fail loudly instead of returning false.
		panic(fmt.Sprintf("labnet: unknown service %q in %q", svcName, svcMeth))
	}
	return svc.dispatch(methName, args)
}

// Service exposes the RPC handlers of one Go value. A handler is an
// exported method of the form
//
//	func (t *T) Name(args *ArgsType, reply *ReplyType)
//
// with no return values. Other methods are ignored.
type Service struct {
	name    string
	rcvr    reflect.Value
	methods map[string]reflect.Method
}

// MakeService builds a Service from rcvr (normally a pointer). The service
// name is the name of rcvr's underlying type, e.g. "Raft" for *Raft.
func MakeService(rcvr any) *Service {
	v := reflect.ValueOf(rcvr)
	t := reflect.TypeOf(rcvr)
	svc := &Service{
		name:    reflect.Indirect(v).Type().Name(),
		rcvr:    v,
		methods: map[string]reflect.Method{},
	}
	for i := 0; i < t.NumMethod(); i++ {
		m := t.Method(i)
		mt := m.Type
		if m.PkgPath != "" || mt.NumIn() != 3 || mt.NumOut() != 0 ||
			mt.In(1).Kind() != reflect.Pointer || mt.In(2).Kind() != reflect.Pointer {
			continue
		}
		svc.methods[m.Name] = m
	}
	return svc
}

func (svc *Service) dispatch(methName string, argBytes []byte) []byte {
	m, ok := svc.methods[methName]
	if !ok {
		panic(fmt.Sprintf("labnet: service %s has no handler %q", svc.name, methName))
	}
	args := reflect.New(m.Type.In(1).Elem())
	if err := gob.NewDecoder(bytes.NewReader(argBytes)).Decode(args.Interface()); err != nil {
		panic(fmt.Sprintf("labnet: cannot decode arguments of %s.%s: %v", svc.name, methName, err))
	}
	reply := reflect.New(m.Type.In(2).Elem())
	m.Func.Call([]reflect.Value{svc.rcvr, args, reply})

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(reply.Interface()); err != nil {
		panic(fmt.Sprintf("labnet: cannot encode reply of %s.%s: %v", svc.name, methName, err))
	}
	return buf.Bytes()
}
