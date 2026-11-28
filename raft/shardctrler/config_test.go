package shardctrler

// Test harness: n controller replicas on a labnet.Network, with clerks and
// crash/restart. A trimmed-down version of the kvraft harness.

import (
	"math/rand"
	"runtime"
	"strconv"
	"sync"
	"testing"

	"github.com/MouryaReddy5/Distributed_Systems/raft/labnet"
)

func randString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

type config struct {
	mu       sync.Mutex
	t        *testing.T
	net      *labnet.Network
	n        int
	servers  []*ShardCtrler
	saved    []*labnet.Persister
	endnames [][]string
}

func makeConfig(t *testing.T, n int, unreliable bool) *config {
	runtime.GOMAXPROCS(4)
	cfg := &config{
		t:        t,
		net:      labnet.MakeNetwork(),
		n:        n,
		servers:  make([]*ShardCtrler, n),
		saved:    make([]*labnet.Persister, n),
		endnames: make([][]string, n),
	}
	for i := 0; i < n; i++ {
		cfg.startServer(i)
	}
	cfg.connectAll()
	cfg.net.Reliable(!unreliable)
	t.Cleanup(func() {
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		for _, s := range cfg.servers {
			if s != nil {
				s.Kill()
			}
		}
		cfg.net.Cleanup()
	})
	return cfg
}

func (cfg *config) connectAll() {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for i := 0; i < cfg.n; i++ {
		for j := 0; j < cfg.n; j++ {
			cfg.net.Enable(cfg.endnames[i][j], true)
		}
	}
}

func (cfg *config) makeClient() *Clerk {
	ends := make([]*labnet.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		name := randString(20)
		ends[j] = cfg.net.MakeEnd(name)
		cfg.net.Connect(name, strconv.Itoa(j))
		cfg.net.Enable(name, true)
	}
	rand.Shuffle(len(ends), func(i, j int) { ends[i], ends[j] = ends[j], ends[i] })
	return MakeClerk(ends)
}

func (cfg *config) shutdownServer(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	for j := 0; j < cfg.n; j++ {
		cfg.net.Enable(cfg.endnames[i][j], false)
		cfg.net.Enable(cfg.endnames[j][i], false)
	}
	cfg.net.DeleteServer(strconv.Itoa(i))
	cfg.saved[i] = cfg.saved[i].Copy()
	if s := cfg.servers[i]; s != nil {
		s.Kill()
		cfg.servers[i] = nil
	}
}

func (cfg *config) startServer(i int) {
	cfg.mu.Lock()
	cfg.endnames[i] = make([]string, cfg.n)
	ends := make([]*labnet.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randString(20)
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], strconv.Itoa(j))
	}
	if cfg.saved[i] == nil {
		cfg.saved[i] = labnet.MakePersister()
	} else {
		cfg.saved[i] = cfg.saved[i].Copy()
	}
	persister := cfg.saved[i]
	cfg.mu.Unlock()

	sc := StartServer(ends, i, persister, -1)

	cfg.mu.Lock()
	cfg.servers[i] = sc
	cfg.mu.Unlock()
	srv := labnet.MakeServer()
	srv.AddService(labnet.MakeService(sc))
	srv.AddService(labnet.MakeService(sc.RSM().Raft()))
	cfg.net.AddServer(strconv.Itoa(i), srv)
}
