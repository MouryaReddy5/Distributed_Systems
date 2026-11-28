package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/coordinator"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/sequential"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/worker"
)

// roleEnv selects a subprocess role; roleArgsEnv carries its JSON arguments.
const (
	roleEnv     = "MR_TEST_ROLE"
	roleArgsEnv = "MR_TEST_ARGS"
)

// roleArgs configures a re-executed test binary.
type roleArgs struct {
	Socket  string
	App     string   `json:",omitempty"`
	Inputs  []string `json:",omitempty"`
	NReduce int      `json:",omitempty"`
	Dir     string   `json:",omitempty"`
	Timeout time.Duration
	Linger  time.Duration
}

// TestMain lets the test binary double as a worker or coordinator process.
// Re-executing the test binary (rather than building cmd/worker) means the
// subprocesses are compiled with the same flags, including -race, and see
// apps registered by the tests.
func TestMain(m *testing.M) {
	role := os.Getenv(roleEnv)
	if role == "" {
		os.Exit(m.Run())
	}
	var a roleArgs
	if err := json.Unmarshal([]byte(os.Getenv(roleArgsEnv)), &a); err != nil {
		log.Fatalf("bad %s: %v", roleArgsEnv, err)
	}
	logger := testLogger(role + fmt.Sprintf("[%d]: ", os.Getpid()))
	var err error
	switch role {
	case "worker":
		err = worker.Run(context.Background(), worker.Config{Network: "unix", Address: a.Socket, Logger: logger})
	case "coordinator":
		var c *coordinator.Coordinator
		c, err = coordinator.New(coordinator.Config{
			App: a.App, Inputs: a.Inputs, NReduce: a.NReduce, Dir: a.Dir,
			TaskTimeout: a.Timeout, ExitLinger: a.Linger,
			Network: "unix", Address: a.Socket, Logger: logger,
		})
		if err == nil {
			err = c.Run(context.Background())
		}
	default:
		err = fmt.Errorf("unknown role %q", role)
	}
	if err != nil {
		log.Fatalf("%s: %v", role, err)
	}
	os.Exit(0)
}

// testLogger returns a logger that prints only when MR_TEST_LOG is set, so
// normal runs stay quiet but a failing test can be rerun with full logs.
func testLogger(prefix string) *log.Logger {
	if os.Getenv("MR_TEST_LOG") == "" {
		return nil
	}
	return log.New(os.Stderr, prefix, log.Lmicroseconds)
}

// socketPath returns a short Unix socket path. t.TempDir paths on macOS can
// exceed the 104-byte limit for socket addresses.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "mrs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "c.sock")
}

// sampleInputs returns the checked-in sample texts.
func sampleInputs(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "data", "*.txt"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no sample data found: %v", err)
	}
	return files
}

// generateCorpus writes deterministic pseudo-text: words drawn with a Zipf
// distribution (a few very common words, a long tail of rare ones), like
// natural language, so that combining and partitioning see realistic skew.
func generateCorpus(t *testing.T, dir string, files, lines int, seed int64) []string {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	syll := []string{"ka", "lo", "mi", "ne", "ru", "sa", "to", "vi", "ze", "po", "da", "fe", "gu", "hi", "jo"}
	vocab := make([]string, 3000)
	for i := range vocab {
		n := 1 + i%4
		var b strings.Builder
		for j := 0; j < n; j++ {
			b.WriteString(syll[r.Intn(len(syll))])
		}
		vocab[i] = b.String()
	}
	zipf := rand.NewZipf(r, 1.2, 2, uint64(len(vocab)-1))
	var paths []string
	for f := 0; f < files; f++ {
		var b strings.Builder
		for l := 0; l < lines; l++ {
			words := 6 + r.Intn(10)
			for w := 0; w < words; w++ {
				if w > 0 {
					b.WriteByte(' ')
				}
				b.WriteString(vocab[zipf.Uint64()])
			}
			b.WriteString(".\n")
		}
		p := filepath.Join(dir, fmt.Sprintf("gen-%d.txt", f))
		if err := os.WriteFile(p, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	return paths
}

// expected runs the sequential reference and returns its sorted lines.
func expected(t *testing.T, appName string, inputs []string) []string {
	t.Helper()
	app, err := apps.Lookup(appName)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "expected.txt")
	if err := sequential.Run(app, inputs, out); err != nil {
		t.Fatal(err)
	}
	return readLines(t, out)
}

func readLines(t *testing.T, paths ...string) []string {
	t.Helper()
	var lines []string
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")...)
	}
	sort.Strings(lines)
	return lines
}

// outputs checks that dir holds exactly mr-out-0..R-1 and returns their
// combined, sorted lines.
func outputs(t *testing.T, dir string, nReduce int) []string {
	t.Helper()
	got, err := filepath.Glob(filepath.Join(dir, "mr-out-*"))
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for r := 0; r < nReduce; r++ {
		want = append(want, filepath.Join(dir, fmt.Sprintf("mr-out-%d", r)))
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("output files:\n%v\nwant:\n%v", got, want)
	}
	return readLines(t, want...)
}

func compareLines(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d output lines, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("output line %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

// runInProcess runs a job with nWorkers worker goroutines and returns the
// coordinator after the job has completed and every worker has exited.
func runInProcess(t *testing.T, cfg coordinator.Config, nWorkers int) *coordinator.Coordinator {
	t.Helper()
	cfg.Network, cfg.Address = "unix", socketPath(t)
	cfg.ExitLinger = 300 * time.Millisecond
	cfg.Logger = testLogger("coordinator: ")
	c, err := coordinator.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, nWorkers)
	for i := 0; i < nWorkers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- worker.Run(ctx, worker.Config{
				Network: "unix", Address: cfg.Address, ID: fmt.Sprintf("w%d", i),
				Logger: testLogger(fmt.Sprintf("w%d: ", i)),
			})
		}(i)
	}
	if err := c.Run(ctx); err != nil {
		t.Fatalf("coordinator: %v", err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("worker: %v", err)
		}
	}
	return c
}

// proc is a re-executed test binary playing a role.
type proc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func startProc(t *testing.T, role string, a roleArgs) *proc {
	t.Helper()
	args, _ := json.Marshal(a)
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), roleEnv+"="+role, roleArgsEnv+"="+string(args))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &proc{name: role, cmd: cmd, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p
}

func (p *proc) exitCode() int { return p.cmd.ProcessState.ExitCode() }

// kill stops the process (if still running) and waits for it.
func (p *proc) kill() {
	p.cmd.Process.Kill()
	<-p.done
}
