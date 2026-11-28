// Package shuffle owns everything about intermediate data: how keys are
// partitioned among reduce tasks, where intermediate and output files live,
// how pairs are encoded, and how files are committed atomically.
package shuffle

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// KeyValue is one intermediate pair. The short JSON names keep the
// intermediate files (and therefore the shuffle) smaller.
type KeyValue struct {
	Key   string `json:"k"`
	Value string `json:"v"`
}

// Partition picks the reduce task for key: hash(key) mod R (paper §4.1).
// The hash must be deterministic across processes and machines so that every
// map task sends a given key to the same reducer; FNV-1a is, unlike Go's
// randomized map hashing.
func Partition(key string, nReduce int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()&0x7fffffff) % nReduce
}

// IntermediateDir is where map output lives inside a job directory.
func IntermediateDir(jobDir string) string { return filepath.Join(jobDir, "mr-intermediate") }

// IntermediatePath names the file that map task m, attempt a, wrote for
// reduce partition r. Including the attempt ID means two attempts of the
// same map task (a slow original and its replacement) never write the same
// file, so the coordinator can tell reducers precisely which attempt's
// output is authoritative and a straggler can never overwrite it.
func IntermediatePath(jobDir string, m int, attempt uint64, r int) string {
	return filepath.Join(IntermediateDir(jobDir), fmt.Sprintf("mr-%d-%d-a%d.jsonl", m, r, attempt))
}

// OutputPath is the final output file of reduce task r.
func OutputPath(jobDir string, r int) string {
	return filepath.Join(jobDir, fmt.Sprintf("mr-out-%d", r))
}

// AtomicFile is written under a temporary name and only appears under its
// final name when Commit succeeds.
//
// Why: a worker can die at any instant. If it wrote straight to mr-out-3, a
// crash would leave a truncated file that looks like real output, and two
// attempts racing on the same name could interleave their bytes. Writing to
// a private temporary file in the same directory and then calling rename(2),
// which POSIX guarantees is atomic within one file system, means readers see
// either no file or one complete file from a single attempt (paper §3.3).
// The temporary file starts with a dot so output globs (mr-out-*) skip it.
type AtomicFile struct {
	f     *os.File
	w     *bufio.Writer
	final string
	n     int64
}

// CreateAtomic starts writing a file that will be published at final.
func CreateAtomic(final string) (*AtomicFile, error) {
	dir, base := filepath.Split(final)
	f, err := os.CreateTemp(dir, "."+base+".tmp-*")
	if err != nil {
		return nil, err
	}
	return &AtomicFile{f: f, w: bufio.NewWriter(f), final: final}, nil
}

func (a *AtomicFile) Write(p []byte) (int, error) {
	n, err := a.w.Write(p)
	a.n += int64(n)
	return n, err
}

// Size reports how many bytes have been written so far.
func (a *AtomicFile) Size() int64 { return a.n }

// Commit flushes, fsyncs and renames the file into place. The fsync comes
// before the rename so that, after a machine crash, the final name never
// points at a file whose data had not reached the disk.
func (a *AtomicFile) Commit() error {
	err := a.w.Flush()
	if err == nil {
		err = a.f.Sync()
	}
	if cerr := a.f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(a.f.Name(), a.final)
	}
	if err != nil {
		os.Remove(a.f.Name())
	}
	return err
}

// Abort discards the temporary file. Safe to call after Commit.
func (a *AtomicFile) Abort() {
	a.f.Close()
	os.Remove(a.f.Name())
}

// WriteKVs atomically writes pairs to path as JSON lines and returns the
// number of bytes written.
func WriteKVs(path string, kvs []KeyValue) (int64, error) {
	af, err := CreateAtomic(path)
	if err != nil {
		return 0, err
	}
	enc := json.NewEncoder(af)
	for _, kv := range kvs {
		if err := enc.Encode(kv); err != nil {
			af.Abort()
			return 0, err
		}
	}
	n := af.Size()
	return n, af.Commit()
}

// ReadKVs decodes a file written by WriteKVs, appending to dst.
func ReadKVs(path string, dst []KeyValue) ([]KeyValue, error) {
	f, err := os.Open(path)
	if err != nil {
		return dst, err
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); errors.Is(err, io.EOF) {
			return dst, nil
		} else if err != nil {
			return dst, fmt.Errorf("%s: %w", path, err)
		}
		dst = append(dst, kv)
	}
}

// SortByKey sorts pairs by key. The sort is stable so that values for a key
// reach Reduce in a deterministic order (map task order, then emit order),
// which keeps outputs reproducible across attempts.
func SortByKey(kvs []KeyValue) {
	sort.SliceStable(kvs, func(i, j int) bool { return kvs[i].Key < kvs[j].Key })
}

// GroupByKey calls fn once per run of equal keys in a key-sorted slice. This
// is the "group" half of the shuffle: Reduce sees each key exactly once.
func GroupByKey(sorted []KeyValue, fn func(key string, values []string) error) error {
	for i := 0; i < len(sorted); {
		j := i
		for j < len(sorted) && sorted[j].Key == sorted[i].Key {
			j++
		}
		// A fresh slice per key, so an app that keeps the slice it was
		// given is never surprised by it being overwritten later.
		values := make([]string, 0, j-i)
		for _, kv := range sorted[i:j] {
			values = append(values, kv.Value)
		}
		if err := fn(sorted[i].Key, values); err != nil {
			return err
		}
		i = j
	}
	return nil
}
