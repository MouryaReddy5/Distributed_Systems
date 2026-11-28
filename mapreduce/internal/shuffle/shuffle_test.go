package shuffle

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPartitionIsStableAndInRange(t *testing.T) {
	for _, key := range []string{"", "a", "mapreduce", "ünïcode"} {
		p := Partition(key, 7)
		if p < 0 || p >= 7 {
			t.Fatalf("Partition(%q) = %d out of range", key, p)
		}
		if p != Partition(key, 7) {
			t.Fatalf("Partition(%q) not deterministic", key)
		}
	}
}

func TestWriteReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.jsonl")
	in := []KeyValue{{"b", "2"}, {"a", "line\nbreak"}, {"a", `"quoted"`}}
	if _, err := WriteKVs(path, in); err != nil {
		t.Fatal(err)
	}
	out, err := ReadKVs(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip: got %v want %v", out, in)
	}
}

// Until Commit, nothing may be visible under the final name; an aborted
// file must leave no trace at all.
func TestAtomicFileVisibility(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "mr-out-0")
	af, err := CreateAtomic(final)
	if err != nil {
		t.Fatal(err)
	}
	af.Write([]byte("partial"))
	if _, err := os.Stat(final); !os.IsNotExist(err) {
		t.Fatal("final file visible before commit")
	}
	af.Abort()
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Fatalf("abort left files behind: %v", ents)
	}

	af, _ = CreateAtomic(final)
	af.Write([]byte("complete\n"))
	if err := af.Commit(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(final); string(b) != "complete\n" {
		t.Fatalf("committed content %q", b)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Fatalf("expected only the committed file, got %v", ents)
	}
}

func TestGroupByKey(t *testing.T) {
	kvs := []KeyValue{{"b", "1"}, {"a", "1"}, {"b", "2"}, {"a", "3"}}
	SortByKey(kvs)
	var got [][]string
	GroupByKey(kvs, func(k string, vs []string) error {
		got = append(got, append([]string{k}, vs...))
		return nil
	})
	want := [][]string{{"a", "1", "3"}, {"b", "1", "2"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}
