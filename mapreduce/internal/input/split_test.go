package input

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Concatenating every split's lines must reproduce the file exactly, for any
// split size, including sizes that cut lines and lines longer than a split.
func TestSplitsCoverEveryLineExactlyOnce(t *testing.T) {
	dir := t.TempDir()
	content := "alpha beta\n\ngamma\na-very-long-line-that-is-longer-than-several-splits\nx\nno trailing newline"
	path := filepath.Join(dir, "in.txt")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	for size := int64(1); size <= int64(len(content))+1; size++ {
		splits, err := Plan([]string{path}, size)
		if err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for _, s := range splits {
			got, err := Read(s)
			if err != nil {
				t.Fatal(err)
			}
			b.WriteString(got)
		}
		if b.String() != content {
			t.Fatalf("split size %d: reassembled %q, want %q", size, b.String(), content)
		}
	}
}

func TestPlanWholeFileAndEmptyFile(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	empty := filepath.Join(dir, "empty.txt")
	os.WriteFile(a, []byte("one\ntwo\n"), 0o644)
	os.WriteFile(empty, nil, 0o644)
	splits, err := Plan([]string{a, empty}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(splits) != 2 {
		t.Fatalf("got %d splits, want 2", len(splits))
	}
	if got, _ := Read(splits[1]); got != "" {
		t.Fatalf("empty file split read %q", got)
	}
	if _, err := Plan([]string{filepath.Join(dir, "missing")}, 0); err == nil {
		t.Fatal("expected error for missing input")
	}
}
