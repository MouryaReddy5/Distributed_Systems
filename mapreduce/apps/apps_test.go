package apps

import (
	"reflect"
	"testing"
)

func TestWords(t *testing.T) {
	got := Words("The cat's hat -- THE end, 42 times.")
	want := []string{"the", "cat", "s", "hat", "the", "end", "times"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Words = %v, want %v", got, want)
	}
}

func TestWordCountCombinerIsConsistentWithReduce(t *testing.T) {
	wc := WordCount{}
	// Reducing raw counts must equal reducing partial sums of them.
	direct := wc.Reduce("x", []string{"1", "1", "1", "1", "1"})
	combined := wc.Reduce("x", []string{wc.Combine("x", []string{"1", "1"}), wc.Combine("x", []string{"1", "1", "1"})})
	if direct != "5" || combined != "5" {
		t.Fatalf("direct=%s combined=%s, want 5", direct, combined)
	}
}

func TestInvertedIndexDeduplicatesAndSorts(t *testing.T) {
	var pairs [][2]string
	InvertedIndex{}.Map("doc", "b a b", func(k, v string) { pairs = append(pairs, [2]string{k, v}) })
	if len(pairs) != 2 {
		t.Fatalf("Map emitted %v; want one pair per distinct word", pairs)
	}
	if got := (InvertedIndex{}).Reduce("w", []string{"z.txt", "a.txt", "z.txt"}); got != "2 a.txt,z.txt" {
		t.Fatalf("Reduce = %q", got)
	}
}

// Without BeginTask (as in the sequential reference) Faulty never misbehaves
// and behaves exactly like WordCount.
func TestFaultyIsWordCountWhenNotArmed(t *testing.T) {
	f := NewFaulty(FaultConfig{CrashProb: 1})
	n := 0
	f.Map("d", "a b c", func(k, v string) { n++ })
	if n != 3 || f.Reduce("a", []string{"1", "2"}) != "3" {
		t.Fatalf("unarmed Faulty misbehaved")
	}
}

func TestRegistry(t *testing.T) {
	for _, name := range []string{"wordcount", "invindex", "faulty"} {
		if _, err := Lookup(name); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Lookup("nope"); err == nil {
		t.Fatal("Lookup of unknown app succeeded")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate Register did not panic")
		}
	}()
	Register("wordcount", func() App { return WordCount{} })
}
