package apps

import (
	"sort"
	"strconv"
	"strings"
)

// InvertedIndex maps each word to the sorted list of documents containing it
// (paper §2.3). Output format: "<count> <doc1>,<doc2>,...".
type InvertedIndex struct{}

// Map emits (word, document) once per distinct word in the split. Removing
// duplicates here is a cheap, local reduction of shuffle volume.
func (InvertedIndex) Map(name, contents string, emit Emit) {
	seen := make(map[string]struct{})
	for _, w := range Words(contents) {
		if _, dup := seen[w]; dup {
			continue
		}
		seen[w] = struct{}{}
		emit(w, name)
	}
}

// Reduce de-duplicates and sorts the documents. De-duplication is needed
// because a large file may be cut into several splits, each of which emits
// the same (word, document) pair.
func (InvertedIndex) Reduce(_ string, values []string) string {
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	docs := make([]string, 0, len(set))
	for d := range set {
		docs = append(docs, d)
	}
	sort.Strings(docs)
	return strconv.Itoa(len(docs)) + " " + strings.Join(docs, ",")
}
