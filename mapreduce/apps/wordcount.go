package apps

import (
	"strconv"
	"strings"
	"unicode"
)

// Words splits text into lower-cased words, where a word is a maximal run of
// Unicode letters. Shared by the built-in apps so that they tokenize alike.
func Words(text string) []string {
	fields := strings.FieldsFunc(text, func(r rune) bool { return !unicode.IsLetter(r) })
	for i, f := range fields {
		fields[i] = strings.ToLower(f)
	}
	return fields
}

// WordCount counts occurrences of each word across all inputs (paper §2.1).
type WordCount struct{}

// Map emits (word, "1") for every word occurrence.
func (WordCount) Map(_, contents string, emit Emit) {
	for _, w := range Words(contents) {
		emit(w, "1")
	}
}

// Reduce sums the counts. Values are integers rather than always "1" so the
// same function can consume combiner output (partial sums).
func (WordCount) Reduce(_ string, values []string) string {
	return strconv.Itoa(sum(values))
}

// Combine pre-aggregates counts inside a map task. Addition is associative
// and commutative, so summing partial sums gives the same final result.
func (WordCount) Combine(_ string, values []string) string {
	return strconv.Itoa(sum(values))
}

func sum(values []string) int {
	total := 0
	for _, v := range values {
		n, err := strconv.Atoi(v)
		if err != nil {
			// Values are produced only by Map/Combine above, so a parse
			// failure means corrupted intermediate data; fail loudly.
			panic("wordcount: bad count " + strconv.Quote(v))
		}
		total += n
	}
	return total
}
