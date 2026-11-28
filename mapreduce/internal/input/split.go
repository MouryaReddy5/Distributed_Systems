// Package input divides input files into splits, one per map task, and reads
// a split back as whole lines.
//
// The paper splits input into 16-64 MB pieces so that M is much larger than
// the number of machines, which improves load balancing and speeds up
// recovery (§3.1, §3.5). Splits are byte ranges chosen without looking at
// the data, so a range will usually start or end in the middle of a line.
// Read resolves that with one rule: a split owns every line whose first byte
// lies inside its range. Every line therefore belongs to exactly one split,
// matching the paper's text-mode input, which splits only at line
// boundaries (§4.4).
package input

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Split is a byte range of one input file.
type Split struct {
	Name   string // document name handed to Map: the path as the user gave it
	Path   string // absolute path, so workers with any working directory can open it
	Offset int64
	Length int64
}

// Plan returns the splits for the given files. If splitBytes <= 0, each file
// is a single split. Empty files still produce one (empty) split so that the
// number of map tasks is predictable.
func Plan(files []string, splitBytes int64) ([]Split, error) {
	var splits []Split
	for _, name := range files {
		abs, err := filepath.Abs(name)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(abs)
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			return nil, fmt.Errorf("input %s is a directory", name)
		}
		size := info.Size()
		if splitBytes <= 0 || size <= splitBytes {
			splits = append(splits, Split{Name: name, Path: abs, Offset: 0, Length: size})
			continue
		}
		for off := int64(0); off < size; off += splitBytes {
			n := min(splitBytes, size-off)
			splits = append(splits, Split{Name: name, Path: abs, Offset: off, Length: n})
		}
	}
	return splits, nil
}

// Read returns the lines owned by s, i.e. every line that starts at a byte
// offset in [s.Offset, s.Offset+s.Length). The last line may extend past
// the end of the range; the next split will skip it.
func Read(s Split) (string, error) {
	f, err := os.Open(s.Path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	pos := s.Offset
	end := s.Offset + s.Length
	if s.Offset > 0 {
		// Start one byte early and discard through the next newline. If the
		// byte before our range is '\n', only that byte is discarded and the
		// first line of our range is kept; otherwise the partial line at the
		// start belongs to the previous split.
		pos = s.Offset - 1
	}
	if _, err := f.Seek(pos, io.SeekStart); err != nil {
		return "", err
	}
	r := bufio.NewReader(f)
	if s.Offset > 0 {
		skipped, err := r.ReadBytes('\n')
		pos += int64(len(skipped))
		if errors.Is(err, io.EOF) {
			return "", nil
		} else if err != nil {
			return "", err
		}
	}

	var out []byte
	for pos < end {
		line, err := r.ReadBytes('\n')
		out = append(out, line...)
		pos += int64(len(line))
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return "", err
		}
	}
	return string(out), nil
}
