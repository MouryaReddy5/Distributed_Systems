// Package sequential runs a MapReduce application in a single process with
// no partitioning, combining, splitting, RPC or failures. It is the
// reference the distributed implementation is tested against: for a
// deterministic app, the union of all mr-out-* files must equal its output.
package sequential

import (
	"fmt"
	"os"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/internal/shuffle"
)

// Run applies app to the input files and writes "key value" lines, sorted by
// key, to outPath.
func Run(app apps.App, inputs []string, outPath string) error {
	var kvs []shuffle.KeyValue
	for _, name := range inputs {
		data, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		// The document name is the path exactly as given, matching what the
		// distributed version passes to Map.
		app.Map(name, string(data), func(k, v string) {
			kvs = append(kvs, shuffle.KeyValue{Key: k, Value: v})
		})
	}
	shuffle.SortByKey(kvs)

	out, err := shuffle.CreateAtomic(outPath)
	if err != nil {
		return err
	}
	defer out.Abort()
	err = shuffle.GroupByKey(kvs, func(k string, vs []string) error {
		_, err := fmt.Fprintf(out, "%s %s\n", k, app.Reduce(k, vs))
		return err
	})
	if err != nil {
		return err
	}
	return out.Commit()
}
