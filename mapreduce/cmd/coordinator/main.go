// Command coordinator runs the MapReduce coordinator for one job and exits
// once every output file has been committed.
//
//	coordinator -app wordcount -nreduce 3 -dir out data/*.txt
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/coordinator"
)

func main() {
	app := flag.String("app", "wordcount", "application to run: "+strings.Join(apps.Names(), ", "))
	nReduce := flag.Int("nreduce", 3, "number of reduce tasks (R)")
	dir := flag.String("dir", ".", "job directory for intermediate and mr-out-* files")
	socket := flag.String("socket", coordinator.DefaultSocket(), "Unix socket to listen on")
	tcp := flag.String("tcp", "", "listen on this TCP address (e.g. :7777) instead of a Unix socket")
	timeout := flag.Duration("timeout", coordinator.DefaultTaskTimeout, "reassign a task not finished within this time")
	splitBytes := flag.Int64("split-bytes", 0, "maximum bytes of input per map task (0: one map task per file)")
	noCombiner := flag.Bool("no-combiner", false, "disable the app's combiner")
	linger := flag.Duration("linger", coordinator.DefaultExitLinger, "keep telling workers to exit for this long after the job is done")
	stats := flag.Bool("stats", true, "print job statistics when done")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: %s [flags] input-files...\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}

	cfg := coordinator.Config{
		App:             *app,
		Inputs:          flag.Args(),
		NReduce:         *nReduce,
		Dir:             *dir,
		SplitBytes:      *splitBytes,
		DisableCombiner: *noCombiner,
		TaskTimeout:     *timeout,
		ExitLinger:      *linger,
		Network:         "unix",
		Address:         *socket,
		Logger:          log.New(os.Stderr, "coordinator: ", log.Ltime|log.Lmicroseconds),
	}
	if *tcp != "" {
		cfg.Network, cfg.Address = "tcp", *tcp
	}
	c, err := coordinator.New(cfg)
	if err != nil {
		log.Fatalf("coordinator: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := c.Run(ctx); err != nil {
		log.Fatalf("coordinator: %v", err)
	}
	if *stats {
		s := c.Stats()
		fmt.Fprintf(os.Stderr, "map tasks %d (attempts %d), reduce tasks %d (attempts %d), timed out %d, failed %d, ignored reports %d\n",
			s.MapTasks, s.MapAttempts, s.ReduceTasks, s.ReduceAttempts, s.TimedOut, s.FailedReports, s.IgnoredReports)
		fmt.Fprintf(os.Stderr, "map input %d bytes; map emitted %d pairs; shuffled %d pairs / %d bytes; output %d records\n",
			s.MapInputBytes, s.EmittedPairs, s.IntermediatePairs, s.IntermediateBytes, s.OutputRecords)
	}
}
