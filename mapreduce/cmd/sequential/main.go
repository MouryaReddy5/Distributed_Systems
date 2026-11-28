// Command sequential computes a job's expected output in one process, for
// comparison with the distributed run.
//
//	sequential -app wordcount -out expected.txt data/*.txt
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/apps"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/sequential"
)

func main() {
	appName := flag.String("app", "wordcount", "application to run: "+strings.Join(apps.Names(), ", "))
	out := flag.String("out", "mr-out-sequential", "output file")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: %s [flags] input-files...\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	app, err := apps.Lookup(*appName)
	if err != nil {
		log.Fatal(err)
	}
	if err := sequential.Run(app, flag.Args(), *out); err != nil {
		log.Fatal(err)
	}
}
