// Command worker runs MapReduce tasks handed out by a coordinator until the
// job is complete. Every registered app is compiled in; the coordinator
// decides which one a job uses.
//
//	worker                      # default Unix socket
//	worker -tcp host:7777
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"

	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/coordinator"
	"github.com/MouryaReddy5/Distributed_Systems/mapreduce/worker"
)

func main() {
	socket := flag.String("socket", coordinator.DefaultSocket(), "coordinator Unix socket")
	tcp := flag.String("tcp", "", "coordinator TCP address (overrides -socket)")
	id := flag.String("id", "", "worker name for logs (default host-pid)")
	quiet := flag.Bool("quiet", false, "suppress per-task logs")
	flag.Parse()

	cfg := worker.Config{Network: "unix", Address: *socket, ID: *id}
	if *tcp != "" {
		cfg.Network, cfg.Address = "tcp", *tcp
	}
	if !*quiet {
		cfg.Logger = log.New(os.Stderr, "worker: ", log.Ltime|log.Lmicroseconds)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := worker.Run(ctx, cfg); err != nil {
		log.Fatalf("worker: %v", err)
	}
}
