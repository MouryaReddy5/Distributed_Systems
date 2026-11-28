# Override GO to use a toolchain that is not on PATH, e.g.
#   make GO=/path/to/go/bin/go test
GO ?= go

PKGS := ./...

# Stress-test parameters: make stress PKG=./raft RUNS=30 PAR=3
PKG  ?= ./raft
RUNS ?= 20
PAR  ?= 3

.PHONY: all check vet fmt test race unit stress stress-race stress-all

all: check race

check: vet
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)

vet:
	$(GO) vet $(PKGS)

fmt:
	gofmt -l -w .

# -p 2 runs at most two package test binaries at a time. The suites are
# timing-sensitive, and running all seven at once on a laptop adds enough
# CPU contention to make timing bounds flaky.

# Full suite without the race detector.
test:
	$(GO) test -p 2 -count=1 -timeout 60m $(PKGS)

# Full suite with the race detector (what the README's numbers refer to).
race:
	$(GO) test -p 2 -race -count=1 -timeout 60m $(PKGS)

# Fast tests only (labnet, linearizability, rsm, Raft rule unit
# tests, shard rebalancing), a few seconds in total.
unit:
	$(GO) test -race -count=1 ./labnet ./linearizability ./rsm
	$(GO) test -race -count=1 -run 'TestLog|TestCommit|TestAppendEntries|TestLeaderBacktracking|TestInstallSnapshot|TestVote' ./raft
	$(GO) test -race -count=1 -run 'TestRebalance' ./shardctrler
	$(GO) test -race -count=1 -run 'TestDuplicate' ./kvraft ./shardkv

# Run one package RUNS times, PAR at a time, and count failures.
stress:
	GO=$(GO) ./scripts/stress.sh $(PKG) $(RUNS) $(PAR)

# Same with the race detector on.
stress-race:
	GO=$(GO) ./scripts/stress.sh $(PKG) $(RUNS) $(PAR) -race

stress-all:
	for p in ./raft ./kvraft ./shardctrler ./shardkv; do \
		GO=$(GO) ./scripts/stress.sh $$p $(RUNS) $(PAR) || exit 1; \
	done
