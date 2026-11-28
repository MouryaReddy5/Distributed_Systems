# Override GO to use a toolchain that is not on PATH, e.g.
#   make GO=/path/to/go/bin/go demo
GO ?= go

BIN := bin
CMDS := coordinator worker sequential

.PHONY: all build test test-race vet fmt check demo demo-invindex demo-faulty demo-tcp clean

all: check build

build:
	@mkdir -p $(BIN)
	@for c in $(CMDS); do $(GO) build -o $(BIN)/$$c ./cmd/$$c || exit 1; done

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -l -w .

check: vet
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)

# Coordinator + 3 workers on data/*.txt, diffed against the sequential run.
demo: build
	./scripts/demo.sh wordcount

demo-invindex: build
	./scripts/demo.sh invindex

# Workers that randomly crash or hang; a shell loop restarts crashed ones.
demo-faulty: build
	MR_FAULTY=1 ./scripts/demo.sh faulty

# Same as demo, over TCP on localhost instead of a Unix socket.
demo-tcp: build
	MR_TCP=127.0.0.1:7777 ./scripts/demo.sh wordcount

clean:
	rm -rf bin out
