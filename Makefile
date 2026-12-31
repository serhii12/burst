# Developer shortcuts. CI runs the same commands.
DIST ?= /tmp/burst-dist

.PHONY: all fmt vet test race fuzz dist live
all: fmt vet race

fmt:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

fuzz:
	go test -run xxx -fuzz FuzzInspect -fuzztime 60s ./internal/patch

# Three static binaries, outside the repo.
dist:
	@mkdir -p $(DIST)
	@for t in darwin/arm64 linux/amd64 linux/arm64; do \
	  out=$(DIST)/burst-$${t%/*}-$${t#*/}; \
	  GOOS=$${t%/*} GOARCH=$${t#*/} CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o $$out ./cmd/burst && echo $$out || exit 1; \
	done

# Costs money: runs the Conformance suite on every cloud of the config.
live:
	@test -n "$(BURST_LIVE_CONFIG)" || { echo "set BURST_LIVE_CONFIG"; exit 1; }
	go test -tags live -count=1 -run Live -v -timeout 30m ./internal/app
