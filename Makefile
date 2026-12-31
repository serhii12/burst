# Developer shortcuts. CI runs the same commands.
DIST ?= /tmp/burst-dist
# An experimental cloud needs its tag too: LIVE_TAGS=live,experimental_adapters
LIVE_TAGS ?= live

.PHONY: all fmt vet test race fuzz dist live
all: fmt vet race

fmt:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }

vet:
	go vet ./...
	go vet -tags experimental_adapters ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...
	go test -race -count=1 -tags experimental_adapters ./internal/app ./cmd/...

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
	go test -tags $(LIVE_TAGS) -count=1 -run Live -v -timeout 30m ./internal/app
