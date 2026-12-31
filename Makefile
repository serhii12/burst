# Developer shortcuts. CI runs the same commands.
DIST ?= /tmp/burst-dist
# An experimental cloud needs its tag too: LIVE_TAGS=live,experimental_adapters
LIVE_TAGS ?= live

.PHONY: all fmt vet test race fuzz shellcheck dist release-dry-run release live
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

shellcheck:
	shellcheck -s sh install.sh .github/release/*.sh

# Four static binaries, outside the repo.
dist:
	@mkdir -p $(DIST)
	@for t in darwin/arm64 darwin/amd64 linux/amd64 linux/arm64; do \
	  out=$(DIST)/burst-$${t%/*}-$${t#*/}; \
	  GOOS=$${t%/*} GOARCH=$${t#*/} CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o $$out ./cmd/burst && echo $$out || exit 1; \
	done

# Packs a release and checks it. It needs no secret and no network, and publishes nothing.
release-dry-run:
	sh .github/release/package.sh v0.0.1 "$(DIST)/dry-run"
	BURST_DIST="$(DIST)/dry-run" BURST_TAG=v0.0.1 go test -count=1 -run 'TestFormulaScript|TestInstallScript|TestRealArchive' ./internal/app ./internal/release

# For the maintainer: make release VERSION=vX.Y.Z signs and pushes that one tag, which starts
# release.yml. It never forces, never moves a tag, and wants a green main first.
release: export TAG = $(VERSION)
release:
	@set -eu; die() { echo "release: $$*" >&2; exit 1; }; \
	grammar='v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})'; \
	case $$TAG in *[!v0-9.]*|'') die "want: make release VERSION=vMAJOR.MINOR.PATCH";; esac; \
	printf '%s\n' "$$TAG" | grep -Eqx "$$grammar" || die "want: make release VERSION=vMAJOR.MINOR.PATCH"; \
	[ -z "$$(git status --porcelain)" ] || die "the working tree has changes"; \
	git fetch -q --no-tags origin main; \
	head=$$(git rev-parse --verify HEAD); \
	[ "$$head" = "$$(git rev-parse --verify FETCH_HEAD)" ] || die "HEAD is not origin/main"; \
	if git rev-parse -q --verify "refs/tags/$$TAG" >/dev/null; then die "$$TAG exists here already"; fi; \
	refs=$$(git ls-remote --tags --refs origin 'v*'); \
	tags=$$(printf '%s\n' "$$refs" | sed 's|.*refs/tags/||' | grep -Ex "$$grammar" || true); \
	if printf '%s\n' "$$tags" | grep -Fqx "$$TAG"; then die "$$TAG exists on origin already"; fi; \
	newest=$$(printf '%s\n%s\n' "$$tags" "$$TAG" | sort -t. -k1.2,1n -k2,2n -k3,3n | tail -n 1); \
	[ "$$newest" = "$$TAG" ] || die "$$TAG is not newer than $$newest"; \
	state=$$(gh api "repos/serhii12/burst/commits/$$head/check-runs?check_name=checks-passed" \
	  --jq '[.check_runs[] | select(.app.slug == "github-actions")] | sort_by(.started_at) | last | .conclusion'); \
	[ "$$state" = success ] || die "checks-passed is '$$state' on $$head, want success"; \
	git tag -s "$$TAG" -m "Release $$TAG"; \
	git push origin "refs/tags/$$TAG:refs/tags/$$TAG"

# Costs money: runs the Conformance suite on every cloud of the config.
live:
	@test -n "$(BURST_LIVE_CONFIG)" || { echo "set BURST_LIVE_CONFIG"; exit 1; }
	go test -tags $(LIVE_TAGS) -count=1 -run Live -v -timeout 30m ./internal/app
