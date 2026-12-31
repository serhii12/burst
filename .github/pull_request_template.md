## What changes, and why

<!-- One thing. Link the issue: Closes #123 -->

## Surfaces & cost

<!-- Which providers, modes (Mode A / Mode B --stateless), OSes, or hot paths are affected? Note anything slower, changed by default, or untested. -->

## What I did not check

<!-- What is left open, or what you are not sure about. "Nothing" is fine if true. -->

## Checks

- [ ] `gofmt -l .` is empty
- [ ] `go vet ./...`, cross-OS Linux `go vet`, `go vet -tags live ./...` and `go vet -tags experimental_adapters ./...` pass
- [ ] `go test -race -count=1 ./...` passes (including `internal/archtest`)
- [ ] `go list -m all` still has exactly one module (zero third-party deps)
- [ ] There is a test that fails without this change

Only if it fits. Delete the rest:

- [ ] A security or deletion-safety control: a test fails when the control is removed
- [ ] A provider Adapter: `providertest.Conformance` and OpenAPI wire assertions cover it
- [ ] `internal/patch`: `go test -fuzz=FuzzInspect -fuzztime=30s ./internal/patch` ran cleanly
- [ ] A state machine changed: states, events, and transitions remain readable in one file
