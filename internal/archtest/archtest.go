// Package archtest checks the import DAG and the hygiene rules of this module.
//
// It has no code of its own. Everything is in its test, which reads the source
// with go/parser and go/types and needs nothing but the standard library.
//
// The layers, from the bottom: provider (faults, accounts, owners), then fsx,
// gitx and httpx, then the domain packages and the Adapters, then engine, and app
// on top. The rulebook asks for a foundation without domain imports, while the
// master spec lets httpx import provider. The spec is locked, so httpx may do it.
// No cycle can start there, because provider imports the standard library only.
//
// Each function that touches files, sleeps or starts a process takes a context and
// looks at it. Package fsx is the exception, because the master spec fixes its
// Interface. So are tests and the exact forms that package io demands, such as
// Read([]byte) (int, error).
//
// One rule looks for work that only seems cheap: a loop that clones what it builds.
// Another looks for a known type that gets lost, in a variable without a type or on the
// way into an assertion. A third finds a function that takes a parameter without a type
// and asks for it at run time. Only the reader of the vendor documents may do that.
// A fourth reads the last word of a name next to its type, so userMap is refused when it
// is a map, and heatMap stays when it is a title.
//
// Each file is type-checked for a platform that builds it, so a rule means the same
// in the files of Linux, of macOS and of the paid tests.
package archtest
