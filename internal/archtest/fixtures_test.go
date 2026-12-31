package archtest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// fixture is one source text for the rules. want is a part of a problem that it has, or
// "" for a text without any. all has a part of each problem, and there may be no other.
type fixture struct {
	name string
	src  string
	want string
	all  []string
	file string // "lease_impl.go" unless set
	pkg  string // "internal/lease" unless set
}

func judge(t *testing.T, l *loader, f fixture) []string {
	t.Helper()
	if f.file == "" {
		f.file = "lease_impl.go"
	}
	if f.pkg == "" {
		f.pkg = "internal/lease"
	}
	file, err := parser.ParseFile(l.fset, f.file, f.src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("%s: %v", f.name, err)
	}
	info, _ := l.typed(module+f.pkg, []*ast.File{file}) // some texts import what they may not
	u := newUnit(f.pkg, f.file, file, l.fset, info)
	return append(u.check(), bubbles([]*unit{u})...)
}

func TestRulesOnFixtures(t *testing.T) {
	const doc = "// Package lease is a small example.\npackage lease\n"
	const code = "package lease\n"
	const user = code + "type User struct{ id int }\nfunc pair() (User, int) { return User{}, 1 }\n"
	const weak, bare = "a value without a type, decode it into a named one", "type assertion without ok and without a SAFETY comment"
	const asks = "asks the parameter v for its type at run time, take a named type instead"
	const copied = "acc is copied on every pass of the loop, append to it instead"
	groups := map[string][]fixture{
		"no-shape-in-symbol-names": {
			{name: "function", src: code + "func shapeOf() {}", want: "not as a shape"},
			{name: "type", src: code + "type VMShape struct{}", want: "not as a shape"},
			{name: "field", src: code + "type a struct{ Shape int }", want: "not as a shape"},
			{name: "parameter", src: code + "func f(reShaped int) {}", want: "not as a shape"},
			{name: "local", src: code + "func f() { shape := 1; _ = shape }", want: "not as a shape"},
			{name: "range", src: code + "func f(a []int) { for _, shape := range a { _ = shape } }", want: "not as a shape"},
			{name: "constant", src: code + "const shapes = 1", want: "not as a shape"},
			{name: "import name", src: code + "import shape \"fmt\"\nvar _ = shape.Sprint", want: "not as a shape"},
			{name: "test function", file: "a_test.go", src: code + "func TestErrorShapes() {}", want: "not as a shape"},
			{name: "by role", src: code + "type machineSpec struct{ size int }"},
		},
		"interface-opening": {
			{name: "one sentence", file: "lease.go", src: doc},
			{name: "wrapped, then more", file: "lease.go", src: "// Package lease is a long\n// example.\n//\n// It has more. And more.\npackage lease"},
			{name: "two sentences", file: "lease.go", src: "// Package lease is one. It has two.\npackage lease", want: "several sentences"},
			{name: "two sentences on two lines", file: "lease.go", src: "// Package lease is one.\n// It has two.\npackage lease", want: "several sentences"},
			{name: "no period", file: "lease.go", src: "// Package lease is one\npackage lease", want: "capital and a period"},
			{name: "too short", file: "lease.go", src: "// Leases here.\npackage lease", want: "too short"},
			{name: "none", file: "lease.go", src: code},
			{name: "doc.go", file: "doc.go", src: doc},
		},
		"no-file-header-comment": {
			{name: "summary on top", src: "// lease_impl.go holds the store of leases.\n\npackage lease", want: "file header comment"},
			{name: "second package comment", src: doc, want: "outside the primary file"},
			{name: "in a test", file: "a_test.go", src: "// Tests of the store.\n\npackage lease", want: "file header comment"},
			{name: "next to the package comment", file: "lease.go", src: "// Written by hand here.\n\n" + doc, want: "file header comment"},
			{name: "build line", src: "//go:build linux\n\npackage lease"},
		},
		"max-comment-lines": {
			{name: "two lines", src: code + "// a one\n// b two\nconst x = 1"},
			{name: "three lines", src: code + "// a one\n// b two\n// c three\nconst x = 1", want: "3 lines"},
			{name: "three in a body", src: code + "func f() {\n\t// a one\n\t// b two\n\t// c three\n}", want: "3 lines"},
			{name: "block comment", src: code + "/* a one\nb two\nc three */\nconst x = 1", want: "3 lines"},
			{name: "empty lines don't count", src: code + "// a one\n//\n// b two\nconst x = 1"},
			{name: "a directive doesn't count", src: code + "// a one\n// b two\n//go:noinline\nfunc f() {}"},
			{name: "two groups", src: code + "// a one\n// b two\n\n// c three\nconst x = 1"},
			{name: "in the primary file too", file: "lease.go", src: doc + "// a one\n// b two\n// c three\nconst x = 1", want: "3 lines"},
			{name: "in a test too", file: "a_test.go", src: code + "// a one\n// b two\n// c three\nconst x = 1", want: "3 lines"},
		},
		"no-process-comments": {
			{name: "finding", src: code + "const x = 1 // fixes F7", want: "mentions the process"},
			{name: "todo", src: code + "// TODO: later\nconst x = 1", want: "mentions the process"},
			{name: "review", src: code + "// the reviewers asked for it\nconst x = 1", want: "mentions the process"},
			{name: "pull request", src: code + "// see PR #12\nconst x = 1", want: "mentions the process"},
			{name: "priority of a finding", src: code + "// P1: fixed review\nconst x = 1", want: "\"P1\""},
			{name: "each priority", src: code + "// a P0 here\nconst x = 1\n\n// it was P3\nconst y = 1", want: "\"P3\""},
			{name: "severity", src: code + "const x = 1 // S2", want: "mentions the process"},
			{name: "a review that is over", src: code + "// fixed review\nconst x = 1", want: "mentions the process"},
			{name: "a comment of a review", src: code + "// from the review comments\nconst x = 1", want: "mentions the process"},
			{name: "not a priority", src: code + "// P4 is a port, and IP1 a name\nconst x = 1"},
			{name: "a review of a patch", src: code + "// the review of a patch needs it\nconst x = 1"},
			{name: "not in strings", src: code + "const x = \"TODO F7\""},
		},
		"no-narration-comments": {
			{name: "next", src: code + "func f() {\n\t// Next, open the file\n}", want: "tells a story"},
			{name: "now we", src: code + "func f() {\n\t// The lock is held. Now we write\n}", want: "tells a story"},
			{name: "this file", src: code + "// This file defines the store\nconst x = 1", want: "tells a story"},
			{name: "the next sweep", src: code + "// the next sweep asks again\nconst x = 1"},
		},
		"no-section-comments": {
			{name: "divider", src: code + "// ---- helpers ----\nconst x = 1", want: "divides sections"},
			{name: "bar", src: code + "// ==========\nconst x = 1", want: "divides sections"},
			{name: "step", src: code + "// Step 2: write\nconst x = 1", want: "divides sections"},
			{name: "region", src: code + "//#region store\nconst x = 1", want: "divides sections"},
			{name: "a flag", src: code + "// --stateless turns it off\nconst x = 1"},
		},
		"no-restating-comments": {
			{name: "type", src: code + "// Lease store\ntype LeaseStore struct{}", want: "only repeats"},
			{name: "method", src: code + "type a struct{}\n// Close.\nfunc (a) Close() {}", want: "only repeats"},
			{name: "none", src: code + "type Store struct{}\nfunc (Store) Open() {}\nfunc New() Store { return Store{} }"},
			{name: "adds a fact", src: code + "// Close gives the slot back.\nfunc Close() {}"},
		},
		"glossary": {
			{name: "package comment", file: "lease.go", src: "// Package lease is a service.\npackage lease", want: "glossary"},
			{name: "any comment", src: code + "const x = 1 // crosses a boundary", want: "glossary"},
			{name: "API", src: code + "// the API of it\nconst x = 1", want: "glossary"},
			{name: "OpenAPI", src: code + "// the OpenAPI document\nconst x = 1"},
			{name: "identifiers of a vendor", src: code + "const x = \"service_unavailable\""},
		},
		"strict typing": {
			{name: "parameter", src: code + "func f(v any) {}", want: "without a type"},
			{name: "result", src: code + "func f() any { return nil }", want: "without a type"},
			{name: "old spelling", src: code + "func f(v interface{}) {}", want: "without a type"},
			{name: "field", src: code + "type a struct{ Network any }", want: "without a type"},
			{name: "dictionary", src: code + "type a struct{ Metadata map[string]any }", want: "without a type"},
			{name: "slice", src: code + "func f(v []any) {}", want: "without a type"},
			{name: "alias", src: code + "type blob = any", want: "without a type"},
			{name: "local", src: code + "func f() { var v any; _ = v }", want: "without a type"},
			{name: "named in another package", src: code + "import \"encoding/json\"\nfunc f(v json.Token) {}", want: "without a type"},
			{name: "variadic without a format", src: code + "func f(args ...any) {}", want: "without a type"},
			{name: "in an Adapter", pkg: "internal/provider/boat", src: "package boat\nfunc f(out any) {}", want: "without a type"},
			{name: "in the app", pkg: "internal/app", src: "package app\nfunc f(v any) {}", want: "without a type"},
			{name: "httpx beyond its wire", pkg: "internal/httpx", src: "package httpx\nfunc f(v any) {}", want: "without a type"},
			{name: "reflect", src: code + "import \"reflect\"\nvar _ = reflect.TypeOf", want: "reflect"},
			{name: "httpx wire", pkg: "internal/httpx", src: "package httpx\ntype Req struct{ JSON any }\ntype c struct{}\n// JSON sends one request.\nfunc (c) JSON(out any) {}"},
			{name: "dictionary of an alias", src: code + "import \"encoding/json\"\nfunc f() { v := map[string]json.Token{}; _ = v }", want: "without a type"},
			{name: "field with a dictionary of an alias", src: code + "import \"encoding/json\"\ntype a struct{ m map[string]json.Token }", want: "without a type"},
			{name: "slice, pointer and channel of an alias", src: code + "import \"encoding/json\"\nfunc f(a []json.Token) {}\nfunc g(a *json.Token) {}\nfunc h(a chan json.Token) {}", want: "without a type"},
			{name: "a defined name for any", src: code + "type blob interface{}\nfunc f() { _ = map[string]blob{} }", want: "without a type"},
			{name: "variadic after a key", src: code + "func decode(key string, values ...any) {}", want: "without a type"},
			{name: "variadic after an unused format", src: code + "func decode(format string, values ...any) { _ = values }", want: "without a type"},
			{name: "format handed on without its arguments", src: code + "import \"fmt\"\nfunc decode(format string, values ...any) { _ = fmt.Sprint(format); _ = values }", want: "without a type"},
			{name: "format handed to something else", src: code + "import \"fmt\"\nfunc decode(format string, values ...any) []byte { return fmt.Append([]byte(format), values...) }", want: "without a type"},
			{name: "format handed to a logger", src: code + "import \"log/slog\"\nfunc decode(format string, values ...any) { slog.Info(format, values...) }", want: "without a type"},
			{name: "format handed to a renamed function", src: code + "import \"fmt\"\nfunc decode(format string, values ...any) { put := fmt.Append; put([]byte(format), values...) }", want: "without a type"},
			{name: "every formatter", src: code + "import (\"fmt\"; \"io\")\nfunc a(format string, args ...any) error { return fmt.Errorf(format, args...) }\nfunc b(format string, args ...any) { fmt.Printf(format, args...) }\nfunc c(w io.Writer, format string, args ...any) { fmt.Fprintf(w, format, args...) }\nfunc d(format string, args ...any) []byte { return fmt.Appendf(nil, format, args...) }\nfunc e(format string, args ...any) error { return a(\"e: \"+format, args...) }"},
			{name: "callback without a format name", src: code + "func f(decode func(string, ...any)) {}", want: "without a type"},
			{name: "format helper", src: code + "import \"fmt\"\nfunc f(level, format string, args ...any) string { return level + fmt.Sprintf(format+\"\\n\", args...) }\nfunc g(failf func(string, ...any)) {}"},
			{name: "a token that gets its type at once", src: code + "import \"encoding/json\"\nfunc f(d *json.Decoder) bool { t, _ := d.Token(); _, ok := t.(json.Delim); return ok }"},
			{name: "type parameter", src: code + "func f[T any](v T) {}\ntype a[T any] struct{ v T }"},
			{name: "a method set", src: code + "func f(v interface{ Close() error }) {}"},
			{name: "a name of its own", src: code + "func f() { any := 1; _ = any }"},
			{name: "raw JSON", src: code + "import \"encoding/json\"\ntype a struct{ raw map[string]json.RawMessage }"},
			{name: "a test may decode freely", file: "a_test.go", src: code + "func f(v map[string]any) {}"},
		},
		"assertions and unsafe": {
			{name: "bare", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) { _ = s.(error) }", want: "without ok"},
			{name: "bare in a test", file: "a_test.go", src: code + "func f(v any) string { return v.(string) }", want: "without ok"},
			{name: "reason too far away", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) {\n\t// SAFETY: only errors come here.\n\n\t_ = s.(error)\n}", want: "without ok"},
			{name: "no reason", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) {\n\t// SAFETY:\n\t_ = s.(error)\n}", want: "without ok"},
			{name: "chained", file: "a_test.go", src: code + "func f(v any) { s, ok := v.(interface{ X() any }).X().(string); _, _ = s, ok }", want: "without ok"},
			{name: "chained through an index", file: "a_test.go", src: code + "func f(c map[string]any) { m, ok := c[\"a\"].(map[string]any)[\"b\"].(string); _, _ = m, ok }", want: "chained"},
			{name: "unsafe", src: code + "import \"unsafe\"\nfunc f(b []byte) uintptr { return uintptr(unsafe.Pointer(&b[0])) }", want: "unsafe.Pointer without"},
			{name: "renamed unsafe", src: code + "import u \"unsafe\"\nfunc f(b []byte) uintptr { return uintptr(u.Pointer(&b[0])) }", want: "unsafe.Pointer without"},
			{name: "comma ok", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) {\n\tif e, ok := s.(error); ok {\n\t\t_ = e\n\t}\n\tvar e, ok = s.(error)\n\t_, _ = e, ok\n}"},
			{name: "type switch", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) {\n\tswitch s.(type) {\n\t}\n}"},
			{name: "with a reason", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) {\n\t// SAFETY: the caller only passes errors.\n\t_ = s.(error)\n}"},
			{name: "unsafe over two lines", src: code + "import \"unsafe\"\nfunc f(b []byte) {\n\t// SAFETY: b outlives the call below.\n\tg(1,\n\t\tuintptr(unsafe.Pointer(&b[0])))\n}\nfunc g(int, uintptr) {}"},
		},
		"no mutable globals": {
			{name: "map", src: code + "var cache = map[string]int{}", want: "package-level var"},
			{name: "error", src: code + "import \"errors\"\nvar ErrX = errors.New(\"x\")", want: "package-level var ErrX"},
			{name: "function", src: code + "import \"time\"\nvar now = time.Now", want: "package-level var"},
			{name: "in a test", file: "a_test.go", src: code + "var shared int", want: "package-level var"},
			{name: "embed elsewhere", src: code + "import \"embed\"\n//go:embed *.go\nvar specs embed.FS", want: "package-level var"},
			{name: "constant error", src: code + "type fail string\n// Error implements error.\nfunc (f fail) Error() string { return string(f) }\nconst errX = fail(\"x\")\nvar _ error = errX"},
			{name: "vendor documents", pkg: testSupport, src: "package providertest\nimport \"embed\"\n//go:embed *.go\nvar specs embed.FS"},
		},
		"no monkey-patching": {
			{name: "transport", file: "a_test.go", src: code + "import \"net/http\"\nfunc f() { http.DefaultTransport = nil }", want: "http.DefaultTransport"},
			{name: "field of a global", file: "a_test.go", src: code + "import \"net/http\"\nfunc f() { http.DefaultClient.Timeout = 1 }", want: "http.DefaultClient"},
			{name: "renamed import", file: "a_test.go", src: code + "import sys \"os\"\nfunc f() { sys.Args = nil }", want: "os.Args"},
			{name: "pointer to it", file: "a_test.go", src: code + "import \"os\"\nfunc f() { p := &os.Args; _ = p }", want: "os.Args"},
			{name: "range", file: "a_test.go", src: code + "import \"os\"\nfunc f() { for _, os.Args[0] = range []string{\"a\"} {} }", want: "os.Args"},
			{name: "through a function", file: "a_test.go", src: code + "import \"os\"\nfunc f() { os.Args[0] += \"x\" }", want: "os.Args"},
			{name: "a local copy", file: "a_test.go", src: code + "import \"net/http\"\nfunc f() { c := *http.DefaultClient; c.Timeout = 1; r := &http.Request{}; r.Method = \"GET\" }"},
			{name: "a local that hides an import", file: "a_test.go", src: code + "import \"os\"\nvar _ = os.Args\nfunc f() { os := struct{ Args int }{}; os.Args = 1 }"},
		},
		"context": {
			{name: "field", src: code + "import \"context\"\ntype a struct{ ctx context.Context }", want: "in a struct"},
			{name: "embedded", src: code + "import \"context\"\ntype a struct{ context.Context }", want: "in a struct"},
			{name: "renamed import", src: code + "import c \"context\"\ntype a struct{ x c.Context }", want: "in a struct"},
			{name: "alias", src: code + "import \"context\"\ntype life = context.Context\ntype a struct{ x life }", want: "in a struct"},
			{name: "slice", src: code + "import \"context\"\ntype a struct{ x []context.Context }", want: "in a struct"},
			{name: "in a test", file: "a_test.go", src: code + "import \"context\"\ntype a struct{ ctx context.Context }", want: "in a struct"},
			{name: "second parameter", src: code + "import \"context\"\nfunc f(a int, c context.Context) {}", want: "first parameter"},
			{name: "two of them", src: code + "import \"context\"\nfunc f(a, b context.Context) {}", want: "first parameter"},
			{name: "function field", src: code + "import \"context\"\ntype a struct{ run func(ctx context.Context) error }\nfunc f(ctx context.Context, n int) {}"},
			{name: "root context", src: code + "import \"context\"\nfunc f() { context.Background() }", want: "root context"},
		},
		"blocking work": {
			{name: "read", src: code + "import \"os\"\nfunc f(p string) ([]byte, error) { return os.ReadFile(p) }", want: "os.ReadFile can block"},
			{name: "renamed import", src: code + "import sys \"os\"\nfunc f(p string) error { return sys.WriteFile(p, nil, 0o600) }", want: "os.WriteFile can block"},
			{name: "as a value", src: code + "import \"os\"\nfunc f(p string) { read := os.ReadFile; read(p) }", want: "os.ReadFile can block"},
			{name: "method of a file", src: code + "import \"os\"\nfunc f(a *os.File) error { return a.Sync() }", want: "(*os.File).Sync can block"},
			{name: "method of a root", src: code + "import \"os\"\nfunc f(r *os.Root) error { return r.RemoveAll(\"a\") }", want: "(*os.Root).RemoveAll can block"},
			{name: "walk", src: code + "import \"path/filepath\"\nfunc f(p string) error { return filepath.WalkDir(p, nil) }", want: "filepath.WalkDir can block"},
			{name: "lock", src: code + "import \"syscall\"\nfunc f(fd int) error { return syscall.Flock(fd, syscall.LOCK_EX) }", want: "syscall.Flock can block"},
			{name: "sleep", src: code + "import \"time\"\nfunc f() { time.Sleep(1) }", want: "time.Sleep can block"},
			{name: "child process", src: code + "import \"os/exec\"\nfunc f() error { return exec.Command(\"a\").Run() }", want: "exec.Command can block"},
			{name: "a context that is thrown away", src: code + "import (\"context\"; \"os\")\nfunc f(_ context.Context, p string) error { return os.Remove(p) }", want: "os.Remove can block"},
			{name: "a context that nobody looks at", src: code + "import (\"context\"; \"os\")\nfunc f(ctx context.Context, p string) error { return os.Remove(p) }", want: "os.Remove can block"},
			{name: "in an Adapter", pkg: "internal/provider/boat", src: "package boat\nimport \"os\"\nfunc f(p string) { os.Open(p) }", want: "os.Open can block"},
			{name: "a whole file at once", src: code + "import (\"io\"; \"os\")\nfunc f(a *os.File) ([]byte, error) { return io.ReadAll(a) }", want: "io.ReadAll of a file can block"},
			{name: "a file behind a limit", src: code + "import (\"io\"; \"os\")\nfunc f(a *os.File) ([]byte, error) { return io.ReadAll(io.LimitReader(a, 9)) }", want: "io.LimitReader of a file can block"},
			{name: "a copy from a file", src: code + "import (\"io\"; \"os\")\nfunc f(w io.Writer, a *os.File) { io.Copy(w, a) }", want: "io.Copy of a file can block"},
			{name: "a copy into a file", src: code + "import (\"io\"; \"os\")\nfunc f(a *os.File, r io.Reader) { io.Copy(a, r) }", want: "io.Copy of a file can block"},
			{name: "a file in a variable", src: code + "import (\"io\"; \"os\")\nfunc f(a *os.File) { var r io.Reader = a; io.ReadAll(r) }", want: "a file as io.Reader can block"},
			{name: "a file by assignment", src: code + "import (\"io\"; \"os\")\nfunc f(r io.Reader, a *os.File) { r = a; io.ReadAll(r) }", want: "a file in r can block"},
			{name: "a converted file", src: code + "import (\"io\"; \"os\")\nfunc f(a *os.File) { io.ReadAll(io.Reader(a)) }", want: "a file as io.Reader can block"},
			{name: "a file under a context", src: code + "import (\"context\"; \"io\"; \"os\")\nfunc f(ctx context.Context, a *os.File) ([]byte, error) {\n\tif err := ctx.Err(); err != nil {\n\t\treturn nil, err\n\t}\n\treturn io.ReadAll(a)\n}"},
			{name: "bytes in memory", src: code + "import (\"bytes\"; \"io\")\nfunc f(b []byte) ([]byte, error) { return io.ReadAll(bytes.NewReader(b)) }"},
			{name: "only the name that io demands", src: code + "import \"os\"\ntype a struct{}\nfunc (a) Read(path string) ([]byte, error) { return os.ReadFile(path) }", want: "os.ReadFile can block"},
			{name: "the name with a type of its own", src: code + "import \"os\"\ntype a struct{}\ntype error string\nfunc (a) Read(p []byte) (int, error) { os.ReadFile(\"a\"); return 0, \"\" }", want: "os.ReadFile can block"},
			{name: "the form without a receiver", src: code + "import \"os\"\nfunc Read(p []byte) (int, error) { b, err := os.ReadFile(\"a\"); return copy(p, b), err }", want: "os.ReadFile can block"},
			{name: "with a context", src: code + "import (\"context\"; \"os\")\nfunc f(ctx context.Context, p string) ([]byte, error) {\n\tif err := ctx.Err(); err != nil {\n\t\treturn nil, err\n\t}\n\treturn os.ReadFile(p)\n}"},
			{name: "in a closure under a context", src: code + "import (\"context\"; \"os\")\nfunc f(ctx context.Context, p string) func() {\n\treturn func() {\n\t\tif ctx.Err() == nil {\n\t\t\tos.Remove(p)\n\t\t}\n\t}\n}"},
			{name: "a form that io demands", src: code + "import \"os\"\ntype a struct{ f *os.File }\n// Read implements io.Reader.\nfunc (x a) Read(p []byte) (int, error) { return x.f.Read(p) }"},
			{name: "closing", src: code + "import \"os\"\nfunc f(a *os.File) { a.Close() }"},
			{name: "fsx owns the short calls", pkg: "internal/fsx", src: "package fsx\nimport \"os\"\nfunc f(p string) ([]byte, error) { return os.ReadFile(p) }"},
			{name: "a test", file: "a_test.go", src: code + "import \"os\"\nfunc f(p string) { os.ReadFile(p) }"},
		},
		"imports": {
			{name: "third party", src: code + "import _ \"github.com/foo/bar\"", want: "third-party import"},
			{name: "extra edge", src: code + "import _ \"" + module + "internal/engine\"", want: "may not import internal/engine"},
			{name: "extra edge under another name", src: code + "import x \"" + module + "internal/provider/boat\"\nvar _ = x.New", want: "may not import"},
			{name: "a test reaches an Adapter", file: "a_test.go", src: code + "import _ \"" + module + "internal/provider/boat\"", want: "may not import"},
			{name: "a test uses the support", file: "a_test.go", src: code + "import _ \"" + testImport + "\""},
			{name: "code uses the support", src: code + "import _ \"" + testImport + "\"", want: "may not import"},
			{name: "dot", src: code + "import . \"fmt\"\nvar _ = Sprint", want: "dot import"},
			{name: "httpx may know provider", pkg: "internal/httpx", src: "package httpx\nimport _ \"" + module + "internal/provider\""},
			{name: "provider knows nobody", pkg: "internal/provider", src: "package provider\nimport _ \"" + module + "internal/httpx\"", want: "may not import"},
			{name: "unknown package", pkg: "internal/extra", src: "package extra", want: "not in the DAG"},
		},
		"ambient state": {
			{name: "init", src: code + "func init() {}", want: "init function"},
			{name: "environment", src: code + "import \"os\"\nfunc f() { os.Getenv(\"A\") }", want: "outside internal/app"},
			{name: "default client", src: code + "import \"net/http\"\nfunc f() { _ = http.DefaultClient }", want: "http.DefaultClient"},
		},
		"virtual time": {
			{name: "file", file: "a_test.go", src: code + "import (\"os\"; \"testing\"; \"testing/synctest\")\nfunc f(t *testing.T) { synctest.Test(t, func(t *testing.T) { os.ReadFile(\"a\") }) }", want: "ReadFile in virtual time"},
			{name: "through a helper", file: "a_test.go", src: code + "import (\"testing\"; \"testing/synctest\")\nfunc help(t *testing.T) { t.TempDir() }\nfunc f(t *testing.T) { synctest.Test(t, func(t *testing.T) { help(t) }) }", want: "through help"},
			{name: "outside", file: "a_test.go", src: code + "import (\"os\"; \"testing\"; \"testing/synctest\")\nfunc f(t *testing.T) { os.ReadFile(\"a\"); synctest.Test(t, func(t *testing.T) {}) }"},
		},
		"no copy per pass": {
			{name: "clone, then append", src: code + "import \"slices\"\nfunc f(in []int) (acc []int) { for _, x := range in { acc = append(slices.Clone(acc), x) }; return acc }", all: []string{copied}},
			{name: "append to an empty literal", src: code + "func f(in []int) { acc := in; for range in { acc = append([]int{}, acc...) } }", all: []string{copied}},
			{name: "append to a typed nil", src: code + "func f(in []int) { acc := in; for range in { acc = append([]int(nil), acc...) } }", all: []string{copied}},
			{name: "append to nil", src: code + "func f(in []int) { acc := in; for range in { acc = append(nil, acc...) } }", all: []string{copied}},
			{name: "clone of a map", src: code + "import \"maps\"\nfunc f(acc map[string]int) { for range 3 { acc = maps.Clone(acc) } }", all: []string{copied}},
			{name: "clone of bytes", src: code + "import \"bytes\"\nfunc f(acc []byte) { for { acc = bytes.Clone(acc) } }", all: []string{copied}},
			{name: "concat", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in { acc = slices.Concat(in, acc) } }", all: []string{copied}},
			{name: "explicit type arguments", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in { acc = slices.Clone[[]int](acc) } }", all: []string{copied}},
			{name: "all type arguments", src: code + "import \"maps\"\nfunc f(acc map[string]int) { for range 3 { acc = maps.Clone[map[string]int, string, int](acc) } }", all: []string{copied}},
			{name: "renamed import", src: code + "import sl \"slices\"\nfunc f(in, acc []int) { for range in { (acc) = (sl.Clone((acc))) } }", all: []string{copied}},
			{name: "variable of the outer loop", src: code + "import \"slices\"\nfunc f(in []int) { for range in { acc := in; for range in { acc = slices.Clone(acc) } } }", all: []string{copied}},
			{name: "after each pass", src: code + "import \"slices\"\nfunc f(in, acc []int) { for i := 0; i < 3; acc = slices.Clone(acc) { i++ } }", all: []string{copied}},
			{name: "over a number", src: code + "import \"slices\"\nfunc f(n int, acc []int) { for range n { acc = append(slices.Clone(acc), n) } }", all: []string{copied}},
			{name: "one of two", src: code + "import \"slices\"\nfunc f(n int, acc []int) { a := 0; for range n { a, acc = 1, slices.Clone(acc) }; _ = a }", all: []string{copied}},
			{name: "in a test", file: "a_test.go", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in { if true { acc = slices.Clone(acc) } } }", all: []string{copied}},
			{name: "append in place", src: code + "func f(in []int) (acc []int) { for _, x := range in { acc = append(acc, x) }; return acc }"},
			{name: "a snapshot in another variable", src: code + "import \"slices\"\nfunc f(in, acc []int) { var snap []int; for range in { snap = slices.Clone(acc) }; _ = snap }"},
			{name: "a variable of the body", src: code + "import \"slices\"\nfunc f(in []int) { for range in { acc := in; acc = slices.Clone(acc) } }"},
			{name: "a shadow of the same name", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in { acc := acc; acc = slices.Clone(acc) } }"},
			{name: "outside of the loop", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in {}; acc = slices.Clone(acc) }"},
			{name: "in a closure", src: code + "import \"slices\"\nfunc f(in, acc []int) { for range in { _ = func() { acc = slices.Clone(acc) } } }"},
			{name: "before the first pass", src: code + "import \"slices\"\nfunc f(acc []int) { for acc = slices.Clone(acc); len(acc) > 3; { acc = acc[1:] } }"},
			{name: "a field", src: code + "import \"slices\"\ntype a struct{ x []int }\nfunc f(r a) { for range 3 { r.x = slices.Clone(r.x) } }"},
			{name: "an append of its own", src: code + "func f(acc []int) { append := func(a []int, b ...int) []int { return b }; for range 3 { acc = append(nil, acc...) } }"},
			{name: "a method Clone", src: code + "type a struct{}\n// Clone gives in back.\nfunc (a) Clone(in []int) []int { return in }\nfunc f(slices a, acc []int) { for range 3 { acc = slices.Clone(acc) } }"},
			{name: "elements in front", src: code + "func f(acc []int) { for range 3 { acc = append([]int{1}, acc...) } }"},
		},
		"no lost type": {
			{name: "declared without a type", file: "a_test.go", src: user + "func f(u User) { var v any = u; _ = v }", all: []string{"v has no type but gets a lease.User, declare it as that"}},
			{name: "old spelling", file: "a_test.go", src: code + "func f() { var v interface{} = 5; _ = v }", all: []string{"v has no type but gets a int"}},
			{name: "a defined empty interface", file: "a_test.go", src: code + "import \"encoding/json\"\ntype User struct{}\nfunc f(u User) { var v json.Token = u; _ = v }", all: []string{"v has no type but gets a lease.User"}},
			{name: "a typed nil", file: "a_test.go", src: user + "func f() { var v any = (*User)(nil); _ = v }", all: []string{"v has no type but gets a *lease.User"}},
			{name: "stored later", file: "a_test.go", src: code + "func f(id string) { var v any; v = id; _ = v }", all: []string{"v has no type but gets a string"}},
			{name: "stored into an inferred one", file: "a_test.go", src: code + "func null() any { return nil }\nfunc f(id string) { v := null(); v = id; _ = v }", all: []string{"v has no type but gets a string"}},
			{name: "stored next to a new name", file: "a_test.go", src: code + "func f(id string) { var v any; v, n := id, 1; _, _ = v, n }", all: []string{"v has no type but gets a string"}},
			{name: "two results", file: "a_test.go", src: user + "func f() { var a, b any = pair(); _, _ = a, b }", all: []string{"a has no type but gets a lease.User", "b has no type but gets a int"}},
			{name: "two results, one asked", file: "a_test.go", src: user + "func f() { var a, _ any = pair(); _, _ = a.(User) }", all: []string{"a has no type but gets a lease.User", "a held a lease.User all along"}},
			{name: "in code", src: user + "func f(u User) { var v any = u; _ = v }", all: []string{weak, "v has no type but gets a lease.User"}},
			{name: "stored, then asserted", file: "a_test.go", src: user + "func f(u User) { var v any = u; w, ok := (v).(User); _, _ = w, ok }", all: []string{"v has no type but gets a lease.User", "v held a lease.User all along, keep the type and drop the assertion"}},
			{name: "a reason doesn't help", file: "a_test.go", src: user + "func f(u User) {\n\tv := any(u)\n\t// SAFETY: v always holds a user.\n\t_ = v.(User)\n}", all: []string{"v held a lease.User all along"}},
			{name: "nothing excuses a bare one", file: "a_test.go", src: user + "func f(u User) { v := any(u); _ = v.(User) }", all: []string{bare, "v held a lease.User all along"}},
			{name: "converted without a declared type", file: "a_test.go", src: user + "func f(u User) { var v = any(u); _, _ = v.(User) }", all: []string{"v held a lease.User all along"}},
			{name: "switch on a known type", file: "a_test.go", src: user + "func f(u User) { v := interface{}(u); switch v.(type) { case User: } }", all: []string{"v held a lease.User all along"}},
			{name: "asserted in a closure", file: "a_test.go", src: user + "func f(u User) func() { v := any(u); return func() { _, _ = v.(User) } }", all: []string{"v held a lease.User all along"}},
			{name: "converted and asserted", file: "a_test.go", src: user + "func f(u User) { w, ok := any(u).(User); _, _ = w, ok }", all: []string{"a lease.User is turned into an interface and asserted back"}},
			{name: "converted and switched", file: "a_test.go", src: user + "func f(u User) { switch w := (any(u)).(type) { case User: _ = w } }", all: []string{"a lease.User is turned into an interface and asserted back"}},
			{name: "through an interface with methods", src: code + "import (\"fmt\"; \"time\")\nfunc f(d time.Duration) { _, _ = fmt.Stringer(d).(error) }", all: []string{"a time.Duration is turned into an interface and asserted back"}},
			{name: "nil", file: "a_test.go", src: code + "func f() { var v any = nil; v = nil; _ = v }"},
			{name: "an interface already", file: "a_test.go", src: code + "func f(err error) { var v any = err; v = err; _, _ = v.(error) }"},
			{name: "a type parameter", file: "a_test.go", src: code + "func f[T any](t T, l []T, m map[string]*T) { var a, b, c any = t, l, m; _, _, _ = a, b, c }"},
			{name: "a generic type", file: "a_test.go", src: code + "type Node[T any] struct{ Next *Node[T] }\nfunc f[T any](n Node[T], g func(Node[T]) T) { var a, b any = n, g; _, _ = a, b }"},
			{name: "a field, a key and a blank", file: "a_test.go", src: user + "type a struct{ v any }\nfunc f(u User, s a, m map[string]any, l []any) { s.v = u; m[\"k\"] = u; l[0] = u; _ = u; var _ any = u }"},
			{name: "written again", file: "a_test.go", src: user + "func f(u User, err error) { v := any(u); v = err; _, _ = v.(User) }"},
			{name: "written by a range", file: "a_test.go", src: user + "func f(u User, l []any) { v := any(u); for _, v = range l { _, _ = v.(User) } }"},
			{name: "written in a closure", file: "a_test.go", src: user + "func f(u User, err error) { v := any(u); func() { v = err }(); _, _ = v.(User) }"},
			{name: "written through a pointer", file: "a_test.go", src: user + "func g(*any) {}\nfunc f(u User) { v := any(u); g(&v); _, _ = v.(User) }"},
			{name: "written again, but stored first", file: "a_test.go", src: user + "func f(u User, err error) { var v any = u; v = err; _, _ = v.(User) }", all: []string{"v has no type but gets a lease.User"}},
			{name: "the result of a call", file: "a_test.go", src: code + "import \"context\"\ntype User struct{}\nfunc make() any { return nil }\nfunc f(ctx context.Context) { _, _ = ctx.Value(1).(string); _, _ = make().(User) }"},
			{name: "a type parameter asked for its methods", file: "a_test.go", src: code + "import \"fmt\"\nfunc f[T any](t T) { _, _ = any(t).(fmt.Stringer); v := any(t); _, _ = v.(fmt.Stringer) }"},
			{name: "into a type parameter", file: "a_test.go", src: code + "func f[K any](n int) (K, bool) { k, ok := any(n).(K); return k, ok }"},
			{name: "a case with a type parameter", file: "a_test.go", src: code + "func f[K any](n int) { switch any(n).(type) { case string: case []K: } }"},
			{name: "one interface to another", src: code + "import \"fmt\"\nfunc f(s fmt.Stringer) { _, _ = any(s).(error) }", all: []string{weak}},
		},
		"no guessing of parameters": {
			{name: "a switch", file: "a_test.go", src: code + "func f(v any) { switch v.(type) { case int: } }", all: []string{asks}},
			{name: "a switch with a name", file: "a_test.go", src: code + "func f(v any) { switch v := (v).(type) { case int: _ = v } }", all: []string{asks}},
			{name: "v, ok doesn't help", file: "a_test.go", src: code + "func f(v any) { x, ok := v.(int); _, _ = x, ok }", all: []string{asks}},
			{name: "a reason doesn't help", file: "a_test.go", src: code + "func f(v any) {\n\t// SAFETY: every caller passes a number.\n\t_ = v.(int)\n}", all: []string{asks}},
			{name: "in a closure", file: "a_test.go", src: code + "func f(v any) func() { return func() { _, _ = v.(int) } }", all: []string{asks}},
			{name: "old spelling", file: "a_test.go", src: code + "func f(v interface{}) { _, _ = v.(int) }", all: []string{asks}},
			{name: "a defined empty interface", file: "a_test.go", src: code + "import \"encoding/json\"\nfunc f(v json.Token) { _, _ = v.(string) }", all: []string{asks}},
			{name: "in code", src: code + "func f(v any) { _, _ = v.(int) }", all: []string{weak, asks}},
			{name: "a parameter of a method", file: "a_test.go", src: code + "type a struct{}\nfunc (a) f(n int, v any) { _, _ = v.(int) }", all: []string{asks}},
			{name: "Scan with one more", file: "a_test.go", src: code + "type a struct{}\nfunc (a) Scan(v any, n int) error { _, _ = v.(int); return nil }", all: []string{asks}},
			{name: "Scan without a receiver", file: "a_test.go", src: code + "func Scan(v any) error { _, _ = v.(int); return nil }", all: []string{asks}},
			{name: "As with another result", file: "a_test.go", src: code + "type a struct{}\nfunc (a) As(v any) error { _, _ = v.(int); return nil }", all: []string{asks}},
			{name: "Scan with an error of its own", file: "a_test.go", src: code + "type a struct{}\ntype error string\nfunc (a) Scan(v any) error { _, _ = v.(int); return \"\" }", all: []string{asks}},
			{name: "Push with a result", file: "a_test.go", src: code + "type a struct{}\nfunc (a) Push(v any) bool { _, ok := v.(int); return ok }", all: []string{asks}},
			{name: "another file of the support", pkg: testSupport, file: "cloud.go", src: "package providertest\nfunc f(v any) { _, _ = v.(int) }", all: []string{asks}},
			{name: "the same file name elsewhere", file: "openapi.go", src: code + "func f(v any) { _, _ = v.(int) }", all: []string{weak, asks}},
			{name: "vendor documents", pkg: testSupport, file: "openapi.go", src: "package providertest\nfunc f(v any) { _, _ = v.(int) }"},
			{name: "not a parameter", file: "a_test.go", src: code + "import \"context\"\nfunc f(ctx context.Context, c map[string]any) { _, _ = ctx.Value(1).(string); _, _ = c[\"k\"].(string); _, _ = recover().(error) }"},
			{name: "a result", file: "a_test.go", src: code + "func g() any { return nil }\nfunc f() (v any) { v = g(); _, _ = v.(int); return v }"},
			{name: "many of them", file: "a_test.go", src: code + "func f(v ...any) { _, _ = v[0].(int) }"},
			{name: "an interface with methods", src: code + "import \"fmt\"\nfunc f(v fmt.Stringer) { _, _ = v.(error) }"},
			{name: "a parameter of a closure", file: "a_test.go", src: code + "import \"sync\"\nfunc f(m *sync.Map) { m.Range(func(k, v any) bool { _, ok := k.(string); return ok }) }"},
			{name: "into a type parameter", file: "a_test.go", src: code + "func f[T any](v any) (T, bool) { t, ok := v.(T); return t, ok }"},
			{name: "a case with a type parameter", file: "a_test.go", src: code + "func f[T any](v any) { switch v.(type) { case nil: case []T: } }"},
			{name: "forms that others demand", file: "a_test.go", src: code + "type a struct{}\nfunc (a) Scan(v any) error { _, _ = v.(int); return nil }\nfunc (a) As(v any) (ok bool) { _, ok = v.(*int); return ok }\nfunc (a) Push(v any) { switch v.(type) { case int: } }"},
		},
		"no type in a name": {
			{name: "a map", src: code + "func f() { userMap := map[string]int{}; _ = userMap }", all: []string{"userMap repeats its type, name it by what it holds"}},
			{name: "a dictionary", src: code + "func f() { var cfgDict map[string]string; _ = cfgDict }", all: []string{"cfgDict repeats its type, name it by what it holds"}},
			{name: "a slice", src: code + "func f() (idSlice []int) { return nil }", all: []string{"idSlice repeats its type, name it by what it holds"}},
			{name: "an array", src: code + "func f() { var gridArray [4]int; _ = gridArray }", all: []string{"gridArray repeats its type, name it by what it holds"}},
			{name: "a list of parameters", src: code + "type job struct{}\nfunc f(jobList []job) {}", all: []string{"jobList repeats its type, name it by what it holds"}},
			{name: "a list with a fixed length", src: code + "func f(jobList [2]int) {}", all: []string{"jobList repeats its type, name it by what it holds"}},
			{name: "a set", src: code + "func f(seenSet map[string]struct{}) {}", all: []string{"seenSet repeats its type, name it by what it holds"}},
			{name: "a set of flags", src: code + "func f(activeSet map[string]bool) {}", all: []string{"activeSet repeats its type, name it by what it holds"}},
			{name: "a pointer", src: code + "func f(nodePtr *int) {}", all: []string{"nodePtr repeats its type, name it by what it holds"}},
			{name: "a receiver", src: code + "type node struct{}\nfunc (nodePtr *node) f() {}", all: []string{"nodePtr repeats its type, name it by what it holds"}},
			{name: "an object", src: code + "func f(itemObj struct{}) {}", all: []string{"itemObj repeats its type, name it by what it holds"}},
			{name: "a pointer to an object", src: code + "func f(itemObj *struct{}) {}", all: []string{"itemObj repeats its type, name it by what it holds"}},
			{name: "a field of a struct", src: code + "type a struct{ roleMap map[string]bool }", all: []string{"roleMap repeats its type, name it by what it holds"}},
			{name: "a variable of a range", src: code + "func f(rows [][]int) { for _, rowList := range rows { _ = rowList } }", all: []string{"rowList repeats its type, name it by what it holds"}},
			{name: "a defined type below", src: code + "type index map[string]int\nfunc f(userMap index) {}", all: []string{"userMap repeats its type, name it by what it holds"}},
			{name: "letters beyond ASCII", src: code + "func f(größeMap map[string]int) {}", all: []string{"größeMap repeats its type, name it by what it holds"}},
			{name: "in a test too", file: "a_test.go", src: code + "func f(userMap map[string]int) {}", all: []string{"userMap repeats its type"}},
			{name: "an I in front", file: "a_test.go", src: code + "type IUser interface{}", all: []string{"IUser: name the interface by its behavior"}},
			{name: "an I in front of methods", src: code + "type IUser interface{ Name() string }", all: []string{"IUser: name the interface by its behavior"}},
			{name: "interface at the end", file: "a_test.go", src: code + "type ReaderInterface interface{}", all: []string{"ReaderInterface: name the interface by its behavior"}},
			{name: "struct at the end", src: code + "type UserStruct struct{}", all: []string{"UserStruct repeats its type, name it by what it holds"}},
			{name: "impl at the end", src: code + "type serverImpl struct{}", all: []string{"serverImpl: name it by what makes it different"}},
			{name: "impl of anything", src: code + "func f() { type countImpl int }", all: []string{"countImpl: name it by what makes it different"}},
			{name: "a word with another meaning", src: code + "import \"flag\"\nfunc f() { heatMap, nodePtr, flagSet := \"title\", 42, &flag.FlagSet{}; _, _, _ = heatMap, nodePtr, flagSet }"},
			{name: "a set that counts", src: code + "func f(wordSet map[string]int) {}"},
			{name: "types with another meaning", src: code + "type attrList struct{ n int }\ntype Bitmap []byte\ntype IPResolver interface{ A() }\ntype IDGenerator interface{ B() }\ntype Impl struct{}\ntype Interface interface{ C() }\ntype IUser struct{}"},
			{name: "functions", src: code + "func nodeImpl() {}\nfunc readList() []int { return nil }"},
			{name: "an embedded type", src: code + "type attrMap map[string]int\ntype a struct{ attrMap }"},
			{name: "nothing in front", src: code + "type a struct{ Map map[string]int; Slice []int; Ptr *int }"},
			{name: "a constant and a type parameter", src: code + "const bitMap = 1\nfunc f[KeyMap ~map[string]int](k KeyMap) {}"},
		},
	}
	l := newTree("../..").loader(t, targets()[0])
	for rule, list := range groups {
		hit, clean := false, false
		for _, f := range list {
			got := judge(t, l, f)
			breaks := f.want != "" || len(f.all) > 0
			hit, clean = hit || breaks, clean || !breaks
			switch {
			case len(f.all) > 0:
				for _, problem := range missing(got, f.all) {
					t.Errorf("%s, %s: %s in %q", rule, f.name, problem, got)
				}
			case f.want == "" && len(got) != 0:
				t.Errorf("%s, %s: want no problem, got %q", rule, f.name, got)
			case f.want != "" && !strings.Contains(strings.Join(got, "\n"), f.want):
				t.Errorf("%s, %s: want %q, got %q", rule, f.name, f.want, got)
			}
		}
		if !hit || !clean && rule != "ambient state" {
			t.Errorf("%s needs a text that breaks it and one that keeps it", rule)
		}
	}
}

// missing pairs each problem with one wanted part of a text. It returns what is left on
// either side, so an older rule can't pass for the one that a fixture is about.
func missing(got, want []string) []string {
	var out []string
	left := slices.Clone(got)
	for _, part := range want {
		i := slices.IndexFunc(left, func(problem string) bool { return strings.Contains(problem, part) })
		if i < 0 {
			out = append(out, fmt.Sprintf("want %q", part))
			continue
		}
		left = slices.Delete(left, i, i+1)
	}
	for _, problem := range left {
		out = append(out, fmt.Sprintf("didn't want %q", problem))
	}
	return out
}

const testImport = module + testSupport

// TestEveryTargetGetsTypes hides a weak type in files that this machine doesn't build.
// Only types can show it, so each file has to be checked for a platform of its own.
func TestEveryTargetGetsTypes(t *testing.T) {
	t.Setenv("CGO_ENABLED", "1") // a release has no cgo, whatever this machine can do
	root := t.TempDir()
	write := func(name, text string) {
		t.Helper()
		file := filepath.Join(root, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o700), os.WriteFile(file, []byte(text), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	const weak = "package lease\n\nimport \"encoding/json\"\n\nfunc f() { v := map[string]json.Token{}; _ = v }\n"
	write("go.mod", "module "+strings.TrimSuffix(module, "/")+"\n\ngo 1.27\n")
	write("internal/lease/lease.go", "// Package lease is a small example.\npackage lease\n")
	want := map[string]string{
		"x_darwin.go": "without a type", "x_linux.go": "without a type", "x_live.go": "without a type", "x_linux_live.go": "without a type",
		"x_new.go": "without a type", "x_linux_new.go": "without a type", "x_live_new.go": "without a type", "x_linux_live_new.go": "without a type",
		"x_nocgo.go": "without a type", "x_nocgo_linux.go": "without a type",
		"x_experimental.go": "without a type", "x_linux_experimental.go": "without a type", "x_live_experimental.go": "without a type", "x_linux_live_experimental.go": "without a type",
		"x_plan9.go": "no target builds this file", "x_cgo.go": "no target builds this file",
	}
	for name := range want {
		tag := ""
		if strings.HasSuffix(name, "_live.go") {
			tag = "//go:build live\n\n"
		}
		if name == "x_linux_live.go" {
			tag = "//go:build live && linux\n\n"
		}
		if strings.HasSuffix(name, "_experimental.go") {
			tag = "//go:build experimental_adapters\n\n"
		}
		if strings.HasSuffix(name, "_live_experimental.go") {
			tag = "//go:build live && experimental_adapters\n\n"
		}
		if strings.HasPrefix(name, "x_linux_") && strings.HasSuffix(name, "_experimental.go") {
			tag = strings.Replace(tag, "\n", " && linux\n", 1)
		}
		if strings.HasSuffix(name, "_new.go") {
			tag = "//go:build experimental_adapters\n\n"
		}
		if name == "x_linux_new.go" {
			tag = "//go:build experimental_adapters && linux\n\n"
		}
		if name == "x_live_new.go" {
			tag = "//go:build experimental_adapters && live\n\n"
		}
		if name == "x_linux_live_new.go" {
			tag = "//go:build experimental_adapters && live && linux\n\n"
		}
		if strings.HasPrefix(name, "x_nocgo") {
			tag = "//go:build !cgo\n\n"
		}
		if name == "x_cgo.go" {
			tag = "//go:build cgo\n\n"
		}
		write("internal/lease/"+name, tag+strings.Replace(weak, "func f(", "func "+strings.TrimSuffix(name, ".go")+"(", 1))
	}
	got := map[string]string{}
	for _, u := range newTree(root).load(t, "internal/lease") {
		got[u.name] = strings.Join(u.check(), "\n")
	}
	for name, problem := range want {
		if !strings.Contains(got[name], problem) {
			t.Errorf("%s: want %q, got %q", name, problem, got[name])
		}
	}
	if len(got) != len(want)+1 || got["lease.go"] != "" {
		t.Errorf("%q", got)
	}
}

// TestRulesWithoutTypes covers what the rules still see in a text alone.
func TestRulesWithoutTypes(t *testing.T) {
	fset := token.NewFileSet()
	src := "package lease\nimport u \"unsafe\"\nimport (\"context\"; \"time\")\ntype a struct{ ctx context.Context }\nfunc f(v any) { _ = u.Pointer(nil); time.Sleep(1) }"
	file, err := parser.ParseFile(fset, "acl_plan9.go", src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(newUnit("internal/lease", "acl_plan9.go", file, fset, &types.Info{}).check(), "\n")
	for _, want := range []string{"unsafe.Pointer without", "in a struct", "without a type", "time.Sleep can block"} {
		if !strings.Contains(got, want) {
			t.Errorf("without types the rules miss %q in\n%s", want, got)
		}
	}
}
