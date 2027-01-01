package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

const schemaDir = "../../schemas"

// schema is the part of JSON Schema that schemas/v1.json may use. A keyword that isn't here
// fails to decode, so nobody can add one that the tests would silently ignore.
type schema struct {
	Dialect     string            `json:"$schema"`
	ID          string            `json:"$id"`
	Defs        members           `json:"$defs"`
	Ref         string            `json:"$ref"`
	Title       string            `json:"title"`
	Description string            `json:"description"`
	Type        string            `json:"type"`
	Properties  members           `json:"properties"`
	Required    []string          `json:"required"`
	Additional  *bool             `json:"additionalProperties"`
	Items       *schema           `json:"items"`
	Enum        []json.RawMessage `json:"enum"`
	Const       json.RawMessage   `json:"const"`
	OneOf       []*schema         `json:"oneOf"`
	Format      string            `json:"format"`
	Minimum     *json.Number      `json:"minimum"`
	Maximum     *json.Number      `json:"maximum"`
}

// member is one named schema. The order in the file is the order in the SDKs.
type member struct {
	name string
	s    *schema
}

type members []member

// UnmarshalJSON implements json.Unmarshaler, because package json takes a keyword in any case
// and a JSON Schema validator ignores one that isn't spelled right.
func (s *schema) UnmarshalJSON(raw []byte) error {
	list, err := pairs(raw)
	if err != nil {
		return err
	}
	for _, p := range list {
		known := false
		for f := range reflect.TypeFor[schema]().Fields() {
			known = known || f.Tag.Get("json") == p.name
		}
		if !known {
			return fmt.Errorf("unknown keyword %q", p.name)
		}
	}
	type plain schema
	return strict(raw, (*plain)(s))
}

// UnmarshalJSON implements json.Unmarshaler, because package json forgets the order and drops
// its strictness inside of a type like this one.
func (m *members) UnmarshalJSON(raw []byte) error {
	list, err := pairs(raw)
	for _, p := range list {
		s := &schema{}
		if err := strict(p.raw, s); err != nil {
			return fmt.Errorf("%s: %w", p.name, err)
		}
		*m = append(*m, member{p.name, s})
	}
	return err
}

func (m members) get(name string) *schema {
	if i := slices.IndexFunc(m, func(x member) bool { return x.name == name }); i >= 0 {
		return m[i].s
	}
	return nil
}

type pair struct {
	name string
	raw  json.RawMessage
}

// pairs reads one object in order and refuses a name that comes twice, and text after the
// object. The values stay text, so no number loses a digit.
func pairs(raw []byte) ([]pair, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if open, err := dec.Token(); err != nil || open != json.Delim('{') {
		return nil, fmt.Errorf("want an object, got %.40q", raw)
	}
	var out []pair
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, err
		}
		p := pair{name: fmt.Sprint(key)}
		if err := dec.Decode(&p.raw); err != nil {
			return nil, err
		}
		if slices.ContainsFunc(out, func(q pair) bool { return q.name == p.name }) {
			return nil, fmt.Errorf("%q comes twice", p.name)
		}
		out = append(out, p)
	}
	if _, err := dec.Token(); err != nil { // the closing brace
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("there is text after the object")
	}
	return out, nil
}

func readSchema(t testing.TB) *schema {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(schemaDir, "v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	s := &schema{}
	if err := strict(raw, s); err != nil {
		t.Fatalf("v1.json: %v", err)
	}
	return s
}

func (s *schema) resolve(ref string) (string, *schema) {
	name := strings.TrimPrefix(ref, "#/$defs/")
	return name, s.Defs.get(name)
}

func kindOf(raw []byte) string {
	if len(raw) == 0 {
		return "nothing"
	}
	switch raw[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	}
	if _, err := json.Number(raw).Int64(); err == nil {
		return "integer"
	}
	return "number"
}

// same compares two scalars. A string may be escaped in more than one way.
func same(a, b json.RawMessage) bool {
	var x, y string
	if json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil {
		return x == y
	}
	return bytes.Equal(a, b)
}

// check returns every way in which raw breaks s. The receiver has the definitions.
func (d *schema) check(at string, raw json.RawMessage, s *schema) []string {
	raw = bytes.TrimSpace(raw)
	var bad []string
	fail := func(format string, args ...any) { bad = append(bad, at+" "+fmt.Sprintf(format, args...)) }
	if s.Ref != "" {
		name, to := d.resolve(s.Ref)
		if to == nil {
			fail("needs %s, which doesn't exist", name)
			return bad
		}
		bad = append(bad, d.check(at, raw, to)...)
	}
	kind := kindOf(raw)
	if s.Type != "" && s.Type != kind && !(s.Type == "number" && kind == "integer") {
		fail("is %s, want %s", kind, s.Type)
		return bad
	}
	if s.Enum != nil && !slices.ContainsFunc(s.Enum, func(x json.RawMessage) bool { return same(x, raw) }) {
		fail("= %s is not in the enum", raw)
	}
	if s.Const != nil && !same(s.Const, raw) {
		fail("= %s, want %s", raw, s.Const)
	}
	if s.OneOf != nil {
		if hits := d.matches(raw, s.OneOf); len(hits) != 1 {
			fail("fits %d of the %d forms: %.120s", len(hits), len(s.OneOf), raw)
		}
	}
	if s.Format == "date-time" {
		var text string
		json.Unmarshal(raw, &text)
		if _, err := time.Parse(time.RFC3339Nano, text); err != nil {
			fail("= %s is no time", raw)
		}
	} else if s.Format != "" {
		fail("has the unknown format %q", s.Format)
	}
	for _, limit := range []struct {
		n    *json.Number
		sign int64
	}{{s.Minimum, 1}, {s.Maximum, -1}} {
		if limit.n == nil {
			continue
		}
		got, _ := json.Number(raw).Int64()
		want, err := limit.n.Int64()
		if err != nil || (got-want)*limit.sign < 0 {
			fail("= %s breaks the limit %s", raw, *limit.n)
		}
	}
	switch kind {
	case "array":
		var list []json.RawMessage
		if err := json.Unmarshal(raw, &list); err != nil {
			fail("%v", err)
		}
		for i, x := range list {
			if s.Items != nil {
				bad = append(bad, d.check(fmt.Sprintf("%s[%d]", at, i), x, s.Items)...)
			}
		}
	case "object":
		list, err := pairs(raw)
		if err != nil {
			fail("%v", err)
		}
		for _, p := range list {
			if sub := s.Properties.get(p.name); sub != nil {
				bad = append(bad, d.check(at+"."+p.name, p.raw, sub)...)
			} else if s.Additional != nil && !*s.Additional {
				fail("has the unknown field %s", p.name)
			}
		}
		for _, name := range s.Required {
			if !slices.ContainsFunc(list, func(p pair) bool { return p.name == name }) {
				fail("misses %s", name)
			}
		}
	}
	return bad
}

// matches returns the forms that raw fits, by index. More than one is an error for oneOf.
func (d *schema) matches(raw json.RawMessage, forms []*schema) []int {
	var hits []int
	for i, form := range forms {
		if len(d.check("", raw, form)) == 0 {
			hits = append(hits, i)
		}
	}
	return hits
}

// recordOf returns the definition of one line of output, or what is wrong with it.
func (d *schema) recordOf(raw []byte) (string, []string) {
	if bad := d.check("record", raw, d); len(bad) > 0 {
		return "", bad
	}
	name, _ := d.resolve(d.OneOf[d.matches(raw, d.OneOf)[0]].Ref)
	return name, nil
}

// sample is one type of the record union with every field set, and with none that can be left
// out.
type sample struct {
	kind         string // as in the union
	def          string
	full, sparse []byte
	zero         []string
}

func sampleOf[T record](t *testing.T, def string, full, sparse T) sample {
	t.Helper()
	text := func(v T) []byte {
		var out bytes.Buffer
		line(&app{Env: Env{Stdout: &out}}, v)
		return bytes.TrimSpace(out.Bytes())
	}
	return sample{kind: strings.TrimPrefix(reflect.TypeFor[T]().String(), "app."), def: def, full: text(full), sparse: text(sparse), zero: zeros("", reflect.ValueOf(full))}
}

// zeros names every field that a full sample has forgotten.
func zeros(at string, v reflect.Value) []string {
	if v.IsZero() {
		return []string{at}
	}
	var out []string
	switch {
	case v.Type() == reflect.TypeFor[time.Time]():
	case v.Kind() == reflect.Struct:
		for i := range v.NumField() {
			out = append(out, zeros(at+"."+v.Type().Field(i).Name, v.Field(i))...)
		}
	case v.Kind() == reflect.Slice:
		for i := range v.Len() {
			out = append(out, zeros(fmt.Sprintf("%s[%d]", at, i), v.Index(i))...)
		}
	}
	return out
}

func samples(t *testing.T) []sample {
	at, exit := time.Date(2026, 12, 31, 10, 20, 30, 456789000, time.UTC), 7
	later := at.Add(45 * time.Minute)
	const id, wave, sum, remote = "l0123456789abcdef0123", "w0123456789abcdef0123", "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", "vm0001"
	account := provider.AccountKey{Provider: "fake", AccountID: "acct-fake"}
	return []sample{
		sampleOf(t, "EventRecord",
			engine.Event{Time: at, Kind: "log", Lease: id, Task: "lint", Profile: "fast", Text: "größe <ok> 漢字\n"},
			engine.Event{Time: at, Kind: "exported"}),
		sampleOf(t, "ResultRecord",
			resultLine{Event: "result", Index: new(3), Lease: id, Task: "lint", Profile: "fast", Posture: provider.PostureAgentProxy, Outcome: lease.OutcomeJobFailed, Cleanup: lease.CleanupConfirmed, Exit: &exit, Verdict: patch.Warn, Patch: sum, Report: "report", Skipped: []string{"big.bin"}, Detail: "exit 7", Next: "burst apply " + id + " --check"},
			resultOf(lease.Lease{Outcome: lease.OutcomeInfraFailed})),
		sampleOf(t, "DoneRecord", doneLine{Event: "done", Wave: wave, Exit: engine.ExitDebt, Next: "burst reap"}, doneLine{Event: "done", Wave: wave}),
		sampleOf(t, "StatusRecord",
			statusLine{Event: "status", Lease: id, Wave: wave, Task: "lint", Pool: "p0123456789abcdef", Account: account, Profile: "fast", Kind: lease.KindSession, Posture: provider.PostureAgentLogin, Phase: lease.Deleting, Attempt: 2, Created: at, Updated: at, Expires: later, OpenedAt: at,
				RemoteID: remote, Repo: "/work/repo", Outcome: lease.OutcomeOK, Exit: &exit, Cleanup: lease.CleanupRemoving, Evidence: lease.EvidenceProvider, Detail: "slow", Patch: sum, PatchBytes: 9007199254740993, Verdict: patch.Clean, Report: "report", Skipped: []string{"big.bin"}, Debt: true},
			statusOf(lease.Lease{ID: id, Pool: "p0123456789abcdef", Account: account, Profile: "fast", Phase: lease.Reserved, Created: at, Updated: at, Expires: later, Cleanup: lease.CleanupNone})),
		sampleOf(t, "SessionRecord",
			sessionLine{Event: "session", Lease: id, Name: "dev", Pool: "p0123456789abcdef", Account: account, Profile: "fast", Posture: provider.PostureAgentLogin, Phase: lease.Ready, Created: at, Updated: at, Expires: later, OpenedAt: at,
				RemoteID: remote, Cleanup: lease.CleanupPending, Evidence: lease.EvidenceProvider, Managed: true, Debt: true, Next: "burst down " + id},
			sessionOf(lease.Lease{ID: id, Pool: "p0123456789abcdef", Account: account, Profile: "fast", Phase: lease.Abandoned, Created: at, Updated: at, Expires: later, Cleanup: lease.CleanupConfirmed}, at)),
		sampleOf(t, "VerdictRecord",
			patch.Verdict{Version: 1, SHA256: sum, Bytes: 321, PolicyHash: "h1", Level: patch.Reject,
				Files:    []patch.File{{Path: ".github/workflows/w.yml", Status: "A", Old: "000000", Mode: "100644", Size: 2}},
				Findings: []patch.Finding{{Level: patch.Reject, Rule: "protected_path", Path: ".github/workflows/w.yml", Override: true}}},
			verdictOf(patch.Verdict{})),
		sampleOf(t, "ReapReportRecord",
			engine.ReapReport{Time: at, Busy: true, Accounts: []engine.ReapAccount{{Account: account.String(), Seen: 7, Kept: 1, Deleted: 2, Pending: 1, Failed: 1, Alerts: 1, Debt: 1, ListOK: true, Errors: []string{"list: 503"},
				Items: []engine.ReapItem{{Action: "delete", Reason: "expired", ID: remote, Lease: id}}}}},
			engine.ReapReport{Time: at, Accounts: []engine.ReapAccount{{Account: account.String()}}}),
		sampleOf(t, "CheckRecord", check{Name: "reaper", Level: "warn", Detail: "has never run here, see: burst print cron", Next: "burst print cron"}, check{Name: "git", Level: "fail"}),
		sampleOf(t, "ErrorRecord",
			errorLine{Event: "error", Exit: engine.ExitUsage, Code: codeNotFound, Message: "lease not found on this machine: " + id, Next: "burst status"},
			errorLine{Event: "error", Exit: engine.ExitJobFailed, Code: codeFailed, Message: "the patch needs --force"}),
		sampleOf(t, "VersionRecord",
			versionLine{Event: "version", Version: "1.3.0", Previous: "1.2.9", Latest: "1.3.0", UpdateAvailable: new(false), Path: "/usr/local/bin/burst", Changed: new(true), DurabilityWarning: "a power cut could bring the old version back", Next: "burst upgrade"},
			versionLine{Event: "version", Version: "0.0.0-dev"}),
		sampleOf(t, "DemoRecord",
			demoLine{Event: "demo", Step: stepHostilePatch, Expected: true, Blocked: true, Simulated: true, CostUSD: new(0), Verdict: patch.Reject, Rule: "protected_path:.github/**", Path: demoWorkflow, Files: []string{demoGreeting}, Applied: new(false), OK: true, Seconds: 0.8, Message: "hostile patch rejected", Next: "burst init"},
			demoLine{Event: "demo", Step: stepDone}),
	}
}

// everyField reports each property that raw should have. With all it wants the optional ones
// too, and without it wants none of them.
func (d *schema) everyField(at string, raw json.RawMessage, s *schema, all bool) []string {
	if s.Ref != "" {
		_, s = d.resolve(s.Ref)
	}
	var bad []string
	switch kindOf(raw) {
	case "object":
		list, _ := pairs(raw)
		for _, m := range s.Properties {
			i := slices.IndexFunc(list, func(p pair) bool { return p.name == m.name })
			switch {
			case i < 0 && all:
				bad = append(bad, at+"."+m.name+" is in the schema, but the binary never prints it")
			case i >= 0 && !all && !slices.Contains(s.Required, m.name):
				bad = append(bad, at+"."+m.name+" is always there, so the schema must require it")
			case i >= 0:
				bad = append(bad, d.everyField(at+"."+m.name, list[i].raw, m.s, all)...)
			}
		}
	case "array":
		var list []json.RawMessage
		json.Unmarshal(raw, &list)
		for i, x := range list {
			bad = append(bad, d.everyField(fmt.Sprintf("%s[%d]", at, i), x, s.Items, all)...)
		}
	}
	return bad
}

// golden compares a file with what it should hold. BURST_UPDATE=1 writes it.
func golden(t *testing.T, path string, want []byte) {
	t.Helper()
	if os.Getenv("BURST_UPDATE") == "1" {
		if err := os.WriteFile(path, want, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("%s is out of date (%v). Run: BURST_UPDATE=1 go test ./internal/app", path, err)
	}
}

// union returns the types that --json can print, from the source.
func union(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "wire.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	ast.Inspect(file, func(n ast.Node) bool {
		if spec, ok := n.(*ast.TypeSpec); ok && spec.Name.Name == "record" {
			ast.Inspect(spec.Type, func(n ast.Node) bool {
				if f, ok := n.(*ast.Field); ok {
					for name := range strings.SplitSeq(types.ExprString(f.Type), "|") {
						out = append(out, strings.TrimSpace(name))
					}
				}
				return true
			})
		}
		return true
	})
	return out
}

func TestWireSamples(t *testing.T) {
	d := readSchema(t)
	var corpus bytes.Buffer
	var kinds, defs, forms []string
	for _, s := range samples(t) {
		kinds, defs = append(kinds, s.kind), append(defs, s.def)
		if len(s.zero) > 0 {
			t.Errorf("the full sample of %s leaves out %v", s.kind, s.zero)
		}
		for i, raw := range [][]byte{s.full, s.sparse} {
			name, bad := d.recordOf(raw)
			if name != s.def || len(bad) > 0 {
				t.Errorf("%s is %q in the schema: %q\n%s", s.kind, name, bad, raw)
			}
			for _, problem := range d.everyField(s.kind, raw, d.Defs.get(s.def), i == 0) {
				t.Error(problem)
			}
			corpus.Write(append(raw, '\n'))
		}
	}
	slices.Sort(kinds)
	if want := slices.Sorted(slices.Values(union(t))); !slices.Equal(kinds, want) {
		t.Errorf("samples of %v, the union has %v", kinds, want)
	}
	for _, form := range d.OneOf {
		name, _ := d.resolve(form.Ref)
		forms = append(forms, name)
	}
	if !slices.Equal(forms, defs) {
		t.Errorf("the schema has the records %v, the samples %v", forms, defs)
	}
	golden(t, filepath.Join(schemaDir, "v1.examples.ndjson"), corpus.Bytes())
}

// TestSchemaRefuses changes good records in one place each. A check that can't fail would say
// nothing about the good ones.
func TestSchemaRefuses(t *testing.T) {
	d := readSchema(t)
	full := map[string]string{}
	for _, s := range samples(t) {
		full[s.def] = string(s.full)
	}
	for name, tt := range map[string]struct{ def, old, new string }{
		"unknown field":            {"DoneRecord", `"exit":3`, `"exit":3,"extra":1`},
		"unknown field further in": {"ReapReportRecord", `"seen":7`, `"seen":7,"extra":1`},
		"missing field":            {"DoneRecord", `,"exit":3`, ``},
		"unknown word":             {"ResultRecord", `"job_failed"`, `"job_broke"`},
		"unknown exit code":        {"DoneRecord", `"exit":3`, `"exit":5`},
		"text for a number":        {"ReapReportRecord", `"seen":7`, `"seen":"7"`},
		"a fraction":               {"ReapReportRecord", `"seen":7`, `"seen":7.5`},
		"more than 64 bits":        {"StatusRecord", `9007199254740993`, `9223372036854775808`},
		"below the minimum":        {"ReapReportRecord", `"seen":7`, `"seen":-1`},
		"null for a list":          {"VerdictRecord", `"findings":[`, `"findings":null,"x":[`},
		"no time":                  {"EventRecord", `"time":"2026-12-31T`, `"time":"yesterday `},
		"another kind of lease":    {"StatusRecord", `"kind":"session"`, `"kind":"daemon"`},
		"a session without an end": {"SessionRecord", `"expires":`, `"expired":`},
		"the same field twice":     {"DoneRecord", `"exit":3`, `"exit":3,"exit":3`},
		"a letter after it":        {"DoneRecord", `"next":"burst reap"}`, `"next":"burst reap"}x`},
		"an object after it":       {"DoneRecord", `"next":"burst reap"}`, `"next":"burst reap"}{}`},
		"no end":                   {"DoneRecord", `"next":"burst reap"}`, `"next":"burst reap"`},
	} {
		text := strings.Replace(full[tt.def], tt.old, tt.new, 1)
		if text == full[tt.def] {
			t.Fatalf("%s: %q is not in %s", name, tt.old, full[tt.def])
		}
		if def, bad := d.recordOf([]byte(text)); len(bad) == 0 {
			t.Errorf("%s: passes as %s\n%s", name, def, text)
		}
	}
	twice := *d
	twice.OneOf = append(slices.Clone(d.OneOf), d.OneOf[0])
	if _, bad := twice.recordOf([]byte(full["EventRecord"])); len(bad) == 0 {
		t.Error("a record that fits two forms passes")
	}
	for _, text := range []string{`{"type":"string","pattern":"^l"}`, `{"properties":{"a":{"minLength":1}}}`, `{"$defs":{"A":{"anyOf":[]}}}`, `{"TYPE":"string"}`, `{"items":{"Type":"string"}}`, `{"oneOf":[{"Const":1}]}`} {
		if strict([]byte(text), &schema{}) == nil {
			t.Errorf("the keyword in %s would be ignored", text)
		}
	}
	var closed func(at string, s *schema)
	closed = func(at string, s *schema) {
		if s.Type == "object" && (s.Additional == nil || *s.Additional) {
			t.Errorf("%s takes any field", at)
		}
		for _, m := range slices.Concat(s.Defs, s.Properties) {
			closed(at+"."+m.name, m.s)
		}
	}
	closed("v1", d)
}

// parsed is the code of a package, without its tests.
func parsed(t *testing.T, dir string) []*ast.File {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(names) == 0 {
		t.Fatal(dir, err)
	}
	var out []*ast.File
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, file)
	}
	return out
}

func literal(x ast.Expr) (string, bool) {
	lit, ok := x.(*ast.BasicLit)
	if !ok {
		return "", false
	}
	if s, err := strconv.Unquote(lit.Value); err == nil {
		return s, true
	}
	return lit.Value, true
}

// constants returns the values of the constants that want accepts, by name and type.
func constants(files []*ast.File, want func(name, typed string) bool) []string {
	var out []string
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			spec, ok := n.(*ast.ValueSpec)
			if !ok || len(spec.Values) != 1 || len(spec.Names) != 1 {
				return true
			}
			typed := ""
			if spec.Type != nil {
				typed = types.ExprString(spec.Type)
			}
			if v, ok := literal(spec.Values[0]); ok && want(spec.Names[0].Name, typed) {
				out = append(out, v)
			}
			return true
		})
	}
	return out
}

// TestWireEnums compares each closed set of the schema with the source, so a new word can't
// reach an SDK that doesn't know it.
func TestWireEnums(t *testing.T) {
	d := readSchema(t)
	of := func(name string) func(string, string) bool {
		return func(_, typed string) bool { return typed == name }
	}
	leases, engines, own := parsed(t, "../lease"), parsed(t, "../engine"), parsed(t, ".")
	var kinds, levels []string
	for _, file := range slices.Concat(engines, own) {
		ast.Inspect(file, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				return x.Name.Name != "emit" // it hands on what its callers say
			case *ast.CallExpr:
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok || len(x.Args) == 0 {
					return true
				}
				word, known := literal(x.Args[0])
				switch {
				case sel.Sel.Name == "emit" && !known:
					t.Errorf("emit(%s) hides the kind of an event", types.ExprString(x.Args[0]))
				case sel.Sel.Name == "emit":
					kinds = append(kinds, word)
				case (sel.Sel.Name == "say" || sel.Sel.Name == "advise") && known:
					levels = append(levels, word)
				}
			case *ast.CompositeLit:
				if x.Type == nil || !strings.HasSuffix(types.ExprString(x.Type), "Event") {
					return true
				}
				for _, e := range x.Elts {
					if kv, ok := e.(*ast.KeyValueExpr); ok && types.ExprString(kv.Key) == "Kind" {
						word, _ := literal(kv.Value)
						kinds = append(kinds, word)
					}
				}
			}
			return true
		})
	}
	exits := constants(engines, func(name, _ string) bool { return strings.HasPrefix(name, "Exit") })
	verdicts := constants(parsed(t, "../patch"), func(name, _ string) bool { return slices.Contains([]string{"Clean", "Warn", "Reject"}, name) })
	for name, want := range map[string][]string{
		"ExitCode": exits, "EventKind": kinds, "CheckLevel": levels, "VerdictLevel": append(verdicts, ""), "ErrorCode": constants(own, of("errorCode")),
		"Outcome": constants(leases, of("Outcome")), "Cleanup": constants(leases, of("Cleanup")), "Phase": constants(leases, of("Phase")),
		"Evidence": constants(leases, of("Evidence")), "ReapAction": constants(engines, of("reapAction")),
		"DemoStep": constants(own, of("demoStep")), "Posture": {provider.PostureAgentProxy.String(), provider.PostureAgentLogin.String()},
	} {
		var got []string
		for _, raw := range d.Defs.get(name).Enum {
			word, err := strconv.Unquote(string(raw))
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, word)
		}
		for _, form := range d.Defs.get(name).OneOf {
			got = append(got, string(form.Const))
		}
		slices.Sort(got)
		slices.Sort(want)
		if want = slices.Compact(want); !slices.Equal(got, want) {
			t.Errorf("%s: the schema has %q, the source %q", name, got, want)
		}
	}
	// A lease with a word of the schema can be printed, and one with any other can't.
	for name, set := range map[string]func(*lease.Lease, string){
		"Outcome":      func(l *lease.Lease, word string) { l.Outcome = lease.Outcome(word) },
		"Evidence":     func(l *lease.Lease, word string) { l.Evidence = lease.Evidence(word) },
		"VerdictLevel": func(l *lease.Lease, word string) { l.Verdict = word },
	} {
		for _, raw := range append(slices.Clone(d.Defs.get(name).Enum), json.RawMessage(`"oops"`)) {
			var l lease.Lease
			word, _ := strconv.Unquote(string(raw))
			if set(&l, word); (recordable(l) == nil) != (word != "oops") {
				t.Errorf("%s %q: %v", name, word, recordable(l))
			}
		}
	}
	var fields []string
	for f := range reflect.TypeFor[jobLine]().Fields() {
		fields = append(fields, f.Tag.Get("json"))
	}
	var known []string
	for _, m := range d.Defs.get("JobInput").Properties {
		known = append(known, m.name)
	}
	if !slices.Equal(fields, known) {
		t.Errorf("JobInput has %v, a line of --jobs %v", known, fields)
	}
}

// checkWire is the rule for each run with --json in this package: every line fits the schema,
// they come in the order of the command, and the last one has the exit code of the process.
func (h *host) checkWire(args []string, code int, out string) {
	h.t.Helper()
	own := args
	if i := slices.Index(args, "--"); i >= 0 {
		own = args[:i]
	}
	if i := slices.Index(own, "--json"); i < 1 || own[i-1] == "--name" || slices.Contains(own, "--json=false") || slices.Contains(own, "-h") {
		return
	}
	d, order, last := readSchema(h.t), "", struct {
		Event string
		Exit  *int
	}{}
	for text := range strings.Lines(out) {
		name, bad := d.recordOf([]byte(text))
		if len(bad) > 0 || !strings.HasSuffix(text, "\n") {
			h.t.Errorf("%v printed %q: %q", args, text, bad)
			return
		}
		order += name[:1]
		if name == "ReapReportRecord" {
			order = order[:len(order)-1] + "P"
		}
		if name == "ErrorRecord" {
			order = order[:len(order)-1] + "X"
		}
		if name == "SessionRecord" {
			order = order[:len(order)-1] + "U"
		}
		last.Event, last.Exit = "", nil
		json.Unmarshal([]byte(text), &last)
		if name == "ErrorRecord" && (last.Exit == nil || *last.Exit != code) {
			h.t.Errorf("%v ended with %d and said %s", args, code, text)
		}
	}
	grammar, known := map[string]string{
		"run": `^E*R*(X?D|X)$`, "wave": `^[ER]*(X?D|X)$`, "collect": `^E*R*(X?D|X)$`, "status": `^S*X?$`, "apply": `^V?X?$`,
		"reap": `^P?X?$`, "doctor": `^C*X?$`, "cancel": `^X?$`, "prune": `^X?$`, "init": `^X?$`,
		"up": `^(U|U?X)$`, "ls": `^U*X?$`, "down": `^U*X?$`,
		"demo": `^(D{4}|X)$`, "version": `^[VX]$`, "upgrade": `^[VX]$`,
	}[args[0]]
	if !known {
		grammar = `^X$`
	}
	if !regexp.MustCompile(grammar).MatchString(order) {
		h.t.Errorf("%v printed the records %s, want %s", args, order, grammar)
	}
	if last.Event == "done" && *last.Exit != code {
		h.t.Errorf("%v ended with %d, its last record says %d", args, code, *last.Exit)
	}
	silent := args[0] == "doctor" || args[0] == "reap" // their records say it in detail
	if code != engine.ExitOK && !silent && last.Event != "done" && last.Event != "error" || code == engine.ExitOK && strings.Contains(order, "X") {
		h.t.Errorf("%v ended with %d after the records %s", args, code, order)
	}
	key, _ := os.ReadFile(h.path("secrets", "reap-k1.key"))
	if strings.Contains(out, providertest.Key) || len(key) > 0 && strings.Contains(out, strings.TrimSpace(string(key))) {
		h.t.Errorf("%v printed a secret", args)
	}
}

func refuseDeletes(op string, _ int) error {
	if op == "delete" {
		return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
	}
	return nil
}

// lastError returns the error record at the end of out, or nothing.
func lastError(out string) errorLine {
	var found, e errorLine
	for text := range strings.Lines(out) {
		if json.Unmarshal([]byte(text), &e) == nil && e.Event == "error" {
			found = e
		}
	}
	return found
}

func TestWireStreams(t *testing.T) {
	t.Run("every exit code of a run", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		run := func(cmd string) (int, string) {
			code, out, _ := h.run("run", "--json", "--repo", h.repo, "--no-patch", "--", "bash", "-c", cmd)
			return code, out
		}
		if code, out := run("echo hi"); code != 0 || !strings.Contains(out, `"text":"hi\n"`) || !strings.HasSuffix(out, "\"exit\":0}\n") {
			t.Errorf("%d %s", code, out)
		}
		if code, out := run("exit 9"); code != 1 || !strings.Contains(out, `"exit":9`) {
			t.Errorf("%d %s", code, out)
		}
		h.fake.Fail = func(op string, _ int) error {
			if op == "create" {
				return provider.Reject(provider.FaultTerminal, "fake", op, "no such image")
			}
			return nil
		}
		if code, out := run("true"); code != 2 || !strings.Contains(out, `"infra_failed"`) {
			t.Errorf("%d %s", code, out)
		}
		h.fake.Fail = nil
		if code, out, _ := h.run("run", "--json", "--size", "xl", "--", "true"); code != 4 || lastError(out).Next != "burst run -h" {
			t.Errorf("%d %s", code, out)
		}
		h.fake.Fail = refuseDeletes
		if code, out := run("true"); code != 3 || !strings.HasSuffix(out, "\"exit\":3,\"next\":\"burst reap\"}\n") {
			t.Errorf("%d %s", code, out)
		}
	})
	t.Run("an interrupt", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		h.fake.OnCall = func(op string, _ provider.Ref) {
			if op == "put" {
				stop()
			}
		}
		if code, out, errs := h.runCtx(ctx, nil, "run", "--json", "--repo", h.repo, "--", "sleep", "60"); code != 130 || len(h.fake.IDs()) != 0 {
			t.Errorf("%d %s%s", code, out, errs)
		}
	})
	t.Run("a copy that fails", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.run("run", "--repo", h.repo, "--no-patch", "--", "echo", "hi")
		h.fake.Fail = refuseDeletes
		h.run("run", "--repo", h.repo, "--no-patch", "--", "echo", "hi")
		for i, want := range []struct {
			code int
			kind errorCode
			next string
		}{{2, codeInfra, "burst status " + h.leases()[0].ID}, {3, codeDebt, "burst reap"}} {
			out := filepath.Join(h.home, fmt.Sprint("out", i))
			os.Mkdir(out, 0o700)
			os.WriteFile(filepath.Join(out, "out.log"), []byte("mine"), 0o600)
			code, text, _ := h.run("collect", h.leases()[i].ID, "--out", out, "--json")
			if e := lastError(text); code != want.code || e.Code != want.kind || e.Next != want.next || !strings.Contains(e.Message, "out.log") || !strings.Contains(text, `{"event":"done"`) {
				t.Errorf("lease %d: exit %d\n%s", i, code, text)
			}
		}
	})
	t.Run("a refused patch", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.run("run", "--repo", h.repo, "--", "bash", "-c", "mkdir -p .github/workflows; echo x > .github/workflows/w.yml")
		h.run("run", "--repo", h.repo, "--no-patch", "--", "true")
		if code, out, _ := h.run("apply", "--json", h.leases()[0].ID, "--check"); code != 1 || lastError(out).Code != codeFailed || !strings.Contains(out, `"override":true`) {
			t.Errorf("%d %s", code, out)
		}
		if code, out, _ := h.run("apply", "--json", h.leases()[1].ID); code != 4 || lastError(out).Code != codeUsage || lastError(out).Next != "burst status "+h.leases()[1].ID {
			t.Errorf("%d %s", code, out)
		}
		if code, out, _ := h.run("apply", "--json", h.leases()[0].ID, "--allow-path", ".github/workflows/w.yml", "--force"); code != 0 || !strings.Contains(out, `"status":"A"`) {
			t.Errorf("%d %s", code, out)
		}
	})
	t.Run("a sweep without one key", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake", "heaven")
		h.fake.Fail = refuseDeletes
		h.run("run", "--repo", h.repo, "--no-patch", "--", "true")
		os.Remove(h.path("secrets", "heaven.key"))
		if code, out, _ := h.run("reap", "--json"); code != 3 || lastError(out).Code != codeDebt || !strings.Contains(lastError(out).Message, "heaven-main") {
			t.Errorf("%d %s", code, out)
		}
		h.fake.Fail = nil
		h.run("reap")
		if code, out, _ := h.run("reap", "--json"); code != 1 || lastError(out).Code != codeConfig || lastError(out).Next != "burst doctor" || !strings.Contains(out, `"accounts":[{`) {
			t.Errorf("%d %s", code, out)
		}
	})
	t.Run("a sweep that deletes", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.fake.Fail = refuseDeletes
		h.run("run", "--repo", h.repo, "--no-patch", "--", "true")
		h.fake.Fail = nil
		if code, out, _ := h.run("reap", "--json"); code != 0 || strings.Count(out, "\n") != 1 || len(h.fake.IDs()) != 0 {
			t.Errorf("%d %s", code, out)
		}
	})
	t.Run("a lease with impossible values", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.run("run", "--repo", h.repo, "--no-patch", "--name", "good", "--", "true")
		h.run("run", "--repo", h.repo, "--no-patch", "--name", "bad", "--", "true")
		id := h.leases()[1].ID
		file := h.store().Path(id, "lease.json")
		whole, _ := os.ReadFile(file)
		for old, damage := range map[string]string{`"outcome": "ok"`: `"outcome": "oops"`, `"attempt": 1`: `"attempt": -5`, `"evidence": "`: `"evidence": "un`} {
			broken := bytes.Replace(whole, []byte(old), []byte(damage), 1)
			if bytes.Equal(broken, whole) {
				t.Fatalf("%s is not in %s", old, whole)
			}
			os.WriteFile(file, broken, 0o600)
			code, out, _ := h.run("status", "--json")
			if e := lastError(out); code != 1 || !strings.Contains(out, `"task":"good"`) || strings.Contains(out, `"task":"bad"`) || e.Code != codeFailed || !strings.Contains(e.Message, id) {
				t.Errorf("%s: %d %s", damage, code, out)
			}
			for _, cmd := range []string{"status", "collect"} {
				if code, out, _ := h.run(cmd, "--json", id); code != 1 || strings.Count(out, "\n") != 1 || lastError(out).Code != codeFailed {
					t.Errorf("%s with %s: %d %s", cmd, damage, code, out)
				}
			}
		}
	})
	t.Run("a key in the place of a name", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		half := len(providertest.Key) / 2
		split := providertest.Key[:half] + "\x01" + providertest.Key[half:] // a terminal shows it whole
		silent := func(code int, args ...string) {
			t.Helper()
			got, out, errs := h.run(args...)
			for _, text := range []string{out, errs, strings.ReplaceAll(out, `\u0001`, "")} {
				if strings.Contains(text, providertest.Key) {
					t.Errorf("%q printed the key: %s", args[0], text)
				}
			}
			if got != code {
				t.Errorf("%q: exit %d, want %d\n%s%s", args[0], got, code, out, errs)
			}
		}
		for _, name := range []string{providertest.Key, "x-" + providertest.Key + "-y", split} {
			silent(4, "run", "--json", "--repo", h.repo, "--name", name, "--", "true")
			silent(4, "run", "--repo", h.repo, "--name", name, "--", "true")
			raw, _ := json.Marshal(name)
			h.stdin = `{"name":` + string(raw) + `,"argv":["true"]}` + "\n"
			silent(4, "wave", "--json", "--repo", h.repo, "--jobs", "-")
		}
		silent(4, "run", "--json", "--repo", h.repo, "--report", providertest.Key, "--", "true")
		silent(4, "cancel", "--json", "--wave", providertest.Key)
		silent(4, "status", "--json", providertest.Key)
		silent(0, "status", "--json", "--wave", providertest.Key)
		silent(0, "status", "--json")
		if h.fake.Calls("create") != 0 || len(h.leases()) != 0 {
			t.Errorf("%d sandboxes, leases %v", h.fake.Calls("create"), h.leases())
		}
	})
	t.Run("a key in the name of an old lease", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.run("run", "--repo", h.repo, "--no-patch", "--name", "good", "--", "true")
		h.fake.Fail = refuseDeletes
		half := len(providertest.Key) / 2
		split := providertest.Key[:half] + "\x01" + providertest.Key[half:]
		for i, tt := range []struct {
			name, shown string
			finish      []string
		}{
			{providertest.Key, "[redacted]", []string{"collect", "--json"}},
			{"x-" + providertest.Key + "-y", "x-[redacted]-y", []string{"collect", "--json"}},
			{split, "[redacted]", []string{"collect", "--json"}},
			{providertest.Key, "[redacted]", []string{"collect"}},
			{providertest.Key, "[redacted]", []string{"reap"}},
		} {
			h.run("run", "--repo", h.repo, "--no-patch", "--name", "old", "--", "true")
			l := h.leases()[i+1]
			l.Name, l.Detail, l.Skipped = tt.name, tt.name, []string{tt.name}
			raw, _ := json.Marshal(l)
			os.WriteFile(h.store().Path(l.ID, "lease.json"), raw, 0o600)
			finish := tt.finish
			if finish[0] == "collect" {
				finish = append(slices.Clone(finish), l.ID)
			}
			for _, args := range [][]string{{"status", "--json"}, {"status", "--json", l.ID}, {"status"}, {"status", l.ID}, finish} {
				if args[0] == finish[0] {
					h.fake.Fail = nil
				}
				code, out, errs := h.run(args...)
				if all := out + errs; code != 0 || strings.Contains(strings.ReplaceAll(all, `\u0001`, ""), providertest.Key) {
					t.Errorf("%q with the name %d: exit %d\n%s", args, i, code, all)
				}
				if slices.Contains(args, "--json") && !strings.Contains(out, `"task":"`+tt.shown+`"`) {
					t.Errorf("%q with the name %d: %s", args, i, out)
				}
				if len(args) == 2 && args[1] == "--json" && !strings.Contains(out, `"task":"good"`) {
					t.Errorf("a good name is gone: %s", out)
				}
			}
			h.fake.Fail = refuseDeletes
		}
		if ids := h.fake.IDs(); len(ids) != 0 {
			t.Errorf("left %v", ids)
		}
	})
	t.Run("a damaged lease", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.run("run", "--repo", h.repo, "--no-patch", "--name", "good", "--", "true")
		h.run("run", "--repo", h.repo, "--no-patch", "--name", "bad", "--", "true")
		os.WriteFile(h.store().Path(h.leases()[1].ID, "lease.json"), []byte("{"), 0o600)
		code, out, _ := h.run("status", "--json")
		if code != 1 || !strings.Contains(out, `"task":"good"`) || lastError(out).Code != codeFailed {
			t.Errorf("%d %s", code, out)
		}
		for _, private := range []string{"create_key", "log_offset", "work_dir", "unreviewed", "version", "need_patch"} {
			if strings.Contains(out, private) {
				t.Errorf("status shows %s, which is for this version only", private)
			}
		}
	})
	t.Run("the doctor", func(t *testing.T) {
		t.Parallel()
		h := newHost(t, "fake")
		h.fake.Fail = func(op string, _ int) error {
			return provider.Reject(provider.FaultFunds, "fake", op, "empty wallet")
		}
		if code, out, _ := h.run("doctor", "--json"); code != 1 || strings.Contains(out, `"event"`) || !strings.Contains(out, "empty wallet") {
			t.Errorf("%d %s", code, out)
		}
		os.Remove(h.path("config.json"))
		if code, out, _ := h.run("doctor", "--json"); code != 4 || strings.Contains(out, `"event"`) || !strings.Contains(out, `"check":"config","level":"fail"`) {
			t.Errorf("%d %s", code, out)
		}
		if code, out, _ := h.run("doctor", "--json", "now"); code != 4 || lastError(out).Next != "burst doctor -h" {
			t.Errorf("%d %s", code, out)
		}
		if code, out, _ := h.run("status", "--json"); code != 4 || lastError(out).Code != codeConfig || lastError(out).Next != "burst init" {
			t.Errorf("%d %s", code, out)
		}
	})
}

// TestJSONRefusals: whatever stops a command early, a program gets one record and the exit
// code 4, and nothing else on stdout.
func TestJSONRefusals(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	for _, tt := range []struct {
		args []string
		code errorCode
		next string
	}{
		{[]string{"wave", "--json", "--repo", h.repo, "--jobs", "/nowhere"}, codeUsage, "burst wave -h"},
		{[]string{"init", "--json", "--pool", "x"}, codeUsage, "burst init -h"},
		{[]string{"status", "--json", "--json=invalid"}, codeUsage, "burst status -h"},
	} {
		code, out, errs := h.run(tt.args...)
		if e := lastError(out); code != 4 || strings.Count(out, "\n") != 1 || e.Code != tt.code || e.Next != tt.next || e.Message == "" || strings.Count(errs, "\n") != 1 {
			t.Errorf("%v: exit %d\n%s%s", tt.args, code, out, errs)
		}
	}
	if code, out, _ := h.run("print", "nothing", "--json"); code != 4 || lastError(out).Next != "burst help" {
		t.Errorf("print: %d %s", code, out)
	}
	if code, out, errs := h.run("run", "--json", "-h"); code != 0 || out != "" || !strings.Contains(errs, "-retry-after-start") {
		t.Errorf("help: %d %q %q", code, out, errs)
	}
	h.policy = filepath.Join(h.home, "policy.json")
	os.WriteFile(h.policy, []byte("{"), 0o644)
	for _, cmd := range []string{"run", "wave", "status", "cancel", "collect", "apply", "reap", "doctor", "init", "prune", "up", "ls", "down"} {
		if code, out, _ := h.run(cmd, "--json"); code != 4 || lastError(out).Code != codePolicyDenied {
			t.Errorf("%s behind a broken policy: %d %s", cmd, code, out)
		}
		if code, _, errs := h.run(cmd, "-h"); code != 4 || strings.Contains(errs, "Usage") {
			t.Errorf("%s -h gets past a broken policy: %d %s", cmd, code, errs)
		}
	}
}

// brokenPipe takes some writes and then fails, as a pipe does without its reader.
type brokenPipe struct{ left int }

func (b *brokenPipe) Write(p []byte) (int, error) {
	if b.left--; b.left < 0 {
		return 0, io.ErrClosedPipe
	}
	return len(p), nil
}

func TestALostRecordIsNoSuccess(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	args := []string{"run", "--json", "--repo", h.repo, "--no-patch", "--", "true"}
	if code := Main(t.Context(), h.env(args, &brokenPipe{2}, io.Discard)); code != engine.ExitInfra || len(h.fake.IDs()) != 0 || h.leases()[0].Cleanup != lease.CleanupConfirmed {
		t.Errorf("exit %d, left %v", code, h.fake.IDs())
	}
	h.fake.Fail = refuseDeletes
	if code := Main(t.Context(), h.env(args, &brokenPipe{0}, io.Discard)); code != engine.ExitDebt {
		t.Errorf("a lost record hides the debt: exit %d", code)
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if got := (&app{writeErr: io.ErrClosedPipe}).settle(canceled, engine.ExitOK); got != engine.ExitInterrupted {
		t.Errorf("after a broken pipe: %d", got)
	}
	var out bytes.Buffer
	a := &app{Env: Env{Stdout: &out}}
	line(a, engine.Event{Time: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), Kind: "log"})
	if name, bad := readSchema(t).recordOf(out.Bytes()); name != "ErrorRecord" || lastError(out.String()).Code != codeInternal || a.settle(t.Context(), engine.ExitOK) != engine.ExitInfra {
		t.Errorf("a record that can't be encoded gives %s%q", out.String(), bad)
	}
}

func TestCombineExit(t *testing.T) {
	rank := []int{engine.ExitOK, engine.ExitJobFailed, engine.ExitUsage, engine.ExitInfra, engine.ExitInterrupted, engine.ExitDebt}
	for i, a := range rank {
		for j, b := range rank {
			if got := combineExit(a, b); got != rank[max(i, j)] {
				t.Errorf("combineExit(%d, %d) = %d", a, b, got)
			}
		}
	}
}

func TestWantsJSON(t *testing.T) {
	f := flag.NewFlagSet("x", flag.ContinueOnError)
	f.Bool("json", false, "")
	f.Bool("wait", false, "")
	f.String("name", "", "")
	f.Var(&list{}, "report", "")
	for text, want := range map[string]bool{
		"": false, "--json": true, "-json": true, "a --json b": true, "--json=true": true, "--json=1": true, "--json=false": false, "--json --json=false": false, "--json=false -json": true,
		"--json=maybe": false, "-- --json": false, "--name --json": false, "--name=x --json": true, "--name --json --json": true, "-report --json": false, "--wait --json": true, "--nope --json": true,
		"json": false, "---json": false, "- --json": true, "--name -- --json": false,
	} {
		if got := wantsJSON(f, strings.Fields(text)); got != want {
			t.Errorf("%q: %v", text, got)
		}
	}
	if !wantsJSON(nil, []string{"fly", "--name", "--json"}) {
		t.Error("an unknown command has no flags with a value")
	}
}

// fakeBurst is the burst that the SDKs are tested with: the real Main under the real signals,
// with a cloud in memory. The cloud is new in each process, and the state on disk is not.
func fakeBurst() int {
	var mu sync.Mutex
	var guests []*providertest.ShellGuest
	fake := providertest.NewFake(accountID("fake"))
	fake.NewGuest = func(string) providertest.Guest {
		g, err := newGuest()
		if err != nil {
			panic(err) // only a full disk of the machine that runs the tests
		}
		mu.Lock()
		defer mu.Unlock()
		guests = append(guests, g)
		return g
	}
	broken := os.Getenv("BURST_SDK_TEST_FAIL")
	fake.Fail = func(op string, _ int) error {
		if op == broken {
			return provider.Reject(provider.FaultTerminal, "fake", op, "not now")
		}
		return nil
	}
	code := underSignals(func(ctx context.Context, abort <-chan struct{}) int {
		return Main(ctx, Env{Args: os.Args[1:], Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr, Abort: abort, policyPath: "/nonexistent",
			build: func(part) (provider.Provider, guestOptions, error) { return fake, guestOptions{}, nil }})
	})
	for _, g := range guests { // a sandbox that nobody could delete
		g.Destroy()
	}
	return code
}

func newGuest() (*providertest.ShellGuest, error) {
	dir, err := os.MkdirTemp("", "burst-vm-")
	if err == nil {
		dir, err = filepath.EvalSymlinks(dir)
	}
	return &providertest.ShellGuest{Root: dir}, errors.Join(err, os.Mkdir(filepath.Join(dir, "home"), 0o700), os.Mkdir(filepath.Join(dir, "tmp"), 0o700))
}

// TestFakeBurstHelper runs this test binary the way the SDKs do.
func TestFakeBurstHelper(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	burst := func(fail string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
		cmd.Dir = h.repo
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + h.home, "TMPDIR=" + os.TempDir(), "BURST_SDK_TEST_HELPER=1", "BURST_SDK_TEST_FAIL=" + fail}
		return cmd
	}
	for _, tt := range []struct {
		name, fail, job string
		code            int
	}{
		{"a debt", "delete", "true", 3},
		{"one interrupt", "", "echo up; sleep 60", 130},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			args := []string{"run", "--json", "--", "bash", "-c", tt.job}
			cmd := burst(tt.fail, args...)
			var out output
			cmd.Stdout = &out
			if tt.code == 130 {
				cmd.Stdout = io.MultiWriter(&out, &trigger{word: "up", act: func() { cmd.Process.Signal(syscall.SIGTERM) }})
			}
			cmd.Run()
			h.checkWire(args, cmd.ProcessState.ExitCode(), out.String())
			if got := cmd.ProcessState.ExitCode(); got != tt.code {
				t.Errorf("exit %d, want %d\n%s", got, tt.code, out.String())
			}
		})
	}
}

// trigger acts once, when a word goes by.
type trigger struct {
	word string
	act  func()
	done bool
}

func (g *trigger) Write(p []byte) (int, error) {
	if !g.done && bytes.Contains(p, []byte(`"text":"`+g.word)) {
		g.done = true
		g.act()
	}
	return len(p), nil
}

const madeFrom = `Made from schemas/v1.json by "BURST_UPDATE=1 go test ./internal/app". Don't edit it.`

// TestSDKRecords keeps the types of the SDKs equal to the schema, byte for byte.
func TestSDKRecords(t *testing.T) {
	d := readSchema(t)
	golden(t, "../../sdk/typescript/src/records.gen.ts", []byte(typescript(d)))
	golden(t, "../../sdk/python/src/burst_sandbox/_records.py", []byte(python(d)))
}

func words(raw []json.RawMessage) []string {
	var out []string
	for _, r := range raw {
		out = append(out, string(r))
	}
	return out
}

func typescript(d *schema) string {
	var b strings.Builder
	var typed func(s *schema) string
	typed = func(s *schema) string {
		switch {
		case s.Ref != "":
			name, _ := d.resolve(s.Ref)
			return name
		case s.Const != nil:
			return string(s.Const)
		case s.Enum != nil:
			return strings.Join(words(s.Enum), " | ")
		case s.Type == "array":
			return "readonly " + typed(s.Items) + "[]"
		case s.Type == "integer":
			return "number"
		}
		return s.Type
	}
	note := func(indent, text string) {
		if text != "" {
			fmt.Fprintf(&b, "%s/** %s */\n", indent, text)
		}
	}
	fmt.Fprintf(&b, "// %s\n", madeFrom)
	for _, def := range d.Defs {
		b.WriteString("\n")
		note("", def.s.Description)
		switch {
		case def.s.Type == "object":
			fmt.Fprintf(&b, "export interface %s {\n", def.name)
			for _, p := range def.s.Properties {
				note("  ", p.s.Description)
				optional := "?"
				if slices.Contains(def.s.Required, p.name) {
					optional = ""
				}
				fmt.Fprintf(&b, "  readonly %s%s: %s;\n", p.name, optional, typed(p.s))
			}
			b.WriteString("}\n")
		case def.s.OneOf != nil:
			fmt.Fprintf(&b, "export type %s =", def.name)
			for i, form := range def.s.OneOf {
				end := ""
				if i == len(def.s.OneOf)-1 {
					end = ";"
				}
				fmt.Fprintf(&b, "\n  | %s%s // %s", form.Const, end, form.Description)
			}
			b.WriteString("\n")
		default:
			fmt.Fprintf(&b, "export type %s = %s;\n", def.name, typed(def.s))
		}
	}
	var names []string
	for _, form := range d.OneOf {
		name, _ := d.resolve(form.Ref)
		names = append(names, name)
	}
	b.WriteString("\n")
	note("", d.Description)
	fmt.Fprintf(&b, "export type WireRecord =\n  | %s;\n", strings.Join(names, "\n  | "))
	fmt.Fprintf(&b, "\n/** %s */\nexport const FORMS = {\n%s} as const;\n", aboutForms, forms(d, "  "))
	return b.String()
}

const aboutForms = "What each record holds, for a check at run time. A list has the only words that fit, and a field with a question mark may be missing."

// forms prints the definitions that the records need as object literals, which look the same
// in both languages.
func forms(d *schema, indent string) string {
	var typed func(s *schema) string
	typed = func(s *schema) string {
		switch {
		case s.Ref != "":
			name, _ := d.resolve(s.Ref)
			return strconv.Quote(name)
		case s.Const != nil:
			return "[" + string(s.Const) + "]"
		case s.Enum != nil:
			return "[" + strings.Join(words(s.Enum), ", ") + "]"
		case s.OneOf != nil:
			var choices []string
			for _, form := range s.OneOf {
				choices = append(choices, string(form.Const))
			}
			return "[" + strings.Join(choices, ", ") + "]"
		case s.Type == "array":
			return strings.TrimSuffix(typed(s.Items), `"`) + `[]"`
		case s.Type == "object":
			var fields []string
			for _, p := range s.Properties {
				name := p.name
				if !slices.Contains(s.Required, name) {
					name += "?"
				}
				fields = append(fields, strconv.Quote(name)+": "+typed(p.s))
			}
			return "{ " + strings.Join(fields, ", ") + " }"
		case s.Minimum != nil && *s.Minimum == "0":
			return `"count"`
		}
		return strconv.Quote(s.Type)
	}
	needed := map[string]bool{}
	var need func(s *schema)
	need = func(s *schema) {
		if name, to := d.resolve(s.Ref); to != nil && !needed[name] {
			needed[name] = true
			need(to)
		}
		if s.Items != nil {
			need(s.Items)
		}
		for _, p := range s.Properties {
			need(p.s)
		}
	}
	for _, form := range d.OneOf {
		need(form)
	}
	var b strings.Builder
	for _, def := range d.Defs {
		if needed[def.name] {
			fmt.Fprintf(&b, "%s%q: %s,\n", indent, def.name, typed(def.s))
		}
	}
	return b.String()
}

// python prints each definition after the ones that it needs, because a class can't name a
// later one.
func python(d *schema) string {
	var b strings.Builder
	var typed func(s *schema) string
	typed = func(s *schema) string {
		switch {
		case s.Ref != "":
			name, _ := d.resolve(s.Ref)
			return name
		case s.Const != nil:
			return "Literal[" + string(s.Const) + "]"
		case s.Enum != nil:
			return "Literal[" + strings.Join(words(s.Enum), ", ") + "]"
		case s.Type == "array":
			return "list[" + typed(s.Items) + "]"
		}
		return map[string]string{"string": "str", "integer": "int", "number": "float", "boolean": "bool"}[s.Type]
	}
	done := map[string]bool{}
	var print func(name string)
	print = func(name string) {
		s := d.Defs.get(name)
		if done[name] {
			return
		}
		done[name] = true
		for _, p := range s.Properties {
			for x := p.s; x != nil; x = x.Items {
				if x.Ref != "" {
					need, _ := d.resolve(x.Ref)
					print(need)
				}
			}
		}
		if s.Type != "object" {
			fmt.Fprintf(&b, "\n# %s\n", s.Description)
			choices := words(s.Enum)
			for _, form := range s.OneOf {
				choices = append(choices, string(form.Const))
			}
			fmt.Fprintf(&b, "%s = Literal[\n    %s,\n]\n", name, strings.Join(choices, ",\n    "))
			return
		}
		fmt.Fprintf(&b, "\n\nclass %s(TypedDict):\n    \"\"\"%s\"\"\"\n\n", name, s.Description)
		for _, p := range s.Properties {
			if p.s.Description != "" {
				fmt.Fprintf(&b, "    # %s\n", p.s.Description)
			}
			kind := typed(p.s)
			if !slices.Contains(s.Required, p.name) {
				kind = "NotRequired[" + kind + "]"
			}
			fmt.Fprintf(&b, "    %s: %s\n", p.name, kind)
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "# %s\n\nfrom typing import Final, Literal, NotRequired, TypedDict\n", madeFrom)
	for _, m := range d.Defs {
		print(m.name)
	}
	var names []string
	for _, form := range d.OneOf {
		name, _ := d.resolve(form.Ref)
		names = append(names, name)
	}
	fmt.Fprintf(&b, "\n# %s\nWireRecord = (\n    %s\n)\n", d.Description, strings.Join(names, "\n    | "))
	fmt.Fprintf(&b, "\n# %s\nFORMS: Final[dict[str, object]] = {\n%s}\n", aboutForms, forms(d, "    "))
	return b.String()
}

// TestAReaderThatStallsHoldsNoSandbox runs a wave into a real pipe that nobody reads, with no Ctrl-C.
// The jobs must end and their sandboxes must go. When the reader comes back, every record is there.
func TestAReaderThatStallsHoldsNoSandbox(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			h := newHost(t, "fake")
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			args := []string{"wave", "--repo", h.repo, "--shards", "3", "--no-patch"}
			if format == "json" {
				args = append(args, "--json")
			}
			args = append(args, "--", "bash", "-c", "head -c 400000 /dev/zero | tr '\\0' 'x' | fold -w 100; sleep 1; echo; echo end {i}")
			code, ended := 0, make(chan struct{})
			go func() {
				defer close(ended)
				code = Main(t.Context(), h.env(args, w, io.Discard))
				w.Close()
			}()
			for start := time.Now(); h.fake.Calls("delete") < 3 || len(h.fake.IDs()) > 0; time.Sleep(20 * time.Millisecond) {
				if time.Since(start) > 30*time.Second {
					t.Fatalf("nobody reads, and %v still cost money", h.fake.IDs())
				}
			}
			select {
			case <-ended:
				t.Error("the pipe took everything, so this test proves nothing")
			case <-time.After(1500 * time.Millisecond): // longer than the patience with a reader after a Ctrl-C
			}
			out, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			<-ended
			for i := range 3 {
				if !strings.Contains(string(out), fmt.Sprintf("end %d", i+1)) {
					t.Errorf("the end of job %d is missing", i+1)
				}
			}
			if code != engine.ExitOK {
				t.Errorf("exit %d", code)
			}
			if format == "json" {
				h.checkWire(args, code, string(out))
				if n := strings.Count(string(out), `{"event":"result"`); n != 3 || !strings.HasSuffix(string(out), "\"exit\":0}\n") {
					t.Errorf("%d results", n)
				}
			}
			for _, l := range h.leases() {
				if log, err := os.ReadFile(h.store().Path(l.ID, "out.log")); err != nil || len(log) < 400000 || l.Phase != lease.Deleted {
					t.Errorf("%s: %d bytes %v", l.Phase, len(log), err)
				}
			}
		})
	}
}

// gated is a reader that takes nothing until it is opened.
type gated struct {
	output
	open chan struct{}
}

func (g *gated) Write(p []byte) (int, error) { <-g.open; return g.output.Write(p) }

// TestAFullQueueLosesOnlyLiveLines: more output than memory should hold. A record is never lost, the
// stream says where lines are missing, and nobody waits for a reader that takes nothing.
func TestAFullQueueLosesOnlyLiveLines(t *testing.T) {
	out := &gated{open: make(chan struct{})}
	a := &app{json: true, stdout: newOutlet(out, t.Context().Done(), nil)}
	a.Stdout, a.Stderr = a.stdout, io.Discard
	text := strings.Repeat("x", 1<<20) + "\n"
	log := func() { a.event(engine.Event{Time: time.Now(), Kind: "log", Task: "t", Text: text}) }
	began := make(chan struct{})
	go func() {
		defer close(began)
		for range 50 {
			log()
		}
		a.event(engine.Event{Time: time.Now(), Kind: "deleting"})
		a.tell(engine.Result{Lease: lease.Lease{Outcome: lease.OutcomeOK}}, new(0))
	}()
	select {
	case <-began:
	case <-time.After(20 * time.Second):
		t.Fatal("a worker waits for the reader")
	}
	close(out.open)
	if err := a.stdout.flush(); err != nil {
		t.Fatal(err)
	}
	log() // there is room again
	if code := a.summary(t.Context(), "w1", false, engine.ExitOK, nil); code != engine.ExitOK {
		t.Errorf("exit %d", code)
	}
	a.stdout.flush()
	d, kinds := readSchema(t), []string{}
	for text := range strings.Lines(out.String()) {
		var rec struct{ Event string }
		if _, bad := d.recordOf([]byte(text)); len(bad) > 0 {
			t.Fatalf("%.200q: %q", text, bad)
		}
		json.Unmarshal([]byte(text), &rec)
		kinds = append(kinds, rec.Event)
	}
	kept := slices.Index(kinds, "warning")
	if kept < 25 || kept > 32 || !slices.Equal(kinds[kept:], []string{"warning", "deleting", "result", "log", "done"}) {
		t.Errorf("%d lines, then %v", kept, kinds[max(kept, 0):])
	}
}

// steady is a reader that is slow and never stops.
type steady struct{ took int }

func (s *steady) Write(p []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	s.took += len(p)
	return len(p), nil
}

// TestOnlyAStalledReaderLosesLines: three times of what the queue holds comes at once. Who reads all the
// time gets everything, and who reads nothing costs each worker one short wait.
func TestOnlyAStalledReaderLosesLines(t *testing.T) {
	const workers, each = 4, 24
	line := bytes.Repeat([]byte("x"), 1<<20)
	flood := func(o *outlet) (taken int64) {
		var n atomic.Int64
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range each {
					if offer(o, line) {
						n.Add(1)
					}
				}
			})
		}
		wg.Wait()
		return n.Load()
	}
	synctest.Test(t, func(t *testing.T) {
		out := &steady{}
		o := newOutlet(out, t.Context().Done(), nil)
		if n := flood(o); n != workers*each || o.flush() != nil || out.took != workers*each<<20 {
			t.Errorf("%d of %d lines, %d bytes", n, workers*each, out.took)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		out := &gated{open: make(chan struct{})}
		o := newOutlet(out, t.Context().Done(), nil)
		start := time.Now()
		if n := flood(o); n != outputRoom>>20 || time.Since(start) > outputPatience {
			t.Errorf("%d lines after %s", n, time.Since(start))
		}
		close(out.open)
		o.flush()
	})
	synctest.Test(t, func(t *testing.T) { // a stop ends the wait for a reader that is only slow
		leaving, out := make(chan struct{}), &steady{}
		o := newOutlet(out, leaving, nil)
		time.AfterFunc(50*time.Millisecond, func() { close(leaving) })
		start := time.Now()
		if n := flood(o); n == workers*each || time.Since(start) > 100*time.Millisecond {
			t.Errorf("%d lines after %s", n, time.Since(start))
		}
		o.flush()
	})
}

// TestAWrittenParcelIsLetGo: the queue of a long wave must not keep what it has written.
func TestAWrittenParcelIsLetGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &gated{open: make(chan struct{})}
		o := newOutlet(out, t.Context().Done(), nil)
		for range 5 {
			post(o, []byte("x"))
		}
		synctest.Wait()
		o.mu.Lock()
		behind := o.waiting
		o.mu.Unlock()
		close(out.open)
		o.flush()
		if len(behind) != 4 || slices.ContainsFunc(behind, func(p *parcel) bool { return p != nil }) || o.waiting != nil {
			t.Errorf("%d parcels waited, still there: %v, queue %v", len(behind), behind, o.waiting)
		}
	})
}

// TestAStoppedCommandGivesAStalledReaderUp: after a Ctrl-C burst must end, also when nobody reads.
func TestAStoppedCommandGivesAStalledReaderUp(t *testing.T) {
	for name, stop := range map[string]func(leaving, abort chan struct{}){
		"a stop":   func(leaving, _ chan struct{}) { close(leaving) },
		"an abort": func(_, abort chan struct{}) { close(abort) },
	} {
		leaving, abort, out := make(chan struct{}), make(chan struct{}), &gated{open: make(chan struct{})}
		o := newOutlet(out, leaving, abort)
		if err := post(o, []byte("a")); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(100*time.Millisecond, func() { stop(leaving, abort) })
		start := time.Now()
		if err := o.flush(); !errors.Is(err, errStalled) || time.Since(start) > 5*time.Second {
			t.Errorf("%s: %v after %s", name, err, time.Since(start))
		}
		if post(o, []byte("b")) == nil || offer(o, []byte("c")) {
			t.Errorf("%s: a reader that was given up gets more", name)
		}
		close(out.open)
	}
}

// TestResultsComeWhileOthersRun: the second job waits for a file that the test makes only after it saw the
// result of the first one.
func TestResultsComeWhileOthersRun(t *testing.T) {
	t.Parallel()
	h := newHost(t, "fake")
	gate := filepath.Join(h.home, "gate")
	h.stdin = `{"name":"slow","command":"while [ ! -e '` + gate + `' ]; do sleep 0.1; done"}` + "\n" + `{"name":"quick","argv":["true"]}` + "\n"
	var live output
	go func() {
		for !strings.Contains(live.String(), `{"event":"result","index":1,"lease":"`) && t.Context().Err() == nil {
			time.Sleep(20 * time.Millisecond)
		}
		if ids := h.fake.IDs(); len(ids) != 1 || strings.Contains(live.String(), `"index":0`) {
			t.Errorf("at the first result: %v", ids)
		}
		os.WriteFile(gate, nil, 0o600)
	}()
	code, out, errs := h.runCtx(t.Context(), &live, "wave", "--repo", h.repo, "--jobs", "-", "--parallel", "2", "--no-patch", "--timeout", "1m", "--json")
	if code != 0 || strings.Count(out, `"event":"result"`) != 2 || strings.Contains(out, `"posture"`) {
		t.Errorf("exit %d\n%s%s", code, out, errs)
	}
	if code, out, _ := h.run("collect", h.leases()[0].ID, "--json"); code != 0 || strings.Contains(out, `"index"`) {
		t.Errorf("collect: exit %d %s", code, out)
	}
}
