package archtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	module       = "github.com/serhii12/burst/"
	testSupport  = "internal/provider/providertest"
	maxTextLines = 2
)

// allowed lists the internal imports of each package. The tree must use exactly
// these: a missing edge fails like an extra one, so the table can't go stale.
func allowed() map[string][]string {
	adapter := []string{"internal/provider", "internal/httpx"}
	return map[string][]string{
		"cmd/burst":         {"internal/app"},
		"internal/fsx":      {},
		"internal/gitx":     {},
		"internal/provider": {},
		// Against the general layer rule: httpx returns *provider.Fault. No cycle can start
		// here, because provider is the lowest layer, with no import of its own.
		"internal/httpx":             {"internal/provider"},
		"internal/provider/execfs":   {"internal/provider"},
		"internal/provider/heaven":   adapter,
		"internal/provider/boat":     adapter,
		"internal/provider/instabox": adapter,
		"internal/provider/boxd":     adapter,
		"internal/provider/agent37":  append(slices.Clone(adapter), "internal/provider/execfs"),
		"internal/provider/e2b":      adapter,
		"internal/provider/daytona":  adapter,
		testSupport:                  {"internal/provider"},
		"internal/lease":             {"internal/fsx", "internal/provider"},
		"internal/guest":             {"internal/provider"},
		"internal/source":            {"internal/fsx", "internal/gitx"},
		"internal/patch":             {"internal/fsx", "internal/gitx"},
		"internal/engine":            {"internal/provider", "internal/lease", "internal/guest", "internal/source", "internal/patch", "internal/fsx"},
		"internal/release":           {"internal/httpx", "internal/fsx"},
		"internal/view":              {"internal/lease", "internal/patch", "internal/provider"},
		"internal/archtest":          {},
		"internal/app": { // the composition root, and the only place that knows a cloud
			"internal/engine", "internal/provider/heaven", "internal/provider/boat", "internal/provider/instabox",
			"internal/provider/agent37", "internal/provider/boxd", "internal/provider/e2b", "internal/provider/daytona", "internal/fsx", "internal/httpx", "internal/gitx", "internal/provider",
			"internal/lease", "internal/guest", "internal/source", "internal/patch", "internal/release", "internal/view",
		},
	}
}

// unit is one parsed file with all that the rules need to judge it.
type unit struct {
	pkg      string // below the module, such as "internal/lease"
	name     string // of the file
	file     *ast.File
	fset     *token.FileSet
	info     *types.Info // of a platform that builds the file
	parent   map[ast.Node]ast.Node
	imported map[string]string // local name to import path
	bad      []string
}

func newUnit(pkg, name string, file *ast.File, fset *token.FileSet, info *types.Info) *unit {
	u := &unit{pkg: pkg, name: name, file: file, fset: fset, info: info, parent: map[ast.Node]ast.Node{}, imported: map[string]string{}}
	var stack []ast.Node
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if len(stack) > 0 {
			u.parent[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	for _, im := range file.Imports {
		p := unquote(im.Path.Value)
		local := path.Base(p)
		if im.Name != nil {
			local = im.Name.Name
		}
		u.imported[local] = p
	}
	return u
}

func unquote(s string) string {
	p, err := strconv.Unquote(s)
	if err != nil {
		return s
	}
	return p
}

func (u *unit) failf(at ast.Node, format string, args ...any) {
	u.bad = append(u.bad, fmt.Sprintf("%s/%s:%d: %s", u.pkg, u.name, u.line(at.Pos()), fmt.Sprintf(format, args...)))
}

func (u *unit) line(p token.Pos) int { return u.fset.Position(p).Line }
func (u *unit) test() bool           { return strings.HasSuffix(u.name, "_test.go") }

// primary reports whether the file is the one place for a package comment.
func (u *unit) primary() bool {
	return u.name == path.Base(u.pkg)+".go" || u.name == "doc.go" || u.pkg == "cmd/burst" && u.name == "main.go"
}

// selects returns the import path and the name of a qualified identifier.
func (u *unit) selects(n ast.Node) (from, name string) {
	sel, ok := n.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	x, ok := sel.X.(*ast.Ident)
	if !ok {
		return "", ""
	}
	if used := u.info.Uses[x]; used != nil {
		if p, ok := used.(*types.PkgName); ok {
			return p.Imported().Path(), sel.Sel.Name
		}
		return "", "" // a local name hides the import
	}
	return u.imported[x.Name], sel.Sel.Name
}

func (u *unit) check() []string {
	if !u.typed() {
		u.failf(u.file.Name, "nothing has checked the types of this file")
	}
	for _, rule := range []func(){u.imports, u.names, u.opening, u.comments, u.docs, u.weakTypes, u.assertions, u.globals, u.writes, u.contexts, u.waits, u.calls, u.copies, u.widens, u.narrows, u.uploads, u.logins} {
		rule()
	}
	return u.bad
}

// typed reports whether the type checker has seen the file. It notes each package clause,
// also in a file with errors.
func (u *unit) typed() bool {
	_, seen := u.info.Defs[u.file.Name]
	return seen
}

func (u *unit) imports() {
	deps, known := allowed()[u.pkg]
	if !known {
		u.failf(u.file.Name, "package %s is not in the DAG", u.pkg)
	}
	if u.test() {
		deps = append(slices.Clone(deps), testSupport, u.pkg)
	}
	for _, im := range u.file.Imports {
		p := unquote(im.Path.Value)
		internal, own := strings.CutPrefix(p, module)
		switch {
		case im.Name != nil && im.Name.Name == ".":
			u.failf(im, "dot import of %s", p)
		case own && !slices.Contains(deps, internal):
			u.failf(im, "may not import %s", internal)
		case !own && strings.Contains(strings.SplitN(p, "/", 2)[0], "."):
			u.failf(im, "third-party import %s", p)
		case p == "C" || p == "net/http/pprof":
			u.failf(im, "forbidden import %s", p)
		case p == "reflect" && !u.test():
			u.failf(im, "reflect probes a type that should be decoded")
		}
	}
}

// names refuses a word that says nothing about the role of a symbol.
func (u *unit) names() {
	check := func(ids ...*ast.Ident) {
		for _, id := range ids {
			if id == nil {
				continue
			}
			if strings.Contains(strings.ToLower(id.Name), "shape") {
				u.failf(id, "%s: name it by its role, not as a shape", id.Name)
			}
			u.echoes(id)
		}
	}
	defined := func(tok token.Token, list ...ast.Expr) {
		for _, x := range list {
			if id, ok := x.(*ast.Ident); ok && tok == token.DEFINE {
				check(id)
			}
		}
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		switch d := n.(type) {
		case *ast.FuncDecl:
			check(d.Name)
		case *ast.TypeSpec:
			check(d.Name)
		case *ast.ValueSpec:
			check(d.Names...)
		case *ast.Field:
			check(d.Names...)
		case *ast.ImportSpec:
			check(d.Name)
		case *ast.LabeledStmt:
			check(d.Label)
		case *ast.AssignStmt:
			defined(d.Tok, d.Lhs...)
		case *ast.RangeStmt:
			defined(d.Tok, d.Key, d.Value)
		}
		return true
	})
}

// textOf returns the lines of a comment that hold text. A directive has none.
func textOf(cg *ast.CommentGroup) []string {
	var out []string
	for _, c := range cg.List {
		if directive(c.Text) {
			continue
		}
		body := strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(c.Text, "//"), "/*"), "*/")
		for l := range strings.SplitSeq(body, "\n") {
			if l = strings.TrimSpace(l); l != "" {
				out = append(out, l)
			}
		}
	}
	return out
}

func directive(text string) bool {
	return strings.HasPrefix(text, "//go:") || strings.HasPrefix(text, "// +build") || strings.HasPrefix(text, "//line ")
}

// opening allows a package comment only in the primary file. No package needs one, but
// one that is there starts with one plain sentence and a blank line.
func (u *unit) opening() {
	for _, cg := range u.file.Comments {
		if cg.End() < u.file.Package && cg != u.file.Doc && len(textOf(cg)) > 0 {
			u.failf(cg, "a file header comment, put it next to the line that it explains")
		}
	}
	if u.test() || !u.primary() {
		if u.file.Doc != nil && len(textOf(u.file.Doc)) > 0 {
			u.failf(u.file.Doc, "a file header comment outside the primary file of the package")
		}
		return
	}
	if u.file.Doc == nil || len(textOf(u.file.Doc)) == 0 {
		return
	}
	first, _, _ := strings.Cut(strings.TrimSpace(u.file.Doc.Text()), "\n\n")
	first = strings.Join(strings.Fields(first), " ")
	switch {
	case !regexp.MustCompile(`^[A-Z]`).MatchString(first) || !strings.HasSuffix(first, "."):
		u.failf(u.file.Doc, "the opening must be a sentence with a capital and a period")
	case len(strings.Fields(first)) < 3:
		u.failf(u.file.Doc, "the opening sentence is too short")
	case regexp.MustCompile(`[.!?] `).MatchString(first):
		u.failf(u.file.Doc, "the opening has several sentences, put a blank line after the first")
	}
}

// comments judges every comment, also the ones inside of functions.
func (u *unit) comments() {
	rules := []struct {
		what string
		re   *regexp.Regexp
	}{
		{"mentions the process, say the reason instead", regexp.MustCompile(`\b(TODO|FIXME|HACK|XXX)\b|\b(F([1-9]|1[01])|M([0-9]|1[0-6])|[CH][0-9]{1,2}|P[0-3]|S[0-9])\b|(?i:\b(PR ?#?[0-9]+|pull request|tickets?|reviewers?|(review|fix) round|(fixed|per|after) (the |a )?review|review (comments?|findings?|feedback)|round [0-9]+|blockers?|acceptance criteria|as requested)\b)`)},
		{"tells a story, state the fact instead", regexp.MustCompile(`(?i)(^|[.:] )(next,|finally,|first, we|let us)|\b(now we|here we|then we|let's|this file (defines|contains|implements|holds)|fixed as|generated by)\b`)},
		{"divides sections, split the file instead", regexp.MustCompile(`(?i)[-=#*_~]{4,}|^(section|part|step) [0-9]+\b|#(end)?region\b`)},
		{"uses a word outside the glossary", regexp.MustCompile(`(?i:\b(components?|services?|signatures?|boundar(y|ies))\b)|\bAPIs?\b`)},
	}
	for _, cg := range u.file.Comments {
		text := textOf(cg)
		if cg != u.file.Doc && len(text) > maxTextLines {
			u.failf(cg, "the comment has %d lines, want at most %d", len(text), maxTextLines)
		}
		for _, l := range text {
			for _, r := range rules {
				if hit := r.re.FindString(l); hit != "" {
					u.failf(cg, "a comment %s: %q", r.what, strings.TrimSpace(hit))
				}
			}
		}
	}
}

// docs refuses a comment that only repeats a name. No symbol needs a comment.
func (u *unit) docs() {
	for _, decl := range u.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil && d.Name.Name == "init" {
				u.failf(d.Name, "init function")
			}
			u.restates(d.Doc, d.Name)
		case *ast.GenDecl:
			for _, s := range d.Specs {
				if ts, ok := s.(*ast.TypeSpec); ok {
					u.restates(d.Doc, ts.Name)
				}
			}
		}
	}
}

func (u *unit) restates(doc *ast.CommentGroup, name *ast.Ident) {
	if doc == nil {
		return
	}
	var known []string
	for _, w := range regexp.MustCompile(`[A-Z]?[a-z0-9]+|[A-Z]+`).FindAllString(name.Name, -1) {
		known = append(known, strings.ToLower(w))
	}
	known = append(known, strings.ToLower(name.Name), "a", "an", "the", "is", "are", "of", "for", "type", "struct", "function", "method", "returns")
	words := regexp.MustCompile(`[A-Za-z0-9]+`).FindAllString(strings.Join(textOf(doc), " "), -1)
	if len(words) > 0 && !slices.ContainsFunc(words, func(w string) bool { return !slices.Contains(known, strings.ToLower(w)) }) {
		u.failf(doc, "the comment only repeats the name %s", name.Name)
	}
}

func emptyInterface(t types.Type) bool {
	if _, param := types.Unalias(t).(*types.TypeParam); t == nil || param {
		return false
	}
	i, ok := t.Underlying().(*types.Interface)
	return ok && i.Empty()
}

func named(x ast.Expr) bool {
	switch x.(type) {
	case *ast.Ident, *ast.SelectorExpr:
		return true
	}
	return false
}

// weakTypes bans values without a type, by any name. Each package decodes at its
// edge. The rules spare tests, their support, and three spots of httpx.
func (u *unit) weakTypes() {
	if u.test() || u.pkg == testSupport {
		return
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		x, ok := n.(ast.Expr)
		if !ok {
			return true
		}
		weak := false
		switch t := x.(type) {
		case *ast.InterfaceType:
			weak = len(t.Methods.List) == 0
		case *ast.Ident:
			used := u.info.Uses[t]
			weak = t.Name == "any" && u.info.Defs[t] == nil && (used == nil || used.Parent() == types.Universe)
		}
		if tv := u.info.Types[x]; !weak && tv.IsType() && named(x) { // a name that hides the empty interface
			weak = emptyInterface(tv.Type)
		}
		if weak && !u.constraint(n) && !u.formats(n) && !u.wire(n) {
			u.failf(n, "a value without a type, decode it into a named one")
		}
		return true
	})
}

// constraint reports whether n belongs to a type parameter list.
func (u *unit) constraint(n ast.Node) bool {
	for ; n != nil; n = u.parent[n] {
		list, ok := n.(*ast.FieldList)
		if !ok {
			continue
		}
		switch p := u.parent[n].(type) {
		case *ast.FuncType:
			return p.TypeParams == list
		case *ast.TypeSpec:
			return p.TypeParams == list
		}
		return false
	}
	return false
}

// formats accepts "format string, args ...any" when the body hands both on to a
// formatter. A function without a body must have a name such as "failf".
func (u *unit) formats(n ast.Node) bool {
	dots, ok := u.parent[n].(*ast.Ellipsis)
	if !ok {
		return false
	}
	last := u.parent[dots]
	list, ok := u.parent[last].(*ast.FieldList)
	if !ok || len(list.List) < 2 {
		return false
	}
	before := list.List[len(list.List)-2]
	if kind, ok := before.Type.(*ast.Ident); !ok || kind.Name != "string" {
		return false
	}
	var body *ast.BlockStmt
	switch fn := u.parent[u.parent[list]].(type) {
	case *ast.FuncDecl:
		body = fn.Body
	case *ast.FuncLit:
		body = fn.Body
	case *ast.Field:
		return slices.ContainsFunc(fn.Names, func(id *ast.Ident) bool { return strings.HasSuffix(id.Name, "f") })
	}
	args, ok := last.(*ast.Field)
	if body == nil || !ok || len(args.Names) != 1 || len(before.Names) == 0 {
		return false
	}
	format := before.Names[len(before.Names)-1].Name
	return format == "format" && u.handsOn(body, format, args.Names[0].Name)
}

// handsOn reports whether body calls a formatter with the text format and args.
func (u *unit) handsOn(body *ast.BlockStmt, format, args string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if ok && call.Ellipsis.IsValid() && len(call.Args) >= 2 && u.formatter(call.Fun) {
			last, ok := call.Args[len(call.Args)-1].(*ast.Ident)
			found = found || ok && last.Name == args && mentions(call.Args[len(call.Args)-2], format)
		}
		return !found
	})
	return found
}

// formatter reports whether fn reads its next to last argument as a format: one of
// package fmt, or one of this module, which has to pass the same rule.
func (u *unit) formatter(fn ast.Expr) bool {
	if name, ok := strings.CutPrefix(u.callee(fn), "fmt."); ok {
		return slices.Contains([]string{"Sprintf", "Fprintf", "Printf", "Errorf", "Appendf"}, name)
	}
	if sel, ok := fn.(*ast.SelectorExpr); ok {
		fn = sel.Sel
	}
	id, ok := fn.(*ast.Ident)
	if !ok {
		return false
	}
	own, ok := u.info.Uses[id].(*types.Func)
	if !ok || own.Pkg() == nil || !strings.HasPrefix(own.Pkg().Path()+"/", module) {
		return false
	}
	in := own.Signature().Params()
	return own.Signature().Variadic() && in.Len() >= 2 && types.TypeString(in.At(in.Len()-2).Type(), nil) == "string"
}

func mentions(n ast.Node, name string) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		found = found || ok && id.Name == name
		return !found
	})
	return found
}

// wire names the places that hand a value to encoding/json for all Adapters.
func (u *unit) wire(n ast.Node) bool {
	if u.pkg != "internal/httpx" {
		return false
	}
	for ; n != nil; n = u.parent[n] {
		switch d := n.(type) {
		case *ast.FuncDecl:
			return d.Name.Name == "JSON" || d.Name.Name == "once"
		case *ast.TypeSpec:
			return d.Name.Name == "Req"
		}
	}
	return false
}

// excused reports whether a SAFETY comment with a reason stands on the line of n
// or right above its statement.
func (u *unit) excused(n ast.Node) bool {
	line, top := u.line(n.Pos()), n
	for p := u.parent[n]; p != nil; p = u.parent[p] {
		_, stmt := p.(ast.Stmt)
		_, spec := p.(ast.Spec)
		if _, block := p.(*ast.BlockStmt); block {
			break
		}
		if stmt || spec {
			top = p
		}
	}
	for _, cg := range u.file.Comments {
		text := strings.Join(textOf(cg), " ")
		if i := strings.Index(text, "SAFETY:"); i < 0 || len(strings.Fields(text[i:])) < 4 {
			continue
		}
		if end := u.line(cg.End()); end == line || end == u.line(top.Pos())-1 {
			return true
		}
	}
	return false
}

// assertions wants "v, ok" or a reason for each type assertion, a reason for each
// use of unsafe, and no assertion on the result of another one.
func (u *unit) assertions() {
	ast.Inspect(u.file, func(n ast.Node) bool {
		if from, name := u.selects(n); from == "unsafe" && !u.excused(n) {
			u.failf(n, "unsafe.%s without a SAFETY comment", name)
		}
		ta, ok := n.(*ast.TypeAssertExpr)
		if !ok || ta.Type == nil { // nil: a type switch
			return true
		}
		if chained(ta.X) {
			u.failf(ta, "chained type assertion")
		}
		if !u.commaOK(ta) && !u.excused(ta) {
			u.failf(ta, "type assertion without ok and without a SAFETY comment")
		}
		return true
	})
}

func chained(x ast.Expr) bool {
	for {
		switch e := x.(type) {
		case *ast.TypeAssertExpr:
			return true
		case *ast.ParenExpr:
			x = e.X
		case *ast.IndexExpr:
			x = e.X
		case *ast.SelectorExpr:
			x = e.X
		case *ast.StarExpr:
			x = e.X
		default:
			return false
		}
	}
}

func (u *unit) commaOK(x ast.Expr) bool {
	switch p := u.parent[x].(type) {
	case *ast.ParenExpr:
		return u.commaOK(p)
	case *ast.AssignStmt:
		return len(p.Lhs) == 2 && len(p.Rhs) == 1
	case *ast.ValueSpec:
		return len(p.Names) == 2 && len(p.Values) == 1
	}
	return false
}

// globals bans package variables, also for errors and in tests. Two forms can't
// change: a check with a blank name, and the embedded vendor documents.
func (u *unit) globals() {
	for _, decl := range u.file.Decls {
		d, ok := decl.(*ast.GenDecl)
		if !ok || d.Tok != token.VAR {
			continue
		}
		for _, s := range d.Specs {
			vs, ok := s.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, n := range vs.Names {
				if n.Name != "_" && !(u.pkg == testSupport && n.Name == "specs" && embeds(d.Doc)) {
					u.failf(n, "package-level var %s", n.Name)
				}
			}
		}
	}
}

func embeds(doc *ast.CommentGroup) bool {
	return doc != nil && slices.ContainsFunc(doc.List, func(c *ast.Comment) bool { return strings.HasPrefix(c.Text, "//go:embed ") })
}

// writes finds code that changes a variable of a package, its own or another one.
// A test that does it patches the program under every other test.
func (u *unit) writes() {
	target := func(x ast.Expr) {
		if name := u.packageVar(x); name != "" {
			u.failf(x, "changes the package variable %s, pass the value in instead", name)
		}
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.AssignStmt:
			if s.Tok != token.DEFINE {
				for _, x := range s.Lhs {
					target(x)
				}
			}
		case *ast.IncDecStmt:
			target(s.X)
		case *ast.RangeStmt:
			if s.Tok == token.ASSIGN {
				target(s.Key)
				target(s.Value)
			}
		case *ast.UnaryExpr:
			if s.Op == token.AND {
				target(s.X)
			}
		}
		return true
	})
}

// packageVar returns the package variable that x is a part of, or "".
func (u *unit) packageVar(x ast.Expr) string {
	for {
		switch e := x.(type) {
		case *ast.ParenExpr:
			x = e.X
		case *ast.StarExpr:
			x = e.X
		case *ast.IndexExpr:
			x = e.X
		case *ast.SelectorExpr:
			if from, name := u.selects(e); from != "" {
				return path.Base(from) + "." + name
			}
			x = e.X
		case *ast.Ident:
			v, ok := u.info.Uses[e].(*types.Var)
			if ok && v.Pkg() != nil && !v.IsField() && v.Pkg().Scope().Lookup(v.Name()) == v {
				return v.Name()
			}
			return ""
		default:
			return ""
		}
	}
}

func (u *unit) isContext(x ast.Expr) bool {
	if from, name := u.selects(x); from == "context" && name == "Context" {
		return true
	}
	t := u.info.TypeOf(x) // finds an alias too
	return t != nil && types.TypeString(types.Unalias(t), nil) == "context.Context"
}

// contexts wants a context as the first parameter, and never in a struct.
func (u *unit) contexts() {
	ast.Inspect(u.file, func(n ast.Node) bool {
		switch t := n.(type) {
		case *ast.FuncType:
			for i, p := range t.Params.List {
				if u.isContext(p.Type) && (i != 0 || len(p.Names) > 1) {
					u.failf(p, "context.Context must be the first parameter")
				}
			}
		case *ast.StructType:
			for _, f := range t.Fields.List {
				ast.Inspect(f.Type, func(n ast.Node) bool {
					if _, fn := n.(*ast.FuncType); fn {
						return false
					}
					if x, ok := n.(ast.Expr); ok && u.isContext(x) {
						u.failf(f, "context.Context in a struct")
						return false
					}
					return true
				})
			}
		}
		return true
	})
}

// blocking names what can hold a goroutine up: files, a child process, a socket
// and a plain sleep. Closing something is always allowed.
const blocking = `^os\.(Chmod|Chown|Chtimes|CopyFS|Create|CreateTemp|Lchown|Link|Lstat|Mkdir|MkdirAll|MkdirTemp|Open|OpenFile|OpenInRoot|OpenRoot|ReadDir|ReadFile|Readlink|Remove|RemoveAll|Rename|StartProcess|Stat|Symlink|Truncate|WriteFile)$` +
	`|^\(\*os\.(File|Root)\)\.([ABD-EG-MO-Z]\w*|Ch\w+|Create\w*)$|^\(\*os\.Process\)\.Wait$` +
	`|^(path/filepath|io/fs)\.(EvalSymlinks|Glob|ReadDir|ReadFile|Stat|Walk|WalkDir)$|^io/ioutil\.` +
	`|^syscall\.(Flock|Fstat|Fsync|Lstat|Mkdir|Open|Pread|Pwrite|Read|Rename|Rmdir|Stat|Statfs|Unlink|Wait4|Write)$` +
	`|^os/exec\.Command$|^net\.(Dial|DialTimeout|Listen)$|^net/http\.NewRequest$|^time\.Sleep$`

// waits wants a context where a function blocks by itself. Its callers then need
// one too, because nobody may start a root context.
func (u *unit) waits() {
	// fsx is the exception: its calls are short, and its Lock takes a context.
	// The command itself makes the root context.
	if u.test() || u.pkg == testSupport || u.pkg == "internal/fsx" || u.pkg == "cmd/burst" {
		return
	}
	block := regexp.MustCompile(blocking)
	ast.Inspect(u.file, func(n ast.Node) bool {
		name := u.callee(n)
		if !block.MatchString(name) {
			name = u.stream(n)
		}
		if name != "" && !u.stoppable(n) {
			u.failf(n, "%s can block, so its function needs a context.Context and must look at it", name)
		}
		return true
	})
}

// stream finds the place where an open file becomes a plain reader or writer. From
// there on nobody sees that io.ReadAll or io.Copy waits for a file.
func (u *unit) stream(n ast.Node) string {
	turns := func(value ast.Expr, into types.Type) bool {
		t := u.info.TypeOf(value)
		return t != nil && into != nil && types.IsInterface(into) && types.TypeString(types.Unalias(t), nil) == "*os.File"
	}
	switch s := n.(type) {
	case *ast.CallExpr:
		if tv := u.info.Types[s.Fun]; tv.IsType() && len(s.Args) == 1 && turns(s.Args[0], tv.Type) {
			return "a file as " + types.ExprString(s.Fun)
		}
		sig, ok := u.info.TypeOf(s.Fun).(*types.Signature)
		if !ok {
			return ""
		}
		for i, arg := range s.Args {
			at := min(i, sig.Params().Len()-1)
			into := sig.Params().At(at).Type()
			if rest, ok := into.(*types.Slice); ok && sig.Variadic() && at == sig.Params().Len()-1 && !s.Ellipsis.IsValid() {
				into = rest.Elem()
			}
			if turns(arg, into) {
				return types.ExprString(s.Fun) + " of a file"
			}
		}
	case *ast.ValueSpec:
		if s.Type != nil && slices.ContainsFunc(s.Values, func(v ast.Expr) bool { return turns(v, u.info.TypeOf(s.Type)) }) {
			return "a file as " + types.ExprString(s.Type)
		}
	case *ast.AssignStmt:
		for i, v := range s.Rhs {
			if s.Tok == token.ASSIGN && len(s.Lhs) == len(s.Rhs) && turns(v, u.info.TypeOf(s.Lhs[i])) {
				return "a file in " + types.ExprString(s.Lhs[i])
			}
		}
	}
	return ""
}

// callee returns the full name of the function that a selector stands for.
func (u *unit) callee(n ast.Node) string {
	sel, ok := n.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	if fn, ok := u.info.Uses[sel.Sel].(*types.Func); ok {
		return fn.FullName()
	}
	if from, name := u.selects(sel); from != "" {
		return from + "." + name
	}
	return ""
}

// demanded reports whether fn is a method with exactly the form that an interface of
// io demands, which leaves no room for a context. The name alone is not enough.
func (u *unit) demanded(fn *ast.FuncDecl) bool {
	want := map[string]string{
		"Read": "([]byte) (int, error)", "Write": "([]byte) (int, error)", "Close": "() (error)",
		"ReadAt": "([]byte, int64) (int, error)", "WriteAt": "([]byte, int64) (int, error)", "Seek": "(int64, int) (int64, error)",
	}[fn.Name.Name]
	if fn.Recv == nil || want == "" {
		return false
	}
	list := func(fields *ast.FieldList) string {
		var out []string
		for _, f := range fields.List {
			name := types.ExprString(f.Type)
			if t := u.info.TypeOf(f.Type); t != nil {
				name = types.TypeString(t, nil) // a local type may have the same name
			}
			for range max(len(f.Names), 1) {
				out = append(out, name)
			}
		}
		return "(" + strings.Join(out, ", ") + ")"
	}
	return fn.Type.Results != nil && list(fn.Type.Params)+" "+list(fn.Type.Results) == want
}

// stoppable reports whether a function around n takes a context and uses it, or
// has a form that the interfaces of io demand.
func (u *unit) stoppable(n ast.Node) bool {
	for ; n != nil; n = u.parent[n] {
		var kind *ast.FuncType
		var body *ast.BlockStmt
		switch fn := n.(type) {
		case *ast.FuncDecl:
			if u.demanded(fn) {
				return true
			}
			kind, body = fn.Type, fn.Body
		case *ast.FuncLit:
			kind, body = fn.Type, fn.Body
		default:
			continue
		}
		if len(kind.Params.List) == 0 {
			continue
		}
		first := kind.Params.List[0]
		if u.isContext(first.Type) && len(first.Names) == 1 && first.Names[0].Name != "_" && mentions(body, first.Names[0].Name) {
			return true
		}
	}
	return false
}

// calls keeps ambient state out: the default HTTP client, the environment and a
// context that nobody can cancel.
func (u *unit) calls() {
	if u.test() {
		return
	}
	support := u.pkg == testSupport
	ast.Inspect(u.file, func(n ast.Node) bool {
		switch from, name := u.selects(n); from + "." + name {
		case "net/http.DefaultClient", "net/http.DefaultTransport", "net/http.Get", "net/http.Head", "net/http.Post", "net/http.PostForm":
			u.failf(n, "uses http.%s", name)
		case "os.Getenv", "os.LookupEnv", "os.Environ":
			if u.pkg != "internal/app" && !support {
				u.failf(n, "uses os.%s outside internal/app", name)
			}
		case "context.Background", "context.TODO":
			if u.pkg != "cmd/burst" && !support {
				u.failf(n, "starts a root context")
			}
		}
		return true
	})
}

// uploads lets the engine send three files and no other, so no login can ride along.
func (u *unit) uploads() {
	if u.pkg != "internal/engine" || u.test() {
		return
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) < 2 {
			return true
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); !ok || sel.Sel.Name != "put" {
			return true
		}
		from, name := u.selects(call.Args[1])
		if from != module+"internal/guest" || !slices.Contains([]string{"SourceFile", "ScriptFile", "EnvFile"}, name) {
			u.failf(call, "uploads something other than the source, the script or the variables of the job")
		}
		return true
	})
}

// logins keeps the code away from the logins of this machine. Only the lists of what may never travel,
// and the scan inside of a sandbox, name them.
func (u *unit) logins() {
	if u.test() || slices.Contains([]string{"internal/guest", "internal/gitx", "internal/patch"}, u.pkg) {
		return
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING && regexp.MustCompile(`\.claude|\.codex|\.credentials\.json|auth\.json|Keychain`).MatchString(lit.Value) {
			u.failf(lit, "names a login of this machine")
		}
		return true
	})
}

// bubbles checks the tests in virtual time of one package. They, and the helpers
// that they call, may not touch real files, processes or sockets.
func bubbles(units []*unit) []string {
	helpers := map[string]*ast.FuncDecl{}
	home := map[ast.Node]*unit{}
	for _, u := range units {
		for _, d := range u.file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && u.test() {
				helpers[fn.Name.Name], home[fn] = fn, u
			}
		}
	}
	var bad []string
	seen := map[string]bool{}
	var visit func(u *unit, n ast.Node, via string)
	visit = func(u *unit, n ast.Node, via string) {
		ast.Inspect(n, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			name := ""
			switch fn := call.Fun.(type) {
			case *ast.Ident:
				name = fn.Name
			case *ast.SelectorExpr:
				from, _ := u.selects(fn)
				if name = fn.Sel.Name; from == "os" || from == "os/exec" || from == "net/http/httptest" || name == "TempDir" {
					bad = append(bad, fmt.Sprintf("%s/%s:%d: %s in virtual time%s", u.pkg, u.name, u.line(fn.Pos()), name, via))
				}
				if from != "" {
					return true
				}
			}
			if h := helpers[name]; h != nil && !seen[name] {
				seen[name] = true
				visit(home[h], h.Body, " (through "+name+")")
			}
			return true
		})
	}
	for _, u := range units {
		ast.Inspect(u.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if from, name := u.selects(call.Fun); from == "testing/synctest" && name == "Test" && len(call.Args) == 2 {
				visit(u, call.Args[1], "")
			}
			return true
		})
	}
	return bad
}

// listed is what the go command says about one package.
type listed struct {
	Dir, ImportPath, Export string
	GoFiles, TestGoFiles    []string
	XTestGoFiles            []string // of the package "x_test" next to x
}

// target is one way to build the module. Its tags have spaces between them.
type target struct{ os, arch, tags string }

// targets returns the platform of this run, every other one that gets a release, and all of
// them again with each set of tags. One that no file needs costs nothing.
func targets() []target {
	platforms := []target{{runtime.GOOS, runtime.GOARCH, ""}, {"darwin", "arm64", ""}, {"darwin", "amd64", ""}, {"linux", "amd64", ""}, {"linux", "arm64", ""}}
	var out []target
	for _, tags := range []string{"", "live", "experimental_adapters", "live experimental_adapters"} {
		for _, p := range platforms {
			out = append(out, target{p.os, p.arch, tags})
		}
	}
	return out
}

// builds reports whether the target compiles a file, by its name and its tags.
func (g target) builds(dir, name string) bool {
	c := build.Default
	c.GOOS, c.GOARCH, c.CgoEnabled, c.BuildTags = g.os, g.arch, false, strings.Fields(g.tags)
	ok, err := c.MatchFile(dir, name)
	return ok && err == nil
}

// tree is the source of a module. It loads the types of a target when a file needs
// them, because each target costs a run of the go command.
type tree struct {
	root    string
	fset    *token.FileSet
	loaders map[target]*loader
}

func newTree(root string) *tree {
	return &tree{root: root, fset: token.NewFileSet(), loaders: map[target]*loader{}}
}

func (r *tree) loader(t *testing.T, g target) *loader {
	t.Helper()
	if r.loaders[g] == nil {
		r.loaders[g] = newLoader(t, r.root, r.fset, g)
	}
	return r.loaders[g]
}

// loader type-checks source against the export data of the go command.
type loader struct {
	fset *token.FileSet
	pkgs map[string]listed
	imp  types.Importer
}

func newLoader(t *testing.T, root string, fset *token.FileSet, g target) *loader {
	t.Helper()
	cmd := exec.Command("go", "list", "-export", "-deps", "-test", "-tags="+strings.Join(strings.Fields(g.tags), ","), "-json=Dir,ImportPath,Export,GoFiles,TestGoFiles,XTestGoFiles", "./...")
	cmd.Dir, cmd.Stderr = root, os.Stderr
	cmd.Env = append(os.Environ(), "GOOS="+g.os, "GOARCH="+g.arch, "CGO_ENABLED=0") // as in builds, and in each release
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	l := &loader{fset: fset, pkgs: map[string]listed{}}
	for dec := json.NewDecoder(strings.NewReader(string(out))); ; {
		var p listed
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		l.pkgs[p.ImportPath] = p
	}
	l.imp = importer.ForCompiler(l.fset, "gc", func(p string) (io.ReadCloser, error) { return os.Open(l.pkgs[p].Export) })
	return l
}

// typed checks files as one package. It returns the first type error next to what
// it could learn anyway.
func (l *loader) typed(name string, files []*ast.File) (*types.Info, error) {
	info := &types.Info{Uses: map[*ast.Ident]types.Object{}, Defs: map[*ast.Ident]types.Object{}, Types: map[ast.Expr]types.TypeAndValue{}}
	var first error
	conf := types.Config{Importer: l.imp, Error: func(err error) {
		if first == nil {
			first = err
		}
	}}
	_, _ = conf.Check(name, l.fset, files, info) // conf.Error has the reason
	return info, first
}

// load parses all files of one directory. Each gets its types from the first target
// that builds it. One without a target is a problem, because a text alone hides a lot.
func (r *tree) load(t *testing.T, pkg string) []*unit {
	t.Helper()
	dir := filepath.Join(r.root, filepath.FromSlash(pkg))
	names, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	parsed := map[string]*ast.File{}
	for _, name := range names {
		f, err := parser.ParseFile(r.fset, name, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		parsed[filepath.Base(name)] = f
	}
	var out []*unit
	todo := slices.Sorted(maps.Keys(parsed))
	for _, g := range targets() {
		mine := slices.DeleteFunc(slices.Clone(todo), func(base string) bool { return !g.builds(dir, base) })
		if len(mine) == 0 {
			continue
		}
		todo = slices.DeleteFunc(todo, func(base string) bool { return slices.Contains(mine, base) })
		out = append(out, r.loader(t, g).units(t, pkg, parsed, mine)...)
	}
	for _, base := range todo {
		u := newUnit(pkg, base, parsed[base], r.fset, &types.Info{})
		u.failf(u.file.Name, "no target builds this file, so nobody can check its types")
		out = append(out, u)
	}
	return out
}

// units type-checks the package for one target and returns the files in mine.
func (l *loader) units(t *testing.T, pkg string, parsed map[string]*ast.File, mine []string) []*unit {
	t.Helper()
	p := l.pkgs[strings.TrimSuffix(module+pkg, "/")]
	var code, all, external []*ast.File
	for _, base := range slices.Sorted(maps.Keys(parsed)) {
		f := parsed[base]
		if slices.Contains(p.GoFiles, base) {
			code, all = append(code, f), append(all, f)
		} else if slices.Contains(p.TestGoFiles, base) {
			all = append(all, f)
		} else if slices.Contains(p.XTestGoFiles, base) {
			external = append(external, f)
		}
	}
	info, err := l.typed(p.ImportPath, code)
	if err != nil {
		t.Errorf("%s: the rules need types: %v", pkg, err)
	}
	// Test support imports the package under test again, so its types can differ
	// here. The names still resolve, and that is all the rules need.
	withTests, _ := l.typed(p.ImportPath, all)
	outside, _ := l.typed(p.ImportPath+"_test", external)
	var out []*unit
	for _, base := range mine {
		use := &types.Info{}
		switch {
		case slices.Contains(p.GoFiles, base):
			use = info
		case slices.Contains(p.TestGoFiles, base):
			use = withTests
		case slices.Contains(p.XTestGoFiles, base):
			use = outside
		}
		out = append(out, newUnit(pkg, base, parsed[base], l.fset, use))
	}
	return out
}

// foreign reports whether a directory holds what others wrote: test data, the tools of the
// SDKs, or the files of an editor.
func foreign(name string) bool {
	return name == "testdata" || name == "node_modules" || strings.HasPrefix(name, ".")
}

func TestArchitecture(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	src, dirs, unchecked := newTree(root), map[string]bool{}, map[string]bool{}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && p != root && foreign(d.Name()) {
			return filepath.SkipDir
		}
		if err == nil && strings.HasSuffix(p, ".go") {
			dirs[filepath.Dir(p)], unchecked[p] = true, true
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for dir := range dirs {
		rel, err := filepath.Rel(root, dir)
		if err != nil {
			t.Fatal(err)
		}
		pkg := filepath.ToSlash(rel)
		seen[pkg] = true
		units := src.load(t, pkg)
		used, primary := map[string]bool{}, false
		for _, u := range units {
			for _, problem := range u.check() {
				t.Error(problem)
			}
			if u.typed() {
				delete(unchecked, filepath.Join(dir, u.name))
			}
			primary = primary || u.primary()
			for _, p := range u.imported {
				if internal, own := strings.CutPrefix(p, module); own && !u.test() {
					used[internal] = true
				}
			}
		}
		for _, problem := range bubbles(units) {
			t.Error(problem)
		}
		if !primary {
			t.Errorf("%s has no primary file %s.go", pkg, path.Base(pkg))
		}
		for _, dep := range allowed()[pkg] {
			if !used[dep] {
				t.Errorf("%s doesn't import %s any more, remove the edge from the DAG", pkg, dep)
			}
		}
	}
	for _, file := range slices.Sorted(maps.Keys(unchecked)) {
		t.Errorf("%s has no types in any build, so the rules saw only its text", file)
	}
	for pkg := range allowed() {
		if !seen[pkg] {
			t.Errorf("package %s is in the DAG but not in the tree", pkg)
		}
	}
}

func TestModuleHasNoDependencies(t *testing.T) {
	cmd := exec.Command("go", "list", "-m", "all")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(out)); got != strings.TrimSuffix(module, "/") {
		t.Errorf("go list -m all = %q", got)
	}
}
