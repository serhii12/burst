package archtest

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// variable returns the variable that a bare name stands for, or nil.
func (u *unit) variable(x ast.Expr) *types.Var {
	id, _ := ast.Unparen(x).(*ast.Ident)
	v, _ := u.info.Uses[id].(*types.Var)
	return v
}

// repeats returns the nearest loop that runs s on each pass, in its body or after it.
// The head of a loop runs once, and a closure runs when somebody calls it.
func (u *unit) repeats(s ast.Stmt) ast.Stmt {
	for at, p := ast.Node(s), u.parent[s]; p != nil; at, p = p, u.parent[p] {
		switch l := p.(type) {
		case *ast.FuncLit, *ast.FuncDecl:
			return nil
		case *ast.ForStmt:
			if at == l.Body || at == l.Post {
				return l
			}
			return nil
		case *ast.RangeStmt:
			if at == l.Body {
				return l
			}
			return nil
		}
	}
	return nil
}

// copies finds a loop that clones what it builds. Then n passes copy n*n/2 elements,
// where an append in place copies each one about once.
func (u *unit) copies() {
	ast.Inspect(u.file, func(n ast.Node) bool {
		s, ok := n.(*ast.AssignStmt)
		if !ok || s.Tok != token.ASSIGN || len(s.Lhs) != len(s.Rhs) {
			return true
		}
		loop := u.repeats(s)
		if loop == nil {
			return true
		}
		for i, x := range s.Lhs {
			if v := u.variable(x); v != nil && !v.IsField() && v.Pos() < loop.Pos() && u.copiesVar(s.Rhs[i], v) {
				u.failf(x, "%s is copied on every pass of the loop, append to it instead", v.Name())
			}
		}
		return true
	})
}

// copiesVar reports whether x is a new copy of v, maybe with more elements behind it.
func (u *unit) copiesVar(x ast.Expr, v *types.Var) bool {
	call, ok := ast.Unparen(x).(*ast.CallExpr)
	if !ok || len(call.Args) == 0 {
		return false
	}
	switch fn := u.called(call).(type) {
	case *types.Builtin:
		if fn.Name() != "append" {
			return false
		}
		return u.copiesVar(call.Args[0], v) ||
			call.Ellipsis.IsValid() && len(call.Args) == 2 && u.variable(call.Args[1]) == v && u.nothing(call.Args[0])
	case *types.Func:
		switch fn.FullName() {
		case "slices.Clone", "maps.Clone", "bytes.Clone":
			return u.variable(call.Args[0]) == v
		case "slices.Concat":
			return slices.ContainsFunc(call.Args, func(arg ast.Expr) bool { return u.variable(arg) == v })
		}
	}
	return false
}

// called returns the function behind a call by its object, because a local name can
// hide a builtin and an import can have another name.
func (u *unit) called(call *ast.CallExpr) types.Object {
	fn := ast.Unparen(call.Fun)
	switch x := fn.(type) { // with explicit type arguments
	case *ast.IndexExpr:
		fn = ast.Unparen(x.X)
	case *ast.IndexListExpr:
		fn = ast.Unparen(x.X)
	}
	switch x := fn.(type) {
	case *ast.Ident:
		return u.info.Uses[x]
	case *ast.SelectorExpr:
		return u.info.Uses[x.Sel]
	}
	return nil
}

// nothing reports whether x is an empty list to append to: []T{}, nil or []T(nil).
func (u *unit) nothing(x ast.Expr) bool {
	switch x := ast.Unparen(x).(type) {
	case *ast.CompositeLit:
		return len(x.Elts) == 0
	case *ast.Ident:
		_, null := u.info.Uses[x].(*types.Nil)
		return null
	case *ast.CallExpr:
		return u.info.Types[x.Fun].IsType() && len(x.Args) == 1 && u.nothing(x.Args[0])
	}
	return false
}

// mentionsTypeParam reports whether t depends on a type parameter. Then only the
// caller knows the type, and a detour through an empty interface can be the only way.
func mentionsTypeParam(t types.Type) bool {
	seen := map[types.Type]bool{}
	var in func(t types.Type) bool
	in = func(t types.Type) bool {
		if t == nil || seen[t] {
			return false
		}
		seen[t] = true
		switch t := t.(type) {
		case *types.TypeParam:
			return true
		case *types.Pointer:
			return in(t.Elem())
		case *types.Slice:
			return in(t.Elem())
		case *types.Array:
			return in(t.Elem())
		case *types.Chan:
			return in(t.Elem())
		case *types.Map:
			return in(t.Key()) || in(t.Elem())
		case *types.Tuple:
			for v := range t.Variables() {
				if in(v.Type()) {
					return true
				}
			}
		case *types.Signature:
			return in(t.Params()) || in(t.Results())
		case *types.Named:
			for arg := range t.TypeArgs().Types() {
				if in(arg) {
					return true
				}
			}
		case *types.Alias:
			return in(types.Unalias(t))
		}
		return false
	}
	return in(t)
}

// concrete reports whether t says what a value is: no interface, no nil, and nothing
// that depends on a type parameter.
func concrete(t types.Type) bool {
	switch b := t.(type) {
	case nil, *types.Tuple:
		return false
	case *types.Basic:
		return b.Kind() != types.UntypedNil && b.Kind() != types.Invalid
	}
	return !types.IsInterface(t) && !mentionsTypeParam(t)
}

func short(t types.Type) string {
	return types.TypeString(types.Default(t), func(p *types.Package) string { return p.Name() })
}

// toTypeParam reports whether an assertion, or any case of a type switch, asks for a
// type that depends on a type parameter.
func (u *unit) toTypeParam(ta *ast.TypeAssertExpr) bool {
	if ta.Type != nil {
		return mentionsTypeParam(u.info.TypeOf(ta.Type))
	}
	for p := u.parent[ta]; p != nil; p = u.parent[p] {
		sw, ok := p.(*ast.TypeSwitchStmt)
		if !ok {
			continue
		}
		return slices.ContainsFunc(sw.Body.List, func(s ast.Stmt) bool {
			clause, ok := s.(*ast.CaseClause)
			return ok && slices.ContainsFunc(clause.List, func(x ast.Expr) bool { return mentionsTypeParam(u.info.TypeOf(x)) })
		})
	}
	return false
}

// converted returns the type that a conversion such as fmt.Stringer(x) hides, or nil.
// A call that returns an interface is no conversion.
func (u *unit) converted(x ast.Expr) (from, into types.Type) {
	call, ok := ast.Unparen(x).(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return nil, nil
	}
	tv := u.info.Types[call.Fun]
	if from = u.info.TypeOf(call.Args[0]); !tv.IsType() || !types.IsInterface(tv.Type) || !concrete(from) {
		return nil, nil
	}
	return from, tv.Type
}

// widens finds a known type that gets lost: in a variable without one, or on the way
// into an assertion. Neither "v, ok" nor a reason helps, since the type was there.
func (u *unit) widens() {
	origin := map[*types.Var]types.Type{} // of each local without a type, from its declaration
	moved := map[*types.Var]bool{}        // written again, or open to it through a pointer
	var asked []*ast.TypeAssertExpr
	declare := func(id *ast.Ident, from types.Type) {
		if v, ok := u.info.Defs[id].(*types.Var); ok && v.Pkg() != nil && v.Parent() != v.Pkg().Scope() {
			origin[v] = from
		}
	}
	store := func(at ast.Node, name string, from types.Type) {
		u.failf(at, "%s has no type but gets a %s, declare it as that", name, short(from))
	}
	move := func(list ...ast.Expr) {
		for _, x := range list {
			if v := u.variable(x); v != nil {
				moved[v] = true
			}
		}
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.ValueSpec:
			if s.Type == nil || !emptyInterface(u.info.TypeOf(s.Type)) {
				for i, id := range s.Names {
					if len(s.Values) == len(s.Names) {
						if from, into := u.converted(s.Values[i]); emptyInterface(into) {
							declare(id, from)
						}
					}
				}
				return true
			}
			for i, id := range s.Names {
				if from := u.assigned(s.Values, i, len(s.Names)); id.Name != "_" && concrete(from) {
					store(id, id.Name, from)
					declare(id, from)
				}
			}
		case *ast.AssignStmt:
			move(s.Lhs...)
			for i, x := range s.Lhs {
				if len(s.Lhs) != len(s.Rhs) {
					break
				}
				if v := u.variable(x); v != nil {
					if from := u.info.TypeOf(s.Rhs[i]); !v.IsField() && emptyInterface(v.Type()) && concrete(from) {
						store(x, v.Name(), from)
					}
				} else if id, ok := x.(*ast.Ident); ok {
					if from, into := u.converted(s.Rhs[i]); emptyInterface(into) {
						declare(id, from)
					}
				}
			}
		case *ast.RangeStmt:
			move(s.Key, s.Value)
		case *ast.IncDecStmt:
			move(s.X)
		case *ast.UnaryExpr:
			if s.Op == token.AND {
				move(s.X)
			}
		case *ast.TypeAssertExpr:
			if !u.toTypeParam(s) {
				asked = append(asked, s)
			}
		}
		return true
	})
	for _, ta := range asked {
		if from, _ := u.converted(ta.X); from != nil {
			u.failf(ta, "a %s is turned into an interface and asserted back", short(from))
		}
		if v := u.variable(ta.X); v != nil && origin[v] != nil && !moved[v] {
			u.failf(ta, "%s held a %s all along, keep the type and drop the assertion", v.Name(), short(origin[v]))
		}
	}
}

// assigned returns the type that name number i of n gets from the values, which can be
// one call with n results.
func (u *unit) assigned(values []ast.Expr, i, n int) types.Type {
	if len(values) == n {
		return u.info.TypeOf(values[i])
	}
	if len(values) != 1 {
		return nil
	}
	if results, ok := u.info.TypeOf(values[0]).(*types.Tuple); ok && i < results.Len() {
		return results.At(i).Type()
	}
	return nil
}

// narrows finds a function that takes a value without a type and then asks what it is.
// The caller knew, so the parameter should say it.
func (u *unit) narrows() {
	if u.pkg == testSupport && u.name == "openapi.go" {
		return // it walks the documents of the vendors, where any JSON can be anywhere
	}
	ast.Inspect(u.file, func(n ast.Node) bool {
		ta, ok := n.(*ast.TypeAssertExpr)
		if !ok {
			return true
		}
		v := u.variable(ta.X)
		if v == nil || !emptyInterface(v.Type()) || u.toTypeParam(ta) {
			return true
		}
		if fn := u.taker(ta, v); fn != nil && !u.demandedAny(fn) {
			u.failf(ta, "asks the parameter %s for its type at run time, take a named type instead", v.Name())
		}
		return true
	})
}

// taker returns the declared function around n that has v as a parameter. A closure can't
// choose its parameters, because the place that it goes to demands them.
func (u *unit) taker(n ast.Node, v *types.Var) *ast.FuncDecl {
	for ; n != nil; n = u.parent[n] {
		fn, ok := n.(*ast.FuncDecl)
		if !ok {
			continue
		}
		for _, p := range fn.Type.Params.List {
			if slices.ContainsFunc(p.Names, func(id *ast.Ident) bool { return u.info.Defs[id] == v }) {
				return fn
			}
		}
	}
	return nil
}

// demandedAny reports whether fn is a method with exactly the form that database/sql,
// errors or container/heap demand. The name alone is not enough.
func (u *unit) demandedAny(fn *ast.FuncDecl) bool {
	want, known := map[string]string{"Scan": "error", "As": "bool", "Push": ""}[fn.Name.Name]
	method, ok := u.info.Defs[fn.Name].(*types.Func)
	if !known || !ok || fn.Recv == nil {
		return false
	}
	in, out := method.Signature().Params(), ""
	for v := range method.Signature().Results().Variables() {
		out += types.TypeString(v.Type(), nil)
	}
	return in.Len() == 1 && emptyInterface(in.At(0).Type()) && out == want
}

// echoes refuses a name whose last word repeats the type. It needs the type, because a
// heatMap can be a picture, and a flagSet is no map.
func (u *unit) echoes(id *ast.Ident) {
	at := strings.LastIndexFunc(id.Name, unicode.IsUpper)
	if at < 0 {
		return
	}
	stem, last := id.Name[:at], id.Name[at:]
	switch d := u.info.Defs[id].(type) {
	case *types.Var:
		if stem != "" && repeatsType(last, d.Type().Underlying()) {
			u.failf(id, "%s repeats its type, name it by what it holds", id.Name)
		}
	case *types.TypeName:
		if _, param := d.Type().(*types.TypeParam); param {
			return
		}
		_, fields := d.Type().Underlying().(*types.Struct)
		contract := types.IsInterface(d.Type())
		switch {
		case contract && (prefixed(id.Name) || stem != "" && last == "Interface"):
			u.failf(id, "%s: name the interface by its behavior", id.Name)
		case fields && stem != "" && last == "Struct":
			u.failf(id, "%s repeats its type, name it by what it holds", id.Name)
		case stem != "" && last == "Impl":
			u.failf(id, "%s: name it by what makes it different", id.Name)
		}
	}
}

// prefixed reports whether name is an I in front of a word, such as IUser. An IPResolver
// starts with another word.
func prefixed(name string) bool {
	word, ok := strings.CutPrefix(name, "I")
	first, size := utf8.DecodeRuneInString(word)
	second, _ := utf8.DecodeRuneInString(word[size:])
	return ok && unicode.IsUpper(first) && unicode.IsLower(second)
}

func repeatsType(word string, t types.Type) bool {
	switch word {
	case "Map", "Dict":
		_, ok := t.(*types.Map)
		return ok
	case "Slice":
		_, ok := t.(*types.Slice)
		return ok
	case "Array":
		_, ok := t.(*types.Array)
		return ok
	case "List":
		return repeatsType("Slice", t) || repeatsType("Array", t)
	case "Set":
		m, ok := t.(*types.Map)
		if !ok {
			return false
		}
		switch e := m.Elem().Underlying().(type) {
		case *types.Basic:
			return e.Kind() == types.Bool
		case *types.Struct:
			return e.NumFields() == 0
		}
	case "Ptr":
		_, ok := t.(*types.Pointer)
		return ok
	case "Obj":
		if p, ok := t.(*types.Pointer); ok {
			t = p.Elem().Underlying()
		}
		_, ok := t.(*types.Struct)
		return ok
	}
	return false
}
