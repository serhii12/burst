package archtest

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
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
