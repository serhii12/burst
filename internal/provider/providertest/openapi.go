package providertest

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
)

//go:embed testdata/openapi/*.json
var specs embed.FS

type node = map[string]any

type Spec struct{ doc node }

func LoadSpec(t testing.TB, name string) *Spec {
	t.Helper()
	raw, err := specs.ReadFile("testdata/openapi/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var a Spec
	if err := json.Unmarshal(raw, &a.doc); err != nil {
		t.Fatal(err)
	}
	return &a
}

func obj(v any) node { n, _ := v.(node); return n }

func (a *Spec) resolve(n node) node {
	for {
		ref, ok := n["$ref"].(string)
		if !ok {
			return n
		}
		cur := a.doc
		for part := range strings.SplitSeq(strings.TrimPrefix(ref, "#/"), "/") {
			cur = obj(cur[part])
		}
		n = cur
	}
}

func (a *Spec) operation(method, path string) (op node, params []node, vars map[string]string) {
	best := ""
	for tmpl := range obj(a.doc["paths"]) {
		re := regexp.MustCompile(`\{[^}]+\}`)
		if regexp.MustCompile("^"+re.ReplaceAllString(tmpl, `[^/]+`)+"$").MatchString(path) && (best == "" || strings.Count(tmpl, "{") < strings.Count(best, "{")) {
			best = tmpl
		}
	}
	item := obj(obj(a.doc["paths"])[best])
	op = obj(item[strings.ToLower(method)])
	if op == nil {
		return nil, nil, nil
	}
	vars = map[string]string{}
	have := strings.Split(path, "/")
	for i, part := range strings.Split(best, "/") {
		if strings.HasPrefix(part, "{") {
			vars[strings.Trim(part, "{}")] = have[i]
		}
	}
	for _, src := range []any{item["parameters"], op["parameters"]} {
		list, _ := src.([]any)
		for _, p := range list {
			params = append(params, a.resolve(obj(p)))
		}
	}
	return op, params, vars
}

func (a *Spec) CheckRequest(r *http.Request, path string, body []byte) []string {
	op, params, vars := a.operation(r.Method, path)
	if op == nil {
		return []string{fmt.Sprintf("%s %s is not in the OpenAPI document", r.Method, path)}
	}
	var bad []string
	known := map[string]bool{}
	for _, p := range params {
		name, _ := p["name"].(string)
		var values []string
		switch p["in"] {
		case "query":
			known[name] = true
			values = r.URL.Query()[name]
		case "header":
			values = r.Header.Values(name)
		case "path":
			values = []string{vars[name]}
		}
		if len(values) == 0 && p["required"] == true {
			bad = append(bad, fmt.Sprintf("%v parameter %s is missing", p["in"], name))
		}
		for _, v := range values {
			bad = append(bad, a.checkText(name, v, a.resolve(obj(p["schema"])))...)
		}
	}
	for name := range r.URL.Query() {
		if !known[name] {
			bad = append(bad, "unknown query parameter "+name)
		}
	}
	rb := a.resolve(obj(op["requestBody"]))
	content, sent := obj(rb["content"]), r.Header.Get("Content-Type")
	switch {
	case content == nil && len(body) > 0:
		bad = append(bad, "the request must not have a body")
	case obj(content["application/json"]) != nil:
		if sent != "application/json" {
			bad = append(bad, "Content-Type is "+sent)
		}
		var v any
		if err := json.Unmarshal(body, &v); err != nil {
			return append(bad, "body is not JSON")
		}
		bad = append(bad, a.check("body", v, obj(obj(content["application/json"])["schema"]), true)...)
	case obj(content["multipart/form-data"]) != nil && (len(content) == 1 || strings.HasPrefix(sent, "multipart/")):
		bad = append(bad, checkForm(sent, body)...)
	}
	return bad
}

// The documents describe a form only in words, and each of them wants one file named "file".
func checkForm(kind string, body []byte) []string {
	media, params, err := mime.ParseMediaType(kind)
	if err != nil || media != "multipart/form-data" {
		return []string{"Content-Type is " + kind}
	}
	var bad []string
	form, n := multipart.NewReader(bytes.NewReader(body), params["boundary"]), 0
	for ; ; n++ {
		p, err := form.NextRawPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err == nil {
			_, err = io.Copy(io.Discard, p)
		}
		if err != nil {
			return append(bad, "the form is cut")
		}
		if p.FormName() != "file" || p.FileName() == "" {
			bad = append(bad, fmt.Sprintf("part %q is no file named \"file\"", p.FormName()))
		}
	}
	if n != 1 {
		bad = append(bad, fmt.Sprintf("the form has %d parts, want 1", n))
	}
	return bad
}

func (a *Spec) checkText(name, v string, s node) []string {
	if s["type"] == "integer" {
		var n float64
		if err := json.Unmarshal([]byte(v), &n); err != nil {
			return []string{name + " is not an integer"}
		}
		return a.check(name, n, s, true)
	}
	if s["type"] == "string" {
		return a.check(name, v, s, true)
	}
	if s["type"] == "boolean" && v != "true" && v != "false" {
		return []string{name + " is not a boolean"}
	}
	return nil
}

func (a *Spec) CheckReply(method, path string, status int, body any) []string {
	return a.checkReply(method, path, status, body, false)
}

// CheckWholeReply also wants each required field and a status that the document names.
func (a *Spec) CheckWholeReply(method, path string, status int, body any) []string {
	op, _, _ := a.operation(method, path)
	if obj(obj(op["responses"])[fmt.Sprint(status)]) == nil {
		return []string{fmt.Sprintf("HTTP %d is not in the OpenAPI document", status)}
	}
	return a.checkReply(method, path, status, body, true)
}

func (a *Spec) checkReply(method, path string, status int, body any, strict bool) []string {
	op, _, _ := a.operation(method, path)
	replies := obj(op["responses"])
	rep := obj(replies[fmt.Sprint(status)])
	if rep == nil {
		rep = obj(replies["default"])
	}
	if rep == nil {
		return nil
	}
	schema := obj(obj(obj(a.resolve(rep)["content"])["application/json"])["schema"])
	if schema == nil {
		return nil
	}
	raw, _ := json.Marshal(body)
	var v any
	json.Unmarshal(raw, &v)
	return a.check("reply", v, schema, strict)
}

func (a *Spec) fields(s node, into node) (open bool) {
	s = a.resolve(s)
	maps.Copy(into, obj(s["properties"]))
	switch s["additionalProperties"].(type) {
	case node:
		open = true
	case bool:
		open = s["additionalProperties"] == true
	}
	for _, k := range []string{"allOf", "oneOf", "anyOf"} {
		list, _ := s[k].([]any)
		for _, sub := range list {
			open = a.fields(obj(sub), into) || open
		}
	}
	return open
}

func kindOf(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case float64:
		if v == float64(int64(v)) {
			return "integer"
		}
		return "number"
	case []any:
		return "array"
	}
	return "object"
}

func (a *Spec) check(at string, v any, s node, strict bool) []string {
	bad := a.checkOne(at, v, s, strict)
	if m, ok := v.(node); ok {
		known := node{}
		if open := a.fields(s, known); !open && len(known) > 0 {
			for k := range m {
				if _, ok := known[k]; !ok {
					bad = append(bad, fmt.Sprintf("%s.%s is unknown", at, k))
				}
			}
		}
	}
	return bad
}

func (a *Spec) checkOne(at string, v any, s node, strict bool) []string {
	s = a.resolve(s)
	var bad []string
	fail := func(format string, args ...any) { bad = append(bad, at+" "+fmt.Sprintf(format, args...)) }
	kind := kindOf(v)
	var types []string
	switch t := s["type"].(type) {
	case string:
		types = []string{t}
	case []any:
		for _, x := range t {
			if name, ok := x.(string); ok {
				types = append(types, name)
			}
		}
	}
	if len(types) > 0 && !slices.Contains(types, kind) && !(kind == "integer" && slices.Contains(types, "number")) {
		fail("is %s, want %v", kind, types)
		return bad
	}
	if list, ok := s["enum"].([]any); ok && !slices.Contains(list, v) {
		fail("= %v is not in %v", v, list)
	}
	if c, ok := s["const"]; ok && c != v {
		fail("= %v, want %v", v, c)
	}
	limit := func(key string, n float64, over func(n, lim float64) bool) {
		if lim, ok := s[key].(float64); ok && over(n, lim) {
			fail("breaks %s %v", key, lim)
		}
	}
	less, more := func(n, l float64) bool { return n < l }, func(n, l float64) bool { return n > l }
	switch v := v.(type) {
	case float64:
		limit("minimum", v, less)
		limit("maximum", v, more)
	case string:
		limit("minLength", float64(len(v)), less)
		limit("maxLength", float64(len(v)), more)
		if p, ok := s["pattern"].(string); ok && !regexp.MustCompile(p).MatchString(v) {
			fail("= %.80q breaks pattern %s", v, p)
		}
	case []any:
		limit("maxItems", float64(len(v)), more)
		limit("minItems", float64(len(v)), less)
		for i, x := range v {
			bad = append(bad, a.check(fmt.Sprintf("%s[%d]", at, i), x, obj(s["items"]), strict)...)
		}
	case node:
		limit("maxProperties", float64(len(v)), more)
		props := obj(s["properties"])
		for k, x := range v {
			if p := obj(props[k]); p != nil {
				bad = append(bad, a.check(at+"."+k, x, p, strict)...)
			} else if p := obj(s["additionalProperties"]); p != nil {
				bad = append(bad, a.check(at+"."+k, x, p, strict)...)
			}
		}
		req, _ := s["required"].([]any)
		for _, k := range req {
			if _, ok := v[fmt.Sprint(k)]; !ok && strict {
				fail("misses %v", k)
			}
		}
	}
	if n := obj(s["not"]); n != nil && len(a.checkOne(at, v, n, true)) == 0 {
		fail("matches a forbidden form")
	}
	all, _ := s["allOf"].([]any)
	for _, sub := range all {
		bad = append(bad, a.checkOne(at, v, obj(sub), strict)...)
	}
	for _, k := range []string{"oneOf", "anyOf"} {
		list, _ := s[k].([]any)
		if len(list) == 0 {
			continue
		}
		var first []string
		ok := false
		for _, sub := range list {
			got := a.checkOne(at, v, obj(sub), strict)
			if len(got) == 0 {
				ok = true
				break
			}
			if first == nil {
				first = got
			}
		}
		if !ok {
			bad = append(bad, first...)
		}
	}
	return bad
}

type Recorded struct {
	Method, Path string
	Query        url.Values
	Header       http.Header
	Body         []byte
}

func (r Recorded) JSON() map[string]any {
	var v map[string]any
	json.Unmarshal(r.Body, &v)
	return v
}
