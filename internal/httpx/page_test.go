package httpx

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"unicode"

	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestUnambiguous(t *testing.T) {
	for raw, ok := range map[string]bool{
		`{"a":1,"b":{"a":2,"c":[{"a":3},{"a":4}]}}`: true, // the same name in other objects
		`[]`:                                     true,
		`null`:                                   true,
		` {"a":1} `:                              true,
		`{"a":1e999}`:                            true, // no number of ours, so it may be huge
		`{"labels":{"Env":1,"env":2}}`:           true,
		`{"metadata":{"Env":1,"env":2}}`:         true,
		`{"a":1,"a":1}`:                          false,
		`{"a":1,"A":2}`:                          false,
		`{"hasMore":true,"has\u004dore":false}`:  false,
		`{"pageInfo":{"hasMore":1,"hasMore":2}}`: false,
		`{"pagination":{"next":{"c":1,"c":null}}}`:          false,
		`[{"x":[[{"a":1,"b":2,"a":3}]]}]`:                   false,
		`{"cursor":"B","cur` + "\u017f" + `or":null}`:       false, // a long s, which encoding/json takes for an s
		`{"key":1,"` + "\u212a" + `ey":2}`:                  false, // the sign for Kelvin
		`{"hasMore":false,"ha` + "\u017f" + `More":true}`:   false,
		`{"HA` + "\u017f" + `_MORE":true,"has_more":false}`: false,
		`{"Key":1,"key":2}`:                                 false,
		`{"labels":{"env":1,"env":2}}`:                      false,
		`{"labels":{"a":{"b":1,"B":2}}}`:                    false, // only the labels themselves are free
		`{"labels":{},"Labels":{}}`:                         false,
		`{"a":1}{"a":1}`:                                    false,
		`{"a":1`:                                            false,
		`{"a" 1}`:                                           false,
		``:                                                  false,
		`<html>`:                                            false,
		strings.Repeat("[", 1<<20):                          false, // no stack is deep enough for everything
		strings.Repeat(`{"a":`, 60) + "1" + strings.Repeat("}", 60): true,
	} {
		if err := Unambiguous([]byte(raw)); (err == nil) != ok {
			t.Errorf("%.80s: %v", raw, err)
		}
	}
}

func TestAnOpaqueValueIsPassedOver(t *testing.T) {
	naming := func(path []string) Naming {
		switch path[len(path)-1] {
		case "raw":
			return Opaque
		case "mine":
			return Exact
		}
		return Folded
	}
	for raw, ok := range map[string]bool{
		`{"raw":{"a":1,"a":2},"b":1}`:            true,
		`{"raw":[{"a":1,"A":2}],"b":{"raw":1}}`:  true,
		`[{"raw":"x","b":1},{"raw":null}]`:       true,
		`{"raw":{"a":1},"raw":{"a":1}}`:          false,
		`{"raw":{},"Raw":{}}`:                    false,
		`{"raw":{"a":1,"a":2},"b":1,"B":2}`:      false,
		`{"raw":{"a":1},"b":{"c":1,"c":2}}`:      false,
		`{"raw":{"a":}}`:                         false,
		`{"raw":{}}{}`:                           false,
		`{"mine":{"a":1,"A":2}}`:                 true,
		`{"mine":{"a":1,"a":2}}`:                 false,
		`{"mine":{"raw":{"a":1,"a":2},"RAW":1}}`: true,
	} {
		if err := UnambiguousBut([]byte(raw), naming); (err == nil) != ok {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// TestNamesFoldLikeEncodingJSON walks through all letters that have a second form.
func TestNamesFoldLikeEncodingJSON(t *testing.T) {
	for r := range unicode.MaxRune {
		next := unicode.SimpleFold(r)
		if next == r {
			continue
		}
		one, two := "x"+string(r), "x"+string(next)
		if !strings.EqualFold(one, two) || fold(one) != fold(two) || !strings.EqualFold(fold(one), one) || fold(one) == fold("y"+string(r)) {
			t.Errorf("%q and %q fold to %q and %q", one, two, fold(one), fold(two))
		}
		names := Keys{}
		if names.Add(one) != nil || names.Add(two) == nil {
			t.Errorf("%q and %q count as two names", one, two)
		}
	}
}

// TestStrictRepliesAreRefusedWhole: the caller gets nothing of an ambiguous reply,
// and hears that no retry can help.
func TestStrictRepliesAreRefusedWhole(t *testing.T) {
	calls := 0
	c := client(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		io.WriteString(w, `{"a":"first","a":"second"}`)
	})
	for _, strict := range []bool{true, false} {
		var out struct{ A string }
		_, err := c.JSON(t.Context(), Req{Method: "GET", Path: "/", Replay: true, Strict: strict}, &out, 100)
		if !strict && (err != nil || out.A != "second") {
			t.Errorf("%q %v", out.A, err)
		}
		if f := provider.AsFault(err); strict && (f == nil || f.Kind != provider.FaultTerminal || f.Code != "ambiguous_reply" || out.A != "" || strings.Contains(f.Error(), "first")) {
			t.Errorf("%q %v", out.A, err)
		}
	}
	if calls != 2 {
		t.Errorf("%d calls", calls)
	}
}

// TestAnUnclearErrorReplyKeepsNoCode: the reader of the code isn't even asked, and the
// status alone gives no refusal. A 429 still means to wait, a redirect to stop.
func TestAnUnclearErrorReplyKeepsNoCode(t *testing.T) {
	for _, status := range []int{302, 400, 401, 402, 403, 404, 409, 410, 429, 500, 503} {
		for _, body := range providertest.UnclearErrors("busy", "gone") {
			f := ToFault("cloud", "inspect", &StatusError{Status: status, Body: []byte(body)}, func(*StatusError, *provider.Fault) { t.Errorf("read a code out of %.80s", body) })
			want := provider.FaultRetryable
			if status == http.StatusTooManyRequests {
				want = provider.FaultRateLimited
			} else if status == http.StatusFound {
				want = provider.FaultTerminal
			}
			if f.Kind != want || f.Effect != provider.EffectUncertain || f.Status != status || f.Code != "" {
				t.Errorf("HTTP %d %.80s: %+v", status, body, f)
			}
		}
	}
	clear := ToFault("cloud", "inspect", &StatusError{Status: 404, Body: []byte(`{}`)}, func(*StatusError, *provider.Fault) {})
	if clear.Kind != provider.FaultGone || clear.Effect != provider.EffectRejected {
		t.Errorf("a clear reply: %+v", clear)
	}
}

// TestACutErrorReplyProvesNothing: the first bytes of the reply look like clear JSON. The
// rest is over the limit or never comes, so nobody knows what the reply said.
func TestACutErrorReplyProvesNothing(t *testing.T) {
	const limit = 64 << 10
	reset := errors.New("connection reset")
	pad := func(n int) string { return "{}" + strings.Repeat(" ", n-2) }
	for name, tt := range map[string]struct {
		body  func() io.Reader
		clear bool
	}{
		"more JSON after 64 KiB":  {func() io.Reader { return strings.NewReader(pad(limit) + "{}") }, false},
		"one byte over the limit": {func() io.Reader { return strings.NewReader(pad(limit + 1)) }, false},
		"exactly at the limit":    {func() io.Reader { return strings.NewReader(pad(limit)) }, true},
		"broken after clear JSON": {func() io.Reader { return io.MultiReader(strings.NewReader("{}"), iotest.ErrReader(reset)) }, false},
		"broken at the limit":     {func() io.Reader { return io.MultiReader(strings.NewReader(pad(limit)), iotest.ErrReader(reset)) }, false},
	} {
		for status, kind := range map[int]provider.FaultKind{404: provider.FaultGone, 410: provider.FaultGone, 400: provider.FaultTerminal, 402: provider.FaultFunds} {
			c := New(Options{BaseURL: "https://x.invalid", Transport: wireFunc(func(*http.Request) *http.Response {
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(tt.body())}
			})})
			_, err := c.JSON(t.Context(), Req{Method: "DELETE", Path: "/"}, nil, 100)
			f := ToFault("cloud", "delete", err, nil)
			want, effect := provider.FaultRetryable, provider.EffectUncertain
			if tt.clear {
				want, effect = kind, provider.EffectRejected
			}
			if f.Kind != want || f.Effect != effect || f.Status != status {
				t.Errorf("%s, HTTP %d: %+v", name, status, f)
			}
		}
	}
}
