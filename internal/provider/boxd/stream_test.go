package boxd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

func command(timeout time.Duration) provider.Command {
	return provider.Command{CallID: "l-1", Script: "true", Timeout: timeout}
}

// chunks frames messages of one kind and closes the reply well.
func (c *cluster) chunks(message string, list ...node) string {
	var b strings.Builder
	for _, n := range list {
		b.WriteString(framed(0, string(c.v.encode(message, n))))
	}
	return b.String()
}

func TestExecStream(t *testing.T) {
	c := newCluster(t, "fra", "nyc")
	a := c.adapter(nil)
	_, ref := booted(t, a)
	end := framed(0x80, goodEnd)
	say := func(list ...node) string { return c.chunks("ExecChunk", list...) }
	out, exit0 := node{"data": []byte("hi")}, node{}
	full := func(n int, stderr bool) node {
		return node{"data": bytes.Repeat([]byte("x"), n), "is_stderr": stderr}
	}
	var loud []node
	for range 18 {
		loud = append(loud, full(4<<20-16, true))
	}
	for name, tt := range map[string]struct {
		body   string
		cut    bool
		want   provider.ExecResult
		code   string // empty for a command that completed
		kind   provider.FaultKind
		effect provider.FaultEffect
	}{
		"exit 0":                        {body: say(out, exit0) + end, want: provider.ExecResult{Exit: 0, Stdout: []byte("hi")}},
		"exit 0 in words":               {body: say(out) + framed(0, "\x30\x00") + end, want: provider.ExecResult{Exit: 0, Stdout: []byte("hi")}},
		"exit 7":                        {body: say(node{"exit_code": 7}) + end, want: provider.ExecResult{Exit: 7}},
		"killed":                        {body: say(node{"exit_code": -9}) + end, want: provider.ExecResult{Exit: -9}},
		"both streams":                  {body: say(out, node{"data": []byte("oh"), "is_stderr": true}, out, exit0) + end, want: provider.ExecResult{Stdout: []byte("hihi"), Stderr: []byte("oh")}},
		"the longest output":            {body: say(full(provider.MaxExecOutput, false), exit0) + end, want: provider.ExecResult{Stdout: bytes.Repeat([]byte("x"), provider.MaxExecOutput)}},
		"a lot of errors":               {body: say(full(100000, true), node{"data": []byte("last"), "is_stderr": true}, exit0) + end, want: provider.ExecResult{Stderr: []byte(strings.Repeat("x", provider.MaxStderr-4) + "last")}},
		"a new field on its way":        {body: say(out) + framed(0, "\x68\x01") + say(exit0) + end, want: provider.ExecResult{Stdout: []byte("hi")}},
		"only a new field":              {body: framed(0, "\x68\x01") + end, code: "no_exit_code", kind: provider.FaultRetryable},
		"only the mark of stderr":       {body: say(node{"is_stderr": true}) + end, code: "no_exit_code", kind: provider.FaultRetryable},
		"no exit":                       {body: say(out) + end, code: "no_exit_code", kind: provider.FaultRetryable},
		"nothing but a good end":        {body: end, code: "no_exit_code", kind: provider.FaultRetryable},
		"two exits":                     {body: say(exit0, exit0) + end, code: "bad_reply", kind: provider.FaultRetryable},
		"output after the exit":         {body: say(exit0, out) + end, code: "bad_reply", kind: provider.FaultRetryable},
		"output with the exit":          {body: say(node{"data": []byte("x"), "exit_code": 3}) + end, code: "bad_reply", kind: provider.FaultRetryable},
		"no trailer":                    {body: say(out, exit0), code: "bad_reply", kind: provider.FaultRetryable},
		"cut after the exit":            {body: say(out, exit0), cut: true, code: "bad_reply", kind: provider.FaultRetryable},
		"cut after the trailer":         {body: say(out, exit0) + end, cut: true, code: "bad_reply", kind: provider.FaultRetryable},
		"a byte more":                   {body: say(out, exit0) + end + "x", code: "bad_reply", kind: provider.FaultRetryable},
		"a broken message":              {body: framed(0, "\x0a\x09x") + end, code: "bad_reply", kind: provider.FaultRetryable},
		"one byte too much":             {body: say(full(provider.MaxExecOutput+1, false), exit0) + end, code: "truncated", kind: provider.FaultTerminal},
		"too much in parts":             {body: say(full(provider.MaxExecOutput, false), node{"data": []byte("x")}, exit0) + end, code: "truncated", kind: provider.FaultTerminal},
		"a flood of errors":             {body: say(loud...) + say(exit0) + end, code: "truncated", kind: provider.FaultTerminal},
		"a flood of messages":           {body: strings.Repeat(framed(0, "\x68\x01"), maxFrames) + say(exit0) + end, code: "truncated", kind: provider.FaultTerminal},
		"a frame above 4 MiB":           {body: say(full(4<<20, true), exit0) + end, code: "bad_reply", kind: provider.FaultRetryable},
		"the machine is gone":           {body: c.refuse(5, hidden, "").body, code: "not_found", kind: provider.FaultGone, effect: provider.EffectRejected},
		"it went in the middle":         {body: say(out) + c.refuse(5, hidden, "").body, code: "not_found", kind: provider.FaultGone},
		"it sleeps":                     {body: c.refuse(9, hidden, "").body, code: "failed_precondition", kind: provider.FaultInactive, effect: provider.EffectRejected},
		"an exit, then a bad end":       {body: say(exit0) + c.refuse(13, hidden, "").body, code: "internal", kind: provider.FaultRetryable},
		"no agent, but after some data": {body: say(out) + c.refuse(14, "cannot connect to VM agent: x", "").body, code: "unavailable", kind: provider.FaultRetryable},
		"unavailable for another cause": {body: c.refuse(14, "we cannot connect to VM agent", "").body, code: "unavailable", kind: provider.FaultRetryable},
		"it sleeps, says the reason":    {body: c.refuse(9, "", unreachable).body, code: unreachable, kind: provider.FaultInactive, effect: provider.EffectRejected},
		"no room, says the reason":      {body: c.refuse(8, "cannot connect to VM agent", unreachable).body, code: unreachable, kind: provider.FaultRateLimited, effect: provider.EffectRejected},
		"a reason that sounds like it":  {body: c.refuse(14, "", unreachable).body, code: unreachable, kind: provider.FaultRetryable},
	} {
		c.over["Exec"] = func(request) *answer { return &answer{body: tt.body, cut: tt.cut} }
		c.forget()
		res, err := a.Exec(t.Context(), ref, command(time.Minute))
		if len(c.calls("Exec")) != 1 {
			t.Errorf("%s: sent %d times", name, len(c.calls("Exec")))
		}
		if tt.code == "" {
			tt.want.Completed = true
			if err != nil || res.Exit != tt.want.Exit || !res.Completed || !bytes.Equal(res.Stdout, tt.want.Stdout) || !bytes.Equal(res.Stderr, tt.want.Stderr) {
				t.Errorf("%s: exit %d, %d and %d bytes, %v", name, res.Exit, len(res.Stdout), len(res.Stderr), err)
			}
			continue
		}
		f := provider.AsFault(err)
		if f == nil || res.Completed || f.Code != tt.code || f.Kind != tt.kind || f.Effect != tt.effect || f.Status == 0 || strings.Contains(f.Error(), hidden) {
			t.Errorf("%s: %+v %+v", name, res.Completed, f)
		}
	}
	c.over["Exec"] = func(request) *answer { return &answer{body: say(exit0) + end} }
	c.forget()
	if _, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: "echo 'ü'\n", Timeout: time.Second}); err != nil {
		t.Error(err)
	}
	_, id, _ := strings.Cut(ref.ID, "/")
	if got := c.calls(); len(got) != 1 || got[0].host != "fra."+simHost || !reflect.DeepEqual(got[0].in, node{"command": "echo 'ü'\n", "vm_id": id}) || len(got[0].pieces) != 0 {
		t.Errorf("sent %+v", got)
	}
	c.forget()
	for name, call := range map[string]func() error{
		"not UTF-8": func() error {
			_, err := a.Exec(t.Context(), ref, provider.Command{CallID: "l", Script: "\xff", Timeout: time.Second})
			return err
		},
		"too late": func() error {
			r := ref
			r.NotAfter = time.Now()
			_, err := a.Exec(t.Context(), r, command(time.Second))
			return err
		},
	} {
		if f := provider.AsFault(call()); f == nil || f.Effect != provider.EffectRejected || len(c.calls()) != 0 {
			t.Errorf("%s: %+v after %d calls", name, f, len(c.calls()))
		}
	}
}

// TestExecIsOnlySentAgainWhenItNeverStarted: any other command could run twice.
func TestExecIsOnlySentAgainWhenItNeverStarted(t *testing.T) {
	const lost = "cannot connect to VM agent: agent at 192.0.2.7:1 did not answer"
	for name, tt := range map[string]struct {
		failures int
		timeout  time.Duration
		wait     time.Duration // of each reply
		late     time.Duration // until NotAfter
		cancel   time.Duration
		sent     int
		took     time.Duration
		code     string
		kind     provider.FaultKind
		effect   provider.FaultEffect
	}{
		"at once":                         {sent: 1, timeout: time.Minute},
		"after one failure":               {failures: 1, sent: 2, timeout: time.Minute, took: time.Second},
		"after two":                       {failures: 2, sent: 3, timeout: time.Minute, took: 4 * time.Second},
		"never":                           {failures: 9, sent: 3, timeout: time.Minute, took: 4 * time.Second, code: unreachable, kind: provider.FaultRetryable, effect: provider.EffectRejected},
		"no time for a third":             {failures: 9, sent: 2, timeout: 3 * time.Second, took: time.Second, code: unreachable, kind: provider.FaultRetryable, effect: provider.EffectRejected},
		"no time for a second":            {failures: 9, sent: 1, timeout: time.Second, code: unreachable, kind: provider.FaultRetryable, effect: provider.EffectRejected},
		"the sandbox expires":             {failures: 9, sent: 1, timeout: time.Minute, late: 500 * time.Millisecond, took: time.Second, code: provider.CodeTooLate, kind: provider.FaultTerminal, effect: provider.EffectRejected},
		"canceled in the pause":           {failures: 9, sent: 1, timeout: time.Minute, cancel: 500 * time.Millisecond, took: 500 * time.Millisecond, kind: provider.FaultCanceled, effect: provider.EffectRejected},
		"a slow command":                  {sent: 1, timeout: 5 * time.Second, wait: time.Hour, took: 5 * time.Second, code: "timed_out", kind: provider.FaultRetryable},
		"canceled while it runs":          {sent: 1, timeout: time.Minute, wait: time.Hour, cancel: 2 * time.Second, took: 2 * time.Second, kind: provider.FaultCanceled},
		"slow failures count for the end": {failures: 9, sent: 2, timeout: 20 * time.Second, wait: 15 * time.Second, took: 20 * time.Second, code: "timed_out", kind: provider.FaultRetryable},
	} {
		c := newCluster(t)
		a := c.adapter(nil)
		_, ref := booted(t, a)
		synctest.Test(t, func(t *testing.T) {
			if _, err := a.Preflight(t.Context()); err != nil {
				t.Fatal(err)
			}
			failures := tt.failures
			c.over["Exec"] = func(request) *answer {
				if failures--; failures >= 0 {
					r := c.refuse(14, lost, "")
					r.wait = tt.wait
					return r
				}
				return &answer{body: framed(0, "") + framed(0x80, goodEnd), wait: tt.wait}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			start := time.Now()
			if tt.cancel > 0 {
				time.AfterFunc(tt.cancel, cancel)
			}
			if tt.late > 0 {
				ref.NotAfter = start.Add(tt.late)
			}
			res, err := a.Exec(ctx, ref, command(tt.timeout))
			if got := len(c.calls("Exec")); got != tt.sent || time.Since(start) != tt.took {
				t.Errorf("%s: sent %d times in %s", name, got, time.Since(start))
			}
			f := provider.AsFault(err)
			if ok := tt.sent > tt.failures && tt.wait == 0; ok != (f == nil) || ok != res.Completed || f != nil && (f.Code != tt.code || f.Kind != tt.kind || f.Effect != tt.effect || strings.Contains(f.Error(), "192.0.2.7")) {
				t.Errorf("%s: %+v %+v", name, res, f)
			}
		})
	}
}

// TestAColdCollectAsksForVariables: burst collect comes without a Preflight. It must not run a
// command in a machine that got somebody's variables, but it must be able to delete it.
func TestAColdCollectAsksForVariables(t *testing.T) {
	c := newCluster(t, "fra", "nyc")
	_, ref := booted(t, c.adapter(nil))
	path := workDir + "/f"
	work := map[string]func(a *Adapter) error{
		"exec": func(a *Adapter) error { _, err := a.Exec(t.Context(), ref, command(time.Second)); return err },
		"put":  func(a *Adapter) error { return a.Put(t.Context(), ref, path, strings.NewReader("x"), 1) },
		"get":  func(a *Adapter) error { _, err := a.Get(t.Context(), ref, path, io.Discard, 1); return err },
	}
	for what, call := range work {
		for name, tt := range map[string]struct {
			vars map[string][]node
			over func(request) *answer
			kind provider.FaultKind
			code string
		}{
			"a variable of the org":  {vars: map[string][]node{testOrg + "/env": {{"name": "A", "value": hidden}}}, kind: provider.FaultConfig, code: "ambient_vars"},
			"a secret of the person": {vars: map[string][]node{"/secret": {{"name": "A"}}}, kind: provider.FaultConfig, code: "ambient_vars"},
			"nobody may look":        {over: func(request) *answer { return c.refuse(7, hidden, "") }, kind: provider.FaultConfig, code: "permission_denied"},
		} {
			c.vars, c.over = tt.vars, map[string]func(request) *answer{}
			if tt.over != nil {
				c.over["ListVars"] = tt.over
			}
			c.forget()
			a := c.adapter(nil)
			if f := provider.AsFault(call(a)); f == nil || f.Kind != tt.kind || f.Code != tt.code || f.Effect != provider.EffectRejected || f.Op != what || strings.Contains(f.Error(), hidden) || len(c.calls("Exec", "FsRead", "FsWrite")) != 0 {
				t.Errorf("%s, %s: %+v", what, name, f)
			}
		}
		c.vars, c.over = nil, map[string]func(request) *answer{}
		c.forget()
		a := c.adapter(nil)
		for range 3 { // the machine has no shell, so each call is refused, but it is sent
			if f := provider.AsFault(call(a)); f == nil || f.Kind != provider.FaultInactive {
				t.Errorf("%s: %+v", what, f)
			}
		}
		if vars, sent := len(c.calls("ListVars")), len(c.calls("Exec", "FsRead", "FsWrite")); vars != 4 || sent != 3 {
			t.Errorf("%s: %d questions about variables for %d calls", what, vars, sent)
		}
		c.forget()
		if _, err := a.Preflight(t.Context()); err != nil {
			t.Error(err)
		}
		if err := call(a); provider.AsFault(err) == nil || len(c.calls("ListVars")) != 4 {
			t.Errorf("%s after a preflight: %d questions, %v", what, len(c.calls("ListVars")), err)
		}
		// A preflight that finds one now takes the old answer back.
		c.vars = map[string][]node{"/env": {{}}}
		_, _ = a.Preflight(t.Context())
		if f := provider.AsFault(call(a)); f == nil || f.Code != "ambient_vars" {
			t.Errorf("%s after a later variable: %+v", what, f)
		}
		// So does one that gets no clear answer.
		for _, broken := range []string{"ListVars", "ListOrgs"} {
			c.vars, c.over = nil, map[string]func(request) *answer{}
			if _, err := a.Preflight(t.Context()); err != nil {
				t.Fatal(err)
			}
			c.over[broken] = func(request) *answer { return c.refuse(7, hidden, "") }
			if _, err := a.Preflight(t.Context()); err == nil {
				t.Fatalf("%s: a preflight without %s passed", what, broken)
			}
			c.over["ListVars"] = func(request) *answer { return c.refuse(7, hidden, "") }
			c.forget()
			if f := provider.AsFault(call(a)); f == nil || f.Code != "permission_denied" || f.Effect != provider.EffectRejected || len(c.calls("ListVars")) == 0 || len(c.calls("Exec", "FsRead", "FsWrite")) != 0 {
				t.Errorf("%s after a recheck without %s: %+v, sent %d calls", what, broken, f, len(c.calls()))
			}
		}
		c.vars, c.over = map[string][]node{"/env": {{}}}, map[string]func(request) *answer{}
	}
	c.forget()
	a := c.adapter(nil)
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Errorf("%+v %v", obs, err)
	}
	if rows, err := rowsOf(t, a); err != nil || len(rows) != 1 {
		t.Errorf("%+v %v", rows, err)
	}
	if obs, err := a.Delete(t.Context(), ref, "k"); err != nil || obs.Phase != provider.PhaseRemoving || len(c.calls("ListVars")) != 0 {
		t.Errorf("%+v %v", obs, err)
	}
}

func TestFiles(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		c := newCluster(t, "fra", "nyc")
		c.guests = true
		wire := c.serve(h2)
		a := c.adapter(func(cfg *Config) { cfg.Transport = wire })
		_, ref := booted(t, a)
		if _, err := a.Inspect(t.Context(), ref); err != nil {
			t.Fatal(err)
		}
		for _, n := range []int{0, 1, 1 << 20, 1<<20 + 1, 5 << 20} {
			c.forget()
			want := bytes.Repeat([]byte("burst!\x00\xff"), n/8+1)[:n]
			path := fmt.Sprintf("%s/dir/f%d", workDir, n)
			if err := a.Put(t.Context(), ref, path, bytes.NewReader(want), int64(n)); err != nil {
				t.Fatalf("h2=%v, put %d: %v", h2, n, err)
			}
			sent := c.calls("FsWrite")
			_, id, _ := strings.Cut(ref.ID, "/")
			head := node{"vm_id": id, "path": []byte(path), "mode": uint64(0o600), "expected_size": uint64(n)}
			if len(sent) != 1 || !reflect.DeepEqual(sent[0].in, head) || len(sent[0].pieces) != (n+pieceMax-1)/pieceMax {
				t.Errorf("h2=%v, put %d: %d requests, first %+v", h2, n, len(sent), sent[0].in)
			}
			for _, p := range sent[0].pieces {
				if data, _ := p["data"].([]byte); len(p) != 1 || len(data) == 0 || len(data) > pieceMax {
					t.Errorf("h2=%v, put %d: a piece of %d bytes with %d fields", h2, n, len(data), len(p))
				}
			}
			var got bytes.Buffer
			if size, err := a.Get(t.Context(), ref, path, &got, int64(n)); err != nil || size != int64(n) || !bytes.Equal(got.Bytes(), want) {
				t.Errorf("h2=%v, get %d: %d bytes, %v", h2, n, size, err)
			}
			if n == 0 {
				continue
			}
			got.Reset()
			if _, err := a.Get(t.Context(), ref, path, &got, int64(n-1)); provider.AsFault(err) == nil || provider.AsFault(err).Code != "too_large" || got.Len() != 0 {
				t.Errorf("h2=%v, get %d over the limit: %v after %d bytes", h2, n, err, got.Len())
			}
		}
		_, err := a.Get(t.Context(), ref, workDir+"/missing", io.Discard, 1)
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultTerminal || f.Code != "not_found" {
			t.Errorf("h2=%v, a missing file is no missing machine: %+v", h2, f)
		}
	}
}

func TestPutWantsTheRightFile(t *testing.T) {
	c := newCluster(t)
	a := c.adapter(nil)
	_, ref := booted(t, a)
	path := workDir + "/f"
	put := func(from io.ReaderAt, size int64) error { return a.Put(t.Context(), ref, path, from, size) }
	entry := func(change func(node)) node {
		n := node{"path": []byte(path), "type": 1, "size": 3}
		change(n)
		return node{"bytes_written": 3, "entry": n}
	}
	for name, tt := range map[string]struct {
		reply node
		over  *answer
		code  string
		kind  provider.FaultKind
	}{
		"good":                  {reply: entry(func(node) {})},
		"fewer bytes":           {reply: node{"bytes_written": 2, "entry": entry(func(node) {})["entry"]}, code: "short_write", kind: provider.FaultRetryable},
		"no entry":              {reply: node{"bytes_written": 3}, code: "bad_reply", kind: provider.FaultRetryable},
		"through a link":        {reply: entry(edit("path", []byte("/etc/passwd"))), code: "bad_reply", kind: provider.FaultRetryable},
		"a link":                {reply: entry(edit("type", 3)), code: "bad_reply", kind: provider.FaultRetryable},
		"another size":          {reply: entry(edit("size", 2)), code: "bad_reply", kind: provider.FaultRetryable},
		"no space":              {over: c.refuse(8, hidden, "no_space"), code: "no_space", kind: provider.FaultTerminal},
		"a directory":           {over: c.refuse(9, hidden, "is_a_directory"), code: "is_a_directory", kind: provider.FaultTerminal},
		"an old agent":          {over: c.refuse(9, hidden, "agent_outdated"), code: "agent_outdated", kind: provider.FaultConfig},
		"the machine sleeps":    {over: c.refuse(9, hidden, ""), code: "failed_precondition", kind: provider.FaultInactive},
		"the machine is gone":   {over: c.refuse(5, hidden, ""), code: "not_found", kind: provider.FaultGone},
		"the reply breaks off":  {over: &answer{body: framed(0, ""), cut: true}, code: "bad_reply", kind: provider.FaultRetryable},
		"the network breaks":    {over: &answer{lost: true}, kind: provider.FaultRetryable},
		"HTTP 404 from a proxy": {over: &answer{status: 404}, kind: provider.FaultRetryable},
	} {
		c.over["FsWrite"] = func(request) *answer {
			if tt.over != nil {
				return tt.over
			}
			return c.good("FsWriteResponse", tt.reply)
		}
		c.forget()
		err := put(strings.NewReader("abc"), 3)
		if f := provider.AsFault(err); tt.kind == 0 && tt.code == "" && err != nil || (tt.kind != 0 || tt.code != "") && (f == nil || f.Kind != tt.kind || f.Code != tt.code || strings.Contains(f.Error(), hidden)) || len(c.calls("FsWrite")) != 1 {
			t.Errorf("%s: %v after %d requests", name, err, len(c.calls("FsWrite")))
		}
	}
	c.forget()
	for name, tt := range map[string]struct {
		from io.ReaderAt
		size int64
	}{"a file that shrank": {strings.NewReader("ab"), 3}, "a negative size": {strings.NewReader("ab"), -1}, "a size that can't be": {strings.NewReader("ab"), 1 << 62}} {
		if f := provider.AsFault(put(tt.from, tt.size)); f == nil || f.Kind != provider.FaultTerminal || len(c.calls("FsWrite")) != 0 {
			t.Errorf("%s: %+v", name, f)
		}
	}
}

func TestGetWantsTheWholeFile(t *testing.T) {
	c := newCluster(t)
	a := c.adapter(nil)
	_, ref := booted(t, a)
	first := func(kind, size int) node {
		return node{"entry": node{"path": []byte("/f"), "type": kind, "size": size}}
	}
	data := func(s string) node { return node{"data": []byte(s)} }
	last := func(n int) node { return node{"eof": true, "bytes_read": n} }
	end := framed(0x80, goodEnd)
	for name, tt := range map[string]struct {
		list  []node
		tail  string
		cut   bool
		code  string
		kind  provider.FaultKind
		wrote string
	}{
		"in parts":                 {list: []node{first(1, 3), data("ab"), data("c"), last(3)}, tail: end, wrote: "abc"},
		"in one message":           {list: []node{{"entry": first(1, 3)["entry"], "data": []byte("abc"), "eof": true, "bytes_read": 3}}, tail: end, wrote: "abc"},
		"empty":                    {list: []node{first(1, 0), last(0)}, tail: end},
		"a directory":              {list: []node{first(2, 0), last(0)}, tail: end, code: "not_a_file", kind: provider.FaultTerminal},
		"a link":                   {list: []node{first(3, 3), data("abc"), last(3)}, tail: end, code: "not_a_file", kind: provider.FaultTerminal},
		"a device":                 {list: []node{first(4, 3), data("abc"), last(3)}, tail: end, code: "not_a_file", kind: provider.FaultTerminal},
		"a type that nobody names": {list: []node{first(0, 3), data("abc"), last(3)}, tail: end, code: "not_a_file", kind: provider.FaultTerminal},
		"over the limit":           {list: []node{first(1, 5), data("abcde"), last(5)}, tail: end, code: "too_large", kind: provider.FaultTerminal},
		"more than it said":        {list: []node{first(1, 3), data("abc"), data("d"), last(4)}, tail: end, code: "bad_reply", kind: provider.FaultRetryable, wrote: "abc"},
		"less than it said":        {list: []node{first(1, 3), data("ab"), last(2)}, tail: end, code: "short_read", kind: provider.FaultRetryable, wrote: "ab"},
		"a wrong count":            {list: []node{first(1, 3), data("abc"), last(2)}, tail: end, code: "short_read", kind: provider.FaultRetryable, wrote: "abc"},
		"a count that hides a gap": {list: []node{first(1, 3), data("ab"), last(3)}, tail: end, code: "short_read", kind: provider.FaultRetryable, wrote: "ab"},
		"no end":                   {list: []node{first(1, 3), data("abc")}, tail: end, code: "short_read", kind: provider.FaultRetryable, wrote: "abc"},
		"two ends":                 {list: []node{first(1, 3), data("abc"), last(3), last(3)}, tail: end, code: "bad_reply", kind: provider.FaultRetryable, wrote: "abc"},
		"bytes after the end":      {list: []node{first(1, 3), data("ab"), last(2), data("c")}, tail: end, code: "bad_reply", kind: provider.FaultRetryable, wrote: "ab"},
		"no name":                  {list: []node{data("abc"), last(3)}, tail: end, code: "bad_reply", kind: provider.FaultRetryable},
		"two names":                {list: []node{first(1, 3), first(1, 3), data("abc"), last(3)}, tail: end, code: "bad_reply", kind: provider.FaultRetryable},
		"nothing":                  {tail: end, code: "short_read", kind: provider.FaultRetryable},
		"no trailer":               {list: []node{first(1, 3), data("abc"), last(3)}, code: "bad_reply", kind: provider.FaultRetryable, wrote: "abc"},
		"cut":                      {list: []node{first(1, 3), data("ab")}, cut: true, code: "bad_reply", kind: provider.FaultRetryable, wrote: "ab"},
		"missing":                  {tail: c.refuse(5, hidden, "not_found").body, code: "not_found", kind: provider.FaultTerminal},
		"no machine":               {tail: c.refuse(5, hidden, "").body, code: "not_found", kind: provider.FaultGone},
		"no permission":            {tail: c.refuse(7, hidden, "permission_denied").body, code: "permission_denied", kind: provider.FaultTerminal},
		"a pipe":                   {tail: c.refuse(3, hidden, "not_a_regular_file").body, code: "not_a_regular_file", kind: provider.FaultTerminal},
		"an error in the middle":   {list: []node{first(1, 3), data("ab")}, tail: c.refuse(13, hidden, "io_error").body, code: "io_error", kind: provider.FaultRetryable, wrote: "ab"},
	} {
		c.over["FsRead"] = func(request) *answer {
			return &answer{body: c.chunks("FsReadChunk", tt.list...) + tt.tail, cut: tt.cut}
		}
		c.forget()
		var got bytes.Buffer
		n, err := a.Get(t.Context(), ref, workDir+"/f", &got, 4)
		f := provider.AsFault(err)
		if (f == nil) != (tt.code == "") || f != nil && (f.Kind != tt.kind || f.Code != tt.code || f.Status == 0 || strings.Contains(f.Error(), hidden)) || got.String() != tt.wrote || n != int64(got.Len()) || len(c.calls("FsRead")) != 1 {
			t.Errorf("%s: %d bytes %q, %v", name, n, got.String(), err)
		}
	}
	c.over["FsRead"] = func(request) *answer {
		return &answer{body: c.chunks("FsReadChunk", first(1, 3), data("abc"), last(3)) + end}
	}
	full := errors.New("disk full")
	if _, err := a.Get(t.Context(), ref, workDir+"/f", brokenDisk{full}, 4); !errors.Is(err, full) || provider.AsFault(err).Kind != provider.FaultTerminal {
		t.Errorf("a disk that is full: %v", err)
	}
	if _, err := a.Get(t.Context(), ref, workDir+"/f", io.Discard, -1); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectRejected {
		t.Errorf("a negative limit: %v", err)
	}
}

type brokenDisk struct{ err error }

func (d brokenDisk) Write([]byte) (int, error) { return 0, d.err }

// zeros is a file of any size that is nowhere in memory.
type zeros struct{ size int64 }

func (z zeros) ReadAt(p []byte, at int64) (int, error) {
	n := min(int64(len(p)), z.size-at)
	clear(p[:n])
	if n < int64(len(p)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

// wireFunc is a cloud that sees the body of a request as it comes.
type wireFunc func(r *http.Request) (*http.Response, error)

func (f wireFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestFilesStayOutOfMemory moves 64 MiB each way.
func TestFilesStayOutOfMemory(t *testing.T) {
	const size, path = 64 << 20, workDir + "/f"
	c := newCluster(t)
	_, ref := booted(t, c.adapter(nil))
	piece := framed(0, string(c.v.encode("FsReadChunk", node{"data": make([]byte, 1<<20)})))
	a := c.adapter(func(cfg *Config) {
		cfg.Transport = wireFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:] {
			case "FsWrite":
				if n, err := io.Copy(io.Discard, r.Body); n != r.ContentLength || err != nil {
					t.Errorf("sent %d of %d bytes: %v", n, r.ContentLength, err)
				}
				a := c.good("FsWriteResponse", node{"bytes_written": size, "entry": node{"path": []byte(path), "type": 1, "size": size}})
				return httpReply(strings.NewReader(a.body), nil), nil
			case "FsRead":
				parts := []io.Reader{strings.NewReader(c.chunks("FsReadChunk", node{"entry": node{"type": 1, "size": size}}))}
				for range size >> 20 {
					parts = append(parts, strings.NewReader(piece))
				}
				parts = append(parts, strings.NewReader(c.chunks("FsReadChunk", node{"eof": true, "bytes_read": size})+framed(0x80, goodEnd)))
				return httpReply(io.MultiReader(parts...), nil), nil
			}
			return c.RoundTrip(r)
		})
	})
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	grown := func(work func()) uint64 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		work()
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	if n := grown(func() {
		if err := a.Put(t.Context(), ref, path, zeros{size}, size); err != nil {
			t.Error(err)
		}
	}); n > 4<<20 {
		t.Errorf("an upload of %d bytes took %d bytes of memory", size, n)
	}
	if n := grown(func() {
		if n, err := a.Get(t.Context(), ref, path, io.Discard, size); err != nil || n != size {
			t.Error(n, err)
		}
	}); n > 4<<20 {
		t.Errorf("a download of %d bytes took %d bytes of memory", size, n)
	}
}

func TestUploadHasItsExactLength(t *testing.T) {
	about := encodeWriteHead("vm_1", "/f", 0)
	for _, size := range []int64{0, 1, 127, 128, pieceMax - 1, pieceMax, pieceMax + 1, 3*pieceMax + 129} {
		for _, read := range []func(io.Reader) io.Reader{func(r io.Reader) io.Reader { return r }, iotest.HalfReader} {
			body, length := newUpload(about, zeros{size}, size)
			raw, err := io.ReadAll(read(body))
			messages, broken := unframe(raw)
			if err != nil || broken != nil || int64(len(raw)) != length || int64(len(messages)) != 1+(size+pieceMax-1)/pieceMax {
				t.Errorf("%d bytes: %d messages in %d bytes, promised %d, %v %v", size, len(messages), len(raw), length, err, broken)
			}
		}
	}
	if err := iotest.TestReader(func() io.Reader { u, _ := newUpload([]byte("ab"), strings.NewReader("cd"), 2); return u }(), slices.Concat([]byte("\x00\x00\x00\x00\x02ab"), []byte("\x00\x00\x00\x00\x04\x2a\x02cd"))); err != nil {
		t.Error(err)
	}
}
