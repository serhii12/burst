package daytona

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// both runs a test with the toolbox on the host of the control plane, and on one of its own.
func both(t *testing.T, run func(t *testing.T, c *providertest.Daytona)) {
	for about, own := range map[string]bool{"shared host": false, "split hosts": true} {
		t.Run(about, func(t *testing.T) {
			t.Parallel()
			run(t, providertest.NewDaytona(t, own))
		})
	}
}

func TestConformance(t *testing.T) {
	both(t, func(t *testing.T, c *providertest.Daytona) {
		c.BootPolls, c.NetPolls, c.DeletePolls, c.ProcessPolls, c.StaleVersion = 4, 1, 2, 1, 1
		a := adapter(t, c, func(c *Config) { c.Domains, c.Size = []string{"Registry.npmjs.org."}, provider.SizeSmall })
		wire := &providertest.FaultyTransport{Before: func(_ int, r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/api-keys/current" || r.Header.Get("Authorization") != "Bearer "+providertest.BadKey {
				t.Errorf("%s %s with a wrong key", r.Method, r.URL.Path)
			}
			return answer(401, `{"code":"UNAUTHORIZED","message":"`+providertest.BadKey+`","source":"DAYTONA_API"}`), nil
		}}
		refused := adapter(t, c, func(c *Config) { c.Key, c.Transport = func() string { return providertest.BadKey }, wire })
		providertest.Conformance(t, providertest.Harness{
			Provider: a, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Sizes: []int{0, 1, 4096, 1 << 20, 8 << 20, 20 << 20},
			Rejected: refused, Sent: wire.Sent, Secret: providertest.BadKey,
		})
		if left := c.Alive(); len(left) != 0 {
			t.Errorf("left %v", left)
		}
		onlyKnownRoutes(t, c)
		credentials(t, c)
	})
}

// onlyKnownRoutes fails for a route that wakes, copies, opens or prolongs a sandbox.
func onlyKnownRoutes(t *testing.T, c *providertest.Daytona) {
	t.Helper()
	for _, r := range c.Requests("", "") {
		parts := strings.Split(strings.Trim(r.Path, "/"), "/")
		for i, p := range parts {
			if strings.HasPrefix(p, "sbx_") || strings.HasPrefix(p, "proc_") || p == providertest.DaytonaOrg {
				parts[i] = "*"
			}
		}
		if route := r.Method + " /" + strings.Join(parts, "/"); !slices.Contains([]string{
			"GET /api-keys/current", "GET /orgs/*/limits", "GET /usage/budget", "POST /sandboxes", "GET /sandboxes/search", "GET /sandboxes/*", "DELETE /sandboxes/*", "GET /sandboxes/*/network-policy", "POST /sandboxes/*/access-token",
			"POST /toolbox/*/processes", "GET /toolbox/*/processes/*", "GET /toolbox/*/processes/*/wait", "GET /toolbox/*/processes/*/logs", "POST /toolbox/*/files/upload", "GET /toolbox/*/files/info", "GET /toolbox/*/files/download",
		}, route) {
			t.Errorf("called %s", route)
		}
	}
}

func credentials(t *testing.T, c *providertest.Daytona) {
	t.Helper()
	for _, r := range c.Requests("", "") {
		sent := r.Header.Values("Authorization")
		if inside := strings.HasPrefix(r.Path, "/toolbox"); len(sent) != 1 || inside != strings.HasPrefix(sent[0], "Bearer minted_") || inside == (sent[0] == "Bearer "+providertest.Key) {
			t.Errorf("%s %s carries another credential", r.Method, r.Path)
		}
	}
}

func TestOnlyKnownRoutes(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	ref := admitted(t, a)
	a.Exec(t.Context(), ref, command("true"))
	a.Delete(t.Context(), ref, "k")
	a.Inspect(t.Context(), ref)
	onlyKnownRoutes(t, c)
}

func TestKeyNeverOnToolboxPath(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	credentials(t, c)
	before := len(c.Requests("", ""))
	_, err := a.ask(t.Context(), a.bound.Load(), "exec", request("GET", "/toolbox/"+ref.ID+"/processes"), 200, replyMax)
	same(t, "the key on a path of the toolbox", provider.AsFault(err), provider.FaultTerminal, sure, "")
	if n := len(c.Requests("", "")); n != before {
		t.Errorf("%d requests left", n-before)
	}
}

func TestTokenNeverOnControlPath(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	begun, err := a.begin(t.Context(), "exec", ref)
	if err != nil {
		t.Fatal(err)
	}
	g, err := begun.guest(t.Context(), time.Time{}, false)
	if err != nil {
		t.Fatal(err)
	}
	before := len(c.Requests("", ""))
	for _, path := range []string{"/sandboxes/" + ref.ID, "/../../sandboxes/" + ref.ID, "/git/clone", "/env", "/files", "/sessions", ""} {
		_, err := g.ask(t.Context(), "exec", request("GET", path), 200, replyMax)
		same(t, "ask "+path, provider.AsFault(err), provider.FaultTerminal, sure, "")
		_, err = g.stream(t.Context(), "exec", request("GET", path))
		same(t, "stream "+path, provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
	if n := len(c.Requests("", "")); n != before {
		t.Errorf("%d requests left", n-before)
	}
}

// TestToolboxURLPin: the URL comes from a reply, and it would get a token and the source tree.
func TestToolboxURLPin(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, func(c *Config) { c.ToolboxURL = "" })
	ref, s := started(t, a)
	for _, url := range []string{
		"http://api.daytona.com/toolbox", "https://evil.daytona.com/toolbox", "https://api.daytona.com.evil.example/toolbox", "https://evil.example/toolbox", "https://api.daytona.com:443/toolbox", "https://api.daytona.com:8443/toolbox",
		"https://u:p@api.daytona.com/toolbox", "https://api.daytona.com@evil.example/toolbox", "https://api.daytona.com/toolbox?", "https://api.daytona.com/toolbox#", "https://api.daytona.com/toolbox?a=b", "https://api.daytona.com/toolbox/",
		"https://api.daytona.com/toolbox/../sandboxes", "https://api.daytona.com/toolbox/..", "https://api.daytona.com./toolbox", `https://api.daytona.com\toolbox`, "https://api.daytona.com/toolbox\n", " https://api.daytona.com/toolbox",
		"https://127.0.0.1/toolbox", "https://[::1]/toolbox", "https://api.daytona.com/", "https://api.daytona.com", "//api.daytona.com/toolbox", "HTTPS://API.DAYTONA.COM/toolbox", "https://api.daytona.com/%74oolbox", "https:api.daytona.com/toolbox",
	} {
		c.Detail = func(s map[string]any) { s["toolbox_proxy_url"] = url }
		t.Logf("%q", url)
		flawed(t, a, ref, s.Owner, provider.FaultIsolation, "bad_toolbox_url")
	}
	if n := len(c.Requests("", "/toolbox")) + len(c.Requests("", "/access-token")); n != 0 {
		t.Errorf("%d requests to a toolbox that nobody knows", n)
	}
	c.Detail = func(s map[string]any) { s["toolbox_proxy_url"] = "https://api.daytona.com/toolbox" }
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Errorf("the one of Daytona: %+v %v", obs, err)
	}
	c.Detail = func(s map[string]any) { s["toolbox_proxy_url"] = nil }
	if obs, err := adapter(t, c, nil).Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhasePending || obs.Reason != "toolbox_pending" {
		t.Errorf("none yet: %+v %v", obs, err)
	}
}

func TestWiderTokenIsRefused(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	in := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(time.RFC3339) }
	for about, tt := range map[string]struct {
		change func(map[string]any)
		code   string
	}{
		"one operation more":  {func(m map[string]any) { m["operations"] = []string{"toolbox:exec", "toolbox:fs", "sandbox:delete"} }, "wider_token"},
		"the whole toolbox":   {func(m map[string]any) { m["operations"] = []string{"toolbox"} }, "wider_token"},
		"one operation twice": {func(m map[string]any) { m["operations"] = []string{"toolbox:exec", "toolbox:exec"} }, "wider_token"},
		"one operation less":  {func(m map[string]any) { m["operations"] = []string{"toolbox:fs"} }, "wider_token"},
		"no operations":       {func(m map[string]any) { delete(m, "operations") }, "wider_token"},
		"all ports":           {func(m map[string]any) { m["ports"] = nil }, "wider_token"},
		"no word about ports": {func(m map[string]any) { delete(m, "ports") }, "wider_token"},
		"one port":            {func(m map[string]any) { m["ports"] = []int{3000} }, "wider_token"},
		"another kind":        {func(m map[string]any) { m["token_type"] = "Basic" }, "bad_token"},
		"no kind":             {func(m map[string]any) { delete(m, "token_type") }, "bad_token"},
		"no token":            {func(m map[string]any) { m["access_token"] = "" }, "bad_token"},
		"two lines":           {func(m map[string]any) { m["access_token"] = "minted_x\r\nX-Evil: 1" }, "bad_token"},
		"a huge token":        {func(m map[string]any) { m["access_token"] = strings.Repeat("x", maxToken+1) }, "bad_token"},
		"no expiry":           {func(m map[string]any) { delete(m, "expires_at") }, "bad_token"},
		"expired":             {func(m map[string]any) { m["expires_at"] = in(-time.Second) }, "bad_token_expiry"},
		"a day":               {func(m map[string]any) { m["expires_at"] = in(24 * time.Hour) }, "bad_token_expiry"},
		"fifty seconds more":  {func(m map[string]any) { m["expires_at"] = in(350 * time.Second) }, "bad_token_expiry"},
		"three seconds more":  {func(m map[string]any) { m["expires_at"] = in(303 * time.Second) }, "bad_token_expiry"},
		"an odd date":         {func(m map[string]any) { m["expires_at"] = strings.Replace(in(time.Minute), "Z", "+24:00", 1) }, "bad_token"},
		"the project key":     {func(m map[string]any) { m["access_token"] = providertest.Key }, "key_as_token"},
	} {
		c.Minted = tt.change
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, about, provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, tt.code)
		if err == nil || strings.Contains(err.Error(), "minted_") || strings.Contains(err.Error(), providertest.Key) {
			t.Errorf("%s: %v", about, err)
		}
	}
	// A token for a shorter time than five minutes was asked for.
	c.Minted = func(m map[string]any) { m["expires_at"] = in(200 * time.Second) }
	short := ref
	short.NotAfter = time.Now().Add(90 * time.Second)
	_, err := a.Exec(t.Context(), short, command("true"))
	same(t, "longer than asked", provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "bad_token_expiry")
	c.Minted = nil
	// The cloud has made a token, whatever its reply looks like.
	const token = `{"access_token":"minted_1","token_type":"Bearer","expires_at":"2027-01-01T10:00:00Z","operations":["toolbox:exec","toolbox:fs"],"ports":[]`
	for _, body := range []string{token + `,"ports":null}`, token + `,"Ports":[]}`, token, token + `,"x":"\ud800"}`, `[]`, `null`, `"x"`, `<html>`, ``} {
		says(c, "/access-token", 201, body)
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, body, provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "bad_token")
	}
	c.Hook = nil
	if n := len(c.Requests("", "/toolbox")); n != 0 {
		t.Errorf("%d requests with a token that is refused", n)
	}
	c.Minted = nil
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Error(err)
	}
	all := c.Requests("POST", "/access-token")
	if body := string(all[len(all)-1].Body); body != `{"operations":["toolbox:exec","toolbox:fs"],"ports":[],"ttl_seconds":300}` {
		t.Errorf("asks for %s", body)
	}
}

// TestAMadeTokenIsNoRefusal: whatever cuts the reply off, Daytona has made the token.
func TestAMadeTokenIsNoRefusal(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for about, broken := range map[string]error{"half a text": io.ErrUnexpectedEOF, "no time left": context.DeadlineExceeded, "a lost line": errors.New("connection reset")} {
		a := adapter(t, c, func(cfg *Config) { cfg.Transport = torn(c.Transport, "/access-token", broken) })
		ref, before := admitted(t, a), len(c.Requests("POST", "/access-token"))
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, about, provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "bad_token")
		if n := len(c.Requests("POST", "/access-token")) - before; n != 1 || provider.AsFault(err).Status != 201 {
			t.Errorf("%s: %d tokens, %v", about, n, err)
		}
	}
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if !strings.HasSuffix(r.URL.Path, "/access-token") {
			return false
		}
		w.Header().Set("Content-Length", "500")
		w.WriteHeader(201)
		io.WriteString(w, `{"access_token":"minted_1","token_type":"Bea`)
		return true
	}
	_, err := a.Exec(t.Context(), ref, command("true"))
	same(t, "a server that stops in the middle", provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "bad_token")
	for about, body := range map[string]string{"too long": `{"x":"` + strings.Repeat("x", replyMax) + `"}`, "no JSON": `{"access_token"`, "a name twice": `{"access_token":"minted_1","access_token":"minted_2"}`} {
		says(c, "/access-token", 201, body)
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, about, provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "bad_token")
	}
	if n := len(c.Requests("", "/toolbox")); n != 0 {
		t.Errorf("%d requests to the toolbox", n)
	}
}

func TestCreateTokenIsNeverRead(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	for _, r := range c.Requests("", "") {
		if strings.Contains(fmt.Sprint(r.Header, r.Query, string(r.Body)), "broad_") {
			t.Errorf("%s %s has the token of the create", r.Method, r.Path)
		}
	}
	if n := len(c.Requests("POST", "/access-token")); n != 1 {
		t.Errorf("%d tokens of its own", n)
	}
}

// TestColdCollectBlockedAfterIsolationFault: the engine goes on with a proven owner, also next to a fault.
// So a new process may ask for a command without any sandbox that was ever found ready.
func TestColdCollectBlockedAfterIsolationFault(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	ref, s := started(t, adapter(t, c, nil))
	ref.WorkDir = "/work/burst"
	calls := func(a *Adapter) map[string]error {
		_, exec := a.Exec(t.Context(), ref, command("true"))
		_, get := a.Get(t.Context(), ref, "/work/burst/a", &bytes.Buffer{}, 1)
		return map[string]error{"exec": exec, "put": a.Put(t.Context(), ref, "/work/burst/a", strings.NewReader("x"), 1), "get": get}
	}
	blocked := func(about string, a *Adapter) {
		t.Helper()
		for op, err := range calls(a) {
			same(t, about+", "+op, provider.AsFault(err), provider.FaultIsolation, sure, "not_admitted")
		}
	}
	blocked("without a look", adapter(t, c, nil))
	a := adapter(t, c, nil)
	c.PolicyStatus = "failed"
	obs, err := a.Inspect(t.Context(), ref)
	same(t, "the look", provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "policy_failed")
	if obs.Owner != s.Owner {
		t.Errorf("nobody could delete it: %+v", obs)
	}
	blocked("after a failed look", a)
	c.PolicyStatus = "pending"
	a.Inspect(t.Context(), ref)
	blocked("while the policy is pending", a)

	// A sandbox that was fine loses its admission with the next bad look.
	c.PolicyStatus = ""
	if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
		t.Fatalf("%+v %v", obs, err)
	}
	c.PolicyStatus = "failed"
	a.Inspect(t.Context(), ref)
	blocked("after a second look", a)
	if n := len(c.Requests("", "/toolbox")) + len(c.Requests("", "/access-token")); n != 0 {
		t.Errorf("%d requests for a sandbox that is not isolated", n)
	}
	for op, err := range calls(adapter(t, c, func(c *Config) { c.ReaperOnly = true })) {
		same(t, "a reaper, "+op, provider.AsFault(err), provider.FaultConfig, sure, "")
	}
}

// TestAnEvictionStopsWhatIsUnderWay: another look finds a flaw while the token is being made. A good look
// after that one doesn't bring the call back, because nobody knows what happened in between.
func TestAnEvictionStopsWhatIsUnderWay(t *testing.T) {
	for about, tt := range map[string]struct {
		at         string
		warm, anew bool
	}{
		"during the token": {"/access-token", false, false}, "during the policy": {"/network-policy", false, false}, "a token that is there": {"/network-policy", true, false}, "admitted anew": {"/access-token", false, true},
	} {
		t.Run(about, func(t *testing.T) {
			c := providertest.NewDaytona(t, false)
			var a *Adapter
			var ref provider.Ref
			armed := false
			a = adapter(t, c, func(cfg *Config) {
				cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(_ int, r *http.Request) error {
					if !armed || !strings.HasSuffix(r.URL.Path, tt.at) {
						return nil
					}
					armed, c.PolicyStatus = false, "failed"
					_, err := a.Inspect(t.Context(), ref)
					same(t, "the other look", provider.AsFault(err), provider.FaultIsolation, provider.EffectAccepted, "policy_failed")
					if c.PolicyStatus = ""; tt.anew {
						if obs, err := a.Inspect(t.Context(), ref); err != nil || obs.Phase != provider.PhaseReady {
							t.Errorf("%+v %v", obs, err)
						}
					}
					return nil
				}}
			})
			ref = admitted(t, a)
			if tt.warm {
				if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
					t.Fatal(err)
				}
			}
			before := len(c.Requests("", "/toolbox"))
			armed = true
			var err error
			if tt.warm { // only an upload reads the policy for a token that is still good
				err = a.Put(t.Context(), ref, "/work/burst/a", strings.NewReader("x"), 1)
			} else {
				_, err = a.Exec(t.Context(), ref, command("true"))
			}
			same(t, about, provider.AsFault(err), provider.FaultIsolation, sure, "approval_revoked")
			if n := len(c.Requests("", "/toolbox")) - before; n != 0 || armed {
				t.Errorf("%d requests to the toolbox", n)
			}
			_, err = a.Exec(t.Context(), ref, command("true"))
			if tt.anew != (err == nil) {
				t.Errorf("the next command: %v", err)
			}
		})
	}
}

// TestThePolicyIsReadAgain: before each token and before each upload.
func TestThePolicyIsReadAgain(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	looks := func() int { return len(c.Requests("GET", "/network-policy")) }
	put := func() error { return a.Put(t.Context(), ref, "/work/burst/a", strings.NewReader("x"), 1) }
	ref.WorkDir = "/work/burst"
	c.PolicyApplied = func(p map[string]any) { p["applied_revision"] = 1 }
	_, err := a.Exec(t.Context(), ref, command("true"))
	same(t, "before the token", provider.AsFault(err), provider.FaultIsolation, sure, "egress_mismatch")
	c.PolicyApplied = nil

	ref = admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	before := looks()
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil || looks() != before {
		t.Errorf("%v, %d looks for a token that is still good", err, looks()-before)
	}
	c.PolicyStatus = "pending"
	same(t, "an upload while the policy changes", provider.AsFault(put()), provider.FaultRetryable, sure, "policy_pending")
	c.PolicyStatus = "failed"
	same(t, "an upload after it failed", provider.AsFault(put()), provider.FaultIsolation, sure, "policy_failed")
	_, err = a.Exec(t.Context(), ref, command("true"))
	same(t, "a command after that", provider.AsFault(err), provider.FaultIsolation, sure, "not_admitted")
	if n := len(c.Requests("POST", "/files/upload")); n != 0 || looks() != before+2 {
		t.Errorf("%d uploads, %d looks", n, looks()-before)
	}
}

func TestLostExecIsUncertainAndSentOnce(t *testing.T) {
	both(t, func(t *testing.T, c *providertest.Daytona) {
		cut := "POST"
		a := adapter(t, c, func(cfg *Config) {
			cfg.Transport = &providertest.FaultyTransport{Base: c.Transport, After: func(_ int, r *http.Request) error {
				if r.Method == cut && strings.Contains(r.URL.Path, "/processes") {
					return io.ErrUnexpectedEOF
				}
				return nil
			}}
		})
		ref := admitted(t, a)
		res, err := a.Exec(t.Context(), ref, command("echo x"))
		same(t, "a lost reply", provider.AsFault(err), provider.FaultRetryable, unsure, "")
		if n := len(c.Requests("POST", "/processes")); n != 1 || res.Completed || len(c.Requests("GET", "/processes")) != 0 {
			t.Errorf("%d commands, %+v", n, res)
		}
		cut, c.ProcessPolls = "GET", 1
		_, err = a.Exec(t.Context(), ref, command("echo x"))
		same(t, "a lost look", provider.AsFault(err), provider.FaultRetryable, unsure, "")
		if n := len(c.Requests("POST", "/processes")); n != 2 {
			t.Errorf("%d commands", n)
		}
	})
}

func TestTheProxySaysWhatTheSandboxDoes(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	// The token dies early. The next call makes a new one.
	c.Revoke()
	_, err := a.Exec(t.Context(), ref, command("true"))
	same(t, "a dead token", provider.AsFault(err), provider.FaultRetryable, sure, "token_refused")
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil || len(c.Requests("POST", "/access-token")) != 2 {
		t.Errorf("%v after %d tokens", err, len(c.Requests("POST", "/access-token")))
	}
	// A route of the toolbox is not there, but the sandbox runs.
	says(c, "/processes", 404, envelope("NOT_FOUND", "DAYTONA_API"))
	_, err = a.Exec(t.Context(), ref, command("true"))
	same(t, "a 404 of a sandbox that runs", provider.AsFault(err), provider.FaultRetryable, unsure, "unproven_404")
	c.Hook = nil
	for _, status := range []string{"stopped", "deleting"} {
		ref := admitted(t, a)
		if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
			t.Fatal(err)
		}
		c.SetState(ref.ID, status)
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, status, provider.AsFault(err), provider.FaultInactive, unsure, "sandbox_not_running")
	}
	// Somebody deletes it in the dashboard, before the first token and after it.
	for _, warm := range []bool{true, false} {
		ref := admitted(t, a)
		want := unsure
		if warm {
			if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
				t.Fatal(err)
			}
		} else {
			want = sure
		}
		if _, err := adapter(t, c, nil).Delete(t.Context(), ref, "k"); err != nil {
			t.Fatal(err)
		}
		if _, err := adapter(t, c, nil).Inspect(t.Context(), ref); err != nil {
			t.Fatal(err)
		}
		_, err := a.Exec(t.Context(), ref, command("true"))
		same(t, fmt.Sprintf("deleted, warm %v", warm), provider.AsFault(err), provider.FaultInactive, want, "sandbox_ended")
	}
}

// TestARefusedTokenIsForgotten: the status alone says it, also next to a text that nobody can read.
func TestARefusedTokenIsForgotten(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	tokens := func() int { return len(c.Requests("POST", "/access-token")) }
	for _, status := range []int{401, 403} {
		for _, body := range []string{`{}`, `<html>`, ``, `{"code":"A","code":"B"}`, envelope("UNAUTHORIZED", "SOMEBODY"), envelope("FORBIDDEN", "DAYTONA_PROXY")} {
			for op, call := range map[string]func() error{
				"/processes":      func() error { _, err := a.Exec(t.Context(), ref, command("true")); return err },
				"/files/download": func() error { _, err := a.Get(t.Context(), ref, "/work/burst/a", &bytes.Buffer{}, 1); return err },
			} {
				before := tokens()
				says(c, op, status, body)
				if err := call(); err == nil || tokens() != before {
					t.Errorf("%s, HTTP %d %s: %v", op, status, body, err)
				}
				c.Hook = nil
				if _, err := a.Exec(t.Context(), ref, command("true")); err != nil || tokens() != before+1 {
					t.Errorf("after %s, HTTP %d %s: %v, %d tokens, want a new one", op, status, body, err, tokens()-before)
				}
			}
		}
	}
}

func TestExecRefusesBadCommands(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	before := len(c.Requests("", ""))
	for _, script := range []string{"", "echo \xff", "a\x00b", strings.Repeat("x", provider.MaxCommandBytes+1)} {
		_, err := a.Exec(t.Context(), ref, command(script))
		same(t, fmt.Sprintf("%.10q", script), provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
	late := ref
	late.NotAfter = time.Now().Add(-time.Second)
	_, err := a.Exec(t.Context(), late, command("true"))
	same(t, "too late", provider.AsFault(err), provider.FaultTerminal, sure, provider.CodeTooLate)
	if n := len(c.Requests("", "")); n != before {
		t.Errorf("%d requests", n-before)
	}
}

// TestTruncatedLogIsAFault: a part of an output must never pass for all of it.
func TestTruncatedLogIsAFault(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	refused := func(about, code string, kind provider.FaultKind) {
		t.Helper()
		res, err := a.Exec(t.Context(), ref, command("echo one; echo two >&2"))
		same(t, about, provider.AsFault(err), kind, unsure, code)
		if res.Completed || len(res.Stdout) != 0 || err != nil && provider.AsFault(err).Outage() {
			t.Errorf("%s: %+v %v", about, res, err)
		}
	}
	for about, change := range map[string]func(map[string]any){
		"a process that lost its head": func(p map[string]any) { p["truncatedHead"] = true },
	} {
		c.Finished = change
		refused(about, "truncated", provider.FaultTerminal)
	}
	for about, change := range map[string]func(map[string]any){
		"no word about the head": func(p map[string]any) { delete(p, "truncatedHead") },
		"another tag":            func(p map[string]any) { p["tag"] = "l-2" },
		"no tag":                 func(p map[string]any) { delete(p, "tag") },
		"no ID":                  func(p map[string]any) { p["id"] = "" },
		"a path as ID":           func(p map[string]any) { p["id"] = "../x" },
		"no kind":                func(p map[string]any) { delete(p, "kind") },
		"no directory":           func(p map[string]any) { delete(p, "cwd") },
		"no stdin":               func(p map[string]any) { delete(p, "stdin") },
		"no word about the logs": func(p map[string]any) { delete(p, "keepLogs") },
		"no birthday":            func(p map[string]any) { delete(p, "createdAt") },
		"a number as kind":       func(p map[string]any) { p["kind"] = 1 },
		"a null as directory":    func(p map[string]any) { p["cwd"] = nil },
		"logs that are none":     func(p map[string]any) { p["logs"] = false },
		"a list of logs":         func(p map[string]any) { p["logs"] = []any{} },
	} {
		c.Finished = change
		refused(about, "wrong_process", provider.FaultTerminal)
	}
	c.Finished = nil
	frame := func(channel, data string) map[string]any {
		return map[string]any{"cursor": "c1", "channel": channel, "timestamp": 1, "data": data}
	}
	for about, tt := range map[string]struct {
		change func(map[string]any)
		code   string
	}{
		"a page that lost its head": {func(p map[string]any) { p["truncatedHead"] = true }, "truncated"},
		"too much": {func(p map[string]any) {
			p["frames"] = []any{frame("stdout", base64.StdEncoding.EncodeToString(make([]byte, provider.MaxExecOutput+1)))}
		}, "truncated"},
		"a new channel":        {func(p map[string]any) { p["frames"] = []any{frame("pty", "")} }, "bad_log"},
		"no base64":            {func(p map[string]any) { p["frames"] = []any{frame("stdout", "a b")} }, "bad_log"},
		"a line in it":         {func(p map[string]any) { p["frames"] = []any{frame("stdout", "YQ==\n")} }, "bad_log"},
		"loose bits":           {func(p map[string]any) { p["frames"] = []any{frame("stdout", "YR==")} }, "bad_log"},
		"no padding":           {func(p map[string]any) { p["frames"] = []any{frame("stdout", "YQ")} }, "bad_log"},
		"a frame without data": {func(p map[string]any) { p["frames"] = []any{map[string]any{"cursor": "c1", "channel": "stdout"}} }, "bad_log"},
		"a frame without time": {func(p map[string]any) {
			p["frames"] = []any{map[string]any{"cursor": "c1", "channel": "stdout", "data": "YQ=="}}
		}, "bad_log"},
		"a date as time": {func(p map[string]any) {
			p["frames"] = []any{map[string]any{"cursor": "c1", "channel": "stdout", "data": "YQ==", "timestamp": "2027-01-01T10:00:00Z"}}
		}, "bad_log"},
		"a frame without place": {func(p map[string]any) {
			p["frames"] = []any{map[string]any{"cursor": "", "channel": "stdout", "data": "YQ==", "timestamp": 1}}
		}, "bad_log"},
		"a frame twice": {func(p map[string]any) { p["frames"] = []any{frame("stdout", "YQ=="), frame("stdout", "YQ==")} }, "bad_log"},
		"a null":        {func(p map[string]any) { p["frames"] = nil }, "bad_log"},
		"no end":        {func(p map[string]any) { delete(p, "eof") }, "bad_log"},
		"no next":       {func(p map[string]any) { p["nextCursor"], p["eof"] = "", false }, "bad_log"},
		"a circle":      {func(p map[string]any) { p["nextCursor"], p["eof"] = "same", false }, "bad_log"},
	} {
		c.LogPage = tt.change
		refused(about, tt.code, provider.FaultTerminal)
	}
	// The second page brings a frame of the first one, or leads back into it.
	c.FrameSize, c.FramesPerPage = 1, 2
	for about, change := range map[string]func(p, frame map[string]any){
		"an old frame":  func(_, f map[string]any) { f["cursor"] = "c1" },
		"the way back":  func(p, _ map[string]any) { p["nextCursor"] = "c1" },
		"no way on":     func(p, _ map[string]any) { p["nextCursor"] = "c2" },
		"back, and out": func(p, _ map[string]any) { p["nextCursor"], p["eof"] = "c2", true },
	} {
		pages := 0
		c.LogPage = func(p map[string]any) {
			if pages++; pages != 2 {
				return
			}
			raw, _ := json.Marshal(p["frames"])
			var frames []map[string]any
			if err := json.Unmarshal(raw, &frames); err != nil || len(frames) == 0 {
				t.Errorf("no frames: %v", err)
				return
			}
			change(p, frames[0])
			p["frames"] = frames
		}
		refused(about, "bad_log", provider.FaultTerminal)
	}
	c.LogPage, c.ProcessPolls = nil, 1
	// A process that is asked about can bring its log along, and then that is checked too.
	polled := func(logs any) func(map[string]any) {
		return func(p map[string]any) {
			if _, launched := p["logs"]; !launched {
				p["logs"] = logs
			}
		}
	}
	log := func(frames ...any) map[string]any {
		return map[string]any{"frames": frames, "nextCursor": "c1", "truncatedHead": false, "eof": true}
	}
	cut := log(frame("stdout", "YQ=="))
	cut["truncatedHead"] = true
	for about, tt := range map[string]struct {
		logs any
		code string
	}{
		"polled, a frame without time":    {log(map[string]any{"cursor": "c1", "channel": "stdout", "data": "YQ=="}), "bad_log"},
		"polled, an empty log":            {map[string]any{}, "bad_log"},
		"polled, a log without its head":  {cut, "truncated"},
		"polled, a log without an end":    {map[string]any{"frames": []any{}, "nextCursor": "", "truncatedHead": false}, "bad_log"},
		"polled, no frames":               {map[string]any{"frames": nil, "nextCursor": "", "truncatedHead": false, "eof": true}, "bad_log"},
		"polled, a null as frame":         {log(nil), "bad_log"},
		"polled, a frame that is no text": {log(frame("stdout", "a b")), "bad_log"},
		"polled, a list of logs":          {[]any{}, "wrong_process"},
	} {
		c.Finished = polled(tt.logs)
		refused(about, tt.code, provider.FaultTerminal)
	}
	for about, logs := range map[string]any{"a null": nil, "a whole log": log(frame("stdout", "b25lCg=="))} {
		c.Finished = polled(logs)
		if res, err := a.Exec(t.Context(), ref, command("echo one")); err != nil || !res.Completed || string(res.Stdout) != "one\n" {
			t.Errorf("polled, %s: %+v %v", about, res, err)
		}
	}
	c.Finished, c.ProcessPolls = nil, 0
	providertest.RefusesLongOutput(t, a, ref, func(stdout string) {
		c.LogPage = func(p map[string]any) {
			p["frames"] = []any{frame("stdout", base64.StdEncoding.EncodeToString([]byte(stdout)))}
		}
	})
}

func TestOutputIsWhole(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.FrameSize, c.FramesPerPage = 7, 3
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	res, err := a.Exec(t.Context(), ref, command(`printf 'a\000b\303\251\r\n%.0s' 1 2 3 4 5 6 7 8 9; printf '\377err' >&2; exit 3`))
	if err != nil || !res.Completed || res.Exit != 3 || string(res.Stdout) != strings.Repeat("a\x00bé\r\n", 9) || string(res.Stderr) != "\xfferr" {
		t.Errorf("%+v %v", res, err)
	}
	c.FrameSize, c.FramesPerPage = 1000, 5
	if res, err = a.Exec(t.Context(), ref, command("head -c 30000 /dev/zero | tr '\\0' e >&2; echo END >&2")); err != nil || len(res.Stderr) != provider.MaxStderr || !bytes.HasSuffix(res.Stderr, []byte("eEND\n")) {
		t.Errorf("%d bytes of stderr, %v", len(res.Stderr), err)
	}
	c.LogPage = func(p map[string]any) {
		p["frames"], p["nextCursor"] = []any{map[string]any{"cursor": "s", "channel": "setup", "timestamp": 1, "data": "aGVsbG8="}}, "s"
	}
	if res, err = a.Exec(t.Context(), ref, command("true")); err != nil || len(res.Stdout) != 0 {
		t.Errorf("words of the setup: %+v %v", res, err)
	}
}

// TestStderrKeepsNoFrame: only the end of stderr is wanted, and a slice of a frame would hold all of it.
func TestStderrKeepsNoFrame(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	stderr := func(data string) map[string]any {
		return map[string]any{"channel": "stderr", "timestamp": 1, "data": base64.StdEncoding.EncodeToString([]byte(data))}
	}
	large := strings.Repeat("e", 11<<20) + "END"
	many := []any{}
	for i := range 100 {
		f := stderr(strings.Repeat(string(rune('a'+i%26)), 1000))
		f["cursor"] = fmt.Sprintf("m%d", i)
		many = append(many, f)
	}
	one := stderr(large)
	one["cursor"] = "m"
	for about, tt := range map[string]struct {
		frames []any
		end    string
	}{"one large frame": {[]any{one}, "eEND"}, "a large one, then small ones": {append([]any{one}, many...), strings.Repeat("v", 1000)}, "small ones": {many, strings.Repeat("v", 1000)}} {
		c.LogPage = func(p map[string]any) { p["frames"], p["nextCursor"] = tt.frames, "end" }
		res, err := a.Exec(t.Context(), ref, command("true"))
		if err != nil || len(res.Stderr) != provider.MaxStderr || !bytes.HasSuffix(res.Stderr, []byte(tt.end)) {
			t.Errorf("%s: %d bytes, %v", about, len(res.Stderr), err)
		}
		if n := cap(res.Stderr); n > 4*provider.MaxStderr {
			t.Errorf("%s: room for %d bytes", about, n)
		}
		heap := func() int64 {
			var m runtime.MemStats
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&m)
			return int64(m.HeapAlloc)
		}
		with := heap()
		runtime.KeepAlive(res.Stderr)
		res = provider.ExecResult{}
		if held := with - heap(); held > 1<<20 {
			t.Errorf("%s: %d bytes of stderr hold %d", about, provider.MaxStderr, held)
		}
	}
}

func TestUploadsAreChecked(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	guest := provider.Ref{ID: ref.ID, WorkDir: strings.TrimSpace(home(t, a, ref)) + "/burst"}
	path := guest.WorkDir + `/a "b" ü&=?#%.txt`
	put := func(r io.ReaderAt, size int64) error { return a.Put(t.Context(), guest, path, r, size) }
	if err := put(strings.NewReader("hello"), 5); err != nil {
		t.Fatal(err)
	}
	sent := c.Requests("POST", "/files/upload")[0]
	if body := string(sent.Body); !strings.Contains(body, `name="file"; filename="payload"`) || strings.Contains(body, "ü") || !strings.Contains(body, "\r\n\r\nhello\r\n--") || sent.Header.Get("Content-Length") != fmt.Sprint(len(body)) || sent.Query.Get("atomic") != "true" {
		t.Errorf("sent %q, length %s", body, sent.Header.Get("Content-Length"))
	}
	var got bytes.Buffer
	if n, err := a.Get(t.Context(), guest, path, &got, 5); err != nil || n != 5 || got.String() != "hello" {
		t.Errorf("%q %v", got.String(), err)
	}
	const owner = `"name":"a","mode":"-rw-r--r--","modTime":"t","modifiedAt":"t","owner":"1000","group":"1000","permissions":"0644"`
	info := func(path, more string) string { return fmt.Sprintf(`{%s,"path":%q%s}`, owner, path, more) }
	says(c, "/files/info", 200, info(path, `,"isDir":false,"size":5`))
	if err := put(strings.NewReader("hello"), 5); err != nil {
		t.Errorf("a whole reply: %v", err)
	}
	for field := range strings.SplitSeq(owner, ",") {
		name, _, _ := strings.Cut(field, ":")
		for _, now := range []string{`"x":"y"`, name + `:null`, name + `:1`} {
			says(c, "/files/info", 200, strings.Replace(info(path, `,"isDir":false,"size":5`), field, now, 1))
			same(t, now+" for "+field, provider.AsFault(put(strings.NewReader("hello"), 5)), provider.FaultRetryable, unsure, "wrong_file")
		}
	}
	for about, body := range map[string]string{
		"another size": info(path, `,"isDir":false,"size":4`), "another path": info(path+"x", `,"isDir":false,"size":5`), "a directory": info(path, `,"isDir":true,"size":5`),
		"no size": info(path, `,"isDir":false`), "no kind": info(path, `,"size":5`),
	} {
		says(c, "/files/info", 200, body)
		same(t, about, provider.AsFault(put(strings.NewReader("hello"), 5)), provider.FaultRetryable, unsure, "wrong_file")
	}
	says(c, "/files/info", 404, envelope("FILE_NOT_FOUND", "DAYTONA_DAEMON"))
	same(t, "no file", provider.AsFault(put(strings.NewReader("hello"), 5)), provider.FaultTerminal, unsure, "file_not_found")
	before := len(c.Requests("POST", "/files/upload"))
	says(c, "/files/upload", 409, envelope("ATOMIC_UPLOAD_UNSUPPORTED", "DAYTONA_DAEMON"))
	same(t, "no atomic upload", provider.AsFault(put(strings.NewReader("hello"), 5)), provider.FaultTerminal, unsure, "atomic_upload_unsupported")
	if n := len(c.Requests("POST", "/files/upload")) - before; n != 1 {
		t.Errorf("%d uploads, want one and no other way", n)
	}
	says(c, "/files/upload", 201, `{}`)
	same(t, "another success", provider.AsFault(put(strings.NewReader("hello"), 5)), provider.FaultRetryable, unsure, "unexpected_status")
	c.Hook = nil
	for about, r := range map[string]io.ReaderAt{"a short source": strings.NewReader("hell"), "a source that breaks": broken{}} {
		if f := provider.AsFault(put(r, 5)); f == nil || f.Effect != unsure || f.Kind != provider.FaultRetryable || strings.Contains(f.Error(), "secret") {
			t.Errorf("%s: %+v", about, f)
		}
	}
	for about, err := range map[string]error{
		"no source": put(nil, 5), "below zero": put(strings.NewReader(""), -1), "broken text": a.Put(t.Context(), guest, guest.WorkDir+"/\xff", strings.NewReader(""), 0),
	} {
		same(t, about, provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
}

type broken struct{}

func (broken) ReadAt([]byte, int64) (int, error) { return 0, errors.New("secret") }

func home(t *testing.T, a *Adapter, ref provider.Ref) string {
	t.Helper()
	res, err := a.Exec(t.Context(), ref, command(`printf %s "$HOME"`))
	if err != nil {
		t.Fatal(err)
	}
	return string(res.Stdout)
}

func TestDownloadsAreChecked(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	get := func(limit int64) (string, error) {
		var b bytes.Buffer
		_, err := a.Get(t.Context(), ref, "/work/burst/a", &b, limit)
		return b.String(), err
	}
	reply := func(status int, body string, header ...string) {
		c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			if !strings.HasSuffix(r.URL.Path, "/files/download") {
				return false
			}
			for i := 0; i+1 < len(header); i += 2 {
				w.Header().Add(header[i], header[i+1])
			}
			w.WriteHeader(status)
			io.WriteString(w, body)
			return true
		}
	}
	const raw = "application/octet-stream"
	reply(200, "hello", "Content-Type", raw)
	if got, err := get(5); err != nil || got != "hello" {
		t.Errorf("%q %v", got, err)
	}
	_, err := get(4)
	same(t, "over the limit", provider.AsFault(err), provider.FaultTerminal, unsure, "too_large")
	for about, header := range map[string][]string{
		"json": {"Content-Type", "application/json"}, "html": {"Content-Type", "text/html"}, "packed": {"Content-Type", raw, "Content-Encoding", "gzip"}, "two kinds": {"Content-Type", raw, "Content-Type", raw},
		"a part": {"Content-Type", raw, "Content-Range", "bytes 0-4/9"},
	} {
		reply(200, "hello", header...)
		got, err := get(5)
		same(t, about, provider.AsFault(err), provider.FaultRetryable, unsure, "unexpected_status")
		if got != "" {
			t.Errorf("%s: wrote %q", about, got)
		}
	}
	reply(206, "hello", "Content-Type", raw)
	_, err = get(5)
	same(t, "a partial reply", provider.AsFault(err), provider.FaultRetryable, unsure, "unexpected_status")
	reply(200, "hell", "Content-Type", raw, "Content-Length", "5")
	if _, err := get(5); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultRetryable {
		t.Errorf("a cut reply: %v", err)
	}
	for _, bad := range []struct {
		w     io.Writer
		limit int64
	}{{nil, 1}, {&bytes.Buffer{}, -1}} {
		_, err := a.Get(t.Context(), ref, "/work/burst/a", bad.w, bad.limit)
		same(t, "no place", provider.AsFault(err), provider.FaultTerminal, sure, "")
	}
}

// slowCloud has one sandbox and one process, and no socket, so it works in virtual time.
type slowCloud struct {
	t     *testing.T
	s     provider.Spec
	born  time.Time
	life  time.Duration // of the process
	hasty bool          // it answers a wait at once
	calls []string
	begun time.Time
	opens time.Duration // after which the policy has failed
	late  int           // so many log pages come empty, although the process has ended
	wait  string        // what the end of a wait says, when it says something odd
	line  *httpx.Pacer

	status string        // of the sandbox, when it doesn't run
	look   chan struct{} // a look at the sandbox waits for its end
}

const recorded = `"tag":"l-1","kind":"exec","cwd":"/","stdin":"closed","keepLogs":"on_exit_ttl","createdAt":"2027-01-01T10:00:00Z","truncatedHead":false`

func (c *slowCloud) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	route := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/sandboxes/sbx_1")
	if c.calls = append(c.calls, route); len(c.calls) > 2000 {
		return nil, errors.New("too many requests")
	}
	ended := !c.begun.IsZero() && time.Since(c.begun) >= c.life
	process := `{"id":"proc_1",` + recorded + `,"state":"running"}`
	if ended {
		process = `{"id":"proc_1",` + recorded + `,"state":"terminal","reason":"exited","exitCode":0}`
	}
	hold := func(ms string) error {
		d, err := time.ParseDuration(ms + "ms")
		if err != nil || d <= 0 || d > 20*time.Second {
			c.t.Errorf("%s holds for %q", route, ms)
		}
		if c.hasty {
			return nil
		}
		select {
		case <-time.After(min(d, max(c.life-time.Since(c.begun), 0))):
			return nil
		case <-r.Context().Done():
			return r.Context().Err()
		}
	}
	policy := "applied"
	if c.opens > 0 && time.Since(c.born) >= c.opens {
		policy = "failed"
	}
	const rules = `{"version":2,"block_all":true,"allow_domains":[],"allow_cidrs":[],"passthrough_domains":[]}`
	switch route {
	case "GET /api-keys/current":
		return answer(200, goodKey), nil
	case "DELETE ":
		return answer(202, `{"id":"sbx_1","status":"deleting"}`), nil
	case "GET ":
		if c.look != nil {
			<-c.look
		}
		labels := []string{}
		for k, v := range c.s.Owner.Labels() {
			labels = append(labels, fmt.Sprintf("%q:%q", k, v))
		}
		return answer(200, fmt.Sprintf(`{"id":"sbx_1",`+documented+`,"status":%q,"version":3,"persistent":false,"spot":false,"port_map":[],"labels":{%s},"created_at":%q,"toolbox_proxy_url":"https://api.daytona.com/toolbox","lifecycle_policy":{"on_timeout":"delete","timeout_at":%q,"idle_expiry_seconds":null,"idle_timeout_at":null,"wake_on_request":false}}`,
			cmp.Or(c.status, "running"), strings.Join(labels, ","), c.born.Format(time.RFC3339), c.s.Owner.Expires.Add(2*time.Minute).Format(time.RFC3339))), nil
	case "GET /network-policy":
		return answer(200, `{"desired_revision":1,"applied_revision":1,"applied_start_id":"s","status":"`+policy+`","error":null,"desired":`+rules+`,"applied":`+rules+`}`), nil
	case "POST /access-token":
		var q struct {
			TTL int64 `json:"ttl_seconds"`
		}
		json.NewDecoder(r.Body).Decode(&q)
		life := time.Duration(q.TTL) * time.Second
		return answer(201, fmt.Sprintf(`{"access_token":"minted_1","token_type":"Bearer","expires_at":%q,"operations":["toolbox:fs","toolbox:exec"],"ports":[]}`, time.Now().Add(life).Format(time.RFC3339))), nil
	case "POST /toolbox/sbx_1/processes":
		c.begun = time.Now()
		if err := hold(r.URL.Query().Get("waitMs")); err != nil {
			return nil, err
		}
		return answer(201, process), nil
	case "GET /toolbox/sbx_1/processes/proc_1/wait":
		if err := hold(r.URL.Query().Get("timeoutMs")); err != nil {
			return nil, err
		}
		if c.wait != "" {
			return answer(200, c.wait), nil
		}
		if time.Since(c.begun) < c.life {
			return answer(200, `{"reason":"timed_out"}`), nil
		}
		return answer(200, `{"reason":"exited","exitCode":0}`), nil
	case "GET /toolbox/sbx_1/processes/proc_1":
		return answer(200, process), nil
	case "GET /toolbox/sbx_1/processes/proc_1/logs":
		if c.late > 0 {
			c.late--
			return answer(200, `{"frames":[],"nextCursor":"","truncatedHead":false,"eof":false}`), nil
		}
		return answer(200, `{"frames":[{"cursor":"c1","channel":"stdout","timestamp":1,"data":"aGk="}],"nextCursor":"c1","truncatedHead":false,"eof":true}`), nil
	}
	c.t.Errorf("asked for %s", route)
	return answer(500, `{}`), nil
}

func (c *slowCloud) count(route string) int {
	n := 0
	for _, r := range c.calls {
		if r == route {
			n++
		}
	}
	return n
}

// slowly gives run an admitted sandbox that has left until its lease expires.
func slowly(t *testing.T, left time.Duration, c slowCloud, run func(t *testing.T, a *Adapter, c *slowCloud)) {
	synctest.Test(t, func(t *testing.T) {
		c.t, c.s, c.born, c.line = t, specFor(t, left), time.Now(), httpx.NewPacer(2, 1, 0)
		a, err := New(Config{Account: account(), Image: "img_1", Key: func() string { return "k" }, Transport: &c, Pacer: c.line})
		if err != nil {
			t.Fatal(err)
		}
		if obs, err := a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"}); err != nil || obs.Phase != provider.PhaseReady {
			t.Fatalf("%+v %v", obs, err)
		}
		run(t, a, &c)
	})
}

func slowCommand() provider.Command {
	return provider.Command{CallID: "l-1", Script: "sleep", Timeout: provider.MaxExecTimeout}
}

// TestPollEndIsNotAnExit: the word for the end of a wait is the same as for a process that was stopped.
func TestPollEndIsNotAnExit(t *testing.T) {
	slowly(t, time.Hour, slowCloud{life: 70 * time.Second}, func(t *testing.T, a *Adapter, c *slowCloud) {
		begin := time.Now()
		res, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
		if err != nil || !res.Completed || res.Exit != 0 || string(res.Stdout) != "hi" {
			t.Errorf("%+v %v", res, err)
		}
		if took := time.Since(begin); took < 70*time.Second || took > 72*time.Second || c.count("POST /toolbox/sbx_1/processes") != 1 || c.count("GET /toolbox/sbx_1/processes/proc_1/wait") != 3 {
			t.Errorf("took %s, %v", took, c.calls)
		}
	})
	for about, end := range map[string]string{
		"stopped by the limit": `"reason":"timed_out","exitCode":0`, "killed": `"reason":"signaled","signal":"SIGKILL"`, "lost": `"reason":"lost"`, "never begun": `"reason":"failed"`,
		"no code": `"reason":"exited"`, "a null code": `"reason":"exited","exitCode":null`, "a code and a signal": `"reason":"exited","exitCode":0,"signal":"SIGKILL"`, "no reason": `"exitCode":0`, "a new reason": `"reason":"evicted","exitCode":0`,
	} {
		tr := &transcript{tag: "l-1", seen: map[string]bool{}}
		err := tr.process(read([]byte(`{"id":"p",` + recorded + `,"state":"terminal",` + end + `}`)))
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultRetryable || f.Effect != unsure || f.Outage() || tr.stage != execRuns || (f.Code == "timed_out") != (about == "stopped by the limit") {
			t.Errorf("%s: %+v", about, f)
		}
	}
}

func TestACommandOutlivesItsToken(t *testing.T) {
	slowly(t, 3*time.Minute, slowCloud{life: 85 * time.Second}, func(t *testing.T, a *Adapter, c *slowCloud) {
		ref := provider.Ref{ID: "sbx_1", NotAfter: time.Now().Add(20 * time.Second)}
		res, err := a.Exec(t.Context(), ref, slowCommand())
		if err != nil || string(res.Stdout) != "hi" {
			t.Errorf("%+v %v", res, err)
		}
		if tokens, looks := c.count("POST /access-token"), c.count("GET /network-policy"); tokens < 2 || looks != tokens+1 {
			t.Errorf("%d tokens, %d looks at the policy", tokens, looks)
		}
	})
	slowly(t, 3*time.Minute, slowCloud{life: 85 * time.Second, opens: 30 * time.Second}, func(t *testing.T, a *Adapter, c *slowCloud) {
		_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1", NotAfter: time.Now().Add(20 * time.Second)}, slowCommand())
		same(t, "the network opens in the middle", provider.AsFault(err), provider.FaultIsolation, unsure, "policy_failed")
	})
}

// TestAnAdmissionEndsWithItsSandbox: each sandbox here lives two minutes longer than its lease.
func TestAnAdmissionEndsWithItsSandbox(t *testing.T) {
	for about, tt := range map[string]struct {
		left, rest time.Duration
		warm       bool
		sent       int // commands and tokens
	}{
		"a minute after its end":               {time.Minute, 4 * time.Minute, false, 0},
		"a good token, and fifty seconds left": {3 * time.Minute, 4*time.Minute + 10*time.Second, true, 1},
	} {
		t.Run(about, func(t *testing.T) {
			slowly(t, tt.left, slowCloud{}, func(t *testing.T, a *Adapter, c *slowCloud) {
				if tt.warm {
					if _, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand()); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(tt.rest)
				_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
				same(t, about, provider.AsFault(err), provider.FaultIsolation, sure, "approval_expired")
				if c.count("POST /access-token") != tt.sent || c.count("POST /toolbox/sbx_1/processes") != tt.sent {
					t.Errorf("sent %v", c.calls)
				}
			})
		})
	}
}

// TestTheLineOutlivesNoAdmission: a command waits for its turn while the sandbox loses its admission.
func TestTheLineOutlivesNoAdmission(t *testing.T) {
	for code, stop := range map[string]func(*Adapter){"approval_revoked": func(a *Adapter) { a.evict("sbx_1") }, "approval_expired": func(*Adapter) { time.Sleep(time.Minute) }} {
		t.Run(code, func(t *testing.T) {
			slowly(t, time.Minute, slowCloud{}, func(t *testing.T, a *Adapter, c *slowCloud) {
				if _, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand()); err != nil {
					t.Fatal(err)
				}
				time.Sleep(119 * time.Second)
				free, err := c.line.Acquire(t.Context(), false)
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error)
				go func() {
					_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
					done <- err
				}()
				synctest.Wait()
				stop(a)
				time.Sleep(2 * time.Second)
				free()
				same(t, "a command in the line", provider.AsFault(<-done), provider.FaultIsolation, sure, code)
				if n := c.count("POST /toolbox/sbx_1/processes"); n != 1 {
					t.Errorf("%d commands", n)
				}
			})
		})
	}
}

// inLine leaves call in the line of the Pacer, with its last request before the wire. When it reads the policy
// first, then meanwhile starts something that stands in the line behind that.
func inLine(t *testing.T, c *slowCloud, reads bool, meanwhile func(), call func() error) (release func(), done <-chan error) {
	t.Helper()
	take := func() func() {
		free, err := c.line.Acquire(t.Context(), false)
		if err != nil {
			t.Error(err)
			return func() {}
		}
		return free
	}
	free, ended, before := take(), make(chan error, 1), c.count("GET /network-policy")
	go func() { ended <- call() }()
	synctest.Wait()
	if !reads {
		return free, ended
	}
	meanwhile()
	synctest.Wait()
	held := make(chan func(), 1)
	go func() { held <- take() }()
	synctest.Wait()
	free()
	synctest.Wait()
	if n := c.count("GET /network-policy") - before; n != 1 {
		t.Errorf("%d looks at the policy, the call is not where it should be", n)
	}
	return func() { (<-held)() }, ended
}

// departed counts the tokens, and all that went to the toolbox.
func (c *slowCloud) departed() int {
	n := 0
	for _, route := range c.calls {
		if strings.Contains(route, " /toolbox/") || strings.HasSuffix(route, "/access-token") {
			n++
		}
	}
	return n
}

// TestATokenInTheLineIsNotMade: the sandbox loses its admission while the request for its token waits.
func TestATokenInTheLineIsNotMade(t *testing.T) {
	for about, tt := range map[string]struct {
		remove bool
		kind   provider.FaultKind
		code   string
	}{"a look finds a flaw": {false, provider.FaultIsolation, "approval_revoked"}, "a delete": {true, provider.FaultInactive, "sandbox_ended"}} {
		t.Run(about, func(t *testing.T) {
			slowly(t, time.Hour, slowCloud{}, func(t *testing.T, a *Adapter, c *slowCloud) {
				ref, looked := provider.Ref{ID: "sbx_1"}, make(chan provider.Observation, 1)
				release, done := inLine(t, c, true, func() {
					if tt.remove {
						return
					}
					c.status, c.look = "stopped", make(chan struct{})
					go func() {
						obs, err := a.Inspect(t.Context(), ref)
						if err != nil {
							t.Error(err)
						}
						looked <- obs
					}()
				}, func() error { _, err := a.Exec(t.Context(), ref, slowCommand()); return err })
				if tt.remove {
					if obs, err := a.Delete(t.Context(), ref, "k"); err != nil || obs.Phase != provider.PhaseRemoving {
						t.Errorf("%+v %v", obs, err)
					}
				} else {
					close(c.look)
					if obs := <-looked; obs.Phase != provider.PhaseInactive {
						t.Errorf("%+v", obs)
					}
				}
				release()
				same(t, about, provider.AsFault(<-done), tt.kind, sure, tt.code)
				if n := c.count("POST /access-token"); n != 0 || c.departed() != 0 {
					t.Errorf("%d tokens, sent %v", n, c.calls)
				}
			})
		})
	}
}

// TestNothingLeavesInTheLastMinute: each admission here ends after three minutes, and each request waits for
// its turn until so much of it is left.
func TestNothingLeavesInTheLastMinute(t *testing.T) {
	ref := provider.Ref{ID: "sbx_1", WorkDir: "/w"}
	exec := func(ctx context.Context, a *Adapter) error { _, err := a.Exec(ctx, ref, slowCommand()); return err }
	get := func(ctx context.Context, a *Adapter) error {
		_, err := a.Get(ctx, ref, "/w/a", &bytes.Buffer{}, 1)
		return err
	}
	put := func(ctx context.Context, a *Adapter) error { return a.Put(ctx, ref, "/w/a", strings.NewReader("x"), 1) }
	for about, tt := range map[string]struct {
		call        func(context.Context, *Adapter) error
		warm, reads bool
		left        time.Duration
		sent        bool
	}{
		"a command, 60s left":      {exec, true, false, time.Minute, true},
		"a command, 59s left":      {exec, true, false, 59 * time.Second, false},
		"a download, 59s left":     {get, true, false, 59 * time.Second, false},
		"an upload, 59s left":      {put, true, true, 59 * time.Second, false},
		"a token, 60s left":        {exec, false, true, time.Minute, true},
		"a token, 59s left":        {exec, false, true, 59 * time.Second, false},
		"a token, 30s left":        {exec, false, true, 30 * time.Second, false},
		"a token, 1s after an end": {exec, false, true, -time.Second, false},
	} {
		t.Run(about, func(t *testing.T) {
			slowly(t, time.Minute, slowCloud{}, func(t *testing.T, a *Adapter, c *slowCloud) {
				end := time.Now().Add(3 * time.Minute)
				if tt.warm {
					if err := exec(t.Context(), a); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(time.Until(end) - 90*time.Second)
				before := c.departed()
				release, done := inLine(t, c, tt.reads, func() {}, func() error { return tt.call(t.Context(), a) })
				time.Sleep(time.Until(end) - tt.left)
				release()
				err := <-done
				if tt.sent { // the questions about it may come too late
					if c.departed() == before {
						t.Errorf("%v, sent %v", err, c.calls)
					}
					return
				}
				same(t, about, provider.AsFault(err), provider.FaultIsolation, sure, "approval_expired")
				if n := c.departed() - before; n != 0 {
					t.Errorf("%d requests left: %v", n, c.calls)
				}
			})
		})
	}
}

func TestAnOddWaitIsNoEvidence(t *testing.T) {
	for _, wait := range []string{`{"reason":1}`, `{"reason":"exited","exitCode":"0"}`, `{"signal":9}`, `{"Reason":"exited"}`} {
		t.Run(wait, func(t *testing.T) {
			slowly(t, time.Hour, slowCloud{life: 30 * time.Second, wait: wait}, func(t *testing.T, a *Adapter, c *slowCloud) {
				_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
				same(t, wait, provider.AsFault(err), provider.FaultTerminal, unsure, "wrong_process")
			})
		})
	}
}

func TestACommandWithoutAnEnd(t *testing.T) {
	slowly(t, time.Hour, slowCloud{life: time.Hour}, func(t *testing.T, a *Adapter, c *slowCloud) {
		begin := time.Now()
		_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
		same(t, "no end", provider.AsFault(err), provider.FaultRetryable, unsure, "timed_out")
		if took := time.Since(begin); took != provider.MaxExecTimeout+readMargin {
			t.Errorf("took %s", took)
		}
	})
	slowly(t, time.Hour, slowCloud{life: time.Hour}, func(t *testing.T, a *Adapter, c *slowCloud) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := a.Exec(ctx, provider.Ref{ID: "sbx_1"}, slowCommand())
		if f := provider.AsFault(err); f.Kind != provider.FaultCanceled || f.Effect != unsure {
			t.Errorf("%+v", f)
		}
	})
}

func TestAHastyCloudIsNotFlooded(t *testing.T) {
	slowly(t, time.Hour, slowCloud{life: 10 * time.Second, hasty: true}, func(t *testing.T, a *Adapter, c *slowCloud) {
		if _, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand()); err != nil {
			t.Error(err)
		}
		if n := c.count("GET /toolbox/sbx_1/processes/proc_1/wait"); n > 52 {
			t.Errorf("%d waits in ten seconds", n)
		}
	})
	slowly(t, time.Hour, slowCloud{late: 3}, func(t *testing.T, a *Adapter, c *slowCloud) {
		if res, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand()); err != nil || string(res.Stdout) != "hi" {
			t.Errorf("a log that comes late: %+v %v", res, err)
		}
	})
	slowly(t, time.Hour, slowCloud{late: 1000}, func(t *testing.T, a *Adapter, c *slowCloud) {
		_, err := a.Exec(t.Context(), provider.Ref{ID: "sbx_1"}, slowCommand())
		same(t, "a log that never comes", provider.AsFault(err), provider.FaultTerminal, unsure, "bad_log")
	})
}
