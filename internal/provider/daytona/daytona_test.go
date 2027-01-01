package daytona

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

const pool = "p0123456789abcdef"

func account() provider.AccountKey {
	return provider.AccountKey{Provider: name, AccountID: providertest.ProjectID}
}

func adapter(t *testing.T, c *providertest.Daytona, change func(*Config)) *Adapter {
	t.Helper()
	cfg := Config{
		Account: account(), Key: func() string { return providertest.Key }, UserAgent: "burst/test", ControlURL: c.URL, ToolboxURL: c.URL2, Transport: c.Transport,
		Image: providertest.DaytonaImage, AllowUncapped: true,
	}
	if change != nil {
		change(&cfg)
	}
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func specFor(t *testing.T, ttl time.Duration) provider.Spec {
	t.Helper()
	o, err := providertest.TestKeyring(t).Sign(provider.Owner{Provider: name, AccountID: providertest.ProjectID, Pool: pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(ttl)})
	if err != nil {
		t.Fatal(err)
	}
	return provider.Spec{Owner: o, Attempt: 1, Size: provider.SizeSmall, TTL: ttl}
}

func spec(t *testing.T) provider.Spec {
	t.Helper()
	return specFor(t, time.Hour)
}

func started(t *testing.T, a *Adapter) (provider.Ref, provider.Spec) {
	t.Helper()
	s := spec(t)
	obs, err := a.Create(t.Context(), s)
	if err != nil || obs != (provider.Observation{Ref: provider.Ref{ID: obs.Ref.ID}, Phase: provider.PhasePending}) {
		t.Fatalf("create: %+v %v", obs, err)
	}
	return obs.Ref, s
}

// admitted returns a sandbox that may get commands.
func admitted(t *testing.T, a *Adapter) provider.Ref {
	t.Helper()
	ref, s := started(t, a)
	obs, err := a.Inspect(t.Context(), ref)
	if err != nil || obs.Phase != provider.PhaseReady || obs.Owner != s.Owner {
		t.Fatalf("inspect: %+v %v", obs, err)
	}
	ref.WorkDir = "/work/burst"
	return ref
}

// says answers each request whose path has part in it. The key stays good unless the test says more.
func says(c *providertest.Daytona, part string, status int, body string) {
	c.Hook = func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if !strings.Contains(r.URL.Path, part) || part == "" && (r.URL.Path == "/api-keys/current" || strings.HasPrefix(r.URL.Path, "/orgs/")) {
			return false
		}
		w.Header().Set("Retry-After", "30") // keeps the client from trying again here
		w.WriteHeader(status)
		fmt.Fprint(w, body)
		return true
	}
}

func command(script string) provider.Command {
	return provider.Command{CallID: "l-1", Script: script, Timeout: 10 * time.Second}
}

func TestConfig(t *testing.T) {
	good := Config{Account: account(), Key: func() string { return "k" }, Image: "img_1"}
	digest := strings.Repeat("0123456789abcdef", 4)
	for about, tt := range map[string]struct {
		change func(*Config)
		want   string
	}{
		"plain":                {func(*Config) {}, ""},
		"no key":               {func(c *Config) { c.Key = nil }, "key is missing"},
		"another cloud":        {func(c *Config) { c.Account.Provider = "e2b" }, "account"},
		"a name as account":    {func(c *Config) { c.Account.AccountID = "burst" }, "ID of the project"},
		"capitals in the ID":   {func(c *Config) { c.Account.AccountID = "0B6C5C43-7A52-4C1F-9A42-3F0C3D7F2A11" }, "lower case"},
		"no image":             {func(c *Config) { c.Image = "" }, "image is missing"},
		"no image, a reaper":   {func(c *Config) { c.Image, c.ReaperOnly = "", true }, ""},
		"two images":           {func(c *Config) { c.Image = "a b" }, "image"},
		"a name as image":      {func(c *Config) { c.Image = "latest" }, "digest"},
		"a tag as image":       {func(c *Config) { c.Image = "ubuntu:24.04" }, "digest"},
		"no ID after img_":     {func(c *Config) { c.Image = "img_" }, "digest"},
		"dots after img_":      {func(c *Config) { c.Image = "img_..." }, "digest"},
		"no ASCII in an ID":    {func(c *Config) { c.Image = "img_\u212a1" }, "digest"},
		"a digest":             {func(c *Config) { c.Image = "ghcr.io/me/burst-git@sha256:" + digest }, ""},
		"a registry, a port":   {func(c *Config) { c.Image = "localhost:5000/burst_git@sha256:" + digest }, ""},
		"a digest, no name":    {func(c *Config) { c.Image = "@sha256:" + digest }, "digest"},
		"a tag and a digest":   {func(c *Config) { c.Image = "ubuntu:24.04@sha256:" + digest }, "digest"},
		"a short digest":       {func(c *Config) { c.Image = "ubuntu@sha256:" + digest[1:] }, "digest"},
		"capitals in a digest": {func(c *Config) { c.Image = "ubuntu@sha256:" + strings.ToUpper(digest) }, "digest"},
		"another hash":         {func(c *Config) { c.Image = "ubuntu@sha512:" + digest }, "digest"},
		"a reaper with a tag":  {func(c *Config) { c.Image, c.ReaperOnly = "latest", true }, "digest"},
		"a path as region":     {func(c *Config) { c.Region = "../us" }, "region"},
		"a region":             {func(c *Config) { c.Region = "us" }, ""},
		"open":                 {func(c *Config) { c.Network = "allow-all" }, ""},
		"closed with a list":   {func(c *Config) { c.Network, c.Domains = "deny-all", []string{"a.example"} }, ""},
		"half open":            {func(c *Config) { c.Network = "allow" }, "network"},
		"open with a list":     {func(c *Config) { c.Network, c.Domains = "allow-all", []string{"a.example"} }, "takes no allow list"},
		"ranges, open DNS":     {func(c *Config) { c.CIDRs = []string{"10.0.0.0/8"} }, "DNS stays open"},
		"ranges, closed DNS":   {func(c *Config) { c.CIDRs, c.Domains = []string{"10.0.0.0/8"}, []string{} }, ""},
		"host bits":            {func(c *Config) { c.CIDRs, c.Domains = []string{"10.0.0.1/8"}, []string{} }, "no IPv4 range"},
		"an address":           {func(c *Config) { c.CIDRs, c.Domains = []string{"10.0.0.1"}, []string{} }, "no IPv4 range"},
		"IPv6":                 {func(c *Config) { c.CIDRs, c.Domains = []string{"fd00::/8"}, []string{} }, "no IPv4 range"},
		"all of IPv4":          {func(c *Config) { c.CIDRs, c.Domains = []string{"0.0.0.0/0"}, []string{} }, "no IPv4 range"},
		"one label":            {func(c *Config) { c.Domains = []string{"localhost"} }, "no domain"},
		"all domains":          {func(c *Config) { c.Domains = []string{"*"} }, "no domain"},
		"a star":               {func(c *Config) { c.Domains = []string{"*.example.com"} }, "no domain"},
		"a Kelvin sign":        {func(c *Config) { c.Domains = []string{"\u212a.example"} }, "no domain"},
		"a long s":             {func(c *Config) { c.Domains = []string{"\u017f.example"} }, "no domain"},
		"all passthrough": {func(c *Config) {
			c.Domains, c.Passthrough = []string{"a.example", "B.example."}, []string{"b.example", "A.example"}
		}, "leave out at least one"},
		"one, and it passes":  {func(c *Config) { c.Domains, c.Passthrough = []string{"a.example", "A.example"}, []string{"a.example"} }, "leave out at least one"},
		"some passthrough":    {func(c *Config) { c.Domains, c.Passthrough = []string{"a.example", "b.example"}, []string{"b.example"} }, ""},
		"an odd star":         {func(c *Config) { c.Domains = []string{"a.*.example"} }, "no domain"},
		"two dots":            {func(c *Config) { c.Domains = []string{"a.example.."} }, "no domain"},
		"no ASCII":            {func(c *Config) { c.Domains = []string{"ä.example"} }, "no domain"},
		"an address as name":  {func(c *Config) { c.Domains = []string{"1.2.3.4"} }, "no domain"},
		"a stray passthrough": {func(c *Config) { c.Domains, c.Passthrough = []string{"a.example"}, []string{"b.example"} }, "not in allow_domains"},
		"too many": {func(c *Config) {
			c.CIDRs, c.Domains = []string{"10.0.0.0/8"}, nil
			for i := range 128 {
				c.Domains = append(c.Domains, fmt.Sprintf("h%d.example", i))
			}
		}, "more than 128"},
	} {
		c := good
		tt.change(&c)
		if _, err := New(c); (err == nil) != (tt.want == "") || err != nil && !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", about, err, tt.want)
		}
	}
	good.Domains, good.Passthrough, good.MaxSourceBytes = []string{"A.Example.", "a.example", "b.B.example"}, []string{"a.EXAMPLE"}, 1<<40
	a, err := New(good)
	if err != nil || !slices.Equal(a.rules.Domains, []string{"a.example", "b.b.example"}) || !slices.Equal(a.rules.Passthrough, []string{"a.example"}) {
		t.Fatalf("%+v %v", a, err)
	}
	if tr := a.Traits(); tr.MaxSourceBytes != 32<<20 || tr.Backstop != provider.BackstopHardDelete || tr.MaxTTL != 23*time.Hour+50*time.Minute || tr.RunsAsRoot || tr.Posture != provider.PostureStrict || a.c.ControlURL != "https://api.daytona.com" || a.c.ToolboxURL != "https://api.daytona.com/toolbox" {
		t.Errorf("%+v", tr)
	}
}

// TestOtherProjectKeySendsNothing: a key of another project gets a 404 for each sandbox of this one.
func TestOtherProjectKeySendsNothing(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	c.OtherProjectKey = true
	a := adapter(t, c, nil)
	ref := provider.Ref{ID: "sbx_1", WorkDir: "/work/burst"}
	list := func() error {
		for _, err := range a.List(t.Context(), pool) {
			return err
		}
		return nil
	}
	for op, call := range map[string]func() error{
		"preflight": func() error { _, err := a.Preflight(t.Context()); return err },
		"create":    func() error { _, err := a.Create(t.Context(), spec(t)); return err },
		"inspect":   func() error { _, err := a.Inspect(t.Context(), ref); return err },
		"delete":    func() error { _, err := a.Delete(t.Context(), ref, "k"); return err },
		"list":      list,
		"exec":      func() error { _, err := a.Exec(t.Context(), ref, command("true")); return err },
		"put":       func() error { return a.Put(t.Context(), ref, "/work/burst/a", strings.NewReader(""), 0) },
		"get":       func() error { _, err := a.Get(t.Context(), ref, "/work/burst/a", &strings.Builder{}, 1); return err },
	} {
		err := call()
		same(t, op, provider.AsFault(err), provider.FaultConfig, sure, "wrong_project")
		if f := provider.AsFault(err); f.Op != op || f.Outage() || strings.Contains(err.Error(), "21111111") {
			t.Errorf("%s: %+v", op, f)
		}
	}
	for _, r := range c.Requests("", "") {
		if r.Path != "/api-keys/current" {
			t.Errorf("sent %s %s", r.Method, r.Path)
		}
	}
}

func TestBindingAsksAgainAfterFailure(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	asked := func() int { return len(c.Requests("GET", "/api-keys/current")) }
	says(c, "/api-keys/current", 503, envelope("SERVICE_UNAVAILABLE", "DAYTONA_API"))
	for want := 1; want <= 2; want++ {
		_, err := a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultRetryable || !f.Outage() || asked() != want {
			t.Errorf("%+v after %d requests, want %d", f, asked(), want)
		}
	}
	c.Hook = nil
	ref, _ := started(t, a)
	a.Inspect(t.Context(), ref)
	if asked() != 3 {
		t.Errorf("%d requests, a good answer should count for a while", asked())
	}
	says(c, "/sandboxes/"+ref.ID, 401, envelope("UNAUTHORIZED", "DAYTONA_API"))
	_, err := a.Inspect(t.Context(), ref)
	same(t, "a key that was revoked", provider.AsFault(err), provider.FaultAuth, sure, "unauthorized")
	c.Hook = nil
	a.Inspect(t.Context(), ref)
	if asked() != 4 {
		t.Errorf("%d requests, a refused key should be checked again", asked())
	}
}

func TestV0SyncedKeyRejected(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	for about, tt := range map[string]struct {
		change func(map[string]any)
		kind   provider.FaultKind
		code   string
	}{
		"synced":              {func(k map[string]any) { k["sync_to_v0"] = true }, provider.FaultConfig, "synced_to_v0"},
		"no word about it":    {func(k map[string]any) { delete(k, "sync_to_v0") }, provider.FaultConfig, "synced_to_v0"},
		"a null":              {func(k map[string]any) { k["sync_to_v0"] = nil }, provider.FaultConfig, "synced_to_v0"},
		"imported":            {func(k map[string]any) { k["imported_from"] = "v0" }, provider.FaultConfig, "synced_to_v0"},
		"revoked":             {func(k map[string]any) { k["revoked_at"] = "2026-12-31T00:00:00Z" }, provider.FaultAuth, "api_key_expired"},
		"expired":             {func(k map[string]any) { k["expires_at"] = "2026-12-31T00:00:00Z" }, provider.FaultAuth, "api_key_expired"},
		"revoked in year 1":   {func(k map[string]any) { k["revoked_at"] = "0001-01-01T00:00:00Z" }, provider.FaultAuth, "api_key_expired"},
		"expired in year 1":   {func(k map[string]any) { k["expires_at"] = "0001-01-01T00:00:00Z" }, provider.FaultAuth, "api_key_expired"},
		"an odd revocation":   {func(k map[string]any) { k["revoked_at"] = "2026-12-31T1:00:00Z" }, provider.FaultTerminal, "incomplete_reply"},
		"an odd expiry":       {func(k map[string]any) { k["expires_at"] = "2099-12-31T10:00:00+24:00" }, provider.FaultTerminal, "incomplete_reply"},
		"no delete":           {func(k map[string]any) { k["project_permissions"] = []string{"read:sandboxes"} }, provider.FaultAuth, "permission_missing"},
		"no org":              {func(k map[string]any) { delete(k, "context") }, provider.FaultTerminal, "incomplete_reply"},
		"an odd org":          {func(k map[string]any) { k["context"] = map[string]any{"org_id": "../x"} }, provider.FaultTerminal, "incomplete_reply"},
		"a word as ID":        {func(k map[string]any) { k["id"] = "not-a-uuid" }, provider.FaultTerminal, "incomplete_reply"},
		"an ID with no lines": {func(k map[string]any) { k["id"] = "6f1c2d9e8b3a4f579c1e2a7d5b4e0c13" }, provider.FaultTerminal, "incomplete_reply"},
		"a letter too far":    {func(k map[string]any) { k["id"] = "6f1c2d9e-8b3a-4f57-9c1e-2a7d5b4e0c1g" }, provider.FaultTerminal, "incomplete_reply"},
		"no project":          {func(k map[string]any) { delete(k, "project_id") }, provider.FaultTerminal, "incomplete_reply"},
		"a null as grant":     {func(k map[string]any) { k["project_permissions"] = []any{nil} }, provider.FaultTerminal, "incomplete_reply"},
		"in another spelling": {func(k map[string]any) { delete(k, "sync_to_v0"); k["Sync_To_V0"] = false }, provider.FaultConfig, "synced_to_v0"},
	} {
		c.KeyInfo = tt.change
		_, err := adapter(t, c, nil).Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		same(t, about, provider.AsFault(err), tt.kind, sure, tt.code)
		_, err = adapter(t, c, nil).Preflight(t.Context())
		same(t, about+", preflight", provider.AsFault(err), tt.kind, sure, tt.code)
	}
	for _, field := range []string{"id", "name", "created_at", "project_permissions", "context", "context project_name", "context org_name", "context org_id"} {
		for _, gone := range []bool{true, false} {
			c.KeyInfo = func(k map[string]any) {
				of, name := k, field
				if _, below, nested := strings.Cut(field, " "); nested {
					of, name = inner(t, k, "context"), below
				}
				if of[name] = false; gone {
					delete(of, name)
				}
			}
			_, err := adapter(t, c, nil).Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
			same(t, fmt.Sprintf("%s, gone %v", field, gone), provider.AsFault(err), provider.FaultTerminal, sure, "incomplete_reply")
		}
	}
	if n := len(c.Requests("", "/sandboxes")); n != 0 {
		t.Errorf("%d requests with a key that is refused", n)
	}
	c.KeyInfo = func(k map[string]any) { k["id"] = "6F1C2D9E-8B3A-4F57-9C1E-2A7D5B4E0C13" }
	if _, err := adapter(t, c, nil).Preflight(t.Context()); err != nil {
		t.Errorf("a UUID in capitals is one too: %v", err)
	}
}

// TestAWeakKeyIsNeverKept: a create looks only at the limits that it knows already.
func TestAWeakKeyIsNeverKept(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	weak := func(k map[string]any) { k["project_permissions"] = []string{"read:sandboxes", "delete:sandboxes"} }
	a := adapter(t, c, nil)
	c.KeyInfo = weak
	_, err := a.Preflight(t.Context())
	same(t, "a weak key", provider.AsFault(err), provider.FaultAuth, sure, "permission_missing")
	c.KeyInfo = nil
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Errorf("the key has its grants now: %v", err)
	}
	ref, _ := started(t, a)
	says(c, "/sandboxes/"+ref.ID, 401, envelope("UNAUTHORIZED", "DAYTONA_API"))
	a.Inspect(t.Context(), ref)
	c.Hook, c.KeyInfo = nil, weak
	_, err = a.Create(t.Context(), spec(t))
	same(t, "a create with known limits", provider.AsFault(err), provider.FaultAuth, sure, "permission_missing")
	if n := len(c.Requests("POST", "/sandboxes")); n != 1 {
		t.Errorf("%d creates", n)
	}
	for _, missing := range []string{"write:sandboxes", "read:limits"} {
		c.KeyInfo = func(k map[string]any) {
			k["project_permissions"] = slices.DeleteFunc([]string{"read:sandboxes", "delete:sandboxes", "write:sandboxes", "read:limits"}, func(g string) bool { return g == missing })
		}
		_, err := adapter(t, c, nil).Inspect(t.Context(), ref)
		same(t, "without "+missing, provider.AsFault(err), provider.FaultAuth, sure, "permission_missing")
		if _, err := adapter(t, c, func(c *Config) { c.ReaperOnly = true }).Inspect(t.Context(), ref); err != nil {
			t.Errorf("a reaper without %s: %v", missing, err)
		}
	}
}

func TestARefusedKeyIsForgotten(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref, _ := started(t, a)
	asked := func() int { return len(c.Requests("GET", "/api-keys/current")) }
	for _, tt := range []struct {
		status int
		body   string
	}{
		{403, envelope("FEATURE_NOT_ENABLED", "DAYTONA_API")}, {403, envelope("FORBIDDEN", "DAYTONA_API")}, {403, `{}`}, {401, `<html>`}, {401, envelope("UNAUTHORIZED", "SOMEBODY")}, {403, `{"code":"A","code":"B"}`},
	} {
		before := asked()
		says(c, "/sandboxes/"+ref.ID, tt.status, tt.body)
		if _, err := a.Inspect(t.Context(), ref); err == nil || asked() != before {
			t.Errorf("HTTP %d %s: %v, %d checks", tt.status, tt.body, err, asked()-before)
		}
		c.Hook = nil
		if _, err := a.Inspect(t.Context(), ref); err != nil || asked() != before+1 {
			t.Errorf("after HTTP %d %s: %v, %d checks of the key, want one", tt.status, tt.body, err, asked()-before)
		}
	}
}

// TestOneKeyForEachCall: the key file can change at any time, and a call that has begun keeps its key.
func TestOneKeyForEachCall(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	var reads atomic.Int64
	a := adapter(t, c, func(c *Config) {
		c.Key = func() string { reads.Add(1); return providertest.Key }
	})
	ref := admitted(t, a)
	ref.WorkDir = c.WorkDir(ref.ID)
	c.ProcessPolls = 2
	exec := func() error { _, err := a.Exec(t.Context(), ref, command("true")); return err }
	for _, tt := range []struct {
		about string
		call  func() error
	}{
		{"a command that is asked about", exec},
		{"an upload", func() error { return a.Put(t.Context(), ref, ref.WorkDir+"/a", strings.NewReader("x"), 1) }},
		{"a download", func() error { _, err := a.Get(t.Context(), ref, ref.WorkDir+"/a", &strings.Builder{}, 1); return err }},
		{"a look", func() error { _, err := a.Inspect(t.Context(), ref); return err }},
	} {
		reads.Store(0)
		if err := tt.call(); err != nil || reads.Load() != 1 {
			t.Errorf("%s: %v, %d looks at the key", tt.about, err, reads.Load())
		}
	}
	says(c, "/processes", 404, envelope("NOT_FOUND", "DAYTONA_API"))
	reads.Store(0)
	if err := exec(); err == nil || reads.Load() != 1 {
		t.Errorf("a 404 that the control plane explains: %v, %d looks at the key", err, reads.Load())
	}
}

// TestKeySnapshotConsistentAcrossBindAndCall changes the key file while the first key is checked.
func TestKeySnapshotConsistentAcrossBindAndCall(t *testing.T) {
	var turn atomic.Int64
	var sent []string
	wire := wire(func(r *http.Request) (*http.Response, error) {
		sent = append(sent, r.URL.Path+" "+r.Header.Get("Authorization"))
		if r.URL.Path == "/api-keys/current" {
			turn.Add(1)
			return answer(200, goodKey), nil
		}
		return answer(404, envelope("NOT_FOUND", "DAYTONA_API")), nil
	})
	a, err := New(Config{Account: account(), Image: "img_1", Transport: wire, Key: func() string { return fmt.Sprintf("key-%d", turn.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
	}
	if want := []string{"/api-keys/current Bearer key-0", "/sandboxes/sbx_1 Bearer key-0", "/api-keys/current Bearer key-1", "/sandboxes/sbx_1 Bearer key-1"}; !slices.Equal(sent, want) {
		t.Errorf("sent %q", sent)
	}
}

const goodKey = `{"id":"6f1c2d9e-8b3a-4f57-9c1e-2a7d5b4e0c13","project_id":"` + providertest.ProjectID + `","name":"n","created_at":"2026-12-31T00:00:00Z","project_permissions":["read:sandboxes","write:sandboxes","delete:sandboxes","read:limits"],"sync_to_v0":false,"context":{"project_name":"p","org_id":"` + providertest.DaytonaOrg + `","org_name":"o"}}`

// wire is a cloud without a socket.
type wire func(*http.Request) (*http.Response, error)

func (f wire) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	return f(r)
}

func TestManyCallsShareOneBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		binds := 0
		a, err := New(Config{Account: account(), Image: "img_1", Key: func() string { return "k" }, Transport: wire(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/api-keys/current" {
				return answer(404, envelope("NOT_FOUND", "DAYTONA_API")), nil
			}
			mu.Lock()
			binds++
			mu.Unlock()
			select {
			case <-time.After(10 * time.Second):
				return answer(200, goodKey), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		})})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() { a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"}) })
		}
		synctest.Wait()
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		begin := time.Now()
		_, err = a.Inspect(short, provider.Ref{ID: "sbx_1"})
		if f := provider.AsFault(err); f.Kind != provider.FaultCanceled || f.Effect != sure || time.Since(begin) != time.Second {
			t.Errorf("one that can't wait: %+v after %s", f, time.Since(begin))
		}
		wg.Wait()
		if binds != 1 {
			t.Errorf("%d bindings at once", binds)
		}
		time.Sleep(4 * time.Minute)
		a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		if binds != 1 {
			t.Errorf("%d bindings after four minutes", binds)
		}
		time.Sleep(2 * time.Minute)
		a.Inspect(t.Context(), provider.Ref{ID: "sbx_1"})
		if binds != 2 {
			t.Errorf("%d bindings after six minutes", binds)
		}
	})
}

// TestACleanupPassesAWave: the check of the key is the first request of a cleanup, and a wave has used
// up the rate for a long time.
func TestACleanupPassesAWave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		line := httpx.NewPacer(4, 1, 1)
		for range 2 {
			go func() {
				if free, err := line.Acquire(t.Context(), false); err == nil {
					free()
				}
			}()
		}
		synctest.Wait()
		a, err := New(Config{Account: account(), ReaperOnly: true, Key: func() string { return "k" }, Pacer: line, Transport: wire(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api-keys/current" {
				return answer(200, goodKey), nil
			}
			return answer(202, `{"id":"sbx_1","status":"deleting"}`), nil
		})})
		if err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		if _, err := a.Delete(t.Context(), provider.Ref{ID: "sbx_1"}, "k"); err != nil || time.Since(begin) != 0 {
			t.Errorf("%v after %s", err, time.Since(begin))
		}
	})
}

func TestPreflight(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, func(c *Config) { c.Size = provider.SizeLarge })
	info, err := a.Preflight(t.Context())
	if err != nil || info.Account != account() || info.VerifiedID != providertest.ProjectID || !info.AutoTopUp || !slices.Equal(info.Balance, []string{"0 of 100 sandboxes in use"}) ||
		len(info.Warnings) != 1 || !strings.Contains(info.Warnings[0], "https://app.daytona.com/dashboard/billing/wallet") {
		t.Errorf("%+v %v", info, err)
	}
	info, err = adapter(t, c, func(c *Config) { c.AllowUncapped = false }).Preflight(t.Context())
	same(t, "no word about the bill", provider.AsFault(err), provider.FaultConfig, sure, "uncapped_billing")
	if !info.AutoTopUp || !strings.Contains(err.Error(), "allow_uncapped_billing") {
		t.Errorf("%+v %v", info, err)
	}

	c.Budget = map[string]any{"monthly_limit_cents": 1000, "spent_cents": 123}
	if info, err = a.Preflight(t.Context()); err != nil || !slices.Contains(info.Balance, "$1.23 of $10.00 spent this month") || !info.AutoTopUp {
		t.Errorf("a budget is no cap: %+v %v", info, err)
	}
	for _, field := range []string{"exceeded_at", "stop_at"} {
		for _, at := range []string{"2027-01-01T00:00:00Z", "0001-01-01T00:00:00Z"} {
			c.Budget = map[string]any{field: at, "monthly_limit_cents": 1000, "spent_cents": 1234}
			info, err = a.Preflight(t.Context())
			same(t, field+" "+at, provider.AsFault(err), provider.FaultFunds, sure, "project_budget_exceeded")
			if !slices.Contains(info.Balance, "$12.34 of $10.00 spent this month") {
				t.Errorf("%s: the bill is missing: %q", field, info.Balance)
			}
		}
	}
	for text, budget := range map[string]map[string]any{"$0.07 spent this month": {"spent_cents": 7}, "a limit of $10.00 a month": {"monthly_limit_cents": 1000}, "-$1.05 of $10.00 spent this month": {"spent_cents": -105, "monthly_limit_cents": 1000}} {
		c.Budget = budget
		if info, err = a.Preflight(t.Context()); err != nil || !slices.Contains(info.Balance, text) {
			t.Errorf("%v: %q %v", budget, info.Balance, err)
		}
	}
	c.Budget = nil
	const budget = `{"monthly_limit_cents":null,"period_start_date":null,"created_at":null,"updated_at":null`
	since := func(day string) string {
		return strings.Replace(budget, `"period_start_date":null`, `"period_start_date":`+day, 1) + `}`
	}
	says(c, "/usage/budget", 200, since(`"2028-02-29"`))
	if info, err = a.Preflight(t.Context()); err != nil || len(info.Warnings) != 1 {
		t.Errorf("a real day: %+v %v", info, err)
	}
	for _, body := range []string{
		budget + `,"stop_at":"2027-01-01T00:00:00Z","stop_at":null}`, budget + `,"Stop_At":"2027-01-01T00:00:00Z"}`, budget + `,"stop_at":"soon"}`, budget + `,"exceeded_at":"2027-01-01T1:00:00Z"}`, budget + `,"spent_cents":"7"}`,
		since(`"2026-02-31"`), since(`"2026-2-01"`), since(`"2026-02-01T00:00:00Z"`), since(`""`), since(`20260201`),
		strings.Replace(budget, `"monthly_limit_cents":null,`, ``, 1) + `}`, strings.Replace(budget, `,"updated_at":null`, ``, 1) + `}`, budget, `{}`, `[]`, `null`, ``,
	} {
		says(c, "/usage/budget", 200, body)
		info, err = a.Preflight(t.Context())
		if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultTerminal || f.Outage() || slices.Contains(info.Warnings, "the budget of the project can't be read") {
			t.Errorf("%s: %+v %v", body, info.Warnings, err)
		}
	}
	says(c, "/usage/budget", 502, envelope("BAD_GATEWAY", "DAYTONA_API"))
	if info, err = a.Preflight(t.Context()); err != nil || !slices.Contains(info.Warnings, "the budget of the project can't be read") {
		t.Errorf("%+v %v", info, err)
	}
	c.Hook = nil

	c.OrgMaxTimeout = 3600
	if info, err = a.Preflight(t.Context()); err != nil || !strings.Contains(strings.Join(info.Warnings, "\n"), "use --ttl 58m0s or less") {
		t.Errorf("%+v %v", info, err)
	}
	const none = `{"limit":null,"usage":0}`
	const others = `"total":` + none + `,"windows_concurrent":` + none + `,"persistent":` + none + `,"queued":` + none
	limits := func(timeout, live, more string) string {
		return `{"sandbox_timeout":` + timeout + `,"sandboxes":{"concurrent":` + live + `,` + others + `}` + more + `,"gpus":{"concurrent":` + none + `},"image_builds":{"concurrent":` + none + `},"storage":{"volumes":` + none + `,"images":` + none + `,"snapshots":` + none + `},"secrets_per_project":` + none + `,"api_keys_per_project":` + none + `,"api_keys_per_organization":` + none + `}`
	}
	const day, full = `{"max_seconds":86400,"ceiling_seconds":86400}`, `{"limit":1,"usage":1}`
	for body, kind := range map[string]provider.FaultKind{
		limits(day, full, `,"sandbox_resources":{"max_cores":2,"max_memory_mib":8192}`):                      provider.FaultConfig,
		limits(day, full, `,"sandbox_resources":{"max_cores":8,"max_memory_mib":65536,"max_disk_mib":1024}`): provider.FaultConfig,
		limits(`{"ceiling_seconds":86400}`, full, ``):                                                        provider.FaultTerminal,
		limits(`{"max_seconds":null,"ceiling_seconds":86400}`, full, ``):                                     provider.FaultTerminal,
		limits(`{"max_seconds":0,"ceiling_seconds":86400}`, full, ``):                                        provider.FaultTerminal,
		limits(`{"max_seconds":86400}`, full, ``):                                                            provider.FaultTerminal,
		limits(day, `{"usage":1}`, ``):                                                                       provider.FaultTerminal,
		strings.Replace(limits(day, full, ``), `"gpus"`, `"tpus"`, 1):                                        provider.FaultTerminal,
		`{"sandbox_timeout":` + day + `}`:                                                                    provider.FaultTerminal,
	} {
		says(c, "/limits", 200, body)
		if _, err := a.Preflight(t.Context()); provider.AsFault(err) == nil || provider.AsFault(err).Kind != kind || provider.AsFault(err).Effect != sure {
			t.Errorf("%s: %v", body, err)
		}
	}
	says(c, "/limits", 200, limits(day, full, ``))
	if _, err := a.Preflight(t.Context()); err != nil {
		t.Errorf("limits without those of one sandbox: %v", err)
	}
	c.Hook = nil
	c.KeyInfo = func(k map[string]any) {
		k["project_permissions"] = []string{"read:sandboxes", "delete:sandboxes", "read:limits"}
	}
	_, err = adapter(t, c, nil).Preflight(t.Context())
	same(t, "a key that can't create", provider.AsFault(err), provider.FaultAuth, sure, "permission_missing")
	before := len(c.Requests("", ""))
	if info, err = adapter(t, c, func(c *Config) { c.ReaperOnly, c.AllowUncapped, c.Image = true, false, "" }).Preflight(t.Context()); err != nil || len(c.Requests("", "")) != before+1 {
		t.Errorf("a reaper needs no more than its key: %+v %v", info, err)
	}
}

// torn gives only the first bytes of each reply to a path that ends in part, and then err.
func torn(base http.RoundTripper, part string, err error) http.RoundTripper {
	return wire(func(r *http.Request) (*http.Response, error) {
		resp, failed := base.RoundTrip(r)
		if failed == nil && strings.HasSuffix(r.URL.Path, part) {
			resp.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(io.LimitReader(resp.Body, 20), iotest.ErrReader(err)), resp.Body}
		}
		return resp, failed
	})
}

// TestATornBudgetIsNoWarning: only a budget that Daytona doesn't give out may be missing.
func TestATornBudgetIsNoWarning(t *testing.T) {
	const budget = `{"monthly_limit_cents":1000,"period_start_date":"2027-01-01","created_at":null,"updated_at":null,"exceeded_at":"2027-01-01T00:00:00Z"}`
	limits := strings.ReplaceAll(`{"sandbox_timeout":{"max_seconds":86400,"ceiling_seconds":86400},"sandboxes":{"concurrent":#,"total":#,"windows_concurrent":#,"persistent":#,"queued":#},"gpus":{"concurrent":#},"image_builds":{"concurrent":#},
		"storage":{"volumes":#,"images":#,"snapshots":#},"secrets_per_project":#,"api_keys_per_project":#,"api_keys_per_organization":#}`, "#", `{"limit":null,"usage":0}`)
	for about, tt := range map[string]struct {
		replies []int // the last one comes again and again, and each 200 is torn
		warns   bool
	}{"torn": {[]int{200}, false}, "torn, then away": {[]int{200, 503}, false}, "torn, then 403": {[]int{200, 403}, false}, "torn, then 404": {[]int{200, 404}, false}, "away, then torn": {[]int{503, 200}, false}, "away": {[]int{503}, true}, "not for this key": {[]int{403}, true}, "no such route": {[]int{404}, true}} {
		t.Run(about, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				asked := 0
				cloud := wire(func(r *http.Request) (*http.Response, error) {
					switch {
					case r.URL.Path == "/api-keys/current":
						return answer(200, strings.Replace(goodKey, `"read:limits"`, `"read:limits","read:spending"`, 1)), nil
					case strings.HasSuffix(r.URL.Path, "/limits"):
						return answer(200, limits), nil
					}
					status := tt.replies[min(asked, len(tt.replies)-1)]
					if asked++; status == 200 {
						return torn(wire(func(*http.Request) (*http.Response, error) { return answer(200, budget), nil }), "/usage/budget", io.ErrUnexpectedEOF).RoundTrip(r)
					}
					return answer(status, envelope(map[int]string{403: "FORBIDDEN", 404: "NOT_FOUND", 503: "SERVICE_UNAVAILABLE"}[status], "DAYTONA_API")), nil
				})
				a, err := New(Config{Account: account(), Image: "img_1", AllowUncapped: true, Key: func() string { return "k" }, Transport: cloud})
				if err != nil {
					t.Fatal(err)
				}
				info, err := a.Preflight(t.Context())
				if warned := slices.Contains(info.Warnings, "the budget of the project can't be read"); warned != tt.warns || (err == nil) != tt.warns || asked == 0 {
					t.Errorf("%q %v after %d requests", info.Warnings, err, asked)
				}
				if f := provider.AsFault(err); f != nil && (f.Status != 200 || f.Outage()) {
					t.Errorf("%+v", f)
				}
			})
		})
	}
}

// TestNothingOfTheKeyIsShown prints all that the engine and the logs can get hold of.
func TestNothingOfTheKeyIsShown(t *testing.T) {
	c := providertest.NewDaytona(t, false)
	a := adapter(t, c, nil)
	ref := admitted(t, a)
	if _, err := a.Exec(t.Context(), ref, command("true")); err != nil {
		t.Fatal(err)
	}
	adm, _ := a.approved(ref.ID, 0, 0)
	minted := token{reveal: func() string { return "minted_" + ref.ID }}
	raw, err := json.Marshal(struct{ T token }{minted})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []any{a, adm, *adm.client, a.bound.Load(), *a.bound.Load(), minted, string(raw), errors.Join(a.bound.Load().may("x", "y"))} {
		for _, verb := range []string{"%v", "%+v", "%#v"} {
			if text := fmt.Sprintf(verb, v); strings.Contains(text, providertest.Key) || strings.Contains(text, "minted_") || strings.Contains(text, "broad_") {
				t.Errorf("%s of %T shows a credential", verb, v)
			}
		}
	}
}

func request(method, path string) httpx.Req { return httpx.Req{Method: method, Path: path} }
