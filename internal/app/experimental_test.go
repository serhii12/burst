package app

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

const (
	boxdKey  = "bxd_0123456789abcdefghij"
	boxdSelf = "https://boxd.example.test:9555"
)

func boxdPart(options string) part {
	return part{account: provider.AccountKey{Provider: "boxd", AccountID: providertest.ProjectID}, key: fsx.NewSecret(boxdKey), options: json.RawMessage(options)}
}

// TestExperimentalGate runs in both builds. An ordinary one has no boxd in it and says how to
// get it.
func TestExperimentalGate(t *testing.T) {
	p, _, err := buildProvider(boxdPart(`{}`))
	if !experimentalBuilt {
		if err == nil || p != nil || !strings.Contains(err.Error(), "go install -tags experimental_adapters ./cmd/burst") || !strings.Contains(err.Error(), "experimental") {
			t.Errorf("an ordinary build: %v %v", p, err)
		}
	} else if err != nil || fmt.Sprintf("%T", p) != "*boxd.Adapter" {
		t.Errorf("an experimental build: %T %v", p, err)
	}
	want := `provider "aws" is unknown, want heaven, boat, instabox or agent37`
	if experimentalBuilt {
		want = `provider "aws" is unknown, want heaven, boat, instabox, agent37, boxd, e2b or daytona`
	}
	unknown := boxdPart(`{}`)
	unknown.account.Provider = "aws"
	if _, _, err := buildProvider(unknown); err == nil || err.Error() != want {
		t.Errorf("%v", err)
	}
	closed := boxdPart(`{"image":"img_1"}`)
	closed.account.Provider = "daytona"
	if p, _, err := buildProvider(closed); experimentalBuilt {
		if err != nil || fmt.Sprintf("%T", p) != "*daytona.Adapter" {
			t.Errorf("an experimental build: %T %v", p, err)
		}
	} else if err == nil || p != nil || !strings.Contains(err.Error(), `provider "daytona" is experimental`) || !strings.Contains(err.Error(), "go install -tags experimental_adapters ./cmd/burst") {
		t.Errorf("an ordinary build: %v %v", p, err)
	}
	for _, cloud := range []string{"heaven", "boat", "instabox", "agent37", "daytona", "aws"} {
		other := boxdPart(options(cloud))
		other.account.Provider, other.baseURL = cloud, boxdSelf
		if _, _, err := buildProvider(other); err == nil || !strings.Contains(err.Error(), "base_url") {
			t.Errorf("%s took a base_url: %v", cloud, err)
		}
	}
	for options, ok := range map[string]bool{
		`{}`: true, ``: true, `{"region":"nyc","deny_egress":true}`: true, `{"egress":["registry.npmjs.org"],"guest_user":"boxd"}`: true,
		`{"deny_egress":true,"deny_egress":false}`: false, `{"deny_egress":true,"Deny_Egress":false}`: false, `{"egress":["a.example"],"EGRESS":[]}`: false,
		`{"egress":["a.example"],"allow_host_bound_secrets":["A_KEY"]}`: true, `{"deny_egress":true,"allow_host_bound_secrets":[]}`: true, `{"allow_host_bound_secrets":["A_KEY"]}`: false, `{"egress":[],"allow_host_bound_secrets":["A_KEY"]}`: false,
		`{"deny_egress":true,"allow_host_bound_secrets":["A_KEY"]}`: false, `{"egress":["a.example"],"allow_host_bound_secrets":["A_KEY","A_KEY"]}`: false, `{"egress":["a.example"],"allow_host_bound_secrets":[""]}`: false,
		`{"egress":["a.example"],"allow_host_bound_secrets":["PATH"]}`: false, `{"egress":["a.example"],"allow_host_bound_secrets":"A_KEY"}`: false, `{"egress":["a.example"],"allow_host_bound_secrets":[{"name":"A_KEY"}]}`: false,
		`{"egress":["a.example"],"allow_host_bound_secrets":["A_KEY"],"Allow_Host_Bound_Secrets":[]}`: false,
		`{"shared":false}`: false, `{"env":{}}`: false, `{"base_url":"https://x.example"}`: false, `{"deny_egress":true,"egress":["a.example"]}`: false, `{"region":"N Y"}`: false, `[]`: false, `{} {}`: false,
	} {
		p, _, err := buildProvider(boxdPart(options))
		if !experimentalBuilt {
			ok = false
		}
		if (err == nil) != ok || (p != nil) != ok {
			t.Errorf("options %s: %v %v", options, p, err)
		}
	}
}

func TestExperimentalHints(t *testing.T) {
	for _, tt := range []struct {
		cloud string
		kind  provider.FaultKind
		want  string
	}{{"boxd", provider.FaultAuth, "Make a new key: https://app.boxd.sh"}, {"boxd", provider.FaultFunds, "Look at the bill: https://app.boxd.sh"}, {"boxd", provider.FaultConfig, ""},
		{"daytona", provider.FaultAuth, "Make a new key: https://app.daytona.com/dashboard/keys"}, {"daytona", provider.FaultFunds, "Look at the bill: https://app.daytona.com/dashboard/billing/wallet"}, {"daytona", provider.FaultConfig, ""}, {"aws", provider.FaultAuth, ""}} {
		if !experimentalBuilt {
			tt.want = ""
		}
		if got := fix(tt.cloud, &provider.Fault{Kind: tt.kind}); got != tt.want {
			t.Errorf("%s, %s: %q", tt.cloud, tt.kind, got)
		}
	}
	for base, want := range map[string]string{
		"": "https://boxd.sh", boxdSelf: boxdSelf, "https://boxd.example.test": "https://boxd.example.test:9443", "https://[fd00::1]:7": "https://[fd00::1]:7", "http://boxd.example.test": "", "https://a@b": "",
	} {
		if !experimentalBuilt {
			want = ""
		}
		if got := experimentalClockHost("boxd", base); got != want || experimentalClockHost("aws", base) != "" {
			t.Errorf("the clock of %q is at %q, want %q", base, got, want)
		}
	}
	if _, err := cloudDate(t.Context(), "aws", ""); err == nil || err.Error() != "no clock host for aws" {
		t.Errorf("a cloud without a clock: %v", err)
	}
}

// TestBaseURLInTheConfig loads files from the disk, also one from before there was a base_url.
func TestBaseURLInTheConfig(t *testing.T) {
	load := func(change func(accounts map[string]any), u use) (config, error) {
		var c map[string]any
		if err := json.Unmarshal([]byte(exampleConfig), &c); err != nil {
			t.Fatal(err)
		}
		change(object(t, c, "accounts"))
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(t.TempDir(), "burst")
		if err := errors.Join(os.Mkdir(dir, 0o700), os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600)); err != nil {
			t.Fatal(err)
		}
		return loadConfig(filepath.Join(dir, "config.json"), u)
	}
	boxd := func(base string) func(map[string]any) {
		return func(accounts map[string]any) {
			accounts["own"] = map[string]any{"provider": "boxd", "account_id": "o", "key_file": "k", "max_live": 1, "base_url": base}
		}
	}
	if _, err := load(func(map[string]any) {}, runsJobs); err != nil {
		t.Errorf("an old config: %v", err)
	}
	for base, ok := range map[string]bool{
		"": true, "https://boxd.example.test": true, boxdSelf: true, "https://10.0.0.7:9443": true, "http://boxd.example.test": false, "boxd.example.test": false, "https://boxd.example.test/": false,
		"https://boxd.example.test/x": false, "https://u:p@boxd.example.test": false, "https://boxd.example.test?x": false, "https://boxd.example.test#x": false, "https://boxd.example.test:0": false, "https://boxd.example.test\n": false,
	} {
		c, err := load(boxd(base), reaperOnly)
		if (err == nil) != ok || c.Accounts["own"].BaseURL != base {
			t.Errorf("base_url %q: %v", base, err)
		}
		if err != nil && !strings.Contains(err.Error(), "account own: base_url") {
			t.Errorf("base_url %q: unclear: %v", base, err)
		}
	}
	for name := range map[string]bool{"ibx-main": true, "hvn-main": true, "boat-main": true, "a37-main": true} {
		_, err := load(func(accounts map[string]any) { object(t, accounts, name)["base_url"] = boxdSelf }, runsJobs)
		if err == nil || !strings.Contains(err.Error(), "only for a self-hosted boxd cluster") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Both kinds of host hand it on, and a reaper needs no options.
	c, err := load(func(accounts map[string]any) {
		boxd(boxdSelf)(accounts)
		accounts["cloud"] = map[string]any{"provider": "boxd", "account_id": "p", "key_file": "k", "max_live": 1}
	}, reaperOnly)
	if err != nil {
		t.Fatal(err)
	}
	keys := secrets{accounts: map[string]fsx.Secret{"own": fsx.NewSecret(boxdKey), "cloud": fsx.NewSecret(boxdKey), "ibx-main": fsx.NewSecret(boxdKey)}}
	got := map[string]string{}
	build := func(p part) (provider.Provider, guestOptions, error) {
		got[p.account.String()] = p.baseURL + "|" + string(p.options)
		return providertest.NewFake("x"), guestOptions{}, nil
	}
	if _, err := c.reapers(keys, "", build); err != nil || got["boxd/o"] != boxdSelf+"|" || got["boxd/p"] != "|" {
		t.Errorf("a reaper: %v %v", got, err)
	}
	c.Profiles = map[string]profileConfig{"a": {Account: "own"}, "b": {Account: "cloud"}, "c": {Account: "ibx-main"}}
	c.Order = []string{"a", "b", "c"}
	clear(got)
	if _, err := c.profiles(keys, provider.SizeSmall, "", build); err != nil || got["boxd/o"] != boxdSelf+"|" || got["boxd/p"] != "|" || got["instabox/ws_replace_me"] != "|" {
		t.Errorf("a host that runs jobs: %v %v", got, err)
	}
}

// protoText is a field of a protobuf message that has a length, and protoNumber one that is a
// number. They are written out here, because the Adapter may not check itself.
func protoText(field int, s string) string {
	return string(binary.AppendUvarint(binary.AppendUvarint(nil, uint64(field)<<3|2), uint64(len(s)))) + s
}

func protoNumber(field int, v uint64) string {
	return string(binary.AppendUvarint(binary.AppendUvarint(nil, uint64(field)<<3), v))
}

func protoFrame(flag byte, s string) string {
	return string(binary.BigEndian.AppendUint32([]byte{flag}, uint32(len(s)))) + s
}

// smallBoxd is a cluster in one place that speaks just enough to be cleaned.
type smallBoxd struct {
	t    *testing.T
	host string // that every request must go to
	vars bool   // the org has a variable

	mu    sync.Mutex
	rows  map[string]string // machines by their ID
	calls []string
}

func (b *smallBoxd) add(id string, o provider.Owner) {
	labels, born := "", ""
	for _, k := range slices.Sorted(maps.Keys(o.Labels())) {
		entry := protoText(1, k) + protoText(2, o.Labels()[k])
		labels, born = labels+protoText(34, entry), born+protoText(4, entry)
	}
	b.rows[id] = protoText(1, id) + protoText(2, o.Name()) + protoText(5, "running") + protoNumber(15, 4) + protoNumber(16, 16<<30) + protoNumber(17, uint64(time.Now().Unix())) +
		protoText(22, o.AccountID) + protoText(23, o.AccountID) + protoNumber(26, 1) + protoNumber(30, uint64(o.Expires.Add(5*time.Minute).UnixMilli())) + labels +
		protoText(35, born) + protoText(36, born) + protoNumber(41, 1)
}

func (b *smallBoxd) RoundTrip(r *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	call := strings.TrimPrefix(r.URL.Path, "/boxd.api.v1.BoxdApi/")
	b.calls = append(b.calls, call)
	if r.URL.Scheme != "https" || r.URL.Host != b.host || r.Header.Get("Authorization") != "Bearer "+boxdKey {
		b.t.Errorf("%s went to %s", call, r.URL)
	}
	good := func(message string) string {
		return protoFrame(0, message) + protoFrame(0x80, "grpc-status:0\r\n")
	}
	id := strings.TrimPrefix(string(body[5:]), "\x0a"+string(rune(max(len(body)-7, 0))))
	reply := protoFrame(0x80, "grpc-status:5\r\n")
	switch _, alive := b.rows[id]; {
	case call == "ListOrgs":
		reply = good(protoText(1, protoText(1, providertest.ProjectID)))
	case call == "ListVars" && b.vars:
		reply = good(protoText(1, protoText(1, "TOKEN")+protoText(4, "hidden")))
	case call == "ListVars":
		reply = good("")
	case call == "ListRegions":
		reply = good(protoText(2, providertest.ProjectID))
	case call == "GetOrgMachineDefaults":
		reply = good(protoNumber(4, 8) + protoNumber(5, 32<<30))
	case call == "GetOrgMachineLimit":
		reply = good(protoNumber(3, 10) + protoNumber(4, uint64(len(b.rows))))
	case call == "GetOrgProxyAuthDefault":
		reply = good(protoNumber(1, 1))
	case call == "ListVms":
		rows := ""
		for _, k := range slices.Sorted(maps.Keys(b.rows)) {
			rows += protoText(1, b.rows[k])
		}
		reply = good(rows)
	case call == "GetVm" && alive:
		reply = good(b.rows[id])
	case call == "DestroyVm" && alive:
		delete(b.rows, id)
		reply = good("")
	case call != "GetVm" && call != "DestroyVm":
		b.t.Errorf("sent %s", call)
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/grpc-web+proto"}}, Body: io.NopCloser(strings.NewReader(reply))}, nil
}

func (b *smallBoxd) count(call string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, c := range b.calls {
		if c == call {
			n++
		}
	}
	return n
}

// TestExperimentalCloudIsCleaned runs the commands of both kinds of host against a cluster.
func TestExperimentalCloudIsCleaned(t *testing.T) {
	if !experimentalBuilt {
		h := newHost(t, "boxd")
		var out, errs output
		code := Main(t.Context(), Env{Args: []string{"doctor"}, Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errs, getenv: func(k string) string { return map[string]string{"HOME": h.home}[k] }, policyPath: h.policy, policyUID: uint32(os.Geteuid()),
			date: func(context.Context, string, string) (time.Time, error) { return time.Now(), nil }})
		if code == 0 || !strings.Contains(out.String()+errs.String(), "-tags experimental_adapters") {
			t.Errorf("exit %d\n%s%s", code, out.String(), errs.String())
		}
		return
	}
	for _, base := range []string{"", boxdSelf} {
		h := newHost(t, "boxd")
		if err := os.WriteFile(h.path("secrets", "boxd.key"), []byte(boxdKey+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cloud := &smallBoxd{t: t, host: "boxd.sh:9443", rows: map[string]string{}}
		if base != "" {
			cloud.host = strings.TrimPrefix(base, "https://")
			h.edit(func(c map[string]any) { object(t, c, "accounts", "boxd-main")["base_url"] = base })
		}
		var clocks []string
		run := func(args ...string) (int, string) {
			var out, errs output
			code := Main(t.Context(), Env{Args: args, Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errs, getenv: func(k string) string { return map[string]string{"HOME": h.home}[k] }, policyPath: h.policy, policyUID: uint32(os.Geteuid()),
				build: func(p part) (provider.Provider, guestOptions, error) { p.transport = cloud; return buildProvider(p) },
				date: func(_ context.Context, name, own string) (time.Time, error) {
					clocks = append(clocks, name+"|"+own)
					return time.Now(), nil
				}})
			return code, out.String() + errs.String()
		}
		c, err := loadConfig(h.path("config.json"), runsJobs)
		if err != nil {
			t.Fatal(err)
		}
		_, ring, _, err := c.loadSecrets()
		if err != nil {
			t.Fatal(err)
		}
		k := provider.AccountKey{Provider: "boxd", AccountID: providertest.ProjectID}
		machine := func(id string, left time.Duration) provider.Owner {
			o, err := ring.Sign(provider.Owner{Provider: k.Provider, AccountID: k.AccountID, Pool: c.Pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(left)})
			if err != nil {
				t.Fatal(err)
			}
			cloud.add(id, o)
			return o
		}

		machine("vm_new", time.Hour)
		code, text := run("doctor")
		if code != 0 || !strings.Contains(text, "1 of 10 machines in use") || !strings.Contains(text, "boxd is experimental") || !strings.Contains(text, "the cloud deletes the sandbox by itself") || !slices.Equal(clocks, []string{"boxd|" + base}) {
			t.Errorf("%q, doctor: exit %d, clocks %q\n%s", base, code, clocks, text)
		}
		machine("vm_old", -time.Hour)
		if code, text = run("reap"); code != 0 || len(cloud.rows) != 1 || cloud.rows["vm_new"] == "" || cloud.count("DestroyVm") != 1 {
			t.Errorf("%q, reap: exit %d, %d machines left\n%s", base, code, len(cloud.rows), text)
		}

		// A process has died with a job in vm_job, and since then the org got a variable.
		o := machine("vm_job", time.Hour)
		held, denied, err := h.store().Reserve(t.Context(), lease.Lease{ID: o.Lease, Pool: c.Pool, Account: k, Profile: "boxd", Expires: o.Expires}, lease.Limits{})
		if err != nil || denied != nil {
			t.Fatal(denied, err)
		}
		for _, step := range []error{
			held.Apply(lease.CreateBegins{Attempt: 1}),
			held.Apply(lease.RemoteNamed{ID: "vm_job"}),
			held.Apply(lease.BootEnds{WorkDir: "/home/boxd/burst"}),
			held.Apply(lease.JobBegins{}),
			held.Release(t.Context()),
		} {
			if step != nil {
				t.Fatal(step)
			}
		}
		cloud.vars = true
		if code, text = run("collect", o.Lease); code == 0 || cloud.count("Exec") != 0 || cloud.rows["vm_job"] != "" || !strings.Contains(text, "ambient_vars") || strings.Contains(text, "hidden") {
			t.Errorf("%q, collect: exit %d\n%s", base, code, text)
		}
		if l := h.leases()[0]; l.Debt() {
			t.Errorf("%q, collect: %+v", base, l)
		}

		// The other kind of host has no profile. Variables don't keep it from its work.
		h.edit(func(c map[string]any) { c["profiles"], c["order"] = map[string]any{}, []string{} })
		machine("vm_old", -time.Hour)
		asked := cloud.count("ListVars")
		if code, text = run("doctor", "--reaper"); code != 0 || !strings.Contains(text, "the key can list, 2 sandboxes") {
			t.Errorf("%q, doctor --reaper: exit %d\n%s", base, code, text)
		}
		if code, text = run("reap", "--stateless"); code != 0 || len(cloud.rows) != 1 || cloud.rows["vm_new"] == "" || cloud.count("ListVars") != asked {
			t.Errorf("%q, reap --stateless: exit %d, %d machines left\n%s", base, code, len(cloud.rows), text)
		}
	}
}
