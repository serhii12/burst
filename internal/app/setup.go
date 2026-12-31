package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

func (a *app) init(ctx context.Context, args []string) (int, error) {
	f := a.flags("init")
	pool := f.String("pool", "", "join the pool of another host instead of a new one")
	if pos, _, err := a.parse(ctx, f, args); err != nil {
		return 0, err
	} else if len(pos) > 0 {
		return 0, badUsage("init takes no argument")
	}
	if *pool == "" {
		*pool = provider.NewPoolID()
	} else if !provider.ValidPool(*pool) {
		return 0, badUsage(`--pool must be "p" and 16 hex digits`)
	}
	path, err := filepath.Abs(a.config)
	if err != nil {
		return 0, &usageError{err}
	}
	dir := filepath.Dir(path)
	for _, d := range []string{dir, filepath.Join(dir, "secrets"), a.stateDir(config{})} {
		if err := a.policy.checkPath(ctx, "directory", d); err != nil {
			return 0, &usageError{err}
		}
		if err := fsx.MakePrivateDir(d); err != nil {
			return 0, &usageError{err}
		}
	}
	key := make([]byte, 32)
	rand.Read(key) // never fails since Go 1.24
	first := fmt.Sprintf(`{
  "version": 1,
  "pool": %q,
  "reap_keys": { "active": "k1", "files": { "k1": "secrets/reap-k1.key" } },
  "accounts": {},
  "profiles": {},
  "order": []
}
`, *pool)
	for _, x := range []struct{ path, data string }{
		{filepath.Join(dir, "secrets", "reap-k1.key"), hex.EncodeToString(key) + "\n"},
		{path, first},
		{filepath.Join(dir, "config.example.json"), exampleConfig},
	} {
		made, err := privateFile(ctx, x.path, []byte(x.data))
		if err != nil {
			return 0, err
		}
		if made {
			a.errorf("made %s", x.path)
		} else {
			a.errorf("kept %s", x.path)
		}
	}
	a.errorf("next: add accounts and profiles (see config.example.json), put each key into secrets/, then run: burst doctor")
	a.errorf("a host that only reaps needs accounts and no profile (see: burst print reaper-config), then run: burst doctor --reaper")
	a.errorf("another host needs the same pool ID and the same secrets/reap-k1.key")
	return engine.ExitOK, nil
}

func (a *app) print(ctx context.Context, args []string) (int, error) {
	a.json = wantsJSON(nil, args) // it has no flags, but its error can still be a record
	if len(args) != 1 {
		return 0, badUsage("want: burst print cron|cron-reaper|launchd|systemd|config-example|reaper-config")
	}
	text, ok := map[string]string{"cron": cronFile, "cron-reaper": cronReaperFile, "reaper-config": reaperConfig, "launchd": launchdFile, "systemd": systemdFile, "config-example": exampleConfig}[args[0]]
	if !ok {
		return 0, badUsage("burst print doesn't know this topic, run: burst help")
	}
	_, err := fmt.Fprint(a.Stdout, text)
	return engine.ExitOK, err
}

const cronFile = `# /etc/cron.d/burst-reap: delete expired burst sandboxes every minute.
# Mode A: replace <USER> with the Linux user that runs burst jobs here.
# Mode B has a file of its own, burst-reap-ctl. It can run next to this one.
MAILTO=""
* * * * * <USER> /usr/local/bin/burst reap --quiet 2>&1 | logger -t burst-reap
`

const cronReaperFile = `# /etc/cron.d/burst-reap-ctl: delete expired burst sandboxes every minute.
# Mode B: the user burst-ctl holds its own keys, which only list and delete.
# It waits until /etc/burst/reaper/config.json exists.
MAILTO=""
* * * * * burst-ctl test ! -f /etc/burst/reaper/config.json || /usr/local/bin/burst reap --stateless --quiet --config /etc/burst/reaper/config.json 2>&1 | logger -t burst-reap-ctl
`

const launchdFile = `<?xml version="1.0" encoding="UTF-8"?>
<!-- ~/Library/LaunchAgents/burst-reap.plist
     load it with: launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/burst-reap.plist -->
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>burst-reap</string>
  <key>ProgramArguments</key>
  <array><string>/usr/local/bin/burst</string><string>reap</string><string>--quiet</string></array>
  <key>StartInterval</key><integer>60</integer>
  <key>ProcessType</key><string>Background</string>
</dict>
</plist>
`

const systemdFile = `# /etc/systemd/system/burst-reap.service
[Unit]
Description=Delete expired burst sandboxes
After=network-online.target

[Service]
Type=oneshot
User=burst-ctl
ExecStart=/usr/local/bin/burst reap --stateless --quiet --config /etc/burst/reaper/config.json
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
StateDirectory=burst-ctl
StateDirectoryMode=0700

# /etc/systemd/system/burst-reap.timer
[Timer]
OnCalendar=minutely
AccuracySec=5s

[Install]
WantedBy=timers.target
`

const exampleConfig = `{
  "version": 1,
  "pool": "p3f9a1c2e4b5d6f70",
  "reap_keys": {
    "active": "k1",
    "files": { "k1": "secrets/reap-k1.key" }
  },
  "patch_dir": "",
  "defaults": {
    "ttl": "45m",
    "job_timeout": "30m",
    "size": "medium",
    "parallel": 8,
    "max_attempts": 2,
    "patch_mode": "auto"
  },
  "reap": { "skew": "2m", "orphan_grace": "15m", "create_grace": "10m", "per_account": "40s" },
  "accounts": {
    "ibx-main": { "provider": "instabox", "account_id": "ws_replace_me", "key_file": "secrets/instabox.key",
                  "max_live": 40, "starts_per_min": 25, "starts_per_hour": 180, "starts_per_day": 450, "max_http_inflight": 48 },
    "hvn-main": { "provider": "heaven", "account_id": "00000000-0000-0000-0000-000000000000", "key_file": "secrets/heaven.key",
                  "max_live": 30, "starts_per_min": 20, "starts_per_hour": 200, "starts_per_day": 600, "max_http_inflight": 40 },
    "boat-main": { "provider": "boat", "account_id": "team_replace_me", "key_file": "secrets/boat.key",
                   "max_live": 30, "starts_per_min": 10, "starts_per_hour": 55, "starts_per_day": 180, "max_http_inflight": 64 },
    "a37-main": { "provider": "agent37", "account_id": "a37-burst", "key_file": "secrets/agent37.key",
                  "max_live": 16, "starts_per_min": 10, "starts_per_hour": 120, "starts_per_day": 400, "max_http_inflight": 32 }
  },
  "profiles": {
    "ibx":   { "account": "ibx-main", "max_live": 20, "options": { "template_id": "agent-browser" } },
    "hvn":   { "account": "hvn-main", "max_live": 20, "options": { "snapshot": "burst-node22", "guest_user": "user" } },
    "boat":  { "account": "boat-main", "max_live": 20, "options": { "org": "team_replace_me", "from": "burst-node22" } },
    "a37eu": { "account": "a37-main", "max_live": 8, "max_source_bytes": 16777216,
               "options": { "type": "vm", "region": "eu", "template": "agent37-ubuntu", "guest_user": "ubuntu", "wait_docker": true, "allow_auto_top_up": false } }
  },
  "order": ["ibx", "hvn", "boat", "a37eu"],
  "policy": { "require_native_delete": false },
  "source": { "deny": [], "allow_secret": [], "max_bytes": 536870912, "allow_symlinks": false },
  "patch": { "max_bytes": 33554432, "max_blob": 20971520, "max_files": 2000, "allow_binary": false, "allow_symlinks": false, "deny": [], "warn": [] }
}
`

// reaperConfig is the whole config of a host that only deletes. It needs no
// profile, because nothing is ever created there.
const reaperConfig = `{
  "version": 1,
  "pool": "p3f9a1c2e4b5d6f70",
  "reap_keys": {
    "active": "k1",
    "files": { "k1": "secrets/reap-k1.key" }
  },
  "accounts": {
    "ibx-main": { "provider": "instabox", "account_id": "ws_replace_me", "key_file": "secrets/instabox.key", "max_live": 1 },
    "hvn-main": { "provider": "heaven", "account_id": "00000000-0000-0000-0000-000000000000", "key_file": "secrets/heaven.key", "max_live": 1 },
    "boat-main": { "provider": "boat", "account_id": "team_replace_me", "key_file": "secrets/boat.key", "max_live": 1 },
    "a37-main": { "provider": "agent37", "account_id": "a37-burst", "key_file": "secrets/agent37.key", "max_live": 1 }
  }
}
`

// check is one line of the doctor.
type check struct {
	Name   string `json:"check"`
	Level  string `json:"level"` // ok, warn or fail
	Detail string `json:"detail,omitempty"`
	Next   string `json:"next,omitzero"`
}

// visit is one run of the doctor.
type visit struct {
	a   *app
	bad bool
}

func (v *visit) say(level, name, format string, args ...any) {
	v.advise(level, name, "", format, args...)
}

// advise also names the command that helps. The text for a person says so already.
func (v *visit) advise(level, name, next, format string, args ...any) {
	v.bad = v.bad || level == "fail"
	c := check{Name: name, Level: level, Detail: v.a.hide(engine.Printable(fmt.Sprintf(format, args...))), Next: next}
	if v.a.json {
		last(v.a, c)
	} else {
		v.a.printf("%-4s  %s: %s\n", c.Level, c.Name, c.Detail)
	}
}

func (v *visit) judge(name string, err error, format string, args ...any) {
	if err != nil {
		v.say("fail", name, "%v", err)
	} else {
		v.say("ok", name, format, args...)
	}
}

func (a *app) doctor(ctx context.Context, args []string) (int, error) {
	f := a.flags("doctor")
	reaper := f.Bool("reaper", false, "check a host that only deletes, with keys that only list and delete")
	if pos, _, err := a.parse(ctx, f, args); err != nil {
		return 0, err
	} else if len(pos) > 0 {
		return 0, badUsage("doctor takes no argument")
	}
	v, u := &visit{a: a}, runsJobs
	if *reaper {
		u = reaperOnly
	}
	v.policy(ctx)
	if u == runsJobs {
		_, err := gitx.New(ctx, "/")
		v.judge("git", err, "2.40 or newer")
	}
	rd, err := a.startDefault(ctx, u)
	if err != nil {
		a.recall()
	}
	v.judge("config", err, "%s is private and valid", a.config)
	if err != nil {
		return engine.ExitUsage, nil
	}
	v.state(rd.store.Dir())
	if rd.partial != nil {
		v.say("fail", "profiles", "%v", rd.partial)
	}
	if len(rd.names) == 0 {
		v.say("fail", "profiles", "none, add one to the config")
	}
	if u == reaperOnly {
		v.sweeps(ctx, rd)
	} else {
		v.accounts(ctx, rd)
		v.backstops(rd)
	}
	v.clocks(ctx, rd)
	v.reaper(rd.store, u)
	v.leases(rd.store)
	if v.bad {
		return engine.ExitJobFailed, nil
	}
	return engine.ExitOK, nil
}

// startDefault builds the engine for the size that an ordinary run would take, so
// that the plan of each account is compared with it.
func (a *app) startDefault(ctx context.Context, u use) (ready, error) {
	c, store, err := a.load(ctx, u)
	if err != nil {
		return ready{}, err
	}
	size, _ := provider.ParseSize(c.Defaults.Size) // load has checked it
	return a.assemble(c, store, size, u)
}

func (v *visit) policy(ctx context.Context) {
	if _, err := os.Lstat(v.a.policyPath); errors.Is(err, fs.ErrNotExist) {
		v.say("ok", "host policy", "none on this machine")
		return
	}
	p := v.a.policy
	v.say("ok", "host policy", "%d users and %d directories are off limits", len(p.ForbidUsers), len(p.ForbidRoots))
	for _, root := range p.blindSpots(ctx) {
		v.say("warn", "host policy", "this user can't look at %s, so burst only accepts directories of its own here. If it is a link, add its target to forbid_roots", root)
	}
}

func (v *visit) state(dir string) {
	kind, local, err := fsx.FileSystem(dir)
	if err == nil && !local {
		err = fmt.Errorf("%s is on %s, locks need a local disk", dir, kind)
	}
	v.judge("state", err, "%s is private and on a local disk (%s)", dir, kind)
	if full, err := fsx.FlushesDrive(dir); err != nil {
		v.say("fail", "state", "%v", err)
	} else if !full {
		v.say("warn", "state", "%s has no full flush, so a power cut can lose the newest lease. Reap finds its sandbox by the labels", kind)
	}
}

// accounts asks each profile, because two of one account can differ.
func (v *visit) accounts(ctx context.Context, rd ready) {
	for _, r := range rd.engine.Preflight(ctx, nil) {
		name := fmt.Sprintf("profile %s on %s", r.Profile, r.Account)
		good := strings.Join(append([]string{fmt.Sprintf("plan %q", r.Info.Plan)}, r.Info.Balance...), ", ")
		if r.Err != nil {
			good = ""
			if hint := fix(r.Account.Provider, r.Err); hint != "" {
				r.Err = fmt.Errorf("%w. %s", r.Err, hint)
			}
		}
		v.judge(name, r.Err, "%s", good)
		for _, w := range r.Info.Warnings {
			v.say("warn", name, "%s", w)
		}
	}
}

// fix says where a person repairs an account, unless err already does.
func fix(cloud string, err error) string {
	text, page := "", map[string]string{}
	switch provider.AsFault(err).Kind {
	case provider.FaultAuth:
		text, page = "Make a new key: ", map[string]string{
			"heaven": "https://heaven.dev/docs/keys", "boat": "boat api-key create", "instabox": "https://dashboard.instabox.sh/api-keys", "agent37": "https://www.agent37.com/dashboard/cloud/api-keys"}
	case provider.FaultFunds:
		text, page = "Look at the bill: ", map[string]string{
			"heaven": "https://heaven.dev/docs/spending", "boat": "https://boat.dev/dashboard", "instabox": "https://dashboard.instabox.sh/card", "agent37": "https://www.agent37.com/dashboard/cloud/billing"}
	}
	where := page[cloud]
	if where == "" {
		text, where = experimentalFix(cloud, provider.AsFault(err).Kind)
	}
	if where == "" || strings.Contains(err.Error(), where) {
		return ""
	}
	return text + where
}

// sweeps proves that each key of a reaper can list. A scan that deletes nothing
// needs no other permission, so a preflight for jobs would only mislead.
func (v *visit) sweeps(ctx context.Context, rd ready) {
	rep, err := rd.engine.Reap(ctx, engine.ReapOptions{Stateless: true, DryRun: true, Skew: time.Duration(rd.c.Reap.Skew), PerAccount: time.Duration(rd.c.Reap.PerAccount)})
	if err != nil || rep.Busy {
		v.say("warn", "accounts", "another reap is running, try again (%v)", err)
		return
	}
	for _, acc := range rep.Accounts {
		name := "account " + acc.Account
		if !acc.ListOK {
			v.say("fail", name, "the key can't list: %s", strings.Join(acc.Errors, "; "))
			continue
		}
		v.say("ok", name, "the key can list, %d sandboxes of this pool", acc.Seen)
		if acc.Alerts > 0 {
			v.say("fail", name, "%d sandboxes have no valid proof. Does this host have the same reap key?", acc.Alerts)
		}
		if strings.HasPrefix(acc.Account, "boat/") {
			v.say("warn", name, "check the scopes of the key: sandbox.read and sandbox.delete. The ci preset can only delete what the same key made")
		}
	}
	v.say("warn", "delete permission", "only a real delete can prove it, see docs/providers.md for the scopes")
}

func (v *visit) backstops(rd ready) {
	for _, p := range rd.names {
		t := p.Provider.Traits()
		level, text := "ok", map[provider.Backstop]string{
			provider.BackstopHardDelete: "the cloud deletes the sandbox by itself",
			provider.BackstopHardStop:   "the cloud stops the sandbox by itself, reap deletes the rest",
			provider.BackstopIdleOnly:   "the cloud only acts on an idle sandbox, so keep reap running",
		}[t.Backstop]
		if text == "" || p.NativeDelete && t.Backstop != provider.BackstopHardDelete {
			level, text = "warn", "the policy keeps this profile from running jobs"
		}
		v.say(level, "backstop "+p.Name, "%s", text)
	}
}

func (v *visit) reaper(s *lease.Store, u use) {
	switch last, err := engine.ReadReapStatus(s); {
	case errors.Is(err, fs.ErrNotExist) && u == reaperOnly:
		v.advise("warn", "reaper", "burst print cron-reaper", "has never run here, see: burst print cron-reaper")
	case errors.Is(err, fs.ErrNotExist):
		v.advise("warn", "reaper", "burst print cron", "has never run here, see: burst print cron")
	case err != nil:
		v.say("fail", "reaper", "%v", err)
	case time.Since(last.Time) > 5*time.Minute:
		v.say("warn", "reaper", "last ran %s", last.Time.Local().Format(time.DateTime))
	case last.ExitCode() != 0:
		next := nextReap
		if u == reaperOnly {
			next += " --stateless"
		}
		v.advise("fail", "reaper", next, "the last run had problems, run: burst reap")
	default:
		v.say("ok", "reaper", "last ran %s", last.Time.Local().Format(time.DateTime))
	}
}

func (v *visit) leases(s *lease.Store) {
	leases, err := s.List()
	open := 0
	for _, l := range leases {
		if l.Debt() && time.Now().After(l.Expires) {
			open++
		}
	}
	if err == nil && open > 0 {
		v.advise("fail", "leases", nextReap, "%d are past their expiry and not confirmed deleted, run: burst reap", open)
		return
	}
	v.judge("leases", err, "%d known, none is overdue", len(leases))
}

// clocks compares this clock with the one of each cloud. A wrong clock would sign
// a wrong expiry, and a reaper on another host would act on it.
func (v *visit) clocks(ctx context.Context, rd ready) {
	own := map[provider.AccountKey]string{}
	for _, a := range rd.c.Accounts {
		own[provider.AccountKey{Provider: a.Provider, AccountID: a.AccountID}] = a.BaseURL
	}
	type clock struct{ cloud, baseURL string }
	seen := map[clock]bool{{cloud: "fake"}: true}
	for _, p := range rd.names {
		k := p.Provider.Traits().Account
		name, base := k.Provider, own[k]
		if seen[clock{name, base}] {
			continue
		}
		seen[clock{name, base}] = true
		date, err := v.a.date(ctx, name, base)
		skew := time.Since(date).Round(time.Second)
		switch {
		case err != nil:
			v.say("warn", "clock", "can't compare with %s: %v", name, err)
		case skew.Abs() > time.Duration(rd.c.Reap.Skew):
			v.say("fail", "clock", "differs from %s by %s, fix the time of this machine", name, skew)
		default:
			v.say("ok", "clock", "within %s of %s", max(skew.Abs(), time.Second), name)
		}
	}
}

// cloudDate reads the Date header of the public site of a cloud, or of the cluster at baseURL.
// It sends no key.
func cloudDate(ctx context.Context, cloud, baseURL string) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	host := map[string]string{"heaven": "https://heaven.dev", "boat": "https://boat.dev", "instabox": "https://api.instabox.sh", "agent37": "https://api.agent37.com"}[cloud]
	if host == "" {
		host = experimentalClockHost(cloud, baseURL)
	}
	if host == "" {
		return time.Time{}, fmt.Errorf("no clock host for %s", cloud)
	}
	var h http.Header
	resp, err := httpx.New(httpx.Options{UserAgent: "burst/" + Version}).Stream(ctx, httpx.Req{Method: http.MethodHead, Path: host + "/", Replay: true, NoAuth: true})
	if se, ok := errors.AsType[*httpx.StatusError](err); ok {
		h = se.Header // each answer has a date
	} else if err != nil {
		return time.Time{}, err
	} else {
		h = resp.Header
		resp.Body.Close()
	}
	return http.ParseTime(h.Get("Date"))
}
