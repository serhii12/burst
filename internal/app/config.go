package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

type duration time.Duration

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`want a duration such as "45m"`)
	}
	v, err := parseDuration(s)
	*d = duration(v)
	return err
}

func parseDuration(s string) (time.Duration, error) {
	unit := time.Duration(1)
	text := s
	if days, ok := strings.CutSuffix(s, "d"); ok {
		unit, text = 24, days+"h"
	}
	v, err := time.ParseDuration(text)
	if err != nil || v < 0 || v > 10*365*24*time.Hour/unit {
		return 0, errors.New("not a valid duration, want one such as 45m") // without s, which can be a key
	}
	return v * unit, nil
}

type config struct {
	Version  int    `json:"version"`
	Pool     string `json:"pool"`
	ReapKeys struct {
		Active string            `json:"active"`
		Files  map[string]string `json:"files"`
	} `json:"reap_keys"`
	StateDir string `json:"state_dir"`
	PatchDir string `json:"patch_dir"`
	Defaults struct {
		TTL         duration `json:"ttl"`
		JobTimeout  duration `json:"job_timeout"`
		Size        string   `json:"size"`
		Parallel    int      `json:"parallel"`
		MaxAttempts int      `json:"max_attempts"`
		PatchMode   string   `json:"patch_mode"`
		MaxLog      int64    `json:"max_log"`
		MaxReport   int64    `json:"max_report"`
	} `json:"defaults"`
	Reap struct {
		Skew        duration `json:"skew"`
		OrphanGrace duration `json:"orphan_grace"`
		CreateGrace duration `json:"create_grace"`
		PerAccount  duration `json:"per_account"`
	} `json:"reap"`
	Accounts map[string]accountConfig `json:"accounts"`
	Profiles map[string]profileConfig `json:"profiles"`
	Order    []string                 `json:"order"`
	// Hooks stay raw, so that a mistake in one stops only the burst up that names it, and no reap.
	Hooks  map[string]json.RawMessage `json:"hooks"`
	Policy struct {
		RequireNativeDelete bool `json:"require_native_delete"`
	} `json:"policy"`
	Source struct {
		Deny          []string `json:"deny"`
		AllowSecret   []string `json:"allow_secret"`
		MaxBytes      int64    `json:"max_bytes"`
		MaxFile       int64    `json:"max_file"`
		AllowSymlinks bool     `json:"allow_symlinks"`
	} `json:"source"`
	Patch struct {
		MaxBytes      int64    `json:"max_bytes"`
		MaxBlob       int64    `json:"max_blob"`
		MaxExpanded   int64    `json:"max_expanded"`
		MaxFiles      int      `json:"max_files"`
		AllowBinary   bool     `json:"allow_binary"`
		AllowSymlinks bool     `json:"allow_symlinks"`
		Deny          []string `json:"deny"`
		Warn          []string `json:"warn"`
	} `json:"patch"`

	dir string
}

type accountConfig struct {
	Provider        string `json:"provider"`
	AccountID       string `json:"account_id"`
	KeyFile         string `json:"key_file"`
	BaseURL         string `json:"base_url,omitempty"`
	MaxLive         int    `json:"max_live"`
	StartsPerMin    int    `json:"starts_per_min"`
	StartsPerHour   int    `json:"starts_per_hour"`
	StartsPerDay    int    `json:"starts_per_day"`
	MaxHTTPInFlight int    `json:"max_http_inflight"`
	HTTPPerMin      int    `json:"http_per_min"`

	ProtectedIDs []string `json:"protected_ids,omitempty"`
}

// An empty one must not pass for one that is left out, because that makes a stock sandbox.
type templateID string

func (t *templateID) UnmarshalJSON(b []byte) error {
	var id *string
	if json.Unmarshal(b, &id) != nil || id == nil || *id == "" {
		return errors.New("fork_of must be a sandbox ID such as bx_abcdef23, or be left out")
	}
	*t = templateID(*id)
	return nil
}

// The same holds for an empty one of these, which makes a strict profile.
type choice string

func (c *choice) UnmarshalJSON(b []byte) error {
	var s *string
	if json.Unmarshal(b, &s) != nil || s == nil || *s == "" {
		return errors.New("allow_provider_agents and environment must be a text, or be left out")
	}
	*c = choice(*s)
	return nil
}

type profileConfig struct {
	Account        string          `json:"account"`
	MaxLive        int             `json:"max_live"`
	MaxSourceBytes int64           `json:"max_source_bytes"`
	BootTimeout    duration        `json:"boot_timeout"`
	RequireTools   []string        `json:"require_tools"`
	Options        json.RawMessage `json:"options"`
}

func strict[T any](raw []byte, into *T) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("there is text after the JSON value")
	}
	return nil
}

func defaults() config {
	var c config
	c.Defaults.TTL, c.Defaults.JobTimeout = duration(45*time.Minute), duration(30*time.Minute)
	c.Defaults.Size, c.Defaults.Parallel, c.Defaults.MaxAttempts = "medium", 8, 2
	c.Defaults.PatchMode, c.Defaults.MaxLog = "auto", 16<<20
	c.Defaults.MaxReport = 64 << 20
	c.Reap.Skew, c.Reap.OrphanGrace = duration(2*time.Minute), duration(15*time.Minute)
	c.Reap.CreateGrace, c.Reap.PerAccount = duration(10*time.Minute), duration(40*time.Second)
	c.Source.MaxBytes, c.Source.MaxFile = 512<<20, 64<<20
	p := patch.DefaultPolicy()
	c.Patch.MaxBytes, c.Patch.MaxBlob, c.Patch.MaxExpanded, c.Patch.MaxFiles = p.MaxBytes, p.MaxBlob, p.MaxExpanded, p.MaxFiles
	return c
}

type use uint8

const (
	runsJobs use = iota
	reaperOnly
	endsSessions // also after their profile has left the config
)

// The decoder ignores the case of a field and takes the last of two, so a second "Protected_IDs" would
// open what the first one closes. The body of a hook waits for the burst up that names it.
func unambiguous(raw []byte) error {
	return httpx.UnambiguousBut(raw, func(path []string) httpx.Naming {
		switch {
		case len(path) == 2 && strings.EqualFold(path[0], "hooks"):
			return httpx.Opaque
		case len(path) == 1 && (path[0] == "accounts" || path[0] == "profiles"), slices.Equal(path, []string{"reap_keys", "files"}):
			return httpx.Exact // these are names of the user
		}
		return httpx.Folded
	})
}

// The file decides where keys come from, so it and its directory must be private.
func loadConfig(path string, u use) (config, error) {
	c := defaults()
	raw, err := fsx.ReadPrivate(filepath.Dir(path), filepath.Base(path), 1<<20)
	if err != nil {
		return c, err
	}
	if err := errors.Join(strict(raw, &c), unambiguous(raw)); err != nil {
		return c, fmt.Errorf("config %s: %w", path, err)
	}
	c.dir = filepath.Dir(path)
	if err := c.check(u); err != nil {
		return c, fmt.Errorf("config %s: %w", path, err)
	}
	return c, nil
}

func (c config) check(u use) error {
	var errs []error
	want := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	want(u != reaperOnly || len(c.Accounts) > 0, "accounts: add each cloud account that this host must clean, see: burst print reaper-config")
	want(c.Version == 1, "version must be 1")
	want(provider.ValidPool(c.Pool), `pool must be "p" and 16 hex digits, run: burst init`)
	want(c.ReapKeys.Files[c.ReapKeys.Active] != "", "reap_keys.active must name one of reap_keys.files")
	_, okSize := provider.ParseSize(c.Defaults.Size)
	want(okSize, "defaults.size must be small, medium or large")
	want(slices.Contains([]string{"auto", "always", "never"}, c.Defaults.PatchMode), "defaults.patch_mode must be auto, always or never")
	want(c.Defaults.Parallel > 0 && c.Defaults.MaxAttempts > 0 && c.Defaults.MaxLog > 0, "defaults: parallel, max_attempts and max_log must be positive")
	want(c.Defaults.MaxReport > 0 && c.Defaults.MaxReport <= maxReport, "defaults.max_report must be 1 to %d", maxReport)
	want(c.Source.MaxBytes > 0 && c.Source.MaxFile > 0, "source: limits must be positive")
	want(c.Patch.MaxBytes > 0 && c.Patch.MaxBlob > 0 && c.Patch.MaxExpanded > 0 && c.Patch.MaxFiles > 0, "patch: limits must be positive")
	want(time.Duration(c.Reap.Skew) >= 30*time.Second && time.Duration(c.Reap.Skew) <= 10*time.Minute, "reap.skew must be 30s to 10m")
	want(time.Duration(c.Reap.PerAccount) >= 5*time.Second, "reap.per_account must be 5s or more")
	want(c.StateDir == "" || filepath.IsAbs(c.StateDir), "state_dir must be absolute")
	want(c.PatchDir == "" || filepath.IsAbs(c.PatchDir), "patch_dir must be absolute")
	for _, list := range [][]string{c.Source.Deny, c.Patch.Deny, c.Patch.Warn} {
		for _, p := range list {
			// A "!" here would open a path of the built-in list.
			want(gitx.ValidPattern(p) && !strings.HasPrefix(p, "!"), "pattern %q is not valid", p)
		}
	}
	used := map[string]bool{}
	seen := map[provider.AccountKey]string{}
	for name, p := range c.Profiles {
		a, ok := c.Accounts[p.Account]
		want(ok, "profile %s: account %q doesn't exist", name, p.Account)
		var template struct {
			ForkOf templateID `json:"fork_of"`
		}
		if len(p.Options) > 0 {
			err := json.Unmarshal(p.Options, &template)
			want(err == nil, "profile %s: options are not valid: %v", name, err)
		}
		want(template.ForkOf == "" || slices.Contains(a.ProtectedIDs, string(template.ForkOf)), "profile %s: fork_of needs its template %q in protected_ids of account %q, so that nothing deletes it", name, template.ForkOf, p.Account)
		used[p.Account] = true
		want(p.MaxLive >= 0 && p.MaxSourceBytes >= 0, "profile %s: a limit is negative", name)
		want(slices.Contains(c.Order, name), "profile %s is missing in order", name)
	}
	for name, a := range c.Accounts {
		k := provider.AccountKey{Provider: a.Provider, AccountID: a.AccountID}
		want(a.AccountID != "" && a.KeyFile != "", "account %s: account_id and key_file are needed", name)
		if a.BaseURL != "" {
			_, _, err := httpx.Origin(a.BaseURL)
			want(a.Provider == "boxd", "account %s: base_url is only for a self-hosted boxd cluster", name)
			want(err == nil, "account %s: base_url: %v", name, err)
		}
		want(a.MaxLive > 0, "account %s: max_live must be positive", name)
		want(a.StartsPerMin >= 0 && a.StartsPerHour >= 0 && a.StartsPerDay >= 0 && a.MaxHTTPInFlight >= 0 && a.HTTPPerMin >= 0, "account %s: a limit is negative", name)
		for i, id := range a.ProtectedIDs {
			want(id != "" && !strings.ContainsFunc(id, func(r rune) bool { return r <= ' ' || r > '~' }), "account %s: protected_ids: entry %d is no sandbox ID", name, i+1)
			want(slices.Index(a.ProtectedIDs, id) == i, "account %s: protected_ids has an ID twice", name)
		}
		want(used[name] || u != runsJobs, "account %s has no profile, so nothing would clean it up", name)
		want(seen[k] == "", "accounts %s and %s are the same cloud account", name, seen[k])
		seen[k] = name
	}
	for i, name := range c.Order {
		_, ok := c.Profiles[name]
		want(ok, "order: profile %q doesn't exist", name)
		want(slices.Index(c.Order, name) == i, "order: %q appears twice", name)
	}
	return errors.Join(errs...)
}

func (c config) patchPolicy() patch.Policy {
	return patch.Policy{
		MaxBytes: c.Patch.MaxBytes, MaxBlob: c.Patch.MaxBlob, MaxExpanded: c.Patch.MaxExpanded, MaxFiles: c.Patch.MaxFiles,
		AllowBinary: c.Patch.AllowBinary, AllowSymlinks: c.Patch.AllowSymlinks, Deny: c.Patch.Deny, Warn: c.Patch.Warn,
	}
}
