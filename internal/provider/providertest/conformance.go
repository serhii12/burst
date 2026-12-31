package providertest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	lookups    = 5                // lists that may stay empty after a lost create reply
	sendMargin = 30 * time.Second // no command leaves this close to the expiry
)

// Harness is one Adapter under test. The same suite runs on the Fake, on every
// Adapter against its simulated cloud, and with -tags live on the real clouds.
type Harness struct {
	Provider provider.Provider
	Keys     *provider.Keyring
	Pool     string
	TTL      time.Duration
	Poll     time.Duration // pause between Inspect calls
	Sizes    []int         // file sizes to move

	Rejected provider.Provider // the same cloud with a key that it refuses, or nil
	Sent     func() int        // the requests of Rejected so far
	Secret   string            // that key, which no error may show
	Sealed   []string          // "host:port" places that the guest must not reach, or nil
}

// TestKeyring returns a keyring with one fixed key.
func TestKeyring(t testing.TB) *provider.Keyring {
	t.Helper()
	k, err := provider.NewKeyring("k1", map[string][]byte{"k1": bytes.Repeat([]byte{7}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// claim is the sandbox that one run of the suite pays for. It knows every ID that
// the cloud ever named, so that a broken step can't leave a machine behind.
type claim struct {
	h      Harness
	owner  provider.Owner
	ref    provider.Ref
	extra  []provider.Ref // machines that only a replay or a list has named
	unsure bool           // a create may have made a machine without telling its ID
	// everNameless is set once a list has shown one of them without its ID. No later list
	// and no error takes that back.
	everNameless bool
	calls        int // commands so far, for a new call ID each time
}

func (c *claim) spec() provider.Spec {
	return provider.Spec{Owner: c.owner, Attempt: 1, Size: provider.SizeSmall, TTL: c.h.TTL}
}

// create asks twice with one key, which must give one sandbox.
func (c *claim) create(ctx context.Context) error {
	c.unsure = true
	obs, err := c.h.Provider.Create(ctx, c.spec())
	c.ref = obs.Ref
	if err != nil {
		c.unsure = lostID(obs, err)
		return err
	}
	if c.ref.ID == "" {
		return errors.New("the reply has no ID")
	}
	c.unsure = false
	again, err := c.h.Provider.Create(ctx, c.spec())
	if again.Ref.ID != "" && again.Ref.ID != c.ref.ID {
		c.extra = append(c.extra, again.Ref)
	}
	c.unsure = lostID(again, err)
	if err != nil || again.Ref.ID != c.ref.ID {
		return errors.Join(fmt.Errorf("a replay gave %q, want %q", again.Ref.ID, c.ref.ID), err)
	}
	return nil
}

// lostID reports whether a create may have made a machine that nobody named.
func lostID(obs provider.Observation, err error) bool {
	return err != nil && obs.Ref.ID == "" && provider.AsFault(err).Effect != provider.EffectRejected
}

func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// boot waits until the sandbox is ready, and proves that it is the right one
// before anything runs in it.
func (c *claim) boot(ctx context.Context) error {
	for {
		obs, err := c.h.Provider.Inspect(ctx, c.ref)
		switch {
		case err != nil:
			return err
		case obs.Ref.ID != c.ref.ID:
			return fmt.Errorf("the answer about sandbox %s names %q", c.ref.ID, obs.Ref.ID)
		case obs.Phase == provider.PhaseFailed || obs.Phase == provider.PhaseGone:
			return fmt.Errorf("the sandbox is %s (%s)", obs.Phase, obs.Reason)
		case obs.Phase == provider.PhaseReady:
			c.ref = obs.Ref
			c.ref.NotAfter = c.owner.Expires.Add(-sendMargin)
			if obs.Owner != c.owner {
				return fmt.Errorf("the owner is %+v, want %+v", obs.Owner, c.owner)
			}
			return c.h.Keys.Verify(obs.Owner)
		}
		if err := pause(ctx, c.h.Poll); err != nil {
			return err
		}
	}
}

// scan lists the machines of this lease and counts them. All must carry the exact proof.
// It remembers each one at once, because the list can still break after that row.
func (c *claim) scan(ctx context.Context) (rows int, err error) {
	for sb, err := range c.h.Provider.List(ctx, c.h.Pool) {
		switch {
		case err != nil:
			return rows, fmt.Errorf("lease %s may have a sandbox: %w", c.owner.Lease, err)
		case sb.RawLabels[provider.LabelLease] != c.owner.Lease || sb.Phase == provider.PhaseGone:
			continue
		case sb.Owner != c.owner:
			return rows, fmt.Errorf("sandbox %s names lease %s without its proof, look at it yourself", sb.ID, c.owner.Lease)
		case sb.ID == "":
			c.everNameless = true
		case sb.ID != c.ref.ID && !slices.ContainsFunc(c.extra, func(r provider.Ref) bool { return r.ID == sb.ID }):
			c.extra = append(c.extra, provider.Ref{ID: sb.ID})
		}
		rows++
	}
	return rows, nil
}

// reconcile finds the machine of a create whose reply got lost. A list can lag,
// so an empty one is asked for again, and proves nothing in the end.
func (c *claim) reconcile(ctx context.Context) error {
	for try := range lookups {
		if err := pause(ctx, time.Duration(try)*c.h.Poll); err != nil {
			return fmt.Errorf("lease %s may have a sandbox: %w", c.owner.Lease, err)
		}
		rows, err := c.scan(ctx)
		if err != nil {
			return err
		}
		// In the end the list may know the first machine and no second one. One without an
		// ID can't be deleted, so it stays a doubt.
		if !c.everNameless && (len(c.extra) > 0 || rows > 0 && try == lookups-1) {
			c.unsure = false
			return nil
		}
	}
	if c.everNameless {
		return fmt.Errorf("lease %s has a sandbox that the cloud lists without an ID, look at it yourself", c.owner.Lease)
	}
	return fmt.Errorf("lease %s may still get a sandbox, %d lists don't show it", c.owner.Lease, lookups)
}

// remove deletes everything that this run made, and touches nothing without the
// exact proof of this run. It stays an error while a machine may be unknown.
func (c *claim) remove(ctx context.Context) error {
	var errs []error
	if c.unsure {
		errs = append(errs, c.reconcile(ctx))
	}
	for i, ref := range append([]provider.Ref{c.ref}, c.extra...) {
		if ref.ID == "" {
			continue
		}
		gone, err := c.vet(ctx, ref.ID)
		if err == nil && !gone {
			err = c.wipe(ctx, ref, fmt.Sprintf("%s-d%d", c.owner.Lease, i))
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// vet asks the cloud whose a machine is, with some patience for an outage. It gives no
// error only for one that is gone, or that carries the exact proof of this run.
func (c *claim) vet(ctx context.Context, id string) (gone bool, err error) {
	for try := range lookups {
		if err := pause(ctx, time.Duration(try)*c.h.Poll); err != nil {
			return false, fmt.Errorf("whose is sandbox %s: %w", id, err)
		}
		var obs provider.Observation
		obs, err = c.h.Provider.Inspect(ctx, provider.Ref{ID: id})
		switch {
		case err == nil && obs.Ref.ID == id && obs.Phase == provider.PhaseGone:
			return true, nil
		case obs.Ref.ID == id && obs.Owner == c.owner && c.h.Keys.Verify(obs.Owner) == nil:
			return false, nil
		case err == nil || !provider.AsFault(err).Outage():
			return false, errors.Join(fmt.Errorf("sandbox %s stays, an answer about %q doesn't prove lease %s, look at it yourself", id, obs.Ref.ID, c.owner.Lease), err)
		}
	}
	return false, fmt.Errorf("whose is sandbox %s: %w", id, err)
}

// wipe deletes a machine and waits for the proof.
func (c *claim) wipe(ctx context.Context, ref provider.Ref, key string) error {
	obs, err := c.h.Provider.Delete(ctx, ref, key)
	for err == nil && obs.Phase == provider.PhaseRemoving && obs.Ref.ID == ref.ID && ctx.Err() == nil {
		time.Sleep(c.h.Poll)
		obs, err = c.h.Provider.Inspect(ctx, obs.Ref)
	}
	if err != nil || obs.Phase != provider.PhaseGone || obs.Ref.ID != ref.ID {
		return errors.Join(fmt.Errorf("sandbox %s is %s, by an answer about %q", ref.ID, obs.Phase, obs.Ref.ID), err)
	}
	return nil
}

// exec sends one command as a new call.
func (c *claim) exec(ctx context.Context, script string, limit time.Duration) (provider.ExecResult, error) {
	c.calls++
	return c.h.Provider.Exec(ctx, c.ref, provider.Command{CallID: fmt.Sprintf("%s-%d", c.owner.Lease, c.calls), Script: script, Timeout: limit})
}

// overflow wants the whole output of a command at the cap. One byte more must be an error,
// because a part of the output would pass for all of it.
func (c *claim) overflow(ctx context.Context) error {
	say := func(n int) (provider.ExecResult, error) {
		return c.exec(ctx, fmt.Sprintf("head -c %d /dev/zero | tr '\\0' x", n), time.Minute)
	}
	res, err := say(provider.MaxExecOutput)
	if err != nil || !res.Completed || res.Exit != 0 || !bytes.Equal(res.Stdout, bytes.Repeat([]byte("x"), provider.MaxExecOutput)) {
		return errors.Join(fmt.Errorf("at the cap: completed=%v, exit %d, %d bytes", res.Completed, res.Exit, len(res.Stdout)), err)
	}
	res, err = say(provider.MaxExecOutput + 1)
	if f, ok := errors.AsType[*provider.Fault](err); !ok || f.Kind != provider.FaultTerminal || f.Code != "truncated" || res.Completed || len(res.Stdout) != 0 {
		return errors.Join(fmt.Errorf("one byte over the cap: completed=%v, %d bytes", res.Completed, len(res.Stdout)), err)
	}
	return nil
}

// deadline wants a command that is over its time to end with all its children, and an honest word
// about that. Only a command that had no child yet, in a busy guest, gets a second try.
func (c *claim) deadline(ctx context.Context) error {
	tested, err := c.overdue(ctx, 1)
	if err == nil && !tested {
		tested, err = c.overdue(ctx, 3)
	}
	if err == nil && !tested {
		err = errors.New("an overdue command never started")
	}
	return err
}

const killGrace = 3 // seconds after the limit in which a busy cloud may still end a command

// overdue runs a command whose child would write a file after the limit and the grace. tested
// says that the child was there in time, so that the answer counts.
func (c *claim) overdue(ctx context.Context, limit int) (tested bool, err error) {
	started, late := fmt.Sprintf("%s/dl-started-%d", c.ref.WorkDir, limit), fmt.Sprintf("%s/dl-late-%d", c.ref.WorkDir, limit)
	res, err := c.exec(ctx, fmt.Sprintf(`bash -c 'sleep %d && echo late > "$1"' _ '%s' >/dev/null 2>&1 & echo started > '%s'; wait "$!"`, limit+killGrace, late, started), time.Duration(limit)*time.Second)
	if err != nil {
		f, ok := errors.AsType[*provider.Fault](err)
		if !ok || f.Effect == provider.EffectRejected || f.Kind != provider.FaultRetryable && (f.Kind != provider.FaultCanceled || ctx.Err() != nil) ||
			!slices.Contains([]string{"timed_out", "job_cancelled", ""}, f.Code) {
			return false, fmt.Errorf("an overdue command gives no timeout: %w", err)
		}
	} else if !res.Completed || res.Exit == 0 || res.Exit == 127 {
		return false, fmt.Errorf("an overdue command ended as if nothing was wrong: completed=%v, exit %d", res.Completed, res.Exit)
	}
	res, err = c.exec(ctx, fmt.Sprintf("sleep %d; if [ -e '%s' ]; then echo late; elif [ -e '%s' ]; then echo stopped; else echo unborn; fi", limit+killGrace+1, late, started), 15*time.Second)
	switch said := string(res.Stdout); {
	case err != nil || !res.Completed || res.Exit != 0:
		return false, errors.Join(fmt.Errorf("the look after an overdue command: exit %d, %q", res.Exit, res.Stdout), err)
	case said == "late\n":
		return true, errors.New("a child of an overdue command went on")
	case said != "stopped\n" && said != "unborn\n":
		return false, fmt.Errorf("the look after an overdue command says %q", said)
	default:
		return said == "stopped\n", nil
	}
}

// exact wants the output of a command byte for byte. All of it is valid UTF-8 and valid in JSON,
// so no way home has an excuse to change it.
func (c *claim) exact(ctx context.Context) error {
	const want = "a\x00b\r\nc\rd\te\x1b[0m\x7f\x01\x1f \u00e9 \u20ac \U0001f600.\n"
	res, err := c.exec(ctx, `printf 'a\000b\r\nc\rd\te\033[0m\177\001\037 \303\251 \342\202\254 \360\237\230\200.\n'`, time.Minute)
	if err != nil || !res.Completed || res.Exit != 0 || string(res.Stdout) != want {
		return errors.Join(fmt.Errorf("the output is %q, want %q", res.Stdout, want), err)
	}
	return nil
}

// everyWord joins the texts and codes of err and of all its causes, also of those that a wrapper
// doesn't show.
func everyWord(err error) string {
	if err == nil {
		return ""
	}
	text := "\n" + err.Error()
	if f, ok := err.(*provider.Fault); ok {
		text += "\n" + f.Code
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		text += everyWord(e.Unwrap())
	case interface{ Unwrap() []error }:
		for _, cause := range e.Unwrap() {
			text += everyWord(cause)
		}
	}
	return text
}

// rejects wants a wrong key to fail as just that in each kind of call, after one request and
// without a word of the key. Above all it is no proof that the sandbox is gone.
func (c *claim) rejects(ctx context.Context) error {
	const telling = 12 // so many characters of a key are too many
	if len(c.h.Secret) < telling || c.h.Sent == nil {
		return errors.New("the harness has no key to look for, or doesn't count the requests")
	}
	p, ref := c.h.Rejected, c.ref
	var obs provider.Observation
	c.calls++
	var bad []error
	for _, call := range []struct {
		op  string
		run func() error
	}{
		{"preflight", func() error { _, err := p.Preflight(ctx); return err }},
		{"inspect", func() (err error) { obs, err = p.Inspect(ctx, ref); return err }},
		{"list", func() error {
			for _, err := range p.List(ctx, c.h.Pool) {
				return err
			}
			return nil
		}},
		{"exec", func() error {
			_, err := p.Exec(ctx, ref, provider.Command{CallID: fmt.Sprintf("%s-%d", c.owner.Lease, c.calls), Script: "true", Timeout: 5 * time.Second})
			return err
		}},
	} {
		before := c.h.Sent()
		err := call.run()
		if n := c.h.Sent() - before; n != 1 { // asking again only brings an account closer to a ban
			bad = append(bad, fmt.Errorf("%s with a wrong key made %d requests, want 1", call.op, n))
		}
		if f, ok := errors.AsType[*provider.Fault](err); !ok || f.Kind != provider.FaultAuth {
			bad = append(bad, fmt.Errorf("%s with a wrong key is no fault of the key", call.op))
		}
		if strings.Contains(everyWord(err), c.h.Secret[:telling]) {
			bad = append(bad, fmt.Errorf("%s with a wrong key shows it", call.op))
		}
	}
	if obs.Phase == provider.PhaseGone {
		bad = append(bad, errors.New("a wrong key makes the sandbox look gone"))
	}
	return errors.Join(bad...)
}

// probe tries to open a connection to each argument, and sends nothing through it. First comes a
// port of the guest itself that nobody listens on: a bash that can't even see that is blind.
const probe = `LC_ALL=C; export LC_ALL
try() {
  if command -v timeout >/dev/null 2>&1; then
    timeout -k 1 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$1" "$2" 2>&1
    return $?
  fi
  bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$1" "$2" 2>&1 & p=$!
  ( sleep 5; kill "$p" ) >/dev/null 2>&1 & w=$!
  wait "$p"; r=$?; kill "$w" 2>/dev/null; return "$r"
}
case $(try 127.0.0.1 1) in *[Rr]efused*) ;; *) echo blind; exit 0 ;; esac
for t in "$@"; do
  if try "${t%:*}" "${t##*:}" >/dev/null; then echo "open $t"; else echo "closed $t"; fi
done`

// sealed wants a guest that surely can open connections to reach none of the sealed places.
func (c *claim) sealed(ctx context.Context) error {
	place := regexp.MustCompile(`^[0-9a-z.-]+:[0-9]{1,5}$`)
	for _, p := range c.h.Sealed {
		if !place.MatchString(p) {
			return fmt.Errorf("%q is no place to probe", p)
		}
	}
	res, err := c.exec(ctx, "bash -c '"+strings.ReplaceAll(probe, "'", `'\''`)+"' _ "+strings.Join(c.h.Sealed, " "), time.Minute)
	if err != nil || !res.Completed || res.Exit != 0 {
		return errors.Join(fmt.Errorf("the probe ended with %d: %q", res.Exit, res.Stderr), err)
	}
	said := strings.Split(strings.TrimSpace(string(res.Stdout)), "\n")
	if slices.Contains(said, "blind") {
		return errors.New("the guest is blind: it can't tell an open port from a closed one")
	}
	var bad []error
	for _, p := range c.h.Sealed {
		switch {
		case slices.Contains(said, "open "+p):
			bad = append(bad, fmt.Errorf("%s is open, but the profile seals it", p))
		case !slices.Contains(said, "closed "+p):
			bad = append(bad, fmt.Errorf("no word about %s in %q", p, said))
		}
	}
	return errors.Join(bad...)
}

// Conformance checks the contract of the provider Seam.
func Conformance(t *testing.T, h Harness) {
	p, ctx := h.Provider, t.Context()
	tr := p.Traits()
	if tr.Provider == "" || tr.Account.Provider != tr.Provider || tr.Account.AccountID == "" || tr.MaxTTL <= 0 || tr.MaxSourceBytes <= 0 || tr.Backstop == provider.BackstopNone {
		t.Errorf("traits %+v", tr)
	}
	if h.TTL == 0 {
		h.TTL = 15 * time.Minute
	}
	if h.Poll == 0 {
		h.Poll = 5 * time.Millisecond
	}
	if h.Sizes == nil {
		h.Sizes = []int{0, 1, 1 << 20, 1<<20 + 1, 20 << 20}
	}
	info, err := p.Preflight(ctx)
	if err != nil || info.Account != tr.Account {
		t.Fatalf("preflight: %+v %v", info, err)
	}
	c := &claim{h: h}
	c.owner, err = h.Keys.Sign(provider.Owner{Provider: tr.Provider, AccountID: tr.Account.AccountID, Pool: h.Pool, Lease: provider.NewLeaseID(), Expires: time.Now().Add(h.TTL)})
	if err != nil {
		t.Fatal(err)
	}
	// The cleanup is in place before the first request that costs money.
	remove := func() (clean bool) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		err := c.remove(ctx)
		if err != nil {
			t.Errorf("delete: %v", err)
		}
		return err == nil
	}
	t.Cleanup(func() { remove() })
	if err := c.create(ctx); err != nil {
		t.Fatalf("create: %v", err)
	}
	ready, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := c.boot(ready); err != nil {
		t.Fatalf("boot: %v", err)
	}
	run := func(script string) provider.ExecResult {
		t.Helper()
		res, err := c.exec(ctx, script, time.Minute)
		if err != nil || !res.Completed {
			t.Fatalf("exec %.60q: %+v %v", script, res, err)
		}
		return res
	}
	if c.ref.WorkDir == "" {
		c.ref.WorkDir = strings.TrimSpace(string(run(`printf %s "$HOME/burst"`).Stdout))
	}
	owner, ref := c.owner, c.ref
	run("mkdir -p '" + ref.WorkDir + "'")

	t.Run("List", func(t *testing.T) {
		sb, ok, err := provider.Find(ctx, p, h.Pool, owner.Lease)
		if err != nil || !ok || sb.ID != ref.ID || sb.Owner != owner || sb.RawLabels[provider.LabelVersion] != "1" {
			t.Errorf("%+v %v %v", sb, ok, err)
		}
		if _, ok, err := provider.Find(ctx, p, provider.NewPoolID(), owner.Lease); ok || err != nil {
			t.Errorf("another pool sees the sandbox (%v)", err)
		}
	})
	t.Run("Exec", func(t *testing.T) {
		if res := run("echo out; echo err >&2; exit 7"); res.Exit != 7 || string(res.Stdout) != "out\n" || !strings.Contains(string(res.Stderr), "err") {
			t.Errorf("%+v", res)
		}
		// The same script with a new call ID must run again.
		count := "echo x >> '" + ref.WorkDir + "/count'; wc -l < '" + ref.WorkDir + "/count' | tr -d ' '"
		if a, b := run(count), run(count); string(a.Stdout) != "1\n" || string(b.Stdout) != "2\n" {
			t.Errorf("counts %q %q", a.Stdout, b.Stdout)
		}
		if res := run(`printf '%s' 'it'\''s "q" $HOME \ ü'`); string(res.Stdout) != `it's "q" $HOME \ ü` {
			t.Errorf("quoting: %q", res.Stdout)
		}
		for _, bad := range []provider.Command{{Script: "true", Timeout: time.Second}, {CallID: "l-1", Timeout: time.Second}, {CallID: "l-1", Script: "true"}, {CallID: "l-1", Script: strings.Repeat("x", provider.MaxCommandBytes+1), Timeout: time.Second}} {
			if _, err := p.Exec(ctx, ref, bad); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectRejected {
				t.Errorf("a bad command was sent: %v", err)
			}
		}
	})
	t.Run("DetachedJobSurvivesExec", func(t *testing.T) {
		f := ref.WorkDir + "/late"
		run(`bash -c 'for f in /dev/fd/*; do n=${f##*/}; case $n in 0|1|2|*[!0-9]*) ;; *) eval "exec $n>&-" ;; esac; done
if command -v setsid >/dev/null; then s=setsid; else s=; set -m; fi
nohup $s sh -c "sleep 1; echo alive > $1" </dev/null >/dev/null 2>&1 &' x '` + f + `'`)
		for range 50 {
			if res := run("cat '" + f + "' 2>/dev/null; true"); string(res.Stdout) == "alive\n" {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("the job died with the exec call")
	})
	t.Run("Files", func(t *testing.T) {
		for _, n := range h.Sizes {
			want := make([]byte, n)
			rand.NewChaCha8([32]byte{byte(n)}).Read(want)
			path := fmt.Sprintf("%s/f%d", ref.WorkDir, n)
			if err := p.Put(ctx, ref, path, bytes.NewReader(want), int64(n)); err != nil {
				t.Errorf("put %d: %v", n, err)
				continue
			}
			var got bytes.Buffer
			if size, err := p.Get(ctx, ref, path, &got, int64(n)); err != nil || size != int64(n) || !bytes.Equal(got.Bytes(), want) {
				t.Errorf("get %d: %d %v", n, size, err)
			}
			if n > 0 {
				if _, err := p.Get(ctx, ref, path, &bytes.Buffer{}, int64(n-1)); err == nil {
					t.Errorf("get %d ignored the limit", n)
				}
			}
		}
		if _, err := p.Get(ctx, ref, ref.WorkDir+"/missing", &bytes.Buffer{}, 10); err == nil {
			t.Error("read a missing file")
		}
	})
	t.Run("PathJail", func(t *testing.T) {
		for _, path := range []string{"/etc/passwd", ref.WorkDir, ref.WorkDir + "/../x", ref.WorkDir + "x/y", "relative", ""} {
			if err := p.Put(ctx, ref, path, bytes.NewReader(nil), 0); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectRejected {
				t.Errorf("put %q: %v", path, err)
			}
			if _, err := p.Get(ctx, ref, path, &bytes.Buffer{}, 1); provider.AsFault(err) == nil || provider.AsFault(err).Effect != provider.EffectRejected {
				t.Errorf("get %q: %v", path, err)
			}
		}
	})
	holds := func(name string, claim func(context.Context) error) {
		t.Run(name, func(t *testing.T) {
			if err := claim(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	holds("ExecOverflow", c.overflow)
	holds("ExecDeadline", c.deadline)
	holds("ExecBytes", c.exact)
	if h.Rejected != nil {
		holds("Rejects", c.rejects)
	}
	if len(h.Sealed) > 0 {
		holds("Sealed", c.sealed)
	}
	t.Run("Cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := p.Exec(ctx, ref, provider.Command{CallID: "x-1", Script: "true", Timeout: time.Second}); provider.AsFault(err) == nil || provider.AsFault(err).Kind != provider.FaultCanceled {
			t.Errorf("exec: %v", err)
		}
		for _, err := range p.List(ctx, h.Pool) {
			if err == nil {
				t.Error("list went on after cancel")
			}
			break
		}
	})
	t.Run("Delete", func(t *testing.T) {
		if !remove() {
			return // it may not be ours, so no other request may touch it
		}
		if err := c.wipe(ctx, ref, owner.Lease+"-again"); err != nil { // idempotent
			t.Errorf("a repeated delete: %v", err)
		}
		remove()
		if _, err := p.Exec(ctx, ref, provider.Command{CallID: owner.Lease + "-999", Script: "true", Timeout: time.Second}); provider.AsFault(err) == nil || !slices.Contains([]provider.FaultKind{provider.FaultGone, provider.FaultInactive}, provider.AsFault(err).Kind) {
			t.Errorf("exec after delete: %v", err)
		}
		if _, ok, err := provider.Find(ctx, p, h.Pool, owner.Lease); ok || err != nil {
			t.Errorf("still listed (%v)", err)
		}
	})
}

// UnclearErrors are bodies of error replies in which no code counts. code is one that
// the cloud uses for a sandbox that still exists, gone one for a deleted sandbox.
func UnclearErrors(code, gone string) []string {
	return []string{
		`{"code":"` + code + `","Code":"` + gone + `"}`,
		`{"code":"` + gone + `","code":"` + code + `"}`,
		`{"error":{"code":"` + code + `","CODE":"` + gone + `"}}`,
		`{"error":{"code":"` + code + `"},"Error":{"code":"` + gone + `"}}`,
		`{"error":{"code":"` + gone + `"}`,
		`{"error":{"code":"` + gone + `"}} {}`,
		`<html>` + gone + `</html>`,
		``,
		`{}` + strings.Repeat(" ", 64<<10-2) + `{}`, // the first 64 KiB alone look clear
	}
}

// ProvesNothing wants no gone, no refusal and a fault that may pass, from a Create, an
// Inspect and a Delete that got one of these bodies. answer sends it with any status.
func ProvesNothing(t *testing.T, p provider.Provider, ref provider.Ref, code, gone string, answer func(status int, body string)) {
	t.Helper()
	k := p.Traits().Account
	owner, err := TestKeyring(t).Sign(provider.Owner{Provider: k.Provider, AccountID: k.AccountID, Pool: provider.NewPoolID(), Lease: provider.NewLeaseID(), Expires: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusConflict, http.StatusNotFound, http.StatusGone, http.StatusBadRequest} {
		for _, body := range UnclearErrors(code, gone) {
			answer(status, body)
			for _, r := range []provider.Ref{ref, {ID: ref.ID, DeleteOp: "bdop_" + strings.Repeat("0", 32)}} {
				obs, err := p.Inspect(t.Context(), r)
				if f := provider.AsFault(err); f == nil || obs.Phase == provider.PhaseGone || f.Kind != provider.FaultRetryable || f.Effect != provider.EffectUncertain {
					t.Errorf("inspect %+v, HTTP %d %.80s: %s %+v", r, status, body, obs.Phase, f)
				}
			}
			obs, err := p.Delete(t.Context(), ref, "k")
			if f := provider.AsFault(err); f == nil || obs.Phase == provider.PhaseGone || f.Kind != provider.FaultRetryable || f.Effect != provider.EffectUncertain {
				t.Errorf("delete, HTTP %d %.80s: %s %+v", status, body, obs.Phase, f)
			}
			obs, err = p.Create(t.Context(), provider.Spec{Owner: owner, Attempt: 1, Size: provider.SizeSmall, TTL: time.Hour})
			if f := provider.AsFault(err); f == nil || obs.Ref.ID != "" || f.Kind != provider.FaultRetryable || f.Effect != provider.EffectUncertain {
				t.Errorf("create, HTTP %d %.80s: %+v %+v", status, body, obs, f)
			}
		}
	}
}

// RefusesLongOutput wants an error for one byte over the cap that the cloud itself doesn't
// call cut. answer sends a reply with that output.
func RefusesLongOutput(t *testing.T, p provider.Provider, ref provider.Ref, answer func(stdout string)) {
	t.Helper()
	answer(strings.Repeat("x", provider.MaxExecOutput+1))
	res, err := p.Exec(t.Context(), ref, provider.Command{CallID: "l-1", Script: "x", Timeout: time.Second})
	if f := provider.AsFault(err); f == nil || f.Kind != provider.FaultTerminal || f.Code != "truncated" || res.Completed || len(res.Stdout) != 0 {
		t.Errorf("completed=%v, %d bytes, %v", res.Completed, len(res.Stdout), err)
	}
}

// RefusesReply wants an error for a reply about a deletion that names another sandbox, or
// none. named is the ID in the reply, and the Adapter must hand on just that.
func RefusesReply(t *testing.T, about, named string, obs provider.Observation, err error) {
	t.Helper()
	f := provider.AsFault(err)
	if f == nil || obs.Phase == provider.PhaseGone || obs.Ref.ID != named || f.Kind == provider.FaultGone || f.Effect != provider.EffectUncertain || f.Code != "wrong_sandbox" {
		t.Errorf("%s, a reply about %q: %+v %+v", about, named, obs, f)
	}
}

// ProvesDeletion checks a reply about the right sandbox. When it is a proof, it wants phase.
// Else it wants an error that is no outage, leaves all open and never says gone.
func ProvesDeletion(t *testing.T, about string, proof bool, phase provider.Phase, obs provider.Observation, err error) {
	t.Helper()
	if proof {
		if err != nil || obs.Phase != phase {
			t.Errorf("%s: %+v %v", about, obs, err)
		}
		return
	}
	f := provider.AsFault(err)
	if f == nil || obs.Phase == provider.PhaseGone || obs.Phase == provider.PhaseRemoving || f.Kind == provider.FaultGone || f.Effect != provider.EffectUncertain || f.Outage() {
		t.Errorf("%s: %+v %+v", about, obs, f)
	}
}

// FaultyTransport breaks chosen requests on their way to a real or simulated
// cloud.
type FaultyTransport struct {
	Base http.RoundTripper
	// Before can answer request n (from 1) without sending it.
	Before func(n int, r *http.Request) (*http.Response, error)
	// After can drop the reply of request n, although it had its effect.
	After func(n int, r *http.Request) error

	n atomic.Int64
}

// Sent returns how many requests have come so far.
func (f *FaultyTransport) Sent() int { return int(f.n.Load()) }

// BadKey is a credential that every cloud refuses.
const BadKey = Key + "_bad"

// Refusing answers each request itself with a 401, and repeats BadKey wherever a cloud could.
// header returns the name of the one header that must carry the key to that host.
func Refusing(t *testing.T, header func(r *http.Request) string) *FaultyTransport {
	return &FaultyTransport{Before: func(_ int, r *http.Request) (*http.Response, error) {
		name, sent := header(r), []string{}
		for _, h := range []string{"Authorization", "X-API-Key", "X-Agent37-Key"} {
			if v := r.Header.Get(h); v != "" {
				sent = append(sent, h+" "+v)
			}
		}
		want := name + " " + BadKey
		if name == "Authorization" {
			want = name + " Bearer " + BadKey
		}
		if !slices.Equal(sent, []string{want}) {
			t.Errorf("%s %s carries the credentials %q, want %q", r.Method, r.URL.Path, sent, want)
		}
		body := node{"ok": false, "code": BadKey, "message": BadKey, "error": node{"code": BadKey, "message": BadKey}}
		if name == "X-Agent37-Key" { // this plane has a flat error
			body = node{"error": BadKey, "message": BadKey}
		}
		w := httptest.NewRecorder()
		w.Header().Set("WWW-Authenticate", `Bearer realm="`+BadKey+`"`)
		WriteJSON(w, http.StatusUnauthorized, body)
		return w.Result(), nil
	}}
}

// RoundTrip implements http.RoundTripper.
func (f *FaultyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	n := int(f.n.Add(1))
	if f.Before != nil {
		if resp, err := f.Before(n, r); resp != nil || err != nil {
			if r.Body != nil {
				r.Body.Close()
			}
			return resp, err
		}
	}
	resp, err := f.Base.RoundTrip(r)
	if err == nil && f.After != nil {
		if cut := f.After(n, r); cut != nil {
			resp.Body.Close()
			return nil, cut
		}
	}
	return resp, err
}
