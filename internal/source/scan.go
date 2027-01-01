package source

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/gitx"
)

const (
	rulesetVersion = "8"
	ownKeyRule     = "own_provider_key"
	windowSize     = 1 << 20
	minOverlap     = 256
	lookBack       = 64
	maxJWTHeader   = longestLine*4/3 + 1 // base64 of 64 KiB
	sniffBytes     = 8000
	maxFindings    = 50
	maxCacheBytes  = 32 << 20
)

type rule struct {
	id     string
	prefix string
	min    int
	extra  string
	mixed  bool
	upper  bool
}

func ruleset() []rule {
	return []rule{
		{id: "aws_key", prefix: "AKIA", min: 16, upper: true},
		{id: "aws_key", prefix: "ASIA", min: 16, upper: true},
		{id: "github_token", prefix: "ghp_", min: 36},
		{id: "github_token", prefix: "gho_", min: 36},
		{id: "github_token", prefix: "ghs_", min: 36},
		{id: "github_token", prefix: "github_pat_", min: 22, extra: "_"},
		{id: "anthropic_key", prefix: "sk-ant-", min: 20, extra: "_-"},
		{id: "openai_key", prefix: "sk-proj-", min: 20, extra: "_-"},
		{id: "live_key", prefix: "sk_live_", min: 16},
		{id: "live_key", prefix: "rk_live_", min: 16},
		{id: "slack_token", prefix: "xoxa-", min: 10, extra: "-"},
		{id: "slack_token", prefix: "xoxb-", min: 10, extra: "-"},
		{id: "slack_token", prefix: "xoxp-", min: 10, extra: "-"},
		{id: "slack_token", prefix: "xoxr-", min: 10, extra: "-"},
		{id: "slack_token", prefix: "xoxs-", min: 10, extra: "-"},
		{id: "tailscale_key", prefix: "tskey-", min: 16, extra: "-"},
		{id: "boat_key", prefix: "boat_", min: 20, mixed: true},
		{id: "boat_key", prefix: "box_", min: 20, mixed: true},
		{id: "instabox_key", prefix: "ibk_", min: 16, mixed: true},
		{id: "instabox_key", prefix: "iboa_", min: 16, mixed: true},
		{id: "instabox_key", prefix: "iba_", min: 16, mixed: true},
		{id: "instabox_key", prefix: "ibssh_", min: 16, mixed: true},
		{id: "heaven_key", prefix: "hcli_", min: 16, mixed: true},
		{id: "heaven_key", prefix: "hprj_", min: 16, extra: "_-", mixed: true},
		{id: "boxd_key", prefix: "bxd_", min: 32},
		{id: "boxd_token", prefix: "bxdm_", min: 32},
		{id: "daytona_key", prefix: "dtn_", min: 20, mixed: true},
		{id: "google_key", prefix: "AIza", min: 35, extra: "_-"},
		{id: "gitlab_token", prefix: "glpat-", min: 20, extra: "_-"},
		{id: "gitlab_token", prefix: "glpat_", min: 20, extra: "_-"},
		{id: "npm_token", prefix: "npm_", min: 36},
	}
}

type Finding struct {
	Path string
	Line int
	Rule string
}

type SecretError struct{ Findings []Finding }

func (e *SecretError) Error() string {
	var b strings.Builder
	b.WriteString("export stopped, the tree holds secrets:")
	for i, f := range e.Findings {
		if i == 20 {
			fmt.Fprintf(&b, "\n  and %d more", len(e.Findings)-i)
			break
		}
		fmt.Fprintf(&b, "\n  %q:%d:%s", f.Path, f.Line, f.Rule)
	}
	return b.String()
}

type allowRule struct {
	paths gitx.Rules
	rule  string
}

type scanner struct {
	rules   []rule
	own     [][]byte
	allow   []allowRule
	overlap int
	login   bool // also looks for a JWT, and for most tokens in the middle of a word
	buf     []byte
	hits    []hit
	found   []Finding
}

type hit struct {
	at int
	id string
}

func newScanner(own []fsx.Secret, allow []string) *scanner {
	s := &scanner{rules: ruleset(), overlap: minOverlap}
	for _, k := range own {
		if v := k.Reveal(); v != "" {
			s.own = append(s.own, []byte(v))
			s.overlap = max(s.overlap, len(v))
		}
	}
	for _, a := range allow {
		glob, id := a, ""
		if i := strings.LastIndexByte(a, ':'); i >= 0 {
			glob, id = a[:i], a[i+1:]
		}
		s.allow = append(s.allow, allowRule{gitx.NewRules(glob), id})
	}
	return s
}

func (s *scanner) scan(path string, r io.Reader) (int, error) {
	if s.buf == nil {
		s.buf = make([]byte, lookBack+windowSize+s.overlap)
	}
	hits, have, from, line := 0, 0, 0, 1
	text, first := true, true
	for {
		n, err := io.ReadFull(r, s.buf[have:])
		have += n
		end := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !end {
			return hits, err
		}
		win := s.buf[:have]
		if first {
			text = bytes.IndexByte(win[:min(have, sniffBytes)], 0) < 0
			first = false
		}
		// Each position is judged once, with overlap bytes after it and lookBack before it. The rest
		// of the window moves to the front of the next one.
		judge := have
		if !end {
			judge = have - s.overlap
		}
		s.window(win, from, judge, text)
		hits += len(s.hits)
		counted := from
		for _, h := range s.hits {
			line += bytes.Count(win[counted:h.at], []byte{'\n'})
			counted = h.at
			s.report(Finding{Path: path, Line: line, Rule: h.id})
		}
		if end {
			return hits, nil
		}
		line += bytes.Count(win[counted:judge], []byte{'\n'})
		from = min(judge, lookBack)
		have = copy(s.buf, win[judge-from:])
	}
}

func (s *scanner) window(win []byte, start, judge int, text bool) {
	s.hits = s.hits[:0]
	defer func() { slices.SortStableFunc(s.hits, func(a, b hit) int { return a.at - b.at }) }()
	each := func(needle []byte, check func(at int) bool, id string) {
		for from := start; ; {
			i := bytes.Index(win[from:], needle)
			if i < 0 || from+i >= judge {
				return
			}
			if check(from + i) {
				s.hits = append(s.hits, hit{from + i, id})
			}
			from += i + 1
		}
	}
	for _, k := range s.own {
		each(k, func(int) bool { return true }, ownKeyRule)
	}
	if !text {
		return
	}
	each([]byte(portName), func(at int) bool {
		return (at == 0 || win[at-1] != '_') && assigned(win[at+len(portName):])
	}, portTokenRule)
	if len(s.rules) == 0 {
		return
	}
	each([]byte("-----BEGIN "), func(at int) bool {
		rest := win[at:min(at+100, len(win))]
		if nl := bytes.IndexByte(rest, '\n'); nl >= 0 {
			rest = rest[:nl]
		}
		return bytes.Contains(rest, []byte("PRIVATE KEY-----"))
	}, "private_key")
	for _, ru := range s.rules {
		each([]byte(ru.prefix), func(at int) bool {
			return (s.login && !ru.mixed || begins(win[:at])) && ru.match(win[at+len(ru.prefix):])
		}, ru.id)
	}
	if !s.login {
		return
	}
	for dot := start; ; dot++ {
		i := bytes.IndexByte(win[dot:], '.')
		if i < 0 {
			return
		}
		dot += i
		if at, ok := signed(win, dot); ok && at >= start && at < judge {
			s.hits = append(s.hits, hit{at, "agent_login"})
		}
	}
}

// begins reports that a word can start after text. The last letter of a color code or of an escape such as
// \n belongs to no word.
func begins(text []byte) bool {
	text = text[max(0, len(text)-lookBack):]
	n := len(text)
	if n == 0 || !wordByte(text[n-1]) {
		return true
	}
	hex := func(intro string, digits int) bool {
		at := n - digits
		return at > 0 && bytes.HasSuffix(text[:at], []byte(intro)) && len(bytes.Trim(text[at:], "0123456789abcdefABCDEF")) == 0
	}
	if n > 1 && text[n-2] == '\\' && strings.IndexByte("abefnrtv0", text[n-1]) >= 0 || hex(`\u`, 4) || hex(`\x`, 2) || hex(`\0`, 2) || hex("%", 2) {
		return true
	}
	i := n - 1
	for i > 0 && text[i-1] >= 0x20 && text[i-1] <= 0x3f {
		i--
	}
	if i > 0 && text[i-1] == '[' {
		i--
	}
	for _, escape := range []string{"\x1b", `\u001b`, `\x1b`, `\033`, `\e`} {
		if at := i - len(escape); at >= 0 && strings.EqualFold(string(text[at:i]), escape) {
			return true
		}
	}
	return false
}

// signed finds the JWT whose header ends at dot by what the header says, because the keys in it can have any
// order. A job can write many long headers, so no byte of one may be read more than a few times.
func signed(win []byte, dot int) (at int, ok bool) {
	rest := win[dot+1:]
	n := segment(rest) // the end of a payload can be far away
	if n == 0 || n < minOverlap && (n == len(rest) || rest[n] != '.' || segment(rest[n+1:]) == 0) {
		return 0, false
	}
	from := dot
	for from > 0 && dot-from < maxJWTHeader && (win[from-1] == '-' || wordByte(win[from-1])) {
		from--
	}
	raw := make([]byte, base64.RawURLEncoding.DecodedLen(dot-from))
	for at := from; at < min(from+4, dot); at++ { // a word can stand right before the token
		n, err := base64.RawURLEncoding.Decode(raw, win[at:dot])
		if err != nil {
			continue
		}
		brace := opening(raw[:n])
		if brace < 0 || brace%3 != 0 {
			continue
		}
		var header map[string]json.RawMessage
		if json.Unmarshal(raw[brace:n], &header) == nil && (header["alg"] != nil || header["typ"] != nil) {
			return at + brace/3*4, true
		}
	}
	return 0, false
}

// opening finds the brace that the last one closes. From the end there is only one, but from the start each
// brace could be it.
func opening(raw []byte) int {
	raw = bytes.TrimRight(raw, " \t\r\n")
	if !bytes.HasSuffix(raw, []byte{'}'}) {
		return -1
	}
	depth, quoted := 0, false
	for i := len(raw) - 1; i >= 0; i-- {
		switch c := raw[i]; {
		case c == '"':
			if escapes := i - len(bytes.TrimRight(raw[:i], `\`)); escapes%2 == 0 {
				quoted = !quoted
			}
		case quoted:
		case c == '}' || c == ']':
			depth++
		case c == '{' || c == '[':
			if depth--; depth == 0 {
				return i
			}
		}
	}
	return -1
}

func segment(rest []byte) int {
	rest = rest[:min(len(rest), minOverlap)]
	for i, c := range rest {
		if c != '-' && !wordByte(c) {
			return i
		}
	}
	return len(rest)
}

func (ru rule) match(rest []byte) bool {
	digit, letter, n := false, false, 0
	for _, c := range rest[:min(len(rest), minOverlap-16)] {
		switch {
		case c >= '0' && c <= '9':
			digit = true
		case c >= 'A' && c <= 'Z', !ru.upper && c >= 'a' && c <= 'z':
			letter = true
		case strings.IndexByte(ru.extra, c) >= 0:
		default:
			// The run ends here. A capital-only key must also end as a word.
			return n >= ru.min && (!ru.mixed || digit && letter) && (!ru.upper || n == ru.min && !wordByte(c))
		}
		n++
	}
	return n >= ru.min && (!ru.mixed || digit && letter) && (!ru.upper || n == ru.min)
}

func wordByte(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
}

func (s *scanner) report(f Finding) {
	if f.Rule != ownKeyRule { // the user's own provider keys can't be allowed
		for _, a := range s.allow {
			if _, ok := a.paths.Match(f.Path); ok && (a.rule == "" || a.rule == f.Rule) {
				return
			}
		}
	}
	if len(s.found) < maxFindings {
		s.found = append(s.found, f)
	}
}

func (s *scanner) result() error {
	if len(s.found) == 0 {
		return nil
	}
	return &SecretError{Findings: s.found}
}

func FileHoldsToken(ctx context.Context, name string) (string, bool, error) {
	return agentScanner().file(ctx, name)
}

func agentScanner() *scanner {
	s := newScanner(nil, nil)
	// Only here: a tree may name a placeholder, but what an agent sends home must not.
	s.rules = append(s.rules, rule{id: "proxy_placeholder", prefix: "bxds_", min: 8, extra: "_-"})
	return s
}

// FileHoldsLogin also knows the tokens of a subscription, which look like nothing else. A token in a test of
// some tree can have the first form too, but hardly this long.
func FileHoldsLogin(ctx context.Context, name string) (string, bool, error) {
	return loginScanner().file(ctx, name)
}

func loginScanner() *scanner {
	s := agentScanner()
	s.login, s.overlap = true, maxJWTHeader+2*minOverlap+2
	s.rules = append(s.rules,
		rule{id: "agent_login", prefix: "eyJhbGciOi", min: 200, extra: "_-."},
		rule{id: "agent_login", prefix: "rt_", min: 40, extra: "_-.", mixed: true},
		rule{id: "github_token", prefix: "ghu_", min: 36},
		rule{id: "github_token", prefix: "ghr_", min: 36})
	return s
}

// FileHoldsPortToken looks for the one token that a sandbox without any login still has.
func FileHoldsPortToken(ctx context.Context, name string) (string, bool, error) {
	return (&scanner{overlap: minOverlap}).file(ctx, name)
}

func (s *scanner) file(ctx context.Context, name string) (string, bool, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", false, err
	}
	defer f.Close()
	if _, err := s.scan(name, fsx.Stoppable(ctx, f)); err != nil || len(s.found) == 0 {
		return "", false, err
	}
	return s.found[0].Rule, true, nil
}

func HoldsToken(text string, own []fsx.Secret) (string, bool) {
	s := newScanner(own, nil)
	s.window([]byte(text), 0, len(text), true)
	if len(s.hits) == 0 {
		return "", false
	}
	return s.hits[0].id, true
}

// The key covers the ruleset and the own keys, so a new or rotated key makes every old entry
// useless.
type scanCache struct {
	path  string
	salt  []byte
	sum   hash.Hash
	room  []byte
	seen  map[[sha256.Size]byte]bool
	added bool
}

func loadCache(ctx context.Context, dir string, s *scanner) *scanCache {
	sums := make([]string, 0, len(s.own))
	for _, k := range s.own {
		sums = append(sums, fmt.Sprintf("%x", sha256.Sum256(k)))
	}
	slices.Sort(sums)
	c := &scanCache{sum: sha256.New(), room: make([]byte, 0, sha256.Size), seen: map[[sha256.Size]byte]bool{}, salt: []byte(rulesetVersion + "|" + strings.Join(sums, ",") + "|")}
	if dir == "" || ctx.Err() != nil {
		return c
	}
	c.path = filepath.Join(dir, "clean.bin")
	info, err := os.Lstat(c.path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCacheBytes || info.Mode().Perm()&0o022 != 0 {
		return c
	}
	raw, err := os.ReadFile(c.path)
	if err != nil {
		return c
	}
	for len(raw) >= sha256.Size {
		c.seen[[sha256.Size]byte(raw)] = true
		raw = raw[sha256.Size:]
	}
	return c
}

func (c *scanCache) key(oid string) [sha256.Size]byte {
	c.sum.Reset()
	c.sum.Write(c.salt)
	io.WriteString(c.sum, oid)
	return [sha256.Size]byte(c.sum.Sum(c.room[:0]))
}

func (c *scanCache) clean(oid string) bool { return c.seen[c.key(oid)] }

func (c *scanCache) add(oid string) {
	c.seen[c.key(oid)] = true
	c.added = true
}

func (c *scanCache) save(ctx context.Context) {
	if c.path == "" || !c.added || ctx.Err() != nil {
		return
	}
	raw := make([]byte, 0, len(c.seen)*sha256.Size)
	for k := range c.seen {
		if len(raw) < maxCacheBytes-sha256.Size {
			raw = append(raw, k[:]...)
		}
	}
	if err := os.MkdirAll(filepath.Dir(c.path), 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return
	}
	_ = fsx.WriteAtomic(c.path, raw, 0o600, false)
}
