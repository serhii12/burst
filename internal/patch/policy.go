package patch

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/gitx"
)

// Policy says which patches may pass. The zero value refuses everything, so
// start from DefaultPolicy.
type Policy struct {
	MaxBytes      int64    `json:"max_bytes"`
	MaxBlob       int64    `json:"max_blob"`
	MaxExpanded   int64    `json:"max_expanded"`
	MaxFiles      int      `json:"max_files"`
	AllowBinary   bool     `json:"allow_binary"`
	AllowSymlinks bool     `json:"allow_symlinks"`
	Deny          []string `json:"deny"` // on top of the built-in list
	Warn          []string `json:"warn"` // on top of the built-in list
	// AllowPath opens exact paths that the path rules refuse. It never opens a
	// structural refusal.
	AllowPath []string `json:"allow_path"`
}

// DefaultPolicy returns the limits of the specification.
func DefaultPolicy() Policy {
	return Policy{MaxBytes: 32 << 20, MaxBlob: 20 << 20, MaxExpanded: 128 << 20, MaxFiles: 2000}
}

// Hash identifies the policy, so that a verdict can't outlive its rules.
func (p Policy) Hash() string {
	for _, l := range []*[]string{&p.Deny, &p.Warn, &p.AllowPath} {
		*l = append([]string{}, *l...)
		slices.Sort(*l)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "" // can't happen: the struct has only plain fields
	}
	sum := sha256.Sum256(append([]byte("policy-v1|"), raw...))
	return hex.EncodeToString(sum[:])
}

func (p Policy) check() error {
	if p.MaxBytes <= 0 || p.MaxBlob <= 0 || p.MaxExpanded <= 0 || p.MaxFiles <= 0 {
		return errors.New("patch policy: every limit must be positive")
	}
	return nil
}

func denyPaths() []string {
	return append([]string{
		".github/**", ".gitlab-ci.yml", ".circleci/**", ".buildkite/**",
		".gitmodules", ".gitattributes", ".githooks/**", ".husky/**",
		"**/.claude/**", "**/.codex/**", "**/.cursor/**", "**/.vscode/**", "**/.idea/**", "**/.devcontainer/**",
		".mcp.json",
	}, gitx.SecretPaths()...)
}

func warnPaths() []string {
	return []string{
		"AGENTS.md", "CLAUDE.md", "GEMINI.md", "package.json", "pnpm-workspace.yaml",
		"pnpm-lock.yaml", "package-lock.json", "yarn.lock", "bun.lock", "bun.lockb", "go.sum", "Cargo.lock", "uv.lock", "poetry.lock",
		"Makefile", "Dockerfile*", "*.sh", ".gitignore",
	}
}

// structural returns the rule that a path breaks, or "". No option opens it.
func structural(p string) string {
	switch {
	case p == "" || path.IsAbs(p):
		return "absolute_path"
	case !utf8.ValidString(p):
		return "invalid_utf8_path"
	case strings.Contains(p, `\`):
		return "backslash_path"
	}
	for _, r := range p {
		if unicode.IsControl(r) || bidi(r) {
			return "control_character_path"
		}
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "path_traversal"
		}
		if gitSegment(seg) {
			return "git_directory"
		}
	}
	return ""
}

// gitSegment reports whether some file system would open seg as .git.
func gitSegment(seg string) bool {
	seg = strings.Map(func(r rune) rune {
		if ignorable(r) {
			return -1
		}
		return r
	}, gitx.FoldCase(seg))
	seg, _, _ = strings.Cut(seg, ":") // NTFS streams
	seg = strings.TrimRight(seg, ". ")
	if seg == ".git" {
		return true
	}
	num, ok := strings.CutPrefix(seg, "git~")
	return ok && num != "" && strings.Trim(num, "0123456789") == ""
}

// ignorable lists the code points that HFS+ skips in a name.
func ignorable(r rune) bool {
	return r >= 0x200c && r <= 0x200f || r >= 0x202a && r <= 0x202e || r >= 0x206a && r <= 0x206f || r == 0xfeff
}

// bidi lists the characters that can make source text read differently from
// what it does.
func bidi(r rune) bool {
	return r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 || r == 0x200e || r == 0x200f || r == 0x061c
}

// folder gives two paths the same key when APFS or HFS+ treats them as one.
type folder struct{ nfd map[rune]string }

func newFolder() folder {
	f := folder{nfd: make(map[rune]string, 2100)}
	for row := range strings.SplitSeq(strings.TrimSuffix(decompositions, " "), " ") {
		r, n := utf8.DecodeRuneInString(row)
		f.nfd[r] = row[n:]
	}
	return f
}

func (f folder) key(p string) string {
	ascii := true
	for i := range len(p) {
		ascii = ascii && p[i] < 0x80
	}
	if ascii {
		return strings.ToLower(p)
	}
	var out []rune
	for _, r := range p {
		switch d, ok := f.nfd[r]; {
		case ignorable(r):
		case ok:
			out = append(out, []rune(d)...)
		case r >= 0xac00 && r <= 0xd7a3: // Hangul syllable
			s := r - 0xac00
			out = append(out, 0x1100+s/588, 0x1161+s%588/28)
			if t := s % 28; t != 0 {
				out = append(out, 0x11a7+t)
			}
		default:
			out = append(out, r)
		}
	}
	// Marks in another order can still be the same name. Sort each run.
	for i := 0; i < len(out); i++ {
		j := i
		for j < len(out) && unicode.Is(unicode.M, out[j]) {
			j++
		}
		if j > i {
			slices.Sort(out[i:j])
			i = j
		}
	}
	return strings.NewReplacer("ß", "ss", "ẞ", "ss", "ﬀ", "ff", "ﬁ", "fi", "ﬂ", "fl", "ﬃ", "ffi", "ﬄ", "ffl", "ﬅ", "st", "ﬆ", "st").Replace(gitx.FoldCase(string(out)))
}
