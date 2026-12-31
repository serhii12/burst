package gitx

import (
	"path"
	"strings"
	"unicode"
)

// SecretPaths lists the tracked paths that never leave the machine and never
// come back in a patch. Both ends share it, so they can't drift apart.
func SecretPaths() []string {
	return []string{
		".env", ".env.*", "!.env.example", "!.env.sample", "!.env.template", ".envrc",
		"*.pem", "*.key", "*.p12", "*.pfx", "*.jks", "*.kdbx",
		"id_rsa*", "id_ed25519*", "id_ecdsa*",
		".npmrc", ".netrc", ".pypirc", ".git-credentials",
		"*.tfstate*", "*.tfvars",
		"**/.aws/credentials", "**/.ssh/**", "**/.gnupg/**", "**/.git/**", ".git",
	}
}

// Rules matches repo paths and ignores case, like a macOS file system. Without a
// slash a pattern means the last element, ** any number, and ! an exception.
type Rules struct{ deny, allow []string }

// NewRules compiles patterns.
func NewRules(patterns ...string) Rules {
	var r Rules
	for _, p := range patterns {
		if rest, ok := strings.CutPrefix(p, "!"); ok {
			r.allow = append(r.allow, FoldCase(rest))
		} else {
			r.deny = append(r.deny, FoldCase(p))
		}
	}
	return r
}

// Match returns the first pattern that covers name.
func (r Rules) Match(name string) (string, bool) {
	name = FoldCase(name)
	excepted := false
	for _, p := range r.allow {
		excepted = excepted || matchOne(p, name)
	}
	for _, p := range r.deny {
		// An exception opens a file name, never a whole directory such as .ssh.
		if matchOne(p, name) && (!excepted || strings.Contains(p, "/")) {
			return p, true
		}
	}
	return "", false
}

func matchOne(pattern, name string) bool {
	if !strings.Contains(pattern, "/") {
		ok, _ := path.Match(pattern, path.Base(name))
		return ok
	}
	return matchParts(strings.Split(pattern, "/"), strings.Split(name, "/"))
}

func matchParts(pat, name []string) bool {
	for len(pat) > 0 {
		if pat[0] == "**" {
			if len(pat) == 1 {
				return len(name) > 0
			}
			for i := range len(name) + 1 {
				if matchParts(pat[1:], name[i:]) {
					return true
				}
			}
			return false
		}
		if len(name) == 0 {
			return false
		}
		if ok, _ := path.Match(pat[0], name[0]); !ok {
			return false
		}
		pat, name = pat[1:], name[1:]
	}
	return len(name) == 0
}

// ValidPattern reports whether p can be compiled.
func ValidPattern(p string) bool {
	p = strings.TrimPrefix(p, "!")
	if p == "" || strings.HasPrefix(p, "/") {
		return false
	}
	for part := range strings.SplitSeq(p, "/") {
		if _, err := path.Match(part, "x"); err != nil || part == "" {
			return false
		}
	}
	return true
}

// FoldCase maps every letter to one representative of its case group.
func FoldCase(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x80 {
			if 'A' <= r && r <= 'Z' {
				return r + 'a' - 'A'
			}
			if r != 'k' && r != 's' {
				return r
			}
		}
		// SimpleFold walks the group in a circle. Take its smallest member that
		// is not an ASCII capital.
		low := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if (f < low || 'A' <= low && low <= 'Z') && (f < 'A' || f > 'Z') {
				low = f
			}
		}
		return low
	}, s)
}
