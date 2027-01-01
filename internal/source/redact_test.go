package source

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestTheRedactorKnowsNoBorder: a poll can cut the log at any byte.
func TestTheRedactorKnowsNoBorder(t *testing.T) {
	const token = "boat_tok_synthetic_123456"
	for in, want := range map[string]string{
		"a\n@" + token + "\nb\n":                                            "a\n@[redacted]\nb\n",
		"export @\"" + token + "\"; ls\n":                                   "export @\"[redacted]\"; ls\n",
		"@'" + token + " and more' x":                                       "@'[redacted]' x",
		"@$'" + token + "' x":                                               "@$'[redacted]' x",
		`@"boat\"` + token + `" x`:                                          `@"[redacted]" x`,
		`@boat\ ` + token + ` x`:                                            `@[redacted] x`,
		"[\"@" + token + "\",\"A=b\"]":                                      "[\"@[redacted]\",\"A=b\"]",
		"{\"x\":\"@\\\"" + token + "\\\"\",\"y\":1}":                        "{\"x\":\"@\\\"[redacted]\",\"y\":1}",
		"@\x1b[32m" + token + "\x1b[0m\n":                                   "@[redacted]\n",
		"@\x1b[1;32m" + token + "\x1b[0m\n":                                 "@[redacted]\n",
		"@\x1b[1;32m" + token + "\x1b[0m;@\x1b[1;31m" + token + "\x1b[0m\n": "@[redacted];@[redacted]\n",
		"@\x1b[1;32\n@" + token + "\n":                                      "@[redacted]\n@[redacted]\n",
		"@\"" + token + "\nnext":                                            "@\"[redacted]\nnext",
		"A=1\x00@" + token + "\x00B=2\x00":                                  "A=1\x00@[redacted]\x00B=2\x00",
		"@" + token + " @" + token:                                          "@[redacted] @[redacted]",
		"@@" + token + "\r\n":                                               "@[redacted]\r\n",
		"@[redacted]\n":                                                     "@[redacted]\n",
		"@old;@\"" + token + "\"\n":                                         "@[redacted];@\"[redacted]\"\n",
		"@\"old\";@" + token + ";ls":                                        "@\"[redacted]\";@[redacted];ls",
		"@old&&@'" + token + "'&& ls":                                       "@[redacted]&&@'[redacted]'&& ls",
		"@old|@" + token + "|sh":                                            "@[redacted]|@[redacted]|sh",
		"@old && @\"" + token + "\" | @'x'":                                 "@[redacted] && @\"[redacted]\" | @'[redacted]'",
		"(@old)>f;(@" + token + ")<f":                                       "(@[redacted])>f;(@[redacted])<f",
		"@;@\"" + token + "\"":                                              "@;@\"[redacted]\"",
		"@(" + token + ") @<" + token + ">":                                 "@([redacted]) @<[redacted]>",
		"@old,@\"" + token + "\" x":                                         "@[redacted],@\"[redacted]\" x",
		`@old\;@$'` + token + `' x`:                                         "@[redacted]' x",
		"@old:ASCII_@" + token + " x":                                       "@[redacted] x",
		"@\n@\"\" ASCII_TOKEN ASCII_TOK größe AASCII":                       "@\n@\"\" ASCII_TOKEN ASCII_TOK größe AASCII",
	} {
		in, want = strings.ReplaceAll(in, "@", portToken), strings.ReplaceAll(want, "@", portToken) // burst has to export this file
		for size := 1; size <= len(in); size++ {
			var r Redactor
			var out strings.Builder
			for rest := in; rest != ""; {
				n := min(size, len(rest))
				out.Write(r.Push([]byte(rest[:n])))
				rest = rest[n:]
			}
			out.Write(r.Flush())
			if out.String() != want {
				t.Fatalf("%q in pieces of %d: %q", in, size, out.String())
			}
			if r.Untouched() == strings.Contains(in, portToken) {
				t.Errorf("%q: untouched is %v", in, r.Untouched())
			}
		}
	}
	for text, want := range map[string]bool{"": true, "a log\n": true, "ends with ASCII_TOK": false, "ASCII_TOKEN=": false} {
		var r Redactor
		if r.Push([]byte(text)); r.Untouched() != want {
			t.Errorf("%q: untouched is %v", text, !want)
		}
	}
}

// TestAStrictPatchIsOnlySearchedForThePortToken: a job may well add a file with the key of somebody.
func TestAStrictPatchIsOnlySearchedForThePortToken(t *testing.T) {
	other := "+ghp_" + strings.Repeat("aB3x", 9) + "\n+-----BEGIN " + "RSA PRIVATE KEY-----\n"
	for text, want := range map[string]string{other: "", other + "+" + portToken + "abc\n": portTokenRule} {
		file := filepath.Join(t.TempDir(), "p.patch")
		os.WriteFile(file, []byte(text), 0o600)
		if rule, hit, err := FileHoldsPortToken(t.Context(), file); rule != want || hit != (want != "") || err != nil {
			t.Errorf("%q: %q %v", text, rule, err)
		}
	}
}
