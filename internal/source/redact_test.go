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

// TestALineGoesWithItsToken: a poll can cut the log at any byte here too.
func TestALineGoesWithItsToken(t *testing.T) {
	claude, github := "sk-ant-"+"oat01-"+strings.Repeat("aB3x", 6), "gho_"+strings.Repeat("aB3x", 9)
	access, refresh := "eyJhbGciOi"+strings.Repeat("aB3x", 50)+"."+strings.Repeat("aB3x", 50), "rt_"+strings.Repeat("aB3x", 12)
	long := strings.Repeat("x ", longestLine)
	for in, want := range map[string]string{
		"a\nx " + claude + " y\nb": "a\n[redacted: anthropic_key]\nb",
		claude:                     "[redacted: anthropic_key]",
		"T=" + github + "\r\nb\n":  "[redacted: github_token]\nb\n",
		`{"access_token":"` + access + `"}` + "\n":        "[redacted: agent_login]\n",
		`  "refresh_token": "` + refresh + `",` + "\nb\n": "[redacted: agent_login]\nb\n",
		`{"out":"a\n` + claude + `\n"}` + "\n":            "[redacted: anthropic_key]\n", // the log of an agent escapes line breaks
		"\x1b[32m" + claude + "\x1b[0m\n":                 "[redacted: anthropic_key]\n",
		"T=bxds_abcdefgh\n":                               "[redacted: proxy_placeholder]\n",
		"a\n\nb sk-ant- start_of_x eyJhbGciOi\n":          "a\n\nb sk-ant- start_of_x eyJhbGciOi\n",
	} {
		for size := 1; size <= len(in); size++ {
			if got := relined(in, size); got != want {
				t.Fatalf("%q in pieces of %d: %q", in, size, got)
			}
		}
	}
	for in, want := range map[string]string{ // no line is kept for ever
		long + "\nb\n": long + "\nb\n",
		long + claude + " " + long + "\nb " + claude + "\nc\n":    "[redacted: anthropic_key]\n[redacted: anthropic_key]\nc\n",
		long[:longestLine-10] + claude + long + long + "\nb\n":    "[redacted: anthropic_key]\nb\n",
		long[:longestLine-256-3] + claude + long + long + "\nb\n": "[redacted: anthropic_key]\nb\n",
	} {
		one := relined(in, len(in))
		for _, size := range []int{100, 4096, longestLine - 1, longestLine, longestLine + 1} {
			if got := relined(in, size); got != one {
				t.Errorf("pieces of %d give another text", size)
			}
		}
		if strings.Contains(one, claude[:20]) || !strings.HasSuffix(one, want) {
			t.Errorf("%d bytes end with %q", len(one), one[max(0, len(one)-60):])
		}
	}
}

func relined(in string, size int) string {
	var r LineRedactor
	var out strings.Builder
	for rest := in; rest != ""; {
		n := min(size, len(rest))
		out.Write(r.Push([]byte(rest[:n])))
		rest = rest[n:]
	}
	out.Write(r.Flush())
	return out.String()
}

// TestAPatchMayHoldNoLogin: the tokens of a subscription have no rule for a tree, which can have old ones
// in its tests.
func TestAPatchMayHoldNoLogin(t *testing.T) {
	access, refresh := "+eyJhbGciOi"+strings.Repeat("aB3x", 50), "+rt_"+strings.Repeat("aB3x", 12)
	for text, want := range map[string]string{access: "agent_login", refresh: "agent_login", "+ghu_" + strings.Repeat("aB3x", 9): "github_token", "+eyJhbGciOi" + strings.Repeat("aB3x", 30): "", "+start_" + refresh[4:]: ""} {
		file := filepath.Join(t.TempDir(), "p.patch")
		os.WriteFile(file, []byte(text+"\n"), 0o600)
		if rule, hit, err := FileHoldsLogin(t.Context(), file); rule != want || hit != (want != "") || err != nil {
			t.Errorf("%.20q: %q %v", text, rule, err)
		}
		if rule, hit, _ := FileHoldsToken(t.Context(), file); hit {
			t.Errorf("%.20q: %s for a posture without a login", text, rule)
		}
	}
}
