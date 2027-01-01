package source

import (
	"encoding/base64"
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
		long + "\nb\n": oversized + "\nb\n",
		"a\n" + long[:70000-len(claude)] + claude + "\nb\n": "a\n" + oversized + "\nb\n",
		long[:70000]: oversized,
		long + claude + " " + long + "\nb " + claude + "\nc\n":  oversized + "\n[redacted: anthropic_key]\nc\n",
		long[:longestLine] + "\nb\n":                            oversized + "\nb\n",
		long[:longestLine-1] + "\nb\n":                          long[:longestLine-1] + "\nb\n",
		long[:longestLine-1-len(claude)] + claude + "\n" + long: "[redacted: anthropic_key]\n" + oversized,
	} {
		for _, size := range []int{100, 4096, longestLine - 1, longestLine, longestLine + 1, len(in)} {
			if got := relined(in, size); got != want {
				t.Errorf("%d bytes in pieces of %d: %d bytes that end with %q", len(in), size, len(got), got[max(0, len(got)-60):])
			}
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

// TestAStructuredPortTokenIsHidden: what the log hides, the scan of a patch has to find.
func TestAStructuredPortTokenIsHidden(t *testing.T) {
	const token = "boat_tok_synthetic_123456"
	for in, want := range map[string]string{
		`{"@": "` + token + `", "b": 1}` + "\n":       `{"@": "[redacted]", "b": 1}` + "\n",
		`{"@":"` + token + `"}`:                       `{"@":"[redacted]"}`,
		"+  \"@\"\t:\n+    \"" + token + "\"\n":       "+  \"@\"\t:\n+    \"[redacted]\"\n",
		"\"@\" :\r\n  \"" + token + "\"\r\n":          "\"@\" :\r\n  \"[redacted]\"\r\n",
		"{'@': '" + token + "'}":                      "{'@': '[redacted]'}",
		`{"out":"{\"@\": \"` + token + `\"}"}` + "\n": `{"out":"{\"@\": \"[redacted]"}` + "\n",
		"env:\n  @: " + token + "\n  B: c\n":          "env:\n  @: [redacted]\n  B: c\n",
		"@:   \"" + token + "\" # x\n":                "@:   \"[redacted]\" # x\n",
		"@ : '" + token + "'\n":                       "@ : '[redacted]'\n",
		"@:" + token:                                  "@:[redacted]",
		"{@: " + token + ", B: c}":                    "{@: [redacted], B: c}",
		"\x1b[34;1m\"@\"\x1b[0m\x1b[1;39m:\x1b[0m \x1b[32m\"" + token + "\"\x1b[0m\n": "\x1b[34;1m\"@\"\x1b[0m\x1b[1;39m:\x1b[0m \x1b[32m\"[redacted]\"\x1b[0m\n",
		"@=\x1b[32m" + token + "\x1b[0m\n":                                            "@=[redacted]\n",
		"@@: " + token + "\n":                                                         "@@: [redacted]\n",

		"@ is unset\n": "", "the @, which": "", "unset @; ls\n": "", "@:\nB: c\n": "", "@:\n": "", "\"@\", \"B\"": "", "@\\n: x": "", "@?: string": "",
		"a @": "", "`@`: opens the ports": "", "@_FILE: x": "", "\"@\"": "", "@::x": "", "\x1b[1m@\x1b[0m is unset": "", "@\x1b": "",
	} {
		clean := want == ""
		if clean {
			want = in
		}
		in, want = strings.ReplaceAll(in, "@", portName), strings.ReplaceAll(want, "@", portName) // burst has to export this file
		for size := 1; size <= len(in); size++ {
			var r Redactor
			var out strings.Builder
			for rest := in; rest != ""; {
				n := min(size, len(rest))
				out.Write(r.Push([]byte(rest[:n])))
				rest = rest[n:]
			}
			if out.Write(r.Flush()); out.String() != want {
				t.Fatalf("%q in pieces of %d: %q, want %q", in, size, out.String(), want)
			}
			if !clean && r.Untouched() {
				t.Errorf("%q: untouched", in)
			}
		}
		file := filepath.Join(t.TempDir(), "p.patch")
		os.WriteFile(file, []byte(strings.Repeat("x", windowSize-20)+" "+in), 0o600) // across the end of a window
		_, text := HoldsToken(in, nil)
		_, strict, err := FileHoldsPortToken(t.Context(), file)
		_, proxy, err2 := FileHoldsToken(t.Context(), file)
		_, login, err3 := FileHoldsLogin(t.Context(), file)
		if text == clean || strict == clean || proxy == clean || login == clean || err != nil || err2 != nil || err3 != nil {
			t.Errorf("%q: found %v %v %v %v, want %v", in, text, strict, proxy, login, !clean)
		}
	}
	if _, hit := HoldsToken(portName+": the token that opens the ports", nil); hit {
		t.Error("a sentence is no value")
	}
}

func jwt(header string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(header)) + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"synthetic"}`)) + "." + strings.Repeat("aB3x", 11)
}

// TestALogAndAPatchAgree: both find the same tokens, whatever stands right before one.
func TestALogAndAPatchAgree(t *testing.T) {
	claude, refresh := "sk-ant-"+"oat01-"+strings.Repeat("aB3x", 6), "rt_"+strings.Repeat("aB3x", 12)
	for text, want := range map[string]string{
		jwt(`{"typ":"JWT","alg":"RS256"}`): "agent_login", jwt(`{"alg":"RS256","typ":"JWT"}`): "agent_login", jwt(`{"kid":"k","alg":"RS256"}`): "agent_login",
		jwt("{\n \"typ\": \"JWT\"}"): "agent_login", jwt(`{ "typ":"JWT"}`): "agent_login", `{"t":"` + jwt(`{"typ":"JWT"}`) + `"}`: "agent_login",
		jwt(`{"kid":"` + strings.Repeat("k", 600) + `","alg":"RS256"}`): "agent_login", jwt(`{"kid":"` + strings.Repeat("k", 2100) + `","alg":"RS256"}`): "agent_login",
		jwt(`{"x5c":["` + strings.Repeat("k", 8<<10) + `"],"typ":"JWT"}`): "agent_login", "x" + jwt(`{"jwk":{"n":"`+strings.Repeat(`}{\\\"`, 5<<10)+`"},"typ":"JWT"}`): "agent_login", "x" + jwt(`{"typ":"JWT"}`): "agent_login",
		strings.Replace(jwt(`{"typ":"JWT"}`), ".", "."+strings.Repeat("aB3x", 1000), 1): "agent_login",
		jwt(`{"kid":"k"}`): "", jwt(`{"typ":"JWT"`): "", jwt(`["alg"]`): "", jwt(`{"x":"alg"}`): "",
		strings.TrimRight(jwt(`{"typ":"JWT"}`), "aB3x"): "", "eyJ.eyJ.eyJ key.new.eyes": "",

		"\x1b[32m" + refresh + "\x1b[0m": "agent_login", "\x1b[38;2;255;200;100;48;2;1;2;3m" + refresh: "agent_login", "\x1b(B" + refresh: "agent_login",
		`{"o":"\u001b[1;32m` + refresh + `"}`: "agent_login", `\x1b[32m` + refresh: "agent_login", `\033[32m` + refresh: "agent_login", `\e[32m` + refresh: "agent_login",
		`{"o":"a\n` + refresh + `"}`: "agent_login", `a\r\n` + refresh: "agent_login", `a\t` + refresh: "agent_login", `a\"` + refresh: "agent_login", `a\u003d` + refresh: "agent_login",
		"t%3D" + refresh: "agent_login", "start_" + refresh[3:]: "", "a[32m" + refresh: "", "start" + refresh: "", "u003d" + refresh: "",
		`{"o":"a\n` + claude + `\n"}`: "anthropic_key", "\x1b[32m" + claude + "\x1b[0m": "anthropic_key", "x" + claude: "anthropic_key",
	} {
		marked := text + "\n"
		if want != "" {
			marked = "[redacted: " + want + "]\n"
		}
		for _, size := range []int{1, 7, len(text) + 1} {
			if got := relined(text+"\n", size); got != marked {
				t.Errorf("the log of %.60q in pieces of %d: %.60q", text, size, got)
			}
		}
		for _, pad := range []int{0, windowSize - 30, windowSize, windowSize + 30} {
			file := filepath.Join(t.TempDir(), "p.patch")
			os.WriteFile(file, []byte(strings.Repeat("\n", pad)+"+"+text+"\n"), 0o600)
			if rule, _, err := FileHoldsLogin(t.Context(), file); rule != want || err != nil {
				t.Errorf("the patch with %.60q after %d bytes: %q %v", text, pad, rule, err)
			}
		}
	}
	file := filepath.Join(t.TempDir(), "p.patch") // the postures without a login know the same words
	os.WriteFile(file, []byte(`+{"o":"a\n`+claude+`"}`+"\n"), 0o600)
	if rule, _, err := FileHoldsToken(t.Context(), file); rule != "anthropic_key" || err != nil {
		t.Errorf("%q %v", rule, err)
	}
}

// TestALongHeaderHidesNoLogin: a window of the scan can end anywhere in a header of 64 KiB.
func TestALongHeaderHidesNoLogin(t *testing.T) {
	pad := len(`{"kid":"","typ":"JWT"}`)
	for header, want := range map[string]string{
		`{"kid":"` + strings.Repeat("k", 64<<10-pad) + `","typ":"JWT"}`:       "agent_login",
		`{"kid":"k","not":"` + strings.Repeat("k", 64<<10-pad) + `"}`:         "",
		strings.Repeat(`{"typ":`, 9<<10+1) + `"JWT"}`:                         "agent_login", // only the last brace has an end
		strings.Repeat(`{"typ":`, 9<<10):                                      "",
		strings.Repeat(`{"kid":`, 4<<10) + `"k"` + strings.Repeat("}", 4<<10): "",
	} {
		text := jwt(header)
		for _, at := range []int{0, windowSize - len(text), windowSize - len(text)/2, windowSize - 1, windowSize, windowSize + maxJWTHeader, 2*windowSize - 1} {
			file := filepath.Join(t.TempDir(), "p.patch")
			os.WriteFile(file, []byte(strings.Repeat("\n", at)+"+"+text+"\n"), 0o600)
			if rule, _, err := FileHoldsLogin(t.Context(), file); rule != want || err != nil {
				t.Errorf("%.20s after %d bytes: %q %v, want %q", header, at, rule, err, want)
			}
		}
	}
}
