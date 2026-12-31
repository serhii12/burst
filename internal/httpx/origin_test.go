package httpx

import (
	"strings"
	"testing"
)

func TestOrigin(t *testing.T) {
	for in, want := range map[string]string{
		"https://boxd.sh":                            "boxd.sh|",
		"https://BOXD.sh:9443":                       "boxd.sh|9443",
		"https://api.eu.example.com:1":               "api.eu.example.com|1",
		"https://localhost:9443":                     "localhost|9443",
		"https://10.0.0.7":                           "10.0.0.7|",
		"https://[fd00::1]:9443":                     "fd00::1|9443",
		"https://[fd00::1]":                          "fd00::1|",
		"":                                           "",
		"https://":                                   "",
		"boxd.sh":                                    "",
		"http://boxd.sh":                             "",
		"HTTPS://boxd.sh":                            "",
		"https://boxd.sh/":                           "",
		"https://boxd.sh/x":                          "",
		"https://boxd.sh?":                           "",
		"https://boxd.sh?a=b":                        "",
		"https://boxd.sh#":                           "",
		"https://me@boxd.sh":                         "",
		"https://me:pw@boxd.sh":                      "",
		"https://boxd.sh:":                           "",
		"https://boxd.sh:0":                          "",
		"https://boxd.sh:09443":                      "",
		"https://boxd.sh:+943":                       "",
		"https://boxd.sh:65536":                      "",
		"https://boxd.sh:http":                       "",
		"https://boxd.sh:1:2":                        "",
		"https://boxd.sh.":                           "",
		"https://.boxd.sh":                           "",
		"https://-boxd.sh":                           "",
		"https://boxd .sh":                           "",
		" https://boxd.sh":                           "",
		"https://boxd.sh\n":                          "",
		"https://boxd.sh\x00":                        "",
		"https://bоxd.sh":                            "", // a Cyrillic letter
		"https://boxd.sh%2f":                         "",
		"https://boxd.sh\\@evil.example":             "",
		"https://127.1":                              "",
		"https://0x7f.0.0.1":                         "",
		"https://1.2.3.4.5":                          "",
		"https://[fd00::1":                           "",
		"https://fd00::1":                            "",
		"https://[fe80::1%25en0]":                    "",
		"https://[10.0.0.7]":                         "",
		"https://[fd00::1]x":                         "",
		"https://" + strings.Repeat("a", 64) + ".sh": "",
		"https://" + strings.Repeat("abcd.", 60) + "com": "",
	} {
		host, port, err := Origin(in)
		if got := host + "|" + port; want != "" && (err != nil || got != want) || want == "" && err == nil {
			t.Errorf("%q: %q %v, want %q", in, got, err, want)
		}
	}
}
