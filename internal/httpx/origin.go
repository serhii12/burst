package httpx

import (
	"errors"
	"net/netip"
	"strconv"
	"strings"
)

// Origin reads "https://host" or "https://host:port" and nothing looser, because a key goes
// to that host. The host comes back in lower case and without brackets, a missing port as "".
func Origin(s string) (host, port string, err error) {
	bad := errors.New(`want "https://host" or "https://host:port" and nothing else`)
	rest, ok := strings.CutPrefix(s, "https://")
	if !ok || rest == "" {
		return "", "", bad
	}
	host, port, found := cutPort(rest)
	if found {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
			return "", "", bad
		}
	}
	host = strings.ToLower(host)
	if inner, ok := strings.CutPrefix(host, "["); ok {
		inner, closed := strings.CutSuffix(inner, "]")
		if ip, err := netip.ParseAddr(inner); !closed || err != nil || !ip.Is6() || ip.Zone() != "" {
			return "", "", bad
		}
		return inner, port, nil
	}
	if !hostName(host) {
		return "", "", bad
	}
	return host, port, nil
}

// cutPort splits at the last colon that isn't inside of brackets.
func cutPort(s string) (host, port string, found bool) {
	if i := strings.LastIndexByte(s, ':'); i > strings.LastIndexByte(s, ']') {
		return s[:i], s[i+1:], true
	}
	return s, "", false
}

// hostName accepts a DNS name or an IPv4 address. A name that ends in a number is neither,
// although some resolvers read it as an address.
func hostName(s string) bool {
	labels := strings.Split(s, ".")
	for _, l := range labels {
		if l == "" || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
			return false
		}
		for _, c := range []byte(l) {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return false
			}
		}
	}
	if last := labels[len(labels)-1]; last[0] >= '0' && last[0] <= '9' {
		ip, err := netip.ParseAddr(s)
		return err == nil && ip.Is4()
	}
	return len(s) <= 253
}
