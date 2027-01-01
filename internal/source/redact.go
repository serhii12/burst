package source

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
)

const (
	portToken     = "ASCII_TOKEN="
	portTokenRule = "ascii_token"
	redacted      = "[redacted]"
)

type redactState uint8

const (
	inText redactState = iota
	beforeValue
	inValue
)

// Redactor works on a stream: however the text is cut into pieces, the same bytes come out.
type Redactor struct {
	state   redactState
	quote   byte
	escaped bool
	ansi    uint8 // 1 after ESC, 2 inside CSI parameters (so ';' stays inside the sequence)
	named   int   // how much of the name the value ends with
	seen    bool
	held    []byte // a tail that may be the start of the name
}

func (r *Redactor) Push(b []byte) []byte {
	in := slices.Concat(r.held, b)
	r.held = nil
	out := make([]byte, 0, len(in)+len(redacted))
	for len(in) > 0 {
		if r.state != inText {
			said, used := r.step(in[0])
			out, in = append(out, said...), in[used:]
			continue
		}
		at := bytes.Index(in, []byte(portToken))
		if at < 0 {
			cut := len(in) - begun(in)
			r.held = slices.Clone(in[cut:])
			return append(out, in[:cut]...)
		}
		at += len(portToken)
		out, in = append(out, in[:at]...), in[at:]
		r.state, r.quote, r.escaped, r.ansi, r.named, r.seen = beforeValue, 0, false, 0, 0, true
	}
	return out
}

// Flush gives what was held back. A later Push goes on after it.
func (r *Redactor) Flush() []byte {
	out := r.held
	r.held = nil
	return out
}

// Untouched reports that all input came out as it went in, and that no name is half done.
func (r *Redactor) Untouched() bool { return !r.seen && len(r.held) == 0 }

// step returns what to write for c, and 0 if c belongs to the next state.
func (r *Redactor) step(c byte) (said string, used int) {
	if r.state == inValue && r.quote == 0 && r.ansi != 0 {
		switch {
		case r.ansi == 1 && c == '[':
			r.ansi, r.named = 2, 0
			return "", 1
		case r.ansi == 2 && c >= 0x30 && c <= 0x3f:
			return "", 1
		case r.ansi == 2 && c >= 0x40 && c <= 0x7e:
			r.ansi = 0
			return "", 1
		default:
			r.ansi = 0
		}
	}
	end := c == '\n' || c == '\r' || c == 0
	opens := r.state == beforeValue && r.quote == 0 && (c == '$' || c == '\\' || c == '(' || c == '<')
	if r.quote == 0 && !r.escaped && !opens {
		end = end || separator(c)
	}
	switch {
	case end:
		r.state = inText
		return "", 0
	case opens:
		return string(c), 1
	case r.state == beforeValue && r.quote == 0 && quoteByte(c):
		r.quote = c
		return string(c), 1
	case r.state == beforeValue && c != r.quote:
		r.state = inValue
		return redacted, 0
	case r.escaped:
		r.escaped = false
	case c == '\\':
		r.escaped = true
	case r.quote == 0 && c == 0x1b:
		r.ansi, r.named = 1, 0
		return "", 1
	case r.quote == 0 && quoteByte(c) && r.named == len(portToken):
		r.quote = c // a=1:b="2" is one word, and this quote opens a value
	case c == r.quote || r.quote == 0 && quoteByte(c):
		r.state = inText
		return "", 0
	}
	r.track(c)
	return "", 1
}

// The first letter of the name comes only once in it, so no other start gets lost.
func (r *Redactor) track(c byte) {
	switch {
	case r.named == len(portToken) && (c == '$' || c == '\\'):
	case r.named < len(portToken) && c == portToken[r.named]:
		r.named++
	case c == portToken[0]:
		r.named = 1
	default:
		r.named = 0
	}
}

func begun(text []byte) int {
	for n := min(len(text), len(portToken)-1); n > 0; n-- {
		if bytes.HasSuffix(text, []byte(portToken[:n])) {
			return n
		}
	}
	return 0
}

func separator(c byte) bool { return strings.IndexByte(" \t\v\f,;&|<>()", c) >= 0 }

func quoteByte(c byte) bool { return c == '"' || c == '\'' || c == '`' }

const longestLine = 64 << 10

// LineRedactor replaces each line that holds a token. Like Redactor, it gives the same bytes however the
// text is cut, so it cuts a longer line only at fixed places.
type LineRedactor struct {
	scan *scanner
	held []byte
	hit  bool // the rest of this line goes too
}

func (r *LineRedactor) Push(b []byte) []byte {
	var out []byte
	for len(b) > 0 {
		n, ends := min(len(b), longestLine-len(r.held)), false
		if i := bytes.IndexByte(b[:n], '\n'); i >= 0 {
			n, ends = i+1, true
		}
		r.held, b = append(r.held, b[:n]...), b[n:]
		if ends || len(r.held) == longestLine {
			out = append(out, r.judge(ends)...)
		}
	}
	return out
}

func (r *LineRedactor) Flush() []byte { return r.judge(true) }

func (r *LineRedactor) judge(ends bool) []byte {
	if r.scan == nil {
		r.scan = loginScanner()
		r.scan.loose = true
	}
	line, was := r.held, r.hit
	r.scan.window(line, len(line), '\n', true)
	r.hit = was || len(r.scan.hits) > 0
	keep := 0
	if !ends {
		keep = minOverlap // the start of a token may be there
	}
	out := slices.Clone(line[:len(line)-keep])
	if r.hit {
		out = nil
		if !was {
			out = fmt.Appendf(nil, "[redacted: %s]", r.scan.hits[0].id)
		}
		if bytes.HasSuffix(line, []byte{'\n'}) {
			out = append(out, '\n')
		}
	}
	r.held = append(r.held[:0], line[len(line)-keep:]...)
	r.hit = r.hit && !ends
	return out
}

// A reference such as $ASCII_TOKEN, or code that only builds the text, gives no token away.
func assigned(rest []byte) bool {
	if len(rest) > 1 && (rest[0] == '\\' || rest[0] == '$') && quoteByte(rest[1]) {
		rest = rest[1:]
	}
	if len(rest) > 1 && quoteByte(rest[0]) && rest[1] == '+' {
		return closed(rest[2:], rest[0])
	}
	if len(rest) > 0 && quoteByte(rest[0]) {
		rest = rest[1:]
	}
	return len(rest) > 0 && (wordByte(rest[0]) || strings.IndexByte("-+/=", rest[0]) >= 0)
}

// After a quote, a plus can also join two texts in code. Only a value has its second quote in the same word.
func closed(rest []byte, quote byte) bool {
	rest = rest[:min(len(rest), minOverlap/2)]
	for i, c := range rest {
		if c == quote || c <= ' ' {
			return c == quote && i > 0
		}
	}
	return len(rest) == minOverlap/2
}
