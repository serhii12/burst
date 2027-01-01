package source

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
)

const (
	portName      = "ASCII_TOKEN"
	portToken     = portName + "="
	portTokenRule = "ascii_token"
	redacted      = "[redacted]"
)

type redactState uint8

const (
	inText redactState = iota
	afterName
	beforeValue
	inValue
)

// Redactor works on a stream: however the text is cut into pieces, the same bytes come out.
type Redactor struct {
	state   redactState
	lead    lead
	quote   byte
	escaped bool
	ansi    uint8 // 1 after ESC, 2 inside CSI parameters (so ';' stays inside the sequence)
	named   int   // how much of the name and its "=" the value ends with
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
		at := bytes.Index(in, []byte(portName))
		if at < 0 {
			cut := len(in) - begun(in)
			r.held = slices.Clone(in[cut:])
			return append(out, in[:cut]...)
		}
		at += len(portName)
		out, in = append(out, in[:at]...), in[at:]
		r.state, r.lead = afterName, lead{}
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
func (r *Redactor) Untouched() bool { return !r.seen && r.state == inText && len(r.held) == 0 }

type leadStep uint8

const (
	leadGoes leadStep = iota
	leadValue
	leadNone
)

// lead reads what stands between the name and its value: "=", or a colon as in JSON and YAML.
type lead struct {
	quoted  bool
	colon   bool
	equals  bool
	slashed bool // after the backslash of an escaped quote
	moved   bool
	newline bool
	ansi    uint8
}

func (l *lead) next(c byte) leadStep {
	switch {
	case l.equals:
		return leadValue
	case l.ansi == 1 && c == '[':
		l.ansi = 2
		return leadGoes
	case l.ansi == 2 && c >= 0x20 && c <= 0x3f:
		return leadGoes
	case l.ansi == 2 && c >= 0x40 && c <= 0x7e:
		l.ansi = 0
		return leadGoes
	case l.ansi != 0:
		return leadNone
	case l.slashed && c != '\\' && c != '"' && c != '\'':
		return leadNone
	case c == '=' && !l.moved:
		l.equals = true
		return leadGoes
	}
	fresh := l.newline
	l.moved, l.newline = true, c == '\n'
	switch {
	case c == 0x1b:
		l.ansi = 1
	case fresh && (c == '+' || c == '-'): // the line of a diff
	case c == ' ' || c == '\t' || l.quoted && (c == '\n' || c == '\r'): // YAML has no value on the next line, but JSON can
	case l.colon && (c == '\n' || c == '\r' || c == ':'):
		return leadNone
	case l.colon:
		return leadValue
	case c == ':':
		l.colon = true
	case c == '\\' && !l.quoted:
		l.slashed = true
	case (c == '"' || c == '\'') && !l.quoted:
		l.quoted, l.slashed = true, false
	default:
		return leadNone
	}
	return leadGoes
}

// step returns what to write for c, and 0 if c belongs to the next state.
func (r *Redactor) step(c byte) (said string, used int) {
	if r.state == afterName {
		switch r.lead.next(c) {
		case leadGoes:
			return string(c), 1
		case leadNone:
			r.state = inText
			return "", 0
		}
		r.state, r.quote, r.escaped, r.ansi, r.named, r.seen = beforeValue, 0, false, 0, 0, true
	}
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
	case c == portName[0]:
		r.named = 1
	default:
		r.named = 0
	}
}

func begun(text []byte) int {
	for n := min(len(text), len(portName)-1); n > 0; n-- {
		if bytes.HasSuffix(text, []byte(portName[:n])) {
			return n
		}
	}
	return 0
}

func separator(c byte) bool { return strings.IndexByte(" \t\v\f,;&|<>()", c) >= 0 }

func quoteByte(c byte) bool { return c == '"' || c == '\'' || c == '`' }

const longestLine = 64 << 10

const oversized = "[redacted: oversized line]"

// LineRedactor replaces each line that holds a token, and each line that is too long to be searched as a
// whole. Like Redactor, it gives the same bytes however the text is cut.
type LineRedactor struct {
	scan *scanner
	held []byte
	over bool // the line was too long, and its rest goes too
}

func (r *LineRedactor) Push(b []byte) []byte {
	var out []byte
	for len(b) > 0 {
		n, ends := len(b), false
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			n, ends = i+1, true
		}
		piece := b[:n]
		b = b[n:]
		if !r.over && (len(r.held)+n > longestLine || !ends && len(r.held)+n == longestLine) {
			r.held, r.over = r.held[:0], true
			out = append(out, oversized...)
		}
		if !r.over {
			r.held = append(r.held, piece...)
		}
		switch {
		case ends && r.over:
			r.over = false
			out = append(out, '\n')
		case ends:
			out = append(out, r.judge()...)
		}
	}
	return out
}

func (r *LineRedactor) Flush() []byte {
	r.over = false
	return r.judge()
}

func (r *LineRedactor) judge() []byte {
	if r.scan == nil {
		r.scan = loginScanner()
	}
	line := r.held
	r.held = r.held[:0]
	r.scan.window(line, 0, len(line), true)
	if len(r.scan.hits) == 0 {
		return slices.Clone(line)
	}
	out := fmt.Appendf(nil, "[redacted: %s]", r.scan.hits[0].id)
	if bytes.HasSuffix(line, []byte{'\n'}) {
		out = append(out, '\n')
	}
	return out
}

// A reference such as $ASCII_TOKEN, or code that only builds the text, gives no token away.
func assigned(rest []byte) bool {
	var l lead
	for i, c := range rest {
		switch l.next(c) {
		case leadNone:
			return false
		case leadValue:
			rest = uncolored(rest[i:])
			if l.colon {
				rest = bytes.TrimLeft(rest, `\`)
			}
			return !(l.colon && prose(rest)) && given(rest)
		}
		if i >= minOverlap/2 { // the value is too far away to be seen
			return l.colon
		}
	}
	return false
}

func uncolored(text []byte) []byte {
	for bytes.HasPrefix(text, []byte("\x1b[")) {
		n := bytes.IndexFunc(text[2:], func(c rune) bool { return c >= 0x40 })
		if n < 0 {
			return nil
		}
		text = text[n+3:]
	}
	return text
}

// A sentence can go on after "ASCII_TOKEN:", but a token is one word and more than letters.
func prose(rest []byte) bool {
	n := bytes.IndexFunc(rest, func(c rune) bool { return (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') })
	return n > 0 && n+1 < len(rest) && rest[n] == ' ' && (wordByte(rest[n+1]) || rest[n+1] == '`')
}

func given(rest []byte) bool {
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
