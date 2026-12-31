package patch

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const maxLine = 128 << 10

// refusal is a patch that stage 1 stops before Git sees it.
type refusal struct{ rule, detail string }

// Error implements error.
func (r *refusal) Error() string { return r.rule + ": " + r.detail }

// validate accepts exactly what the guest Export writes. It checks every size
// that binary data declares, so nothing can inflate by surprise later.
func validate(r io.Reader, pol Policy) error {
	v := &validator{in: bufio.NewReaderSize(r, maxLine+1), pol: pol}
	for {
		line, err := v.next()
		if errors.Is(err, io.EOF) {
			return v.enter(tokEnd)
		}
		if err != nil {
			return err
		}
		if err := v.header(line); err != nil {
			return err
		}
	}
}

// parseState is what the validator has just read of a file in the patch.
type parseState uint8

const (
	parseStart parseState = iota
	parseFileHeader
	parseOldPath
	parseTextHeaders
	parseTextHunks
	parseAfterBinary
	parseDone
)

// lineToken is the kind of a line between two bodies. The end of the patch is one too.
type lineToken uint8

const (
	tokOther lineToken = iota
	tokDiffGit
	tokExtHeader
	tokOldPath
	tokNewPath
	tokHunk
	tokBinaryPatch
	tokBinarySummary
	tokEnd
)

type parseKey struct {
	state parseState
	token lineToken
}

// nextParse is the whole grammar of a patch. What isn't here is refused, so a file has either
// hunks below both of its paths, or one binary body, or nothing but its header.
func nextParse(from parseState, tok lineToken) (parseState, bool) {
	switch (parseKey{from, tok}) {
	case parseKey{parseStart, tokDiffGit},
		parseKey{parseFileHeader, tokDiffGit},
		parseKey{parseTextHunks, tokDiffGit},
		parseKey{parseAfterBinary, tokDiffGit}:
		return parseFileHeader, true
	case parseKey{parseFileHeader, tokExtHeader}:
		return parseFileHeader, true
	case parseKey{parseFileHeader, tokOldPath}:
		return parseOldPath, true
	case parseKey{parseOldPath, tokNewPath}:
		return parseTextHeaders, true
	case parseKey{parseTextHeaders, tokHunk},
		parseKey{parseTextHunks, tokHunk}:
		return parseTextHunks, true
	case parseKey{parseFileHeader, tokBinaryPatch}:
		return parseAfterBinary, true
	case parseKey{parseStart, tokEnd},
		parseKey{parseFileHeader, tokEnd},
		parseKey{parseTextHunks, tokEnd},
		parseKey{parseAfterBinary, tokEnd}:
		return parseDone, true
	}
	return from, false
}

func tokenOf(line []byte) lineToken {
	has := func(p string) bool { return bytes.HasPrefix(line, []byte(p)) }
	switch {
	case has("diff --git "):
		return tokDiffGit
	case has("old mode "), has("new mode "), has("new file mode "), has("deleted file mode "), has("index "):
		return tokExtHeader
	case has("--- "):
		return tokOldPath
	case has("+++ "):
		return tokNewPath
	case has("@@ -"):
		return tokHunk
	case has("GIT binary patch"):
		return tokBinaryPatch
	case has("Binary files "):
		return tokBinarySummary
	}
	return tokOther
}

type validator struct {
	in       *bufio.Reader
	pol      Policy
	n        int
	state    parseState
	files    int
	expanded int64
}

func (v *validator) refuse(rule, format string, args ...any) error {
	return &refusal{rule, fmt.Sprintf("line %d: ", v.n) + fmt.Sprintf(format, args...)}
}

func (v *validator) next() ([]byte, error) {
	line, err := v.in.ReadSlice('\n')
	v.n++
	switch {
	case errors.Is(err, bufio.ErrBufferFull) || len(line) > maxLine:
		return nil, v.refuse("line_too_long", "more than %d bytes", maxLine)
	case errors.Is(err, io.EOF) && len(line) == 0:
		return nil, io.EOF
	case errors.Is(err, io.EOF):
		return nil, v.refuse("malformed_patch", "the last line has no end")
	case err != nil:
		return nil, err
	case bytes.IndexByte(line, 0) >= 0:
		return nil, v.refuse("nul_byte", "NUL byte in the text")
	}
	return line[:len(line)-1], nil
}

// enter follows the grammar by one token, or says why it can't.
func (v *validator) enter(tok lineToken) error {
	next, ok := nextParse(v.state, tok)
	if ok {
		v.state = next
		return nil
	}
	switch v.state {
	case parseStart:
		return v.refuse("malformed_patch", "text before the first file")
	case parseOldPath:
		return v.refuse("malformed_patch", "an old path without a new one")
	case parseTextHeaders:
		return v.refuse("malformed_patch", "two paths without a hunk")
	case parseTextHunks:
		return v.refuse("malformed_patch", "text after a hunk")
	case parseAfterBinary:
		return v.refuse("malformed_patch", "text after binary data")
	}
	if tok == tokBinarySummary {
		return v.refuse("binary_patch", "a binary change without its data")
	}
	return v.refuse("malformed_patch", "unexpected header")
}

// header reads one line between two bodies, and the body that it announces.
func (v *validator) header(line []byte) error {
	tok := tokenOf(line)
	if err := v.enter(tok); err != nil {
		return err
	}
	switch tok {
	case tokDiffGit:
		if v.files++; v.files > v.pol.MaxFiles {
			return v.refuse("too_many_files", "more than %d files", v.pol.MaxFiles)
		}
	case tokHunk:
		return v.hunk(line)
	case tokBinaryPatch:
		if !v.pol.AllowBinary {
			return v.refuse("binary_patch", "binary data is not allowed")
		}
		return v.binary()
	}
	return nil
}

// hunk consumes exactly the lines that the hunk header announces.
func (v *validator) hunk(line []byte) error {
	head, _, ok := strings.Cut(strings.TrimPrefix(string(line), "@@ -"), " @@")
	from, to, ok2 := strings.Cut(head, " +")
	oldLeft, ok3 := count(from)
	newLeft, ok4 := count(to)
	if !ok || !ok2 || !ok3 || !ok4 {
		return v.refuse("malformed_patch", "hunk header")
	}
	for oldLeft > 0 || newLeft > 0 {
		line, err := v.next()
		if errors.Is(err, io.EOF) {
			return v.refuse("malformed_patch", "the hunk ends early")
		}
		if err != nil {
			return err
		}
		if len(line) == 0 {
			return v.refuse("malformed_patch", "empty line in a hunk")
		}
		switch line[0] {
		case ' ':
			oldLeft--
			newLeft--
		case '-':
			oldLeft--
		case '+':
			newLeft--
		case '\\':
		default:
			return v.refuse("malformed_patch", "unexpected line in a hunk")
		}
		if oldLeft < 0 || newLeft < 0 {
			return v.refuse("malformed_patch", "the hunk is longer than announced")
		}
	}
	// "\ No newline at end of file" may follow the last line.
	if b, err := v.in.Peek(1); err == nil && b[0] == '\\' {
		_, err := v.next()
		return err
	}
	return nil
}

func count(s string) (int, bool) {
	start, n, ok := strings.Cut(s, ",")
	if _, err := strconv.ParseUint(start, 10, 31); err != nil {
		return 0, false
	}
	if !ok {
		return 1, true
	}
	c, err := strconv.ParseUint(n, 10, 31)
	return int(c), err == nil
}

// binary checks the forward block and the optional reverse block.
func (v *validator) binary() error {
	for block := range 2 {
		if block == 1 {
			if b, err := v.in.Peek(1); err != nil || b[0] != 'l' && b[0] != 'd' || v.peekDiff() {
				return nil
			}
		}
		line, err := v.next()
		if errors.Is(err, io.EOF) {
			return v.refuse("malformed_patch", "binary data ends early")
		}
		if err != nil {
			return err
		}
		kind, num, _ := strings.Cut(string(line), " ")
		size, err := strconv.ParseUint(num, 10, 62)
		if err != nil || kind != "literal" && kind != "delta" {
			return v.refuse("malformed_patch", "binary block header")
		}
		if err := v.grow(int64(size)); err != nil {
			return err
		}
		if err := v.block(kind == "delta"); err != nil {
			return err
		}
	}
	return nil
}

func (v *validator) peekDiff() bool {
	b, _ := v.in.Peek(len("diff --git "))
	return string(b) == "diff --git "
}

func (v *validator) grow(size int64) error {
	if size > v.pol.MaxBlob {
		return v.refuse("blob_too_large", "an object of %d bytes, limit is %d", size, v.pol.MaxBlob)
	}
	if v.expanded += size; v.expanded > v.pol.MaxExpanded {
		return v.refuse("expands_too_far", "more than %d bytes in total", v.pol.MaxExpanded)
	}
	return nil
}

// block reads the base85 lines up to the empty line. A few copy instructions can
// build a huge file, so the target size inside a delta counts too.
func (v *validator) block(delta bool) error {
	var head []byte
	for {
		line, err := v.next()
		if errors.Is(err, io.EOF) {
			return v.refuse("malformed_patch", "binary data ends early")
		}
		if err != nil {
			return err
		}
		if len(line) == 0 {
			break
		}
		raw, ok := base85(line)
		if !ok {
			return v.refuse("malformed_patch", "binary data")
		}
		if delta && len(head) < 4<<10 {
			head = append(head, raw...)
		}
	}
	if !delta {
		return nil
	}
	zr, err := zlib.NewReader(bytes.NewReader(head))
	if err != nil {
		return v.refuse("malformed_patch", "delta data")
	}
	sizes := make([]byte, 2*binary.MaxVarintLen64)
	n, _ := io.ReadFull(zr, sizes) // a short delta is fine, the parse below decides
	_, a := binary.Uvarint(sizes[:n])
	if a <= 0 {
		return v.refuse("malformed_patch", "delta source size")
	}
	target, b := binary.Uvarint(sizes[a:n])
	if b <= 0 || target > 1<<62 {
		return v.refuse("malformed_patch", "delta target size")
	}
	return v.grow(int64(target))
}

// base85 decodes one line of a Git binary patch.
func base85(line []byte) ([]byte, bool) {
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~"
	var n int
	switch c := line[0]; {
	case c >= 'A' && c <= 'Z':
		n = int(c-'A') + 1
	case c >= 'a' && c <= 'z':
		n = int(c-'a') + 27
	default:
		return nil, false
	}
	line = line[1:]
	if len(line) != (n+3)/4*5 {
		return nil, false
	}
	out := make([]byte, 0, n+3)
	for ; len(line) > 0; line = line[5:] {
		var acc uint64
		for _, c := range line[:5] {
			i := strings.IndexByte(alphabet, c)
			if i < 0 {
				return nil, false
			}
			acc = acc*85 + uint64(i)
		}
		if acc > 1<<32-1 {
			return nil, false
		}
		out = binary.BigEndian.AppendUint32(out, uint32(acc))
	}
	return out[:n], true
}
