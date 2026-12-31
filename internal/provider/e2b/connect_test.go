package e2b

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/serhii12/burst/internal/provider"
)

func message(text string) []byte { return encodeFrame(flagMessage, []byte(text)) }
func trailer(text string) []byte { return encodeFrame(flagTrailer, []byte(text)) }

func output(field string, b []byte) []byte {
	return message(fmt.Sprintf(`{"event":{"data":{%q:%q}}}`, field, base64.StdEncoding.EncodeToString(b)))
}

func reply(frames ...[]byte) []byte { return bytes.Join(frames, nil) }

const (
	begin     = `{"event":{"start":{"pid":7}}}`
	exitZero  = `{"event":{"end":{"exited":true,"status":"exit status 0"}}}`
	exitSeven = `{"event":{"end":{"exitCode":7,"exited":true,"status":"exit status 7","error":"exit status 7"}}}`
)

// TestExecTable checks each cell against the rules of the protocol, written another way.
func TestExecTable(t *testing.T) {
	legal := map[execStage]map[execEvent]execStage{
		stOpen:    {evStart: stRunning, evKeepalive: stOpen, evTrailerErr: stFailed, evEOF: stBroken, evIOErr: stBroken},
		stRunning: {evData: stRunning, evKeepalive: stRunning, evEnd: stEnded, evTrailerErr: stFailed, evOverflow: stOverflow, evEOF: stBroken, evIOErr: stBroken},
		stEnded:   {evKeepalive: stEnded, evTrailerOK: stSealed, evTrailerErr: stFailed, evEOF: stBroken, evIOErr: stBroken},
		stSealed:  {evEOF: stDone, evIOErr: stBroken},
	}
	cells := 0
	for s := stOpen; s <= stBad; s++ {
		for ev := evStart; ev <= evMalformed; ev++ {
			cells++
			want, ok := legal[s][ev]
			if !ok {
				want = stBad
			}
			if s >= stDone {
				want = s
			}
			if got := s.after(ev); got != want {
				t.Errorf("stage %d after event %d: %d, want %d", s, ev, got, want)
			}
		}
		if s.terminal() != (s >= stDone) {
			t.Errorf("stage %d", s)
		}
	}
	if cells != 90 {
		t.Errorf("%d cells, want 9 stages with 10 events", cells)
	}
	for s := stOpen; !s.terminal(); s++ {
		if got := s.after(evMalformed + 1); got != stBad {
			t.Errorf("stage %d after an event that nobody knows: %d", s, got)
		}
	}
	for _, s := range []execStage{stBad + 1, 128, 255} {
		if s.terminal() {
			t.Errorf("stage %d, which nobody knows, counts as an end", s)
		}
		for ev := evStart; ev <= evMalformed+1; ev++ {
			if got := s.after(ev); got != stBad {
				t.Errorf("stage %d, which nobody knows, after event %d: %d, want %d", s, ev, got, stBad)
			}
		}
	}
}

func TestExecStreams(t *testing.T) {
	const retry, terminal = provider.FaultRetryable, provider.FaultTerminal
	const open, rejected = provider.EffectUncertain, provider.EffectRejected
	ok := trailer(`{}`)
	type fault struct {
		kind   provider.FaultKind
		effect provider.FaultEffect
		code   string
	}
	bad := &fault{terminal, open, "bad_stream"}
	cut := &fault{retry, open, "stream_cut"}
	end := func(fields string) []byte { return message(`{"event":{"end":{` + fields + `}}}`) }
	broken := func(code string) []byte {
		return trailer(`{"error":{"code":"` + code + `","message":"SECRET TEXT","details":[]}}`)
	}
	for name, tt := range map[string]struct {
		in   []byte
		want provider.ExecResult
		bad  *fault
	}{
		"exit 0":           {reply(message(begin), message(exitZero), ok), provider.ExecResult{Completed: true}, nil},
		"exit 7":           {reply(message(begin), output("stdout", []byte("a")), output("stderr", []byte("e")), output("stdout", []byte("b")), message(exitSeven), ok), provider.ExecResult{Completed: true, Exit: 7, Stdout: []byte("ab"), Stderr: []byte("e")}, nil},
		"exit 124":         {reply(message(begin), end(`"exitCode":124,"exited":true`), ok), provider.ExecResult{Completed: true, Exit: 124}, nil},
		"exit 255":         {reply(message(begin), end(`"exitCode":255,"exited":true`), ok), provider.ExecResult{Completed: true, Exit: 255}, nil},
		"explicit zero":    {reply(message(begin), end(`"exitCode":0,"exited":true,"error":""`), ok), provider.ExecResult{Completed: true}, nil},
		"loose spaces":     {reply(message(" { \"event\" : { \"start\" : { \"pid\" : 7 } } } "), message("{\"event\": {\"end\":{ \"exitCode\" : 3 , \"exited\" : true } }}"), trailer(" { } ")), provider.ExecResult{Completed: true, Exit: 3}, nil},
		"keepalives":       {reply(message(`{"event":{"keepalive":{}}}`), message(begin), message(`{"event":{"keepalive":{}}}`), message(exitZero), message(`{"event":{"keepalive":{}}}`), ok), provider.ExecResult{Completed: true}, nil},
		"empty output":     {reply(message(begin), output("stdout", nil), message(exitZero), ok), provider.ExecResult{Completed: true}, nil},
		"trailer metadata": {reply(message(begin), message(exitZero), trailer(`{"metadata":{"a":["b"]}}`)), provider.ExecResult{Completed: true}, nil},

		"killed":               {reply(message(begin), end(`"exitCode":-1,"status":"signal: killed","error":"signal: killed"`), ok), provider.ExecResult{}, &fault{retry, open, "signaled"}},
		"ended without a word": {reply(message(begin), end(``), ok), provider.ExecResult{}, &fault{retry, open, "signaled"}},
		"out of time":          {reply(message(begin), broken("deadline_exceeded")), provider.ExecResult{}, &fault{retry, open, "timed_out"}},
		"late out of time":     {reply(message(begin), message(exitZero), broken("deadline_exceeded")), provider.ExecResult{}, &fault{retry, open, "timed_out"}},
		"unavailable":          {broken("unavailable"), provider.ExecResult{}, &fault{retry, open, "unavailable"}},
		"refused early":        {broken("unauthenticated"), provider.ExecResult{}, &fault{retry, rejected, "access_refused"}},
		"forbidden early":      {broken("permission_denied"), provider.ExecResult{}, &fault{retry, rejected, "access_refused"}},
		"refused late":         {reply(message(begin), broken("unauthenticated")), provider.ExecResult{}, &fault{retry, open, "unauthenticated"}},
		"bad argument early":   {broken("invalid_argument"), provider.ExecResult{}, &fault{terminal, rejected, "invalid_argument"}},
		"bad argument late":    {reply(message(begin), broken("invalid_argument")), provider.ExecResult{}, &fault{retry, open, "invalid_argument"}},
		"exhausted early":      {broken("resource_exhausted"), provider.ExecResult{}, &fault{provider.FaultRateLimited, rejected, "resource_exhausted"}},
		"exhausted late":       {reply(message(begin), broken("resource_exhausted")), provider.ExecResult{}, &fault{provider.FaultRateLimited, open, "resource_exhausted"}},
		"hostile code":         {broken(`a\u001b[31m b`), provider.ExecResult{}, &fault{retry, open, "unknown_connect_error"}},

		"nothing":                  {nil, provider.ExecResult{}, cut},
		"only a start":             {message(begin), provider.ExecResult{}, cut},
		"no trailer":               {reply(message(begin), message(exitZero)), provider.ExecResult{}, cut},
		"bytes after the trailer":  {reply(message(begin), message(exitZero), ok, []byte("x")), provider.ExecResult{}, cut},
		"a frame after it":         {reply(message(begin), message(exitZero), ok, ok), provider.ExecResult{}, bad},
		"a good trailer too early": {reply(message(begin), ok), provider.ExecResult{}, bad},
		"output before the start":  {reply(output("stdout", []byte("a"))), provider.ExecResult{}, bad},
		"output after the end":     {reply(message(begin), message(exitZero), output("stdout", []byte("a")), ok), provider.ExecResult{}, bad},
		"two starts":               {reply(message(begin), message(begin)), provider.ExecResult{}, bad},
		"two ends":                 {reply(message(begin), message(exitZero), message(exitZero), ok), provider.ExecResult{}, bad},

		"compressed":           {encodeFrame(1, []byte(begin)), provider.ExecResult{}, bad},
		"compressed trailer":   {encodeFrame(3, []byte(`{}`)), provider.ExecResult{}, bad},
		"high flag":            {encodeFrame(0x80, []byte(begin)), provider.ExecResult{}, bad},
		"empty frame":          {encodeFrame(0, nil), provider.ExecResult{}, bad},
		"huge frame":           {binary.BigEndian.AppendUint32([]byte{0}, frameMax+1), provider.ExecResult{}, bad},
		"huge length":          {binary.BigEndian.AppendUint32([]byte{0}, 1<<32-1), provider.ExecResult{}, bad},
		"huge trailer":         {binary.BigEndian.AppendUint32([]byte{2}, trailerMax+1), provider.ExecResult{}, bad},
		"no JSON":              {message(`x`), provider.ExecResult{}, bad},
		"two values":           {message(begin + begin), provider.ExecResult{}, bad},
		"no UTF-8":             {message("{\"event\":{\"start\":{\"pid\":7}},\"\xff\":1}"), provider.ExecResult{}, bad},
		"the same name twice":  {message(`{"event":{"start":{"pid":7}},"event":{"start":{"pid":7}}}`), provider.ExecResult{}, bad},
		"in two cases":         {message(`{"event":{"start":{"pid":7,"PID":8}}}`), provider.ExecResult{}, bad},
		"an unknown field":     {message(`{"event":{"start":{"pid":7}},"more":1}`), provider.ExecResult{}, bad},
		"no event":             {message(`{}`), provider.ExecResult{}, bad},
		"a null event":         {message(`{"event":null}`), provider.ExecResult{}, bad},
		"an empty event":       {message(`{"event":{}}`), provider.ExecResult{}, bad},
		"two events":           {message(`{"event":{"start":{"pid":7},"keepalive":{}}}`), provider.ExecResult{}, bad},
		"one and a null":       {message(`{"event":{"start":{"pid":7},"end":null}}`), provider.ExecResult{}, bad},
		"a null start":         {message(`{"event":{"start":null}}`), provider.ExecResult{}, bad},
		"no number":            {message(`{"event":{"start":{}}}`), provider.ExecResult{}, bad},
		"number zero":          {message(`{"event":{"start":{"pid":0}}}`), provider.ExecResult{}, bad},
		"a negative number":    {message(`{"event":{"start":{"pid":-7}}}`), provider.ExecResult{}, bad},
		"a null number":        {message(`{"event":{"start":{"pid":null}}}`), provider.ExecResult{}, bad},
		"a keepalive that is":  {message(`{"event":{"keepalive":{"a":1}}}`), provider.ExecResult{}, bad},
		"a null keepalive":     {message(`{"event":{"keepalive":null}}`), provider.ExecResult{}, bad},
		"a terminal":           {reply(message(begin), output("pty", []byte("a"))), provider.ExecResult{}, bad},
		"no output":            {reply(message(begin), message(`{"event":{"data":{}}}`)), provider.ExecResult{}, bad},
		"both outputs":         {reply(message(begin), message(`{"event":{"data":{"stdout":"YQ==","stderr":"YQ=="}}}`)), provider.ExecResult{}, bad},
		"output and a null":    {reply(message(begin), message(`{"event":{"data":{"stdout":"YQ==","stderr":null}}}`)), provider.ExecResult{}, bad},
		"null output":          {reply(message(begin), message(`{"event":{"data":{"stdout":null}}}`)), provider.ExecResult{}, bad},
		"output of a kind":     {reply(message(begin), message(`{"event":{"data":{"stdout":7}}}`)), provider.ExecResult{}, bad},
		"base64 with a break":  {reply(message(begin), message(`{"event":{"data":{"stdout":"YQ=\n="}}}`)), provider.ExecResult{}, bad},
		"base64 with a return": {reply(message(begin), message(`{"event":{"data":{"stdout":"YWFh\r"}}}`)), provider.ExecResult{}, bad},
		"base64 cut":           {reply(message(begin), message(`{"event":{"data":{"stdout":"YQ"}}}`)), provider.ExecResult{}, bad},
		"base64 loose bits":    {reply(message(begin), message(`{"event":{"data":{"stdout":"YR=="}}}`)), provider.ExecResult{}, bad},
		"base64 for URLs":      {reply(message(begin), message(`{"event":{"data":{"stdout":"__-_"}}}`)), provider.ExecResult{}, bad},

		"snake case":             {reply(message(begin), end(`"exit_code":0,"exited":true`), ok), provider.ExecResult{}, bad},
		"a null exit code":       {reply(message(begin), end(`"exitCode":null,"exited":true`), ok), provider.ExecResult{}, bad},
		"a null end":             {reply(message(begin), end(`"exitCode":0,"exited":null`), ok), provider.ExecResult{}, bad},
		"exit 256":               {reply(message(begin), end(`"exitCode":256,"exited":true`), ok), provider.ExecResult{}, bad},
		"exit -1":                {reply(message(begin), end(`"exitCode":-1,"exited":true`), ok), provider.ExecResult{}, bad},
		"exit 1.5":               {reply(message(begin), end(`"exitCode":1.5,"exited":true`), ok), provider.ExecResult{}, bad},
		"exit as a text":         {reply(message(begin), end(`"exitCode":"7","exited":true`), ok), provider.ExecResult{}, bad},
		"exit 0 with an error":   {reply(message(begin), end(`"exited":true,"error":"SECRET TEXT"`), ok), provider.ExecResult{}, bad},
		"a null error":           {reply(message(begin), message(exitZero), trailer(`{"error":null}`)), provider.ExecResult{}, bad},
		"an error without code":  {reply(message(begin), message(exitZero), trailer(`{"error":{"message":"SECRET TEXT"}}`)), provider.ExecResult{}, bad},
		"an error with no code":  {reply(message(begin), message(exitZero), trailer(`{"error":{"code":""}}`)), provider.ExecResult{}, bad},
		"an unknown trailer":     {reply(message(begin), message(exitZero), trailer(`{"exit":0}`)), provider.ExecResult{}, bad},
		"a trailer that is null": {reply(message(begin), message(exitZero), trailer(`null`)), provider.ExecResult{}, bad},
	} {
		t.Run(name, func(t *testing.T) {
			for how, r := range map[string]io.Reader{
				"at once": bytes.NewReader(tt.in), "byte by byte": iotest.OneByteReader(bytes.NewReader(tt.in)), "with the end": iotest.DataErrReader(bytes.NewReader(tt.in)),
			} {
				size := int64(-1)
				if how == "at once" {
					size = int64(len(tt.in))
				}
				got, err := readExecStream(r, size)
				if got.Completed != tt.want.Completed || got.Exit != tt.want.Exit || !bytes.Equal(got.Stdout, tt.want.Stdout) || !bytes.Equal(got.Stderr, tt.want.Stderr) || (err == nil) != (tt.bad == nil) {
					t.Errorf("%s: %+v %v", how, got, err)
				}
				if tt.bad == nil || err == nil {
					continue
				}
				want(t, how, err, tt.bad.kind, tt.bad.effect, tt.bad.code)
				if f := provider.AsFault(err); f.Status != 200 || f.Op != "exec" || f.Outage() || strings.Contains(fmt.Sprintf("%+v", f), "SECRET") {
					t.Errorf("%s: %+v", how, f)
				}
			}
		})
	}
}

// TestARefusalNeedsACleanEnd: a refusal lets the engine run the command again elsewhere, so the
// reply has to end right after it.
func TestARefusalNeedsACleanEnd(t *testing.T) {
	const cut, bad = "stream_cut", "bad_stream"
	for _, code := range []string{"unauthenticated", "permission_denied", "invalid_argument", "resource_exhausted"} {
		refusal := trailer(`{"error":{"code":"` + code + `"}}`)
		size := int64(len(refusal))
		if _, err := readExecStream(bytes.NewReader(refusal), size); provider.AsFault(err).Effect != provider.EffectRejected {
			t.Errorf("%s with a clean end: %+v", code, err)
		}
		for name, tt := range map[string]struct {
			in   io.Reader
			size int64
			code string
		}{
			"a loose byte":          {bytes.NewReader(append(bytes.Clone(refusal), 'x')), -1, cut},
			"half a frame":          {bytes.NewReader(reply(refusal, message(begin)[:9])), -1, cut},
			"a start":               {bytes.NewReader(reply(refusal, message(begin))), -1, bad},
			"a second trailer":      {bytes.NewReader(reply(refusal, trailer(`{}`))), -1, bad},
			"the same once more":    {bytes.NewReader(reply(refusal, refusal)), -1, bad},
			"an unknown frame":      {bytes.NewReader(reply(refusal, encodeFrame(1, []byte(begin)))), -1, bad},
			"an error":              {io.MultiReader(bytes.NewReader(refusal), broken{}), -1, cut},
			"an error with its end": {&alongside{bytes.Clone(refusal)}, -1, cut},
			"a longer promise":      {bytes.NewReader(refusal), size + 1, cut},
			"a shorter promise":     {bytes.NewReader(refusal), size - 1, cut},
		} {
			_, err := readExecStream(tt.in, tt.size)
			if f := provider.AsFault(err); f.Effect != provider.EffectUncertain || f.Code != tt.code {
				t.Errorf("%s, then %s: %+v, want code %q and an open effect", code, name, f, tt.code)
			}
		}
	}
}

// TestOnlyKnownCodesComeThrough: the guest writes the code of an error, and it knows its token.
func TestOnlyKnownCodesComeThrough(t *testing.T) {
	for _, code := range []string{"canceled", "unknown", "not_found", "already_exists", "failed_precondition", "aborted", "out_of_range", "unimplemented", "internal", "unavailable", "data_loss"} {
		_, err := readExecStream(bytes.NewReader(trailer(`{"error":{"code":"`+code+`"}}`)), -1)
		want(t, code, err, provider.FaultRetryable, provider.EffectUncertain, code)
	}
	for _, code := range []string{"tok_isim0000000000000001_0123456789", "Unavailable", "unavailable ", "SENTINEL"} {
		for about, before := range map[string][]byte{"early": nil, "late": message(begin)} {
			_, err := readExecStream(bytes.NewReader(reply(before, trailer(`{"error":{"code":"`+code+`"}}`))), -1)
			want(t, about+" "+code, err, provider.FaultRetryable, provider.EffectUncertain, "unknown_connect_error")
		}
	}
}

// TestExecStreamCutAnywhere: no beginning of a good reply has an exit code.
func TestExecStreamCutAnywhere(t *testing.T) {
	whole := reply(message(begin), output("stdout", []byte("hello")), message(exitSeven), trailer(`{}`))
	for n := range len(whole) {
		for how, r := range map[string]io.Reader{"end": bytes.NewReader(whole[:n]), "error": io.MultiReader(bytes.NewReader(whole[:n]), broken{}), "declared": bytes.NewReader(whole[:n])} {
			size := int64(-1)
			if how == "declared" {
				size = int64(len(whole))
			}
			res, err := readExecStream(r, size)
			want(t, fmt.Sprintf("%s after %d bytes", how, n), err, provider.FaultRetryable, provider.EffectUncertain, "stream_cut")
			if !reflect.DeepEqual(res, provider.ExecResult{}) {
				t.Errorf("%s after %d bytes: %+v", how, n, res)
			}
		}
	}
	if res, err := readExecStream(bytes.NewReader(whole), int64(len(whole))); err != nil || res.Exit != 7 {
		t.Errorf("%+v %v", res, err)
	}
	for name, r := range map[string]io.Reader{
		"an error at the end":        io.MultiReader(bytes.NewReader(whole), broken{}),
		"an error next to the bytes": &alongside{whole},
	} {
		_, err := readExecStream(r, -1)
		want(t, name, err, provider.FaultRetryable, provider.EffectUncertain, "stream_cut")
	}
	_, err := readExecStream(bytes.NewReader(whole), int64(len(whole))+1)
	want(t, "a longer promise", err, provider.FaultRetryable, provider.EffectUncertain, "stream_cut")
}

// alongside returns its last bytes together with an error, and a clean end after that.
type alongside struct{ b []byte }

func (a *alongside) Read(p []byte) (int, error) {
	if len(a.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, a.b)
	if a.b = a.b[n:]; len(a.b) == 0 {
		return n, io.ErrClosedPipe
	}
	return n, nil
}

func TestExecOutputLimits(t *testing.T) {
	run := func(frames ...[]byte) (provider.ExecResult, error) {
		whole := reply(append(append([][]byte{message(begin)}, frames...), message(exitZero), trailer(`{}`))...)
		return readExecStream(bytes.NewReader(whole), -1)
	}
	full := bytes.Repeat([]byte("x"), provider.MaxExecOutput)
	if res, err := run(output("stdout", full)); err != nil || !bytes.Equal(res.Stdout, full) {
		t.Errorf("the most that fits: %d bytes, %v", len(res.Stdout), err)
	}
	for name, frames := range map[string][][]byte{"in one frame": {output("stdout", append(full, 'y'))}, "in two": {output("stdout", full), output("stdout", []byte("y"))}} {
		res, err := run(frames...)
		want(t, name, err, provider.FaultTerminal, provider.EffectUncertain, "truncated")
		if res.Stdout != nil {
			t.Errorf("%s: a part of the output came through", name)
		}
	}

	var noise [][]byte
	var all []byte
	for i := range 3000 {
		line := fmt.Appendf(nil, "line %d\n", i)
		noise, all = append(noise, output("stderr", line)), append(all, line...)
	}
	res, err := run(noise...)
	if err != nil || !bytes.Equal(res.Stderr, provider.Tail(all)) || cap(res.Stderr) > 4*provider.MaxStderr {
		t.Errorf("%d bytes in a buffer of %d, %v", len(res.Stderr), cap(res.Stderr), err)
	}
	big := bytes.Repeat([]byte("0123456789"), 70<<10)
	if res, err = run(output("stderr", []byte("old")), output("stderr", big)); err != nil || !bytes.Equal(res.Stderr, provider.Tail(big)) || cap(res.Stderr) > 4*provider.MaxStderr {
		t.Errorf("one large piece: %d bytes in a buffer of %d, %v", len(res.Stderr), cap(res.Stderr), err)
	}
}

// endless repeats one frame and counts what the reader takes.
type endless struct {
	frame []byte
	at    int
	taken int
}

func (e *endless) Read(p []byte) (int, error) {
	n := copy(p, e.frame[e.at:])
	e.at, e.taken = (e.at+n)%len(e.frame), e.taken+n
	return n, nil
}

func TestExecStreamHasAnEnd(t *testing.T) {
	for name, tt := range map[string]struct {
		frame []byte
		most  int
	}{
		"small frames": {message(`{"event":{"keepalive":{}}}`), maxFrames * 40},
		"large frames": {output("stderr", make([]byte, 700<<10)), streamMax},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			in := &endless{frame: tt.frame}
			_, err := readExecStream(io.MultiReader(bytes.NewReader(message(begin)), in), -1)
			want(t, name, err, provider.FaultTerminal, provider.EffectUncertain, "bad_stream")
			if in.taken > tt.most {
				t.Errorf("took %d bytes", in.taken)
			}
		})
	}
}

func TestStartFrame(t *testing.T) {
	script := "echo '<it>' & \"ü\"\n"
	frame, err := startFrame(script)
	if err != nil || frame[0] != 0 || int(binary.BigEndian.Uint32(frame[1:5])) != len(frame)-5 {
		t.Fatalf("% x %v", frame[:5], err)
	}
	var got map[string]any
	if err := json.Unmarshal(frame[5:], &got); err != nil {
		t.Fatal(err)
	}
	if want := (map[string]any{"process": map[string]any{"cmd": "/bin/sh", "args": []any{"-c", script}}, "stdin": false}); !reflect.DeepEqual(got, want) {
		t.Errorf("%v", got)
	}
}

func FuzzReadExecStream(f *testing.F) {
	good := reply(message(begin), output("stdout", []byte("out")), output("stderr", []byte("err")), message(`{"event":{"keepalive":{}}}`), message(exitSeven), trailer(`{}`))
	for _, seed := range [][]byte{
		nil, good, good[:len(good)-1], append(bytes.Clone(good), 0), reply(message(begin), message(exitZero), trailer(`{}`)), message(begin),
		trailer(`{"error":{"code":"unavailable","message":"x"}}`), reply(message(begin), trailer(`{"error":{"code":"deadline_exceeded"}}`)), trailer(`{"error":{"code":"unauthenticated"}}`),
		reply(message(begin), message(`{"event":{"end":{"exitCode":-1}}}`), trailer(`{}`)), encodeFrame(1, []byte(begin)), {0, 255, 255, 255, 255}, {2, 0, 0, 0, 2, '{'},
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		res, err := readExecStream(bytes.NewReader(in), int64(len(in)))
		if res.Completed != (err == nil) || res.Exit < 0 || res.Exit > 255 || len(res.Stdout) > provider.MaxExecOutput || len(res.Stderr) > provider.MaxStderr {
			t.Fatalf("%+v %v", res, err)
		}
		if err != nil {
			f := provider.AsFault(err)
			if !reflect.DeepEqual(res, provider.ExecResult{}) || f.Kind == provider.FaultGone || f.Kind == provider.FaultAuth || f.Outage() || f.Code != provider.SafeCode(f.Code) {
				t.Fatalf("%+v %+v", res, f)
			}
			if f.Effect == provider.EffectRejected {
				if _, err := readExecStream(bytes.NewReader(append(bytes.Clone(in), 0)), -1); provider.AsFault(err).Effect != provider.EffectUncertain {
					t.Fatal("a refusal with something behind it still counts")
				}
			}
		} else if _, err := readExecStream(bytes.NewReader(in[:len(in)-1]), -1); err == nil {
			t.Fatal("a cut reply has an exit code")
		}
		slow, errSlow := readExecStream(iotest.OneByteReader(bytes.NewReader(in)), -1)
		if !reflect.DeepEqual(res, slow) || !reflect.DeepEqual(err, errSlow) {
			t.Fatalf("at once %+v %v, byte by byte %+v %v", res, err, slow, errSlow)
		}
	})
}
