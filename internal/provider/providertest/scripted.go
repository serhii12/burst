package providertest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// No process and no socket, so it works inside a synctest bubble.
type ScriptedGuest struct {
	Exit     int
	Log      string
	Dropped  int64
	Duration time.Duration
	Patch    []byte
	Skipped  string
	Taint    string
	Login    string
	Report   int64
	Hook     string // the answer to the hook, by default a good one
	Steps    func(step string) error

	mu      sync.Mutex
	files   map[string][]byte
	started time.Time
	stopped bool
	starts  int
}

const scriptedWork = "/work/burst"

func (*ScriptedGuest) WorkDir() string { return scriptedWork }

func (g *ScriptedGuest) Starts() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.starts
}

func (g *ScriptedGuest) Exec(ctx context.Context, c provider.Command) (provider.ExecResult, error) {
	if err := ctx.Err(); err != nil {
		return provider.ExecResult{}, provider.AsFault(err)
	}
	step, _, _ := strings.Cut(strings.TrimPrefix(c.Script, "# burst:"), "\n")
	if g.Steps != nil {
		if err := g.Steps(step); err != nil {
			return provider.ExecResult{}, err
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	reply := func(format string, args ...any) (provider.ExecResult, error) {
		return provider.ExecResult{Completed: true, Stdout: fmt.Appendf(nil, format, args...)}, nil
	}
	switch step {
	case "probe":
		if g.Taint != "" {
			return reply("TAINT %s\n", g.Taint)
		}
		return reply("P1 %s - x86_64 9999999 1 1\n", scriptedWork)
	case "agent-scan":
		if g.Login != "" {
			return reply("TAINT %s\n", g.Login)
		}
		return reply("A1 ok\n")
	case "hook":
		if g.Hook != "" {
			return reply("%s", g.Hook)
		}
		return reply("H1 ok\n")
	case "unpack":
		m := regexp.MustCompile(`BASE='\\''([0-9a-f]+)`).FindStringSubmatch(c.Script)
		return reply("U1 %s\n", m[1])
	case "start":
		if !g.started.IsZero() {
			return reply("S1 already\n")
		}
		g.started = time.Now()
		g.starts++
		return reply("S1 started\n")
	case "poll":
		off, _ := strconv.Atoi(regexp.MustCompile(`(?m)^O='(\d+)'$`).FindStringSubmatch(c.Script)[1])
		ex := "-"
		if g.started.IsZero() {
			ex = "none"
		} else if g.stopped {
			ex = "143"
		} else if time.Since(g.started) >= g.Duration {
			ex = strconv.Itoa(g.Exit)
		}
		log := g.Log[min(off, len(g.Log)):]
		log = log[:min(len(log), 256<<10)]
		return reply("B1 %d %s %d %d\n%s", len(g.Log), ex, len(log), g.Dropped, base64.StdEncoding.EncodeToString([]byte(log)))
	case "stop":
		g.stopped = true
		return reply("K1 ok\n")
	case "export":
		sha, size, skipped := "-", 0, "-"
		if strings.Contains(c.Script, `PATCH='\''1'\''`) {
			sum := sha256.Sum256(g.Patch)
			sha, size = hex.EncodeToString(sum[:]), len(g.Patch)
		}
		if g.Skipped != "" {
			skipped = base64.StdEncoding.EncodeToString([]byte(g.Skipped))
		}
		return reply("E1 %s %d 0 %d %s\n", sha, size, g.Report, skipped)
	}
	return provider.ExecResult{Completed: true, Exit: 127}, nil
}

func (g *ScriptedGuest) Put(path string, r io.ReaderAt, size int64) error {
	b, err := io.ReadAll(io.NewSectionReader(r, 0, size))
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.files == nil {
		g.files = map[string][]byte{}
	}
	g.files[path] = b
	return err
}

func (g *ScriptedGuest) File(name string) []byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.files[scriptedWork+"/"+name]
}

func (g *ScriptedGuest) Get(path string, w io.Writer, limit int64) (int64, error) {
	g.mu.Lock()
	data := g.files[path]
	if path == scriptedWork+"/out/patch" {
		data = g.Patch
	}
	g.mu.Unlock()
	if int64(len(data)) > limit {
		return 0, &provider.Fault{Kind: provider.FaultTerminal, Op: "get", Code: "too_large"}
	}
	return io.Copy(w, bytes.NewReader(data))
}
