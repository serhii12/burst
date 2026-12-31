package providertest

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// E2BTemplate is the template that the simulated E2B knows.
const E2BTemplate = "burst-base"

const e2bWork = "/home/user/burst"

// E2B is a simulated E2B. URL is the control plane, URL2 the one of the guests.
type E2B struct {
	*Cloud

	// Knobs, set before the first request.
	EnvdVersion       string
	DefaultBuild      map[string]any       // nil: no build of the template is ready
	PageSize          int                  // rows of one page, below the asked limit
	DropNextToken     bool                 // the list ends early without a word
	TotalOffset       int                  // added to the count of running sandboxes
	HideNetwork       bool                 // the detail leaves the network out
	Edge502           bool                 // no guest request gets through
	IgnoreIdempotency bool                 // each create makes a sandbox
	DelayVisibility   time.Duration        // for so long a new sandbox is in no list
	Detail            func(map[string]any) // changes the detail of a running sandbox

	files *Spec
	sent  map[string]*e2bCreate // by idempotency key
}

// e2bCreate is one create that the cloud remembers.
type e2bCreate struct {
	body  []byte
	reply node // nil while the first request runs
}

// NewE2B simulates the hosted E2B with both of its planes.
func NewE2B(t testing.TB) *E2B {
	c := &E2B{
		Cloud: newCloud(t, "e2b", "", true), EnvdVersion: "0.12.0", PageSize: 2, files: LoadSpec(t, "e2b-envd"), sent: map[string]*e2bCreate{},
		DefaultBuild: node{"buildID": ProjectID, "status": "ready", "cpuCount": 2, "maxCpuCount": 8, "memoryMB": 4096, "maxMemoryMB": 16384, "envdVersion": "0.12.0"},
	}
	ctl := http.NewServeMux()
	ctl.HandleFunc("GET /v2/templates/{id}", c.template)
	ctl.HandleFunc("POST /v2/sandboxes", c.start)
	ctl.HandleFunc("GET /v2/sandboxes", c.list)
	ctl.HandleFunc("GET /sandboxes/{id}", c.show)
	ctl.HandleFunc("DELETE /sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if c.vm(id) == nil {
			c.refuse(w, r, 404, "")
			return
		}
		c.drop(id)
		w.WriteHeader(http.StatusNoContent)
	})
	c.URL = c.serve(ctl, true, func(h http.Header) string {
		if h.Get("X-API-Key") != Key || h.Get("X-Access-Token") != "" || h.Get("Authorization") != "" || h.Get("E2b-Sandbox-Id") != "" {
			return "wrong credential headers for the control plane"
		}
		return ""
	})
	box := http.NewServeMux()
	box.HandleFunc("POST /process.Process/Start", c.guest(c.run))
	box.HandleFunc("POST /files", c.guest(c.upload))
	box.HandleFunc("GET /files", c.guest(c.download))
	c.URL2 = c.serve(box, false, func(h http.Header) string {
		if h.Get("X-API-Key") != "" || h.Get("X-Access-Token") == "" || h.Get("E2b-Sandbox-Port") != "49983" {
			return "wrong credential headers for the guests"
		}
		return ""
	})
	return c
}

// guest finds the sandbox of a request. The edge gives one answer for all that it can't reach.
func (c *E2B) guest(next func(http.ResponseWriter, *http.Request, *simVM)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("E2b-Sandbox-Id")
		vm := c.vm(id)
		if vm == nil || c.Edge502 || vm.e2bState() != "running" {
			WriteJSON(w, 502, node{"sandboxId": id, "message": "The sandbox was not found", "code": 502})
			return
		}
		if token := e2bToken(id); r.Header.Get("X-Access-Token") != token || strings.Contains(r.URL.String(), token) {
			c.T.Errorf("e2b: %s %s has a wrong token, or one in its URL", r.Method, r.URL.Path)
		}
		next(w, r, vm)
	}
}

// E2BFrame is one message of the command protocol.
func E2BFrame(flags byte, body any) []byte {
	raw, _ := json.Marshal(body)
	return append(binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(raw))), raw...)
}

func (c *E2B) run(w http.ResponseWriter, r *http.Request, vm *simVM) {
	for k, want := range map[string]string{"Content-Type": "application/connect+json", "Connect-Protocol-Version": "1", "Authorization": "Basic dXNlcjo=", "Accept-Encoding": "identity", "Keepalive-Ping-Interval": "50"} {
		if got := r.Header.Get(k); got != want {
			c.T.Errorf("e2b: the command has %s %q, want %q", k, got, want)
		}
	}
	limit, err := strconv.Atoi(r.Header.Get("Connect-Timeout-Ms"))
	if err != nil || limit <= 0 {
		c.T.Errorf("e2b: the command has the limit %q", r.Header.Get("Connect-Timeout-Ms"))
	}
	body, _ := io.ReadAll(r.Body)
	var q struct {
		Process struct {
			Cmd  string
			Args []string
		}
		Stdin *bool
	}
	if len(body) < 5 || body[0] != 0 || int(binary.BigEndian.Uint32(body[1:5])) != len(body)-5 {
		c.T.Errorf("e2b: %d bytes are not one frame", len(body))
		return
	}
	dec := json.NewDecoder(bytes.NewReader(body[5:]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&q); err != nil || q.Process.Cmd != "/bin/sh" || len(q.Process.Args) != 2 || q.Process.Args[0] != "-c" || q.Stdin == nil || *q.Stdin {
		c.T.Errorf("e2b: the command is %.200s (%v)", body[5:], err)
		return
	}
	w.Header().Set("Content-Type", "application/connect+json")
	event := func(kind string, fields node) { w.Write(E2BFrame(0, node{"event": node{kind: fields}})) }
	event("start", node{"pid": 4242})
	event("keepalive", node{})
	res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Process.Args[1], Timeout: time.Duration(limit) * time.Millisecond})
	if overCap(err) {
		res.Stdout = bytes.Repeat([]byte("x"), provider.MaxExecOutput+1)
	} else if err != nil {
		w.Write(E2BFrame(2, node{"error": node{"code": "deadline_exceeded", "message": "simulated"}}))
		return
	}
	for name, text := range map[string][]byte{"stderr": res.Stderr, "stdout": res.Stdout} {
		for piece := range slices.Chunk(text, 32<<10) {
			event("data", node{name: base64.StdEncoding.EncodeToString(piece)})
		}
	}
	end := node{"exited": true, "status": fmt.Sprintf("exit status %d", res.Exit)}
	if res.Exit != 0 { // the protocol leaves a zero out, and names the rest as an error
		end["exitCode"], end["error"] = res.Exit, end["status"]
	}
	event("end", end)
	w.Write(E2BFrame(2, node{}))
}

// checkFile compares a file request with the document of envd.
func (c *E2B) checkFile(r *http.Request) string {
	for _, p := range c.files.CheckRequest(r, r.URL.Path, nil) {
		c.T.Errorf("e2b: %s %s: %s", r.Method, r.URL.Path, p)
	}
	if user := r.URL.Query().Get("username"); user != "user" {
		c.T.Errorf("e2b: a file for the user %q", user)
	}
	return r.URL.Query().Get("path")
}

func (c *E2B) replyFile(w http.ResponseWriter, r *http.Request, status int, body any) {
	for _, p := range c.files.CheckReply(r.Method, r.URL.Path, status, body) {
		c.T.Errorf("simulated envd reply to %s %s: %s", r.Method, r.URL.Path, p)
	}
	WriteJSON(w, status, body)
}

func (c *E2B) upload(w http.ResponseWriter, r *http.Request, vm *simVM) {
	file := c.checkFile(r)
	if kind := r.Header.Get("Content-Type"); kind != "application/octet-stream" {
		c.T.Errorf("e2b: an upload of the type %q", kind)
	}
	body, _ := io.ReadAll(r.Body)
	if int64(len(body)) != r.ContentLength {
		c.T.Errorf("e2b: an upload of %d bytes declares %d", len(body), r.ContentLength)
	}
	if err := vm.guest.Put(file, bytes.NewReader(body), int64(len(body))); err != nil {
		c.T.Error(err)
	}
	c.replyFile(w, r, 200, []node{{"path": file, "name": path.Base(file), "type": "file"}})
}

func (c *E2B) download(w http.ResponseWriter, r *http.Request, vm *simVM) {
	var b bytes.Buffer
	if _, err := vm.guest.Get(c.checkFile(r), &b, 1<<40); err != nil {
		c.replyFile(w, r, 404, node{"code": 404, "message": "simulated"})
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(b.Len()))
	w.Write(b.Bytes())
}

// E2BError is the error form of both planes. An empty code stays out.
func E2BError(status int, code string) map[string]any {
	out := node{"code": status, "message": "simulated"}
	if code != "" {
		out["error_code"] = code
	}
	return out
}

func (c *E2B) refuse(w http.ResponseWriter, r *http.Request, status int, code string) {
	c.reply(w, r, status, E2BError(status, code))
}

// Pause puts a sandbox to sleep, like a person in the dashboard.
func (c *E2B) Pause(id string) { c.SetState(id, "paused") }

// Kill removes a sandbox, like its own deadline.
func (c *E2B) Kill(id string) { c.drop(id) }

func e2bToken(id string) string { return "tok_" + id + "_0123456789" }

func (c *E2B) template(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("id") != E2BTemplate {
		c.refuse(w, r, 404, "")
		return
	}
	out := node{"templateID": "tpl0001", "names": []string{E2BTemplate}, "public": false, "buildStatus": "ready"}
	if c.DefaultBuild != nil {
		out["defaultBuild"] = c.DefaultBuild
	}
	c.reply(w, r, 200, out)
}

func (c *E2B) start(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		c.T.Error("e2b: a create without an idempotency key")
	}
	c.mu.Lock()
	if c.IgnoreIdempotency {
		key = fmt.Sprintf("%s/%d", key, len(c.sent))
	}
	old := c.sent[key]
	var kept node
	if old == nil {
		c.sent[key] = &e2bCreate{body: body}
	} else {
		kept = old.reply
	}
	c.mu.Unlock()
	switch {
	case old == nil:
	case !bytes.Equal(old.body, body):
		c.refuse(w, r, 409, "idempotency_request_mismatch")
		return
	case kept == nil:
		c.refuse(w, r, 409, "idempotency_in_progress")
		return
	default:
		c.reply(w, r, 201, kept)
		return
	}
	vm := c.create(key, func(n int) string { return fmt.Sprintf("isim%016d", n) }, "metadata", e2bWork, body)
	vm.guest.Shell = []string{"/bin/sh", "-c"}
	out := node{"templateID": "tpl0001", "sandboxID": vm.id, "clientID": "c", "envdVersion": c.EnvdVersion, "envdAccessToken": e2bToken(vm.id),
		"trafficAccessToken": "traffic_" + vm.id, "cpuCount": vm.body["cpuCount"], "memoryMB": vm.body["memoryMB"]}
	c.mu.Lock()
	c.sent[key].reply = out
	c.mu.Unlock()
	c.reply(w, r, 201, out)
}

func (vm *simVM) e2bState() string {
	if vm.state != "" {
		return vm.state
	}
	return "running"
}

// row holds what the list and the detail have in common.
func (c *E2B) row(vm *simVM) node {
	secs, _ := vm.body["timeout"].(float64)
	return node{"templateID": "tpl0001", "alias": E2BTemplate, "sandboxID": vm.id, "clientID": "c", "startedAt": stamp(vm.born), "endAt": stamp(vm.born.Add(time.Duration(secs) * time.Second)),
		"cpuCount": vm.body["cpuCount"], "memoryMB": vm.body["memoryMB"], "diskSizeMB": 10240, "metadata": vm.labels, "state": vm.e2bState(), "envdVersion": c.EnvdVersion,
		"pausedRetentionSeconds": vm.body["pausedRetentionSeconds"], "expiresAt": nil}
}

func (c *E2B) show(w http.ResponseWriter, r *http.Request) {
	vm := c.vm(r.PathValue("id"))
	if vm == nil {
		c.refuse(w, r, 404, "")
		return
	}
	out := c.row(vm)
	out["envdAccessToken"] = e2bToken(vm.id)
	if v, ok := vm.body["allow_internet_access"]; ok {
		out["allowInternetAccess"] = v
	}
	onTimeout := "kill"
	if vm.body["autoPause"] == true {
		onTimeout = "pause"
	}
	out["lifecycle"] = node{"autoResume": obj(vm.body["autoResume"])["enabled"] == true, "onTimeout": onTimeout}
	if !c.HideNetwork {
		out["network"] = maps.Clone(obj(vm.body["network"]))
	}
	if c.Detail != nil && vm.e2bState() == "running" {
		c.Detail(out)
		WriteJSON(w, 200, out) // a test may break the document on purpose
		return
	}
	c.reply(w, r, 200, out)
}

func (c *E2B) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter, err := url.ParseQuery(q.Get("metadata"))
	if err != nil || strings.Contains(r.URL.RawQuery, "%253D") {
		c.T.Errorf("e2b: the metadata filter %q is encoded in a wrong way", r.URL.RawQuery)
	}
	states := strings.Split(q.Get("state"), ",")
	limit, _ := strconv.Atoi(q.Get("limit"))
	limit = min(limit, c.PageSize)
	start, _ := strconv.Atoi(strings.TrimPrefix(q.Get("nextToken"), "next-"))
	c.mu.Lock()
	var hits []*simVM
	running := 0
	for _, id := range slices.Sorted(maps.Keys(c.vms)) {
		vm := c.vms[id]
		if !slices.Contains(states, vm.e2bState()) || time.Since(vm.born) < c.DelayVisibility {
			continue
		}
		if slices.ContainsFunc(slices.Collect(maps.Keys(filter)), func(k string) bool { return vm.labels[k] != filter.Get(k) }) {
			continue
		}
		if hits = append(hits, vm); vm.e2bState() == "running" {
			running++
		}
	}
	end := min(start+limit, len(hits))
	rows := []node{}
	for _, vm := range hits[min(start, end):end] {
		rows = append(rows, c.row(vm))
	}
	c.mu.Unlock()
	if end < len(hits) && !c.DropNextToken {
		w.Header().Set("X-Next-Token", fmt.Sprintf("next-%d", end))
	}
	if slices.Contains(states, "running") {
		w.Header().Set("X-Total-Running", strconv.Itoa(running+c.TotalOffset))
	}
	c.reply(w, r, 200, rows)
}

// Sandbox makes a machine without the Adapter, with the labels of o.
func (c *E2B) Sandbox(id string, o provider.Owner, state string) {
	labels := node{}
	for k, v := range o.Labels() {
		labels[k] = v
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	guest := NewShellGuest(c.T)
	guest.Alias = e2bWork
	c.vms[id] = &simVM{id: id, labels: labels, body: node{"timeout": 3900.0, "cpuCount": 2, "memoryMB": 4096}, guest: guest, state: state, born: time.Now().UTC().Truncate(time.Second)}
}
