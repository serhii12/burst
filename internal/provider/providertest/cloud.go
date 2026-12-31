package providertest

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/provider"
)

// Key is the credential that every simulated cloud expects.
const Key = "sk_test_0123456789abcdef"

// ProjectID is the account ID that the simulated clouds know.
const ProjectID = "11111111-2222-3333-4444-555555555555"

// Cloud is one simulated vendor on a real TLS socket. It checks requests and its
// own replies against the vendor document and runs commands in a ShellGuest.
type Cloud struct {
	T         testing.TB
	URL       string // first plane
	URL2      string // sandbox plane of Agent37, file host of Boat
	Transport http.RoundTripper

	// Hook can answer a request itself. It returns true when it did.
	Hook func(w http.ResponseWriter, r *http.Request, body []byte) bool

	// Knobs, set before the first request.
	BootPolls     int
	DeletePolls   int
	Growing       bool           // Heaven: each transfer step says "growing" once
	InboundClosed bool           // Boat: no signed links
	HoldsLogins   bool           // Boat: the isolation flag failed
	LoginsUnknown bool           // Boat: the reply leaves the isolation flag out
	NetPolls      int            // Boat: so many looks at a ready sandbox find its network rules pending
	DeleteStatus  string         // Boat: every deletion stays in this state
	FailCreates   int            // InstaBox: so many create operations fail for lack of capacity
	Limits        map[string]any // Boat: overrides of GET /limits
	Org           map[string]any // InstaBox: overrides of the workspace
	Actions       []string       // Heaven: permissions of the key
	WalletMicros  int64          // Heaven
	Billing       map[string]any // Agent37: overrides, nil removes a field
	Tier          string
	AutoTopUp     any
	NoMountPath   bool
	// Drift changes the view of a Boat sandbox or an InstaBox machine before each reply.
	Drift func(view map[string]any)

	api  *Spec
	name string
	base string

	mu   sync.Mutex
	vms  map[string]*simVM
	keys map[string]string
	ops  map[string]*simOp
	jobs map[string]node
	xfer map[string]*simTransfer
	reqs []Recorded
	n    int
}

type simVM struct {
	id     string
	labels node
	body   node
	guest  *ShellGuest
	polls  int
	looks  int    // at the ready sandbox
	state  string // vendor state, "" while it follows the polls
	born   time.Time
}

type simOp struct {
	kind, vm string
	polls    int
	failed   bool
}

type simTransfer struct {
	path string
	data []byte
	grew map[string]bool
}

// Requests returns what the cloud received, filtered by method and a part of
// the path. Empty strings match all.
func (c *Cloud) Requests(method, part string) []Recorded {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Recorded
	for _, r := range c.reqs {
		if (method == "" || r.Method == method) && strings.Contains(r.Path, part) {
			out = append(out, r)
		}
	}
	return out
}

// Alive returns the IDs of the machines that still exist.
func (c *Cloud) Alive() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.vms))
}

// SetState forces the vendor state of a machine.
func (c *Cloud) SetState(id, state string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.vms[id].state = state
}

func newCloud(t testing.TB, name, base string, api bool) *Cloud {
	c := &Cloud{T: t, name: name, base: base, vms: map[string]*simVM{}, keys: map[string]string{}, ops: map[string]*simOp{}, jobs: map[string]node{}, xfer: map[string]*simTransfer{}}
	if api {
		c.api = LoadSpec(t, name)
	}
	return c
}

// serve starts a TLS server for mux. auth reports a wrong credential.
func (c *Cloud) serve(mux *http.ServeMux, checkAPI bool, auth func(h http.Header) string) string {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		c.mu.Lock()
		c.reqs = append(c.reqs, Recorded{r.Method, r.URL.Path, r.URL.Query(), r.Header.Clone(), body})
		c.mu.Unlock()
		if msg := auth(r.Header); msg != "" {
			c.T.Errorf("%s: %s %s: %s", c.name, r.Method, r.URL.Path, msg)
		}
		if ua := r.Header.Get("User-Agent"); !strings.HasPrefix(ua, "burst") {
			c.T.Errorf("%s: User-Agent %q", c.name, ua)
		}
		if strings.Contains(r.URL.String(), Key) {
			c.T.Errorf("%s: the key is in the URL", c.name)
		}
		if c.api != nil && checkAPI {
			for _, p := range c.api.CheckRequest(r, strings.TrimPrefix(r.URL.Path, c.base), body) {
				c.T.Errorf("%s: %s %s: %s", c.name, r.Method, r.URL.Path, p)
			}
		}
		if c.Hook != nil && c.Hook(w, r, body) {
			return
		}
		mux.ServeHTTP(w, r)
	}))
	srv.StartTLS()
	c.T.Cleanup(srv.Close)
	c.Transport = &anyTLS{append(c.pool(), srv)}
	return srv.URL
}

func (c *Cloud) pool() []*httptest.Server {
	if t, ok := c.Transport.(*anyTLS); ok {
		return t.servers
	}
	return nil
}

// anyTLS trusts each test server.
type anyTLS struct{ servers []*httptest.Server }

// RoundTrip implements http.RoundTripper.
func (a *anyTLS) RoundTrip(r *http.Request) (*http.Response, error) {
	for _, s := range a.servers {
		if strings.HasSuffix(s.URL, r.URL.Host) {
			return s.Client().Transport.RoundTrip(r)
		}
	}
	return nil, fmt.Errorf("no test server for %s", r.URL.Host)
}

func (c *Cloud) reply(w http.ResponseWriter, r *http.Request, status int, body any) {
	if c.api != nil && strings.HasPrefix(r.URL.Path, c.base) {
		for _, p := range c.api.CheckReply(r.Method, strings.TrimPrefix(r.URL.Path, c.base), status, body) {
			c.T.Errorf("simulated %s reply to %s %s: %s", c.name, r.Method, r.URL.Path, p)
		}
	}
	WriteJSON(w, status, body)
}

// WriteJSON sends a JSON reply. Hooks use it.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func bearer(h http.Header) string {
	if h.Get("Authorization") != "Bearer "+Key || h.Get("X-Agent37-Key") != "" || h.Get("X-API-Key") != "" {
		return "wrong credential headers"
	}
	return ""
}

// create makes a machine, or finds the one that the key already made.
func (c *Cloud) create(key string, id func(n int) string, labelField, alias string, body []byte) *simVM {
	var b node
	json.Unmarshal(body, &b)
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.keys[key]; ok && c.vms[old] != nil {
		return c.vms[old]
	}
	c.n++
	vm := &simVM{id: id(c.n), body: b, labels: obj(b[labelField]), guest: NewShellGuest(c.T), born: time.Now().UTC().Truncate(time.Second)}
	vm.guest.Alias = alias
	for _, k := range []string{provider.LabelVersion, provider.LabelPool, provider.LabelLease, provider.LabelExpires, provider.LabelKeyID, provider.LabelSig} {
		if s, ok := vm.labels[k].(string); !ok || s == "" {
			c.T.Errorf("%s: the create request has no label %s", c.name, k)
		}
	}
	c.vms[vm.id], c.keys[key] = vm, vm.id
	return vm
}

func (c *Cloud) vm(id string) *simVM {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.vms[id]
}

func (c *Cloud) drop(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if vm := c.vms[id]; vm != nil {
		vm.guest.Destroy()
		delete(c.vms, id)
	}
}

// settling counts one more look at a ready sandbox and reports whether its network rules
// are still pending.
func (c *Cloud) settling(vm *simVM) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	vm.looks++
	return vm.looks <= c.NetPolls
}

// booted advances the boot of vm and reports whether it is up.
func (c *Cloud) booted(vm *simVM) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	vm.polls++
	return vm.polls > c.BootPolls
}

func (c *Cloud) operation(kind, vm string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := fmt.Sprintf("bdop_%032x", len(c.ops)+1)
	op := &simOp{kind: kind, vm: vm}
	if kind == "create" && c.FailCreates > 0 {
		c.FailCreates--
		op.failed = true
		c.vms[vm].guest.Destroy()
		delete(c.vms, vm) // its ID was only provisional
	}
	c.ops[id] = op
	return id
}

// finished advances an operation. A finished delete removes the machine.
func (c *Cloud) finished(id string) (*simOp, bool) {
	c.mu.Lock()
	op := c.ops[id]
	limit := c.BootPolls
	if op != nil {
		op.polls++
		if op.kind == "delete" {
			limit = c.DeletePolls
		}
	}
	c.mu.Unlock()
	if op == nil || op.polls <= limit {
		return op, false
	}
	if op.kind == "delete" {
		c.drop(op.vm)
	}
	return op, true
}

// inPool lists the machines of one pool in creation order, one page of size.
func (c *Cloud) inPool(pool, cursor string, size int) (page []*simVM, next string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	start, _ := strconv.Atoi(cursor)
	ids := slices.Sorted(maps.Keys(c.vms))
	var all []*simVM
	for _, id := range ids {
		if c.vms[id].labels[provider.LabelPool] == pool {
			all = append(all, c.vms[id])
		}
	}
	end := min(start+size, len(all))
	if end < len(all) {
		next = strconv.Itoa(end)
	}
	return all[min(start, end):end], next
}

// overCap tells a command that said too much from one that ran out of time.
func overCap(err error) bool { return err != nil && provider.AsFault(err).Code == "truncated" }

func null(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func stamp(t time.Time) string { return t.Format(time.RFC3339) }

// NewHeaven simulates Heaven v2.
func NewHeaven(t testing.TB) *Cloud {
	c := newCloud(t, "heaven", "", true)
	mux := http.NewServeMux()
	fail := func(w http.ResponseWriter, r *http.Request, status int, code string) {
		c.reply(w, r, status, node{"error": node{"code": code, "message": "simulated"}})
	}
	show := func(vm *simVM, up bool) node {
		state := vm.state
		var reason node
		if state == "" {
			if state = "running"; !up {
				state = "starting"
			}
		}
		if state == "not_responding" {
			state, reason = "running", node{"code": "not_responding", "message": "x"}
		}
		var started string
		if state != "failed" && up {
			started = stamp(vm.born)
		}
		return node{"sandbox": vm.id, "run": "run-" + vm.id, "state": state, "labels": vm.labels, "created_at": stamp(vm.born), "started_at": null(started), "stop_at": nil, "reason": reason, "size": "small", "name": vm.body["name"]}
	}
	c.Actions = []string{"create", "idle", "pause", "status", "exec", "result", "files", "delete", "fork"}
	mux.HandleFunc("GET /v2/project", func(w http.ResponseWriter, r *http.Request) {
		c.reply(w, r, 200, node{"project": node{"id": ProjectID, "name": "p"}, "actions": c.Actions, "selected": ProjectID})
	})
	mux.HandleFunc("GET /v2/project/wallet", func(w http.ResponseWriter, r *http.Request) {
		c.reply(w, r, 200, node{"available_micros": c.WalletMicros, "cap_micros": nil, "funded_micros": c.WalletMicros, "held_micros": 0, "shared": true, "spent_micros": 0})
	})
	mux.HandleFunc("GET /v2/snapshots", func(w http.ResponseWriter, r *http.Request) {
		c.reply(w, r, 200, node{"snapshots": []node{{"snapshot": "old", "size": "large", "state": "deleted"}, {"snapshot": "snap", "size": "small", "state": "ready"}}})
	})
	mux.HandleFunc("POST /v2/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		vm := c.create(r.Header.Get("Idempotency-Key"), func(n int) string { return fmt.Sprintf("sb-%04d", n) }, "labels", "/work/burst", body)
		c.reply(w, r, 202, show(vm, false))
	})
	mux.HandleFunc("GET /v2/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !strings.Contains(q.Get("state"), "failed") {
			t.Error("heaven: the list leaves failed sandboxes out")
		}
		page, next := c.inPool(strings.TrimPrefix(q.Get("label"), provider.LabelPool+":"), q.Get("cursor"), 2)
		rows := []node{}
		for _, vm := range page {
			rows = append(rows, show(vm, true))
		}
		c.reply(w, r, 200, node{"sandboxes": rows, "next_cursor": null(next)})
	})
	mux.HandleFunc("GET /v2/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		if vm.state == "deleting" {
			c.mu.Lock()
			vm.polls++
			done := vm.polls > c.DeletePolls
			c.mu.Unlock()
			if done {
				out := show(vm, true)
				out["state"] = "deleted"
				c.drop(vm.id)
				c.reply(w, r, 200, out)
				return
			}
		}
		c.reply(w, r, 200, show(vm, c.booted(vm)))
	})
	mux.HandleFunc("DELETE /v2/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("wait_seconds") != "0" || r.ContentLength != 0 {
			t.Errorf("heaven: delete with query %v and %d body bytes", r.URL.Query(), r.ContentLength)
		}
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		out := show(vm, true)
		if c.DeletePolls == 0 {
			out["state"] = "deleted"
			c.drop(vm.id)
			c.reply(w, r, 200, out)
			return
		}
		c.mu.Lock()
		vm.state, vm.polls = "deleting", 0
		c.mu.Unlock()
		out["state"] = "deleting"
		c.reply(w, r, 202, out)
	})
	mux.HandleFunc("POST /v2/runs/{run}/cancel", func(w http.ResponseWriter, r *http.Request) {
		fail(w, r, 409, "wrong_state")
	})
	finish := func(res provider.ExecResult) node {
		out := node{"state": "finished", "exit_code": res.Exit, "encoding": "utf-8", "stdout": string(res.Stdout), "stderr": string(res.Stderr), "stdout_bytes": len(res.Stdout), "stderr_bytes": len(res.Stderr), "truncated": false}
		if !utf8.Valid(res.Stdout) || !utf8.Valid(res.Stderr) {
			out["encoding"], out["stdout"], out["stderr"] = "base64", base64.StdEncoding.EncodeToString(res.Stdout), base64.StdEncoding.EncodeToString(res.Stderr)
		}
		return out
	}
	mux.HandleFunc("POST /v2/sandboxes/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil || vm.state == "deleting" {
			fail(w, r, 404, "not_found")
			return
		}
		var q struct {
			Command, Job string
			Timeout      int `json:"execution_timeout_seconds"`
		}
		json.NewDecoder(r.Body).Decode(&q)
		if q.Job == "" || q.Job != r.Header.Get("Idempotency-Key") {
			t.Errorf("heaven: job %q key %q", q.Job, r.Header.Get("Idempotency-Key"))
		}
		c.mu.Lock()
		_, known := c.jobs[vm.id+q.Job]
		c.mu.Unlock()
		if !known {
			res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Command, Timeout: time.Duration(q.Timeout) * time.Second})
			out := finish(res)
			if overCap(err) {
				out["stdout_bytes"], out["truncated"] = provider.MaxExecOutput+1, true
			} else if err != nil {
				out = node{"state": "cancelled", "exit_code": 0, "reason": node{"code": "execution_timeout", "message": "x"}}
			}
			c.mu.Lock()
			c.jobs[vm.id+q.Job] = out
			c.mu.Unlock()
		}
		c.reply(w, r, 202, node{"job": q.Job, "sandbox": vm.id, "state": "running", "exit_code": nil})
	})
	mux.HandleFunc("GET /v2/sandboxes/{id}/jobs/{job}", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		out := c.jobs[r.PathValue("id")+r.PathValue("job")]
		c.mu.Unlock()
		c.reply(w, r, 200, out)
	})
	mux.HandleFunc("POST /v2/sandboxes/{id}/files", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if len(body) > 1<<20 {
			fail(w, r, 413, "too_large")
			return
		}
		if err := c.vm(r.PathValue("id")).guest.Put(r.URL.Query().Get("path"), bytes.NewReader(body), int64(len(body))); err != nil {
			t.Error(err)
		}
		c.reply(w, r, 200, node{"bytes": len(body)})
	})
	mux.HandleFunc("GET /v2/sandboxes/{id}/files", func(w http.ResponseWriter, r *http.Request) {
		var b bytes.Buffer
		if _, err := c.vm(r.PathValue("id")).guest.Get(r.URL.Query().Get("path"), &b, 1<<20); err != nil {
			fail(w, r, 404, "path_not_found")
			return
		}
		w.Write(b.Bytes())
	})
	mux.HandleFunc("POST /v2/sandboxes/{id}/transfer", func(w http.ResponseWriter, r *http.Request) {
		c.heavenTransfer(w, r, fail)
	})
	c.URL = c.serve(mux, true, bearer)
	return c
}

func (c *Cloud) heavenTransfer(w http.ResponseWriter, r *http.Request, fail func(http.ResponseWriter, *http.Request, int, string)) {
	vm := c.vm(r.PathValue("id"))
	var q struct {
		Transfer struct {
			ID, Direction, Step, Path, Digest string
			Offset, Size                      int64
		}
		Run, Data string
	}
	json.NewDecoder(r.Body).Decode(&q)
	t := q.Transfer
	run := "run-" + vm.id
	c.mu.Lock()
	x := c.xfer[t.ID]
	c.mu.Unlock()
	if t.Step == "start" {
		x = &simTransfer{path: t.Path, grew: map[string]bool{}}
		if t.Direction == "download" {
			var b bytes.Buffer
			if _, err := vm.guest.Get(t.Path, &b, 1<<40); err != nil {
				fail(w, r, 404, "path_not_found")
				return
			}
			x.data = b.Bytes()
		}
		c.mu.Lock()
		c.xfer[t.ID] = x
		c.mu.Unlock()
		c.reply(w, r, 200, node{"run": run, "offset": 0, "size": len(x.data)})
		return
	}
	if x == nil || q.Run != run {
		c.T.Errorf("heaven: transfer step %s without a start or with run %q", t.Step, q.Run)
		fail(w, r, 400, "invalid_request")
		return
	}
	if once := fmt.Sprint(t.Step, t.Offset); c.Growing && t.Step != "abort" && !x.grew[once] {
		x.grew[once] = true
		c.reply(w, r, 200, node{"run": run, "offset": len(x.data), "size": len(x.data), "growing": true})
		return
	}
	out := node{"run": run, "size": len(x.data), "offset": len(x.data)}
	switch {
	case t.Step == "chunk" && t.Direction == "upload":
		raw, err := base64.StdEncoding.DecodeString(q.Data)
		if err != nil || len(raw) > 512<<10 || t.Offset != int64(len(x.data)) {
			c.T.Errorf("heaven: chunk of %d bytes at %d, have %d", len(raw), t.Offset, len(x.data))
		}
		x.data = append(x.data, raw...)
		out["offset"], out["size"] = len(x.data), len(x.data)
	case t.Step == "chunk":
		end := min(int(t.Offset)+512<<10, len(x.data))
		out["offset"], out["data"] = t.Offset, base64.StdEncoding.EncodeToString(x.data[t.Offset:end])
	case t.Step == "commit":
		sum := sha256.Sum256(x.data)
		if t.Digest != hex.EncodeToString(sum[:]) {
			fail(w, r, 409, "changed")
			return
		}
		if err := vm.guest.Put(x.path, bytes.NewReader(x.data), int64(len(x.data))); err != nil {
			c.T.Error(err)
		}
		out["committed"], out["digest"] = true, t.Digest
	}
	c.reply(w, r, 200, out)
}

// NewInstabox simulates InstaBox v1.
func NewInstabox(t testing.TB) *Cloud {
	c := newCloud(t, "instabox", "", true)
	c.Tier = "pro"
	mux := http.NewServeMux()
	fail := func(w http.ResponseWriter, r *http.Request, status int, code string) {
		c.reply(w, r, status, node{"error": node{"code": code, "message": "simulated", "requestId": "r", "retryable": false, "operationId": nil}})
	}
	id := func(n int) string { // "m_" and 26 characters of a-z2-7
		return "m_" + strings.Repeat("a", 22) + strings.NewReplacer("0", "b", "1", "c", "8", "d", "9", "e").Replace(fmt.Sprintf("%04d", n))
	}
	show := func(vm *simVM, up bool) node {
		state := vm.state
		if state == "" {
			if state = "running"; !up {
				state = "creating"
			}
		}
		secs, _ := vm.body["deleteAfterSeconds"].(float64)
		out := node{"id": vm.id, "state": state, "metadata": vm.labels, "createdAt": stamp(vm.born), "deleteAt": stamp(vm.born.Add(time.Duration(secs) * time.Second)), "runtime": node{"ready": up}, "name": vm.body["name"], "vault": false}
		if asked := obj(vm.body["networkPolicy"]); asked != nil {
			out["networkPolicy"] = maps.Clone(asked)
		}
		if c.Drift != nil {
			c.Drift(out)
		}
		return out
	}
	mux.HandleFunc("GET /v1/orgs", func(w http.ResponseWriter, r *http.Request) {
		specs := []node{{"vcpus": 4, "memMiB": 8192, "persistentDiskGiB": 20}}
		if c.Tier != "free" {
			specs = append(specs, node{"vcpus": 2, "memMiB": 4096, "persistentDiskGiB": 20})
		}
		own := node{"id": ProjectID, "name": "w", "tier": c.Tier, "allowedSpecs": specs, "cardRequired": false, "limits": node{"alwaysOn": c.Tier != "free"}, "usage": node{"creditRemainingUSD": 12.5}}
		maps.Copy(own, c.Org)
		c.reply(w, r, 200, node{"orgs": []node{{"id": "org_other", "name": "o", "tier": "free"}, own}})
	})
	mux.HandleFunc("GET /v1/usage", func(w http.ResponseWriter, r *http.Request) {
		c.reply(w, r, 200, node{"machines": 1, "limits": node{"maxMachines": 500}})
	})
	mux.HandleFunc("POST /v1/machines", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var q node
		json.Unmarshal(body, &q)
		if q["templateId"] == "ci" {
			fail(w, r, 403, "template_job_only") // only GitHub Actions may use it
			return
		}
		if q["snapshotId"] != nil && (q["vcpus"] != nil || q["memMiB"] != nil) {
			fail(w, r, 400, "spec_not_allowed") // the snapshot has a locked size
			return
		}
		vm := c.create(r.Header.Get("Idempotency-Key"), id, "metadata", "/data/home/burst", body)
		c.reply(w, r, 202, node{"id": c.operation("create", vm.id), "machineId": vm.id, "type": "create", "state": "queued", "error": nil})
	})
	mux.HandleFunc("GET /v1/operations/{id}", func(w http.ResponseWriter, r *http.Request) {
		op, done := c.finished(r.PathValue("id"))
		if op == nil {
			fail(w, r, 404, "not_found")
			return
		}
		state := "running"
		var problem node
		if done {
			state = "succeeded"
		}
		if op.failed {
			state, problem = "failed", node{"code": "no_capacity", "message": "simulated", "retryable": true, "requestId": "r", "operationId": nil}
		}
		c.reply(w, r, 200, node{"id": r.PathValue("id"), "machineId": op.vm, "type": op.kind, "state": state, "error": problem})
	})
	mux.HandleFunc("GET /v1/machines", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		page, next := c.inPool(strings.TrimPrefix(q.Get("metadata"), provider.LabelPool+":"), q.Get("cursor"), 2)
		rows := []node{}
		for _, vm := range page {
			rows = append(rows, show(vm, true))
		}
		c.reply(w, r, 200, node{"machines": rows, "nextCursor": null(next)})
	})
	mux.HandleFunc("GET /v1/machines/{id}", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		c.reply(w, r, 200, show(vm, c.booted(vm)))
	})
	mux.HandleFunc("DELETE /v1/machines/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Confirm-Delete") != r.PathValue("id") {
			fail(w, r, 409, "delete_confirmation_required")
			t.Error("instabox: delete without the confirmation header")
			return
		}
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		c.SetState(vm.id, "deleting")
		c.reply(w, r, 202, node{"id": c.operation("delete", vm.id), "machineId": vm.id, "type": "delete", "state": "queued", "error": nil})
	})
	mux.HandleFunc("POST /v1/machines/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") != "" {
			t.Error("instabox: exec takes no idempotency key")
		}
		vm := c.vm(r.PathValue("id"))
		if vm == nil || vm.state == "deleting" {
			fail(w, r, 409, "machine_not_running")
			return
		}
		var q struct {
			Argv           []string
			TimeoutSeconds int
			NoHistory      bool
		}
		json.NewDecoder(r.Body).Decode(&q)
		if len(q.Argv) != 5 || !slices.Equal(q.Argv[:4], []string{"bash", "--noprofile", "--norc", "-c"}) || !q.NoHistory {
			t.Errorf("instabox: argv %.80q", q.Argv)
			fail(w, r, 400, "bad_request")
			return
		}
		res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Argv[4], Timeout: time.Duration(q.TimeoutSeconds) * time.Second})
		c.reply(w, r, 200, node{"stdout": string(res.Stdout), "stderr": string(res.Stderr), "exitCode": res.Exit, "timedOut": err != nil && !overCap(err), "truncated": overCap(err), "invalidUtf8": !utf8.Valid(res.Stdout) || !utf8.Valid(res.Stderr)})
	})
	mux.HandleFunc("PUT /v1/machines/{id}/files", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		p := r.URL.Query().Get("path")
		if err := c.vm(r.PathValue("id")).guest.Put(p, bytes.NewReader(body), int64(len(body))); err != nil {
			t.Error(err)
		}
		sum := sha256.Sum256(body)
		c.reply(w, r, 201, node{"path": p, "size": len(body), "sha256": hex.EncodeToString(sum[:]), "mode": "0600", "created": true})
	})
	mux.HandleFunc("GET /v1/machines/{id}/files/content", func(w http.ResponseWriter, r *http.Request) {
		var b bytes.Buffer
		if _, err := c.vm(r.PathValue("id")).guest.Get(r.URL.Query().Get("path"), &b, 1<<40); err != nil {
			fail(w, r, 404, "not_found")
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(b.Len()))
		w.Write(b.Bytes())
	})
	c.URL = c.serve(mux, true, func(h http.Header) string {
		if h.Get("X-API-Key") != Key || h.Get("Authorization") != "" {
			return "wrong credential headers"
		}
		return ""
	})
	return c
}
