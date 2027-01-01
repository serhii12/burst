package providertest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	DaytonaOrg   = "99999999-8888-4777-8666-555555555555"
	DaytonaImage = "img_7fJk2mQpXv9dLc3RtY"
)

// Daytona is one project. Its toolbox has the host of the control plane, as in production today, or
// one of its own, as the documents allow for a region.
type Daytona struct {
	*Cloud

	PageSize           int
	OmitNextCursor     bool
	TotalOffset        int
	TotalRelation      string
	SearchLag          time.Duration
	DeletedReadable    int // so many reads show a deleted sandbox, and all when it is negative
	StaleVersion       int // so many reads of a running sandbox say version 0
	OrgMaxTimeout      int64
	ProjectIdleDefault int64
	OtherProjectKey    bool
	OpenAsRules        bool // an open network reads as rules, and not as a null
	PolicyStatus       string
	PolicyApplied      func(policy map[string]any)
	KeyInfo            func(key map[string]any)
	Budget             map[string]any
	Detail             func(sandbox map[string]any)
	Minted             func(token map[string]any)
	ProcessPolls       int // so many waits end before the process does
	Finished           func(process map[string]any)
	LogPage            func(page map[string]any)
	FrameSize          int
	FramesPerPage      int

	tools  *Spec
	graves map[string]*daytonaGrave
	tokens map[string]daytonaGrant
	runs   map[string]*daytonaRun
	stale  map[string]int
}

type daytonaGrave struct {
	vm    *simVM
	at    time.Time
	reads int
}

type daytonaGrant struct {
	id    string
	until time.Time
}

type daytonaRun struct {
	vm     string
	polls  int
	record node
	frames []node
}

func NewDaytona(t testing.TB, ownToolboxHost bool) *Daytona {
	c := &Daytona{
		Cloud: newCloud(t, "daytona", "", true), PageSize: 2, TotalRelation: "eq", DeletedReadable: -1, OrgMaxTimeout: 86400, FrameSize: 32 << 10, FramesPerPage: 5,
		tools: LoadSpec(t, "daytona-toolbox"), graves: map[string]*daytonaGrave{}, tokens: map[string]daytonaGrant{}, runs: map[string]*daytonaRun{}, stale: map[string]int{},
	}
	control, box := http.NewServeMux(), http.NewServeMux()
	control.HandleFunc("GET /api-keys/current", c.currentKey)
	control.HandleFunc("GET /orgs/{org}/limits", c.orgLimits)
	control.HandleFunc("GET /usage/budget", func(w http.ResponseWriter, r *http.Request) {
		budget := node{"monthly_limit_cents": nil, "period_start_date": nil, "created_at": nil, "updated_at": nil}
		maps.Copy(budget, c.Budget)
		c.whole(w, r, 200, budget)
	})
	control.HandleFunc("POST /sandboxes", c.start)
	control.HandleFunc("GET /sandboxes/search", c.search)
	control.HandleFunc("GET /sandboxes/{id}", c.show)
	control.HandleFunc("DELETE /sandboxes/{id}", c.remove)
	control.HandleFunc("GET /sandboxes/{id}/network-policy", c.policy)
	control.HandleFunc("POST /sandboxes/{id}/access-token", c.mint)
	control.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("daytona: %s %s is no route that burst may use", r.Method, r.URL.Path)
		c.missing(w, r)
	})
	box.HandleFunc("POST /toolbox/{id}/processes", c.inside(c.launch))
	box.HandleFunc("GET /toolbox/{id}/processes/{pid}", c.inside(c.process))
	box.HandleFunc("GET /toolbox/{id}/processes/{pid}/wait", c.inside(c.wait))
	box.HandleFunc("GET /toolbox/{id}/processes/{pid}/logs", c.inside(c.logs))
	box.HandleFunc("POST /toolbox/{id}/files/upload", c.inside(c.upload))
	box.HandleFunc("GET /toolbox/{id}/files/info", c.inside(c.info))
	box.HandleFunc("GET /toolbox/{id}/files/download", c.inside(c.download))
	checked := http.NewServeMux()
	checked.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if r.Header.Get("Authorization") != "Bearer "+Key {
			t.Errorf("daytona: %s %s has another credential than the key", r.Method, r.URL.Path)
		}
		for _, p := range c.api.CheckRequest(r, r.URL.Path, body) {
			t.Errorf("daytona: %s %s: %s", r.Method, r.URL.Path, p)
		}
		control.ServeHTTP(w, r)
	})
	open := func(http.Header) string { return "" }
	if ownToolboxHost {
		c.URL, c.URL2 = c.serve(checked, false, open), c.serve(box, false, open)
	} else {
		checked.Handle("/toolbox/", box)
		c.URL = c.serve(checked, false, open)
		c.URL2 = c.URL
	}
	c.URL2 += "/toolbox"
	return c
}

// WorkDir is where the engine keeps its files in the sandbox.
func (c *Daytona) WorkDir(id string) string { return c.vm(id).guest.WorkDir() }

func DaytonaError(code, source string) map[string]any {
	return node{"code": code, "message": "simulated", "source": source, "trace_id": "0af7651916cd43dd8448eb211c80319c"}
}

func (c *Daytona) whole(w http.ResponseWriter, r *http.Request, status int, body any) {
	for _, p := range c.api.CheckWholeReply(r.Method, r.URL.Path, status, body) {
		c.T.Errorf("simulated daytona reply to %s %s: %s", r.Method, r.URL.Path, p)
	}
	WriteJSON(w, status, body)
}

func (c *Daytona) refuse(w http.ResponseWriter, r *http.Request, status int, code string) {
	c.whole(w, r, status, DaytonaError(code, "DAYTONA_API"))
}

// An unknown route and a sandbox that is gone get the same answer.
func (c *Daytona) missing(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, 404, DaytonaError("NOT_FOUND", "DAYTONA_API"))
}

func (c *Daytona) currentKey(w http.ResponseWriter, r *http.Request) {
	project := ProjectID
	if c.OtherProjectKey {
		project = strings.Replace(ProjectID, "1", "2", 1)
	}
	out := node{
		"id": "6f1c2d9e-8b3a-4f57-9c1e-2a7d5b4e0c13", "project_id": project, "name": "burst", "created_at": "2026-12-31T10:00:00Z", "expires_at": nil, "revoked_at": nil, "imported_from": nil,
		"project_permissions": []string{"read:sandboxes", "write:sandboxes", "delete:sandboxes", "read:limits", "read:spending"}, "sync_to_v0": false,
		"context": node{"project_name": "burst", "org_id": DaytonaOrg, "org_name": "o"},
	}
	if c.KeyInfo != nil {
		c.KeyInfo(out)
		WriteJSON(w, 200, out)
		return
	}
	c.whole(w, r, 200, out)
}

func (c *Daytona) orgLimits(w http.ResponseWriter, r *http.Request) {
	count := func(limit any, usage int) node { return node{"limit": limit, "usage": usage} }
	none := count(nil, 0)
	c.whole(w, r, 200, node{
		"sandboxes":         node{"concurrent": count(100, len(c.Alive())), "total": none, "windows_concurrent": none, "persistent": none, "queued": none},
		"sandbox_timeout":   node{"max_seconds": c.OrgMaxTimeout, "ceiling_seconds": 86400},
		"sandbox_resources": node{"max_cores": 4.0, "max_memory_mib": 16384, "max_disk_mib": 262144},
		"gpus":              node{"concurrent": none}, "image_builds": node{"concurrent": none}, "storage": node{"volumes": none, "images": none, "snapshots": none},
		"secrets_per_project": none, "api_keys_per_project": none, "api_keys_per_organization": none,
	})
}

func (c *Daytona) start(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var q node
	json.Unmarshal(body, &q)
	key, _ := q["idempotency_key"].(string)
	if key == "" || r.Header.Get("Idempotency-Key") != key {
		c.T.Errorf("daytona: a create with the key %q in its body and %q in its header", key, r.Header.Get("Idempotency-Key"))
	}
	c.mu.Lock()
	old := c.vms[c.keys[key]]
	c.mu.Unlock()
	if sent, _ := json.Marshal(q); old != nil {
		if kept, _ := json.Marshal(old.body); !bytes.Equal(sent, kept) {
			c.refuse(w, r, 409, "IDEMPOTENCY_KEY_REUSED")
			return
		}
	}
	vm := c.create(key, func(n int) string { return fmt.Sprintf("sbx_sim%04d-us", n) }, "labels", "", body, nil)
	token := node{"access_token": "broad_" + vm.id, "access_token_expires_at": nil}
	if old != nil {
		token["access_token"] = nil
	}
	out := node{"id": vm.id, "name": q["name"], "region_id": "us", "status": "pending", "toolbox_proxy_url": c.URL2, "wait_cap_seconds": 60, "create_timeout_at": vm.ends("create_timeout_seconds")}
	maps.Copy(out, token)
	c.whole(w, r, 202, out)
}

// Sandbox puts a machine with the labels of o into the project, without a create.
func (c *Daytona) Sandbox(id string, o provider.Owner, state string) {
	labels := node{}
	for k, v := range o.Labels() {
		labels[k] = v
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	deny := node{"block_all": true, "allow_domains": []any{}, "allow_cidrs": []any{}, "passthrough_domains": []any{}}
	c.vms[id] = &simVM{
		id: id, labels: labels, guest: NewShellGuest(c.T), state: state, born: time.Now().UTC().Truncate(time.Second),
		body: node{"name": o.Name(), "timeout": 0.0, "create_timeout_seconds": 120.0, "lifecycle_policy": node{"timeout_seconds": time.Until(o.Expires).Seconds() + 120, "on_timeout": "delete", "idle_expiry_seconds": -1.0}, "network_policy": deny, "persistent": false, "spot": false, "kvm": false},
	}
}

func (c *Daytona) view(vm *simVM, status string) node {
	policy, version := obj(vm.body["lifecycle_policy"]), 3
	secs, _ := policy["timeout_seconds"].(float64)
	life := node{"on_timeout": policy["on_timeout"], "timeout_seconds": min(int64(secs), c.OrgMaxTimeout), "wake_on_request": false, "idle_expiry_seconds": nil, "idle_timeout_at": nil, "on_idle_timeout": nil}
	if c.ProjectIdleDefault > 0 {
		life["idle_expiry_seconds"], life["on_idle_timeout"] = c.ProjectIdleDefault, "delete"
		life["idle_timeout_at"] = stamp(vm.born.Add(time.Duration(c.ProjectIdleDefault) * time.Second))
	}
	labels := maps.Clone(vm.labels)
	labels["name"] = vm.body["name"]
	out := node{
		"id": vm.id, "name": vm.body["name"], "class": "linux", "status": status, "cpu": 1, "cores_max": 1, "memory_mib": 4096, "disk_mib": 10240, "region_id": "us", "port_map": []node{},
		"labels": labels, "created_at": stamp(vm.born), "persistent": vm.body["persistent"], "spot": vm.body["spot"], "kvm": vm.body["kvm"], "user": vm.body["user"],
		"toolbox_proxy_url": c.URL2, "lifecycle_policy": life, "forked_from": nil, "error": nil,
	}
	switch status {
	case "queued", "pending", "assigned", "booting":
		version = 1
		out["create_timeout_at"] = vm.ends("create_timeout_seconds")
	case "deleting", "deleted":
		version = 5
	default:
		life["timeout_at"], out["started_at"] = stamp(vm.born.Add(time.Duration(min(int64(secs), c.OrgMaxTimeout))*time.Second)), stamp(vm.born)
	}
	out["version"] = version
	return out
}

// status runs under the lock, as view does.
func (c *Daytona) status(vm *simVM) string {
	if vm.state != "" {
		return vm.state
	}
	if vm.polls++; vm.polls <= c.BootPolls {
		return []string{"queued", "pending", "assigned", "booting"}[min(vm.polls-1, 3)]
	}
	return "running"
}

func (c *Daytona) show(w http.ResponseWriter, r *http.Request) {
	if out := c.look(r.PathValue("id")); out != nil {
		c.adorned(w, r, out)
		return
	}
	c.missing(w, r)
}

func (c *Daytona) look(id string) node {
	c.mu.Lock()
	defer c.mu.Unlock()
	vm := c.vms[id]
	if vm != nil && vm.state == "deleting" {
		if vm.polls++; vm.polls > c.DeletePolls {
			vm.guest.Destroy()
			delete(c.vms, id)
			c.graves[id] = &daytonaGrave{vm: vm, at: time.Now().UTC()}
			vm = nil
		}
	}
	if vm == nil {
		grave := c.graves[id]
		if !c.readable(grave) {
			return nil
		}
		grave.reads++
		out := c.view(grave.vm, "deleted")
		out["deleted_at"] = stamp(grave.at)
		return out
	}
	out := c.view(vm, c.status(vm))
	if out["status"] == "running" && c.stale[id] < c.StaleVersion {
		c.stale[id]++
		out["version"] = 0
	}
	return out
}

func (c *Daytona) readable(grave *daytonaGrave) bool {
	return grave != nil && (c.DeletedReadable < 0 || grave.reads < c.DeletedReadable)
}

func (c *Daytona) adorned(w http.ResponseWriter, r *http.Request, out node) {
	if c.Detail != nil {
		c.Detail(out)
		WriteJSON(w, 200, out)
		return
	}
	c.whole(w, r, 200, out)
}

func (c *Daytona) remove(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength != 0 || r.Header.Get("Idempotency-Key") != "" {
		c.T.Errorf("daytona: a delete with %d body bytes and the key %q", r.ContentLength, r.Header.Get("Idempotency-Key"))
	}
	id := r.PathValue("id")
	c.mu.Lock()
	vm, buried := c.vms[id], c.readable(c.graves[id])
	if vm != nil && vm.state != "deleting" {
		vm.state, vm.polls = "deleting", 0
	}
	c.mu.Unlock()
	switch {
	case vm != nil:
		c.whole(w, r, 202, node{"id": id, "status": "deleting"})
	case buried:
		c.whole(w, r, 202, node{"id": id, "status": "deleted"})
	default:
		c.missing(w, r)
	}
}

func (c *Daytona) search(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var filter map[string]string
	if err := json.Unmarshal([]byte(q.Get("labels")), &filter); err != nil || len(filter) == 0 {
		c.T.Errorf("daytona: a search with the labels %q", q.Get("labels"))
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	start, _ := strconv.Atoi(strings.TrimPrefix(q.Get("cursor"), "after-"))
	c.mu.Lock()
	var hits []*simVM
	for _, id := range slices.Sorted(maps.Keys(c.vms)) {
		vm, match := c.vms[id], true
		for k, v := range filter {
			match = match && vm.labels[k] == v
		}
		if match && time.Since(vm.born) >= c.SearchLag {
			hits = append(hits, vm)
		}
	}
	end := min(start+min(limit, c.PageSize), len(hits))
	rows := []node{}
	for i, vm := range hits[min(start, end):end] {
		status := vm.state
		if status == "" {
			status = "running"
		}
		row := c.view(vm, status)
		row["cursor"] = fmt.Sprintf("after-%d", start+i+1)
		rows = append(rows, row)
	}
	c.mu.Unlock()
	out := node{"sandboxes": rows, "total": len(hits) + c.TotalOffset, "total_relation": c.TotalRelation, "next_cursor": nil}
	if end < len(hits) {
		out["next_cursor"] = fmt.Sprintf("after-%d", end)
	} else if c.OmitNextCursor {
		delete(out, "next_cursor")
	}
	if c.Detail != nil {
		for _, row := range rows {
			c.Detail(row)
		}
		WriteJSON(w, 200, out)
		return
	}
	c.whole(w, r, 200, out)
}

func (c *Daytona) policy(w http.ResponseWriter, r *http.Request) {
	vm := c.vm(r.PathValue("id"))
	if vm == nil {
		c.missing(w, r)
		return
	}
	sent, version := obj(vm.body["network_policy"]), 2
	if through, _ := sent["passthrough_domains"].([]any); len(through) > 0 {
		version = 5
	}
	rules := maps.Clone(sent)
	if rules["version"] = version; sent["block_all"] != true && !c.OpenAsRules {
		rules = nil
	}
	out := node{"desired": rules, "desired_revision": 4, "applied": rules, "applied_revision": 4, "applied_start_id": "start_1", "status": "applied", "error": nil}
	if c.settling(vm) {
		out["applied"], out["applied_revision"], out["applied_start_id"], out["status"] = nil, nil, nil, "pending"
	}
	if c.PolicyStatus != "" {
		out["status"] = c.PolicyStatus
	}
	if c.PolicyApplied != nil {
		raw, _ := json.Marshal(out) // a copy, because both rules are one value here
		out = nil
		json.Unmarshal(raw, &out)
		c.PolicyApplied(out)
		WriteJSON(w, 200, out)
		return
	}
	c.whole(w, r, 200, out)
}

func (c *Daytona) mint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	c.mu.Lock()
	vm, grave := c.vms[id], c.graves[id]
	runs := vm != nil && (vm.state == "" || vm.state == "running")
	c.mu.Unlock()
	switch {
	case vm == nil && grave == nil:
		c.missing(w, r)
		return
	case !runs:
		c.refuse(w, r, 409, "CONFLICT")
		return
	}
	var q struct {
		Operations []string `json:"operations"`
		Ports      []int    `json:"ports"`
		TTL        int64    `json:"ttl_seconds"`
	}
	json.NewDecoder(r.Body).Decode(&q)
	until := time.Now().Add(time.Duration(q.TTL) * time.Second).UTC()
	c.mu.Lock()
	token := fmt.Sprintf("minted_%s_%d", id, len(c.tokens)+1)
	c.tokens[token] = daytonaGrant{id: id, until: until}
	c.mu.Unlock()
	out := node{"access_token": token, "token_type": "Bearer", "expires_at": until.Format(time.RFC3339Nano), "operations": q.Operations, "ports": q.Ports}
	if c.Minted != nil {
		c.Minted(out)
		WriteJSON(w, 201, out)
		return
	}
	c.whole(w, r, 201, out)
}

// Revoke makes every token of a sandbox useless.
func (c *Daytona) Revoke() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.tokens)
}

func (c *Daytona) inside(next func(http.ResponseWriter, *http.Request, *simVM)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		route := strings.TrimPrefix(r.URL.Path, "/toolbox/"+id)
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if int64(len(body)) != r.ContentLength {
			return // the client has given up in the middle
		}
		for _, p := range c.tools.CheckRequest(r, route, body) {
			c.T.Errorf("daytona toolbox: %s %s: %s", r.Method, route, p)
		}
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if token == Key || strings.HasPrefix(token, "broad_") || token == "" || strings.Contains(r.URL.String(), token) {
			c.T.Errorf("daytona toolbox: %s %s has no token of its own, or one in its URL", r.Method, route)
		}
		c.mu.Lock()
		vm, grant := c.vms[id], c.tokens[token]
		runs := vm != nil && (vm.state == "" || vm.state == "running")
		c.mu.Unlock()
		switch {
		case vm == nil:
			c.missing(w, r)
		case grant.id != id || time.Now().After(grant.until):
			WriteJSON(w, 401, DaytonaError("UNAUTHORIZED", "DAYTONA_PROXY"))
		case !runs:
			WriteJSON(w, 409, DaytonaError("SANDBOX_NOT_RUNNING", "DAYTONA_PROXY"))
		default:
			next(w, r, vm)
		}
	}
}

func (c *Daytona) tool(w http.ResponseWriter, r *http.Request, status int, body any) {
	route := strings.TrimPrefix(r.URL.Path, "/toolbox/"+r.PathValue("id"))
	for _, p := range c.tools.CheckWholeReply(r.Method, route, status, body) {
		c.T.Errorf("simulated toolbox reply to %s %s: %s", r.Method, route, p)
	}
	WriteJSON(w, status, body)
}

func (c *Daytona) launch(w http.ResponseWriter, r *http.Request, vm *simVM) {
	var q struct {
		Argv    []string `json:"argv"`
		Timeout int64    `json:"timeoutMs"`
		Tag     string   `json:"tag"`
	}
	json.NewDecoder(r.Body).Decode(&q)
	if len(q.Argv) != 5 || !slices.Equal(q.Argv[:4], []string{"bash", "--noprofile", "--norc", "-c"}) || q.Timeout <= 0 || q.Tag == "" || r.URL.Query().Get("logs") != "base64" {
		c.T.Errorf("daytona toolbox: the command is %.200q, %d ms, tag %q", q.Argv, q.Timeout, q.Tag)
		return
	}
	res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Argv[4], Timeout: time.Duration(q.Timeout) * time.Millisecond})
	record := node{
		"kind": "exec", "cwd": "/", "stdin": "closed", "keepLogs": "on_exit_ttl", "state": "terminal", "createdAt": stamp(time.Now()), "truncatedHead": false, "tag": q.Tag, "reason": "exited", "exitCode": res.Exit,
	}
	if overCap(err) {
		res.Stdout = bytes.Repeat([]byte("x"), provider.MaxExecOutput+1)
	} else if err != nil {
		record["reason"], record["signal"] = "timed_out", "SIGKILL"
		delete(record, "exitCode")
	}
	run := &daytonaRun{vm: vm.id, polls: c.ProcessPolls, record: record}
	for _, out := range []struct {
		channel string
		data    []byte
	}{{"stderr", res.Stderr}, {"stdout", res.Stdout}} {
		for piece := range slices.Chunk(out.data, c.FrameSize) {
			run.frames = append(run.frames, node{"cursor": fmt.Sprintf("c%d", len(run.frames)+1), "channel": out.channel, "timestamp": time.Now().UnixMilli(), "data": base64.StdEncoding.EncodeToString(piece)})
		}
	}
	c.mu.Lock()
	record["id"] = fmt.Sprintf("proc_%d", len(c.runs)+1)
	c.runs[fmt.Sprint(record["id"])] = run
	c.mu.Unlock()
	out := c.seen(run)
	out["logs"] = c.page(run, 0)
	c.toolOr(w, r, 201, out, c.Finished)
}

func (c *Daytona) toolOr(w http.ResponseWriter, r *http.Request, status int, out node, change func(map[string]any)) {
	if change != nil || c.LogPage != nil {
		if change != nil {
			change(out)
		}
		WriteJSON(w, status, out)
		return
	}
	c.tool(w, r, status, out)
}

// seen hides the end of a process that still runs for everybody else.
func (c *Daytona) seen(run *daytonaRun) node {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := maps.Clone(run.record)
	if run.polls > 0 {
		out["state"] = "running"
		delete(out, "reason")
		delete(out, "exitCode")
	}
	return out
}

func (c *Daytona) page(run *daytonaRun, from int) node {
	c.mu.Lock()
	ended := run.polls == 0
	c.mu.Unlock()
	end := min(from+c.FramesPerPage, len(run.frames))
	frames, next := run.frames[min(from, end):end], ""
	if end > 0 {
		next = fmt.Sprintf("c%d", end)
	}
	out := node{"frames": append([]node{}, frames...), "nextCursor": next, "truncatedHead": false, "eof": ended && end == len(run.frames)}
	if c.LogPage != nil {
		c.LogPage(out)
	}
	return out
}

func (c *Daytona) running(w http.ResponseWriter, r *http.Request, vm *simVM) *daytonaRun {
	c.mu.Lock()
	run := c.runs[r.PathValue("pid")]
	c.mu.Unlock()
	if run == nil || run.vm != vm.id {
		c.tool(w, r, 404, DaytonaError("PROCESS_NOT_FOUND", "DAYTONA_DAEMON"))
		return nil
	}
	return run
}

func (c *Daytona) process(w http.ResponseWriter, r *http.Request, vm *simVM) {
	if run := c.running(w, r, vm); run != nil {
		c.toolOr(w, r, 200, c.seen(run), c.Finished)
	}
}

func (c *Daytona) wait(w http.ResponseWriter, r *http.Request, vm *simVM) {
	run := c.running(w, r, vm)
	if run == nil {
		return
	}
	c.mu.Lock()
	out := node{"reason": run.record["reason"], "exitCode": run.record["exitCode"]}
	if run.polls > 0 {
		run.polls--
		out = node{"reason": "timed_out"}
	}
	c.mu.Unlock()
	c.tool(w, r, 200, out)
}

func (c *Daytona) logs(w http.ResponseWriter, r *http.Request, vm *simVM) {
	run := c.running(w, r, vm)
	if run == nil {
		return
	}
	if r.URL.Query().Get("encoding") != "base64" {
		c.T.Errorf("daytona toolbox: logs in the encoding %q", r.URL.Query().Get("encoding"))
	}
	from, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Query().Get("cursor"), "c"))
	c.toolOr(w, r, 200, c.page(run, from), nil)
}

func (c *Daytona) upload(w http.ResponseWriter, r *http.Request, vm *simVM) {
	if r.URL.Query().Get("atomic") != "true" {
		c.T.Error("daytona toolbox: an upload that is not atomic")
	}
	_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	part, err := multipart.NewReader(r.Body, params["boundary"]).NextPart()
	if err != nil {
		c.T.Errorf("daytona toolbox: an upload without a part: %v", err)
		return
	}
	data, _ := io.ReadAll(part)
	if err := vm.guest.Put(r.URL.Query().Get("path"), bytes.NewReader(data), int64(len(data))); err != nil {
		c.T.Error(err)
	}
	w.WriteHeader(http.StatusOK)
}

func (c *Daytona) read(w http.ResponseWriter, r *http.Request, vm *simVM) ([]byte, bool) {
	var b bytes.Buffer
	if _, err := vm.guest.Get(r.URL.Query().Get("path"), &b, 1<<40); err != nil {
		c.tool(w, r, 404, DaytonaError("FILE_NOT_FOUND", "DAYTONA_DAEMON"))
		return nil, false
	}
	return b.Bytes(), true
}

func (c *Daytona) info(w http.ResponseWriter, r *http.Request, vm *simVM) {
	if data, ok := c.read(w, r, vm); ok {
		name := r.URL.Query().Get("path")
		c.tool(w, r, 200, node{
			"name": path.Base(name), "path": name, "size": len(data), "mode": "-rw-r--r--", "modTime": stamp(time.Now()), "modifiedAt": stamp(time.Now()), "isDir": false, "owner": "1000", "group": "1000", "permissions": "0644",
		})
	}
}

func (c *Daytona) download(w http.ResponseWriter, r *http.Request, vm *simVM) {
	if data, ok := c.read(w, r, vm); ok {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Write(data)
	}
}
