package providertest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// Each Boat sandbox holds such a token, a strict fork too.
const AsciiToken = "opens-the-ports-of-a-fake"

const Template = "bx_tmpabcde"

// AddTemplate puts a stopped sandbox into the account that holds what no fork may get.
func (c *Cloud) AddTemplate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.vms[Template] = &simVM{id: Template, state: "archived", labels: node{"probe.role": "template"}, body: node{"name": "golden", "env": node{"TEMPLATE_VAR": "x"}},
		guest: NewShellGuest(c.T), born: time.Now().UTC().Truncate(time.Second)}
}

func NewBoat(t testing.TB) *Cloud {
	c := newCloud(t, "boat", "/api/v1", true)
	mux := http.NewServeMux()
	fail := func(w http.ResponseWriter, r *http.Request, status int, code string) {
		c.reply(w, r, status, BoatError(status, code))
	}
	rules := func(vm *simVM) node {
		asked := obj(vm.body["network"])
		if asked == nil {
			return node{"mode": "open", "allow": []string{}, "httpsAllow": []string{}, "inboundAllow": []string{}, "inbound": "open", "status": "none", "updatedAt": nil, "source": "default"}
		}
		out := node{"mode": "open", "allow": []string{}, "httpsAllow": []string{}, "inboundAllow": []string{}, "inbound": "open", "status": "enforced", "updatedAt": stamp(vm.born), "source": "sandbox"}
		maps.Copy(out, asked)
		return out
	}
	show := func(vm *simVM, up bool) node {
		state := vm.state
		if state == "" {
			if state = "ready"; !up {
				state = "provisioning"
			}
		}
		out := node{"id": vm.id, "state": state, "labels": vm.labels, "createdAt": stamp(vm.born), "archiveAfter": nil, "holdsCreatorLogins": c.HoldsLogins, "health": "ok", "hydrated": false, "name": vm.body["name"]}
		if state == "degraded" {
			out["state"], out["health"] = "ready", "degraded"
		}
		if c.LoginsUnknown {
			delete(out, "holdsCreatorLogins")
		}
		inline := rules(vm) // a sandbox object never has the two lists
		delete(inline, "httpsAllow")
		delete(inline, "inboundAllow")
		out["network"] = inline
		off := vm.body["snapshots"] == false
		out["snapshots"], out["snapshotAvailable"], out["desktopAvailable"] = !off, state == "archived" && !off, false
		out["wipePendingUntilRestart"] = false
		if vm.fork {
			secs, _ := vm.body["ttlSeconds"].(float64)
			out["archiveAfter"], out["wipePendingUntilRestart"] = stamp(vm.born.Add(time.Duration(secs)*time.Second)), c.wiping(vm, false)
		}
		return out
	}
	drift := func(view node) node {
		if c.Drift != nil {
			c.Drift(view)
		}
		return view
	}
	id := func(n int) string {
		return "bx_" + strings.NewReplacer("0", "a", "1", "b").Replace(fmt.Sprintf("%08d", n))
	}
	deletion := func(kind, op, vm, status string) node {
		return node{"ok": true, "type": kind, "operation": node{"id": op, "kind": "sandbox", "status": status, "targetId": vm, "reason": "explicit"}}
	}
	mux.HandleFunc("GET /api/v1/limits", func(w http.ResponseWriter, r *http.Request) {
		out := node{"ok": true, "type": "limits.info", "accountPlan": "user", "sandboxPlanKey": "box_20", "hasSubscription": true, "canStart": true, "billingStatus": "active",
			"starts":       node{"minute": node{"limit": 12, "used": 0, "remaining": 12}, "hour": node{"limit": 60, "used": 3, "remaining": 57}, "day": node{"limit": 200, "used": 3, "remaining": 197}},
			"planIncluded": node{"vmHours": 100, "vmHoursRemaining": 87.5}, "wallet": node{"balanceDollars": 3.25},
			"machineTypes": []node{{"type": "small", "available": true}, {"type": "default", "available": true}, {"type": "large", "available": c.Tier == "500", "reason": "plan"}},
			"features":     []node{{"key": "networkControls", "available": c.Tier == "500", "label": "Network"}}}
		if org := r.Header.Get("X-Boat-Org"); org != "" {
			out["teamId"] = org
		}
		maps.Copy(out, c.Limits)
		c.reply(w, r, 200, out)
	})
	mux.HandleFunc("GET /api/v1/account/data-retention", func(w http.ResponseWriter, r *http.Request) {
		out := node{"ok": true, "type": "data_retention.info", "enabled": false, "enabledAt": nil, "snapshotsOff": false, "snapshotsOffAt": nil, "monitoringOff": false, "monitoringOffAt": nil}
		maps.Copy(out, c.Retention)
		c.reply(w, r, 200, out)
	})
	token := func(vm *simVM) { vm.guest.Env = []string{"ASCII_TOKEN=" + AsciiToken} }
	mux.HandleFunc("POST /api/v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		vm := c.create(r.Header.Get("Idempotency-Key"), id, "labels", "/home/user/burst", body, token)
		c.reply(w, r, 202, node{"ok": true, "type": "sandbox.created", "status": "provisioning", "ttlSeconds": 1, "sandbox": drift(show(vm, false))})
	})
	mux.HandleFunc("POST /api/v1/sandboxes/{id}/fork", func(w http.ResponseWriter, r *http.Request) {
		src := c.vm(r.PathValue("id"))
		if src == nil {
			fail(w, r, 404, "not_found")
			return
		}
		body, _ := io.ReadAll(r.Body)
		vm := c.create(r.Header.Get("Idempotency-Key"), id, "labels", "/home/user/burst", body, func(vm *simVM) {
			token(vm)
			vm.fork = true
			for _, k := range []string{"env", "network"} { // what a request leaves out comes from the source
				if _, sent := vm.body[k]; !sent && src.body[k] != nil {
					vm.body[k] = src.body[k]
				}
			}
			vm.body["name"] = fmt.Sprint(src.body["name"], " fork")
		})
		child := drift(show(vm, false))
		if c.ForkID != "" {
			child["id"] = c.ForkID
		}
		c.reply(w, r, 202, node{"ok": true, "type": "sandbox.forking", "id": child["id"], "status": "forking", "sandbox": child})
	})
	mux.HandleFunc("GET /api/v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		page, next := c.inPool(strings.TrimPrefix(q.Get("label"), provider.LabelPool+"="), q.Get("cursor"), 2)
		rows := []node{}
		for _, vm := range page {
			rows = append(rows, drift(show(vm, true)))
		}
		c.reply(w, r, 200, node{"ok": true, "type": "sandbox.list", "sandboxes": rows, "pageInfo": node{"nextCursor": null(next), "hasMore": next != "", "limit": 100}})
	})
	mux.HandleFunc("GET /api/v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		up := c.booted(vm)
		view := show(vm, up)
		if rules := obj(view["network"]); up && rules["status"] == "enforced" && c.settling(vm) {
			rules["status"] = "pending"
		}
		if up {
			view["wipePendingUntilRestart"] = c.wiping(vm, true)
		}
		if include := strings.Split(r.URL.Query().Get("include"), ","); slices.Contains(include, "variables") {
			view["variables"] = slices.AppendSeq([]string{}, maps.Keys(obj(vm.body["env"])))
		}
		c.reply(w, r, 200, node{"ok": true, "type": "sandbox.info", "sandbox": drift(view)})
	})
	mux.HandleFunc("GET /api/v1/sandboxes/{id}/network", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		if include := r.URL.Query().Get("include"); include != "inboundAllow,httpsAllow" {
			t.Errorf("boat: network rules with include %q", include)
		}
		view := drift(node{"id": vm.id, "network": rules(vm)})
		c.reply(w, r, 200, node{"ok": true, "type": "network.info", "network": view["network"], "sandbox": node{"id": vm.id, "state": "ready"}})
	})
	mux.HandleFunc("DELETE /api/v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Ascii-Confirm-Delete") != r.PathValue("id") {
			t.Error("boat: delete without the confirmation header")
			fail(w, r, 409, "confirmation_required")
			return
		}
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		op := c.operation("delete", vm.id)
		c.drop(vm.id)
		c.reply(w, r, 202, deletion("sandbox.deleting", op, vm.id, "pending"))
	})
	mux.HandleFunc("GET /api/v1/deletion-operations/{op}", func(w http.ResponseWriter, r *http.Request) {
		op, done := c.finished(r.PathValue("op"))
		if op == nil {
			fail(w, r, 404, "not_found")
			return
		}
		status := "processing"
		if done {
			status = "completed"
		}
		if c.DeleteStatus != "" {
			status = c.DeleteStatus
		}
		c.reply(w, r, 200, deletion("deletion.operation", r.PathValue("op"), op.vm, status))
	})
	mux.HandleFunc("POST /api/v1/sandboxes/{id}/commands", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, r, 404, "not_found")
			return
		}
		if c.wiping(vm, false) {
			fail(w, r, 409, "box_securing")
			return
		}
		var q struct {
			Command, Cwd   string
			TimeoutSeconds int
		}
		json.NewDecoder(r.Body).Decode(&q)
		res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Command, Timeout: time.Duration(q.TimeoutSeconds) * time.Second})
		c.reply(w, r, 200, node{"ok": true, "type": "command.finished", "success": res.Exit == 0, "stdout": string(res.Stdout), "stderr": string(res.Stderr), "exitCode": res.Exit, "timedOut": err != nil && !overCap(err), "stdoutTruncated": overCap(err), "stderrTruncated": false, "oomKilled": false})
	})
	jailed := func(p string) bool {
		return strings.HasPrefix(p, "/home/user/") || strings.HasPrefix(p, "/tmp/")
	}
	mux.HandleFunc("PUT /api/v1/sandboxes/{id}/files", func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Path, Content, Encoding string }
		json.NewDecoder(r.Body).Decode(&q)
		raw, err := base64.StdEncoding.DecodeString(q.Content)
		if err != nil || q.Encoding != "base64" || !jailed(q.Path) {
			fail(w, r, 400, "invalid_path")
			return
		}
		if len(raw) > 5<<20 {
			fail(w, r, 413, "file_too_large")
			return
		}
		if err := c.vm(r.PathValue("id")).guest.Put(q.Path, bytes.NewReader(raw), int64(len(raw))); err != nil {
			t.Error(err)
		}
		c.reply(w, r, 200, node{"ok": true, "type": "file.written", "path": q.Path, "size": len(raw), "encoding": "base64", "success": true})
	})
	mux.HandleFunc("GET /api/v1/sandboxes/{id}/files", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("path")
		var b bytes.Buffer
		if _, err := c.vm(r.PathValue("id")).guest.Get(p, &b, 5<<20); err != nil {
			code, status := "file_not_found", 400
			if provider.AsFault(err).Code == "too_large" {
				code, status = "file_too_large", 413
			}
			fail(w, r, status, code)
			return
		}
		c.reply(w, r, 200, node{"ok": true, "type": "file.read", "path": p, "size": b.Len(), "encoding": "base64", "content": base64.StdEncoding.EncodeToString(b.Bytes()), "success": true})
	})
	link := func(kind, method string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var q struct {
				Path       string
				TTLSeconds int
			}
			json.NewDecoder(r.Body).Decode(&q)
			if q.TTLSeconds != 60 {
				t.Errorf("boat: a link for %d seconds", q.TTLSeconds)
			}
			if c.InboundClosed {
				WriteJSON(w, 403, BoatError(403, "inbound_closed"))
				return
			}
			c.reply(w, r, 200, node{"ok": true, "type": "file." + kind + "_url", "method": method, "path": q.Path, "expiresAt": stamp(time.Now().UTC()), "url": c.URL2 + "/signed/" + r.PathValue("id") + "?sig=abc&path=" + q.Path})
		}
	}
	mux.HandleFunc("POST /api/v1/sandboxes/{id}/files/upload-url", link("upload", "PUT"))
	mux.HandleFunc("POST /api/v1/sandboxes/{id}/files/download-url", link("download", "GET"))
	files := http.NewServeMux()
	files.HandleFunc("PUT /signed/{id}", func(_ http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if err := c.vm(r.PathValue("id")).guest.Put(r.URL.Query().Get("path"), bytes.NewReader(raw), int64(len(raw))); err != nil {
			t.Error(err)
		}
	})
	files.HandleFunc("GET /signed/{id}", func(w http.ResponseWriter, r *http.Request) {
		c.vm(r.PathValue("id")).guest.Get(r.URL.Query().Get("path"), w, 1<<40)
	})
	c.URL2 = c.serve(files, false, func(h http.Header) string {
		if h.Get("Authorization") != "" || h.Get("X-Boat-Org") != "" {
			return "a credential went to the file host"
		}
		return ""
	})
	c.URL = c.serve(mux, true, bearer) + "/api/v1"
	return c
}

func BoatError(status int, code string) map[string]any {
	return node{"ok": false, "type": "sandbox.error", "status": status, "code": code, "message": "simulated", "requestId": "r", "error": node{"code": code, "message": "simulated", "status": status}}
}

// Agent37 has no OpenAPI document, so the rules of its Markdown pages are checked by hand.
func NewAgent37(t testing.TB) *Cloud {
	c := newCloud(t, "agent37", "", false)
	c.AutoTopUp = node{"enabled": false, "threshold_usd": 3, "amount_usd": 5}
	ctl := http.NewServeMux()
	fail := func(w http.ResponseWriter, status int, code string) {
		WriteJSON(w, status, node{"error": node{"code": code, "message": "simulated"}})
	}
	show := func(vm *simVM, up bool) node {
		state := vm.state
		if state == "" {
			if state = "running"; !up {
				state = "provisioning"
			}
		}
		out := node{"id": vm.id, "status": state, "metadata": vm.labels, "created": vm.born.Unix(), "type": vm.body["type"], "region": vm.body["region"], "past_due": false, "auto_wake": false}
		if !c.NoMountPath {
			out["mount_path"] = vm.guest.home()
		}
		return out
	}
	ctl.HandleFunc("GET /v1/billing", func(w http.ResponseWriter, _ *http.Request) {
		out := node{"balance_usd": 42.5, "tier": 1, "memory_limit_gb": 40, "instance_limit": 10, "auto_top_up": c.AutoTopUp, "past_due": c.Tier == "past_due"}
		for k, v := range c.Billing {
			if out[k] = v; v == nil {
				delete(out, k)
			}
		}
		WriteJSON(w, 200, out)
	})
	ctl.HandleFunc("POST /v1/instances", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if len(body) > 64<<10 {
			t.Error("agent37: huge create request")
		}
		before := len(c.Alive())
		vm := c.create(r.Header.Get("Idempotency-Key"), func(n int) string { return fmt.Sprintf("ab12cd%04d", n) }, "metadata", "", body, nil)
		status := 201
		c.mu.Lock()
		vm.guest.Shell = []string{"sh", "-c"}
		c.mu.Unlock()
		if len(c.Alive()) == before {
			status = 200
		}
		WriteJSON(w, status, show(vm, c.BootPolls == 0))
	})
	ctl.HandleFunc("GET /v1/instances", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Errorf("agent37: list with query %q", r.URL.RawQuery)
		}
		c.mu.Lock()
		rows := []node{{"id": "foreign001", "status": "running", "metadata": nil, "created": 1}, {"id": "foreign002", "status": "running", "metadata": node{"plan": 7}, "created": 1}}
		for _, vm := range c.vms {
			rows = append(rows, show(vm, true))
		}
		c.mu.Unlock()
		WriteJSON(w, 200, node{"object": "list", "data": rows, "more": false})
	})
	ctl.HandleFunc("GET /v1/instances/{id}", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			fail(w, 404, "not_found")
			return
		}
		WriteJSON(w, 200, show(vm, c.booted(vm)))
	})
	ctl.HandleFunc("DELETE /v1/instances/{id}", func(w http.ResponseWriter, r *http.Request) {
		if c.vm(r.PathValue("id")) == nil {
			fail(w, 404, "not_found")
			return
		}
		c.drop(r.PathValue("id"))
		WriteJSON(w, 200, node{"id": r.PathValue("id"), "deleted": true})
	})
	box := http.NewServeMux()
	box.HandleFunc("POST /v1/instances/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		vm := c.vm(r.PathValue("id"))
		if vm == nil {
			WriteJSON(w, 404, node{"error": "not_found"})
			return
		}
		var q struct{ Command, Name string }
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&q); err != nil || q.Name == "" || len(q.Command) >= 112<<10 || r.ContentLength >= 1<<20 {
			t.Errorf("agent37: exec name %q, %d command bytes, %v", q.Name, len(q.Command), err)
		}
		key := vm.id + q.Name
		c.mu.Lock()
		old := c.jobs[key]
		c.mu.Unlock()
		if old != nil {
			if old["command"] != q.Command {
				t.Errorf("agent37: name %q came back with another command", q.Name)
			}
			WriteJSON(w, 200, old["reply"])
			return
		}
		res, err := vm.guest.Exec(r.Context(), provider.Command{Script: q.Command, Timeout: 120 * time.Second})
		if err != nil && !overCap(err) {
			WriteJSON(w, 504, node{"error": node{"code": "try_again", "message": "x"}})
			return
		}
		out := node{"exit_code": res.Exit, "stdout": string(res.Stdout), "stderr": string(res.Stderr), "truncated": overCap(err)}
		c.mu.Lock()
		c.jobs[key] = node{"command": q.Command, "reply": out}
		c.mu.Unlock()
		WriteJSON(w, 200, out)
	})
	c.URL2 = c.serve(box, false, func(h http.Header) string {
		if h.Get("X-Agent37-Key") != Key || h.Get("Authorization") != "" {
			return "wrong credential headers for the sandbox plane"
		}
		return ""
	})
	c.URL = c.serve(ctl, false, bearer)
	return c
}
