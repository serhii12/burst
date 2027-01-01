package boxd

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

const (
	simBase = "https://boxd.test:9443"
	simHost = "boxd.test:9443"
)

// answer is one reply of the simulated cluster.
type answer struct {
	status int // 0 means 200
	header http.Header
	body   string
	lost   bool // the connection breaks before a reply
	cut    bool // it breaks after body
	torn   bool // it breaks after body with an error that also says EOF
	wait   time.Duration
}

// request is one call as the cluster read it, by the document of the vendor.
type request struct {
	host, method string
	header       http.Header
	in           node   // the first message
	pieces       []node // the others
}

type simVM struct {
	region string
	node   node // as GetVm returns it
	guest  *providertest.ShellGuest
	polls  int
}

// cluster is boxd with one or two regions. It answers with or without a socket.
type cluster struct {
	t testing.TB
	v *vendor

	// Knobs, set before the first request.
	regions     []string // empty for a cluster in one place
	guests      bool     // machines have a real shell
	bootPolls   int
	headRefusal bool                               // refusals come in the headers alone
	vars        map[string][]node                  // by org and kind, such as "/env"
	member      bool                               // the key is not the one of an admin
	open        bool                               // the web address of a machine asks nobody to sign in
	change      func(machine node)                 // edits each machine that a reply shows
	over        map[string]func(r request) *answer // takes the place of a call, unless it gives nil

	mu   sync.Mutex
	vms  []*simVM
	reqs []request
	made int
}

func newCluster(t testing.TB, regions ...string) *cluster {
	return &cluster{t: t, v: readVendor(t), regions: regions, vars: map[string][]node{}, over: map[string]func(request) *answer{}}
}

func (c *cluster) adapter(change func(*Config)) *Adapter {
	c.t.Helper()
	cfg := testConfig()
	cfg.BaseURL, cfg.Transport = simBase, c
	if change != nil {
		change(&cfg)
	}
	a, err := New(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	return a
}

// calls returns the methods that came in, in their order.
func (c *cluster) calls(only ...string) []request {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []request
	for _, r := range c.reqs {
		if len(only) == 0 || slices.Contains(only, r.method) {
			out = append(out, r)
		}
	}
	return out
}

func (c *cluster) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reqs = nil
}

func (c *cluster) good(message string, n node) *answer {
	return &answer{body: framed(0, string(c.v.encode(message, n))) + framed(0x80, goodEnd)}
}

func (c *cluster) refuse(code int, message, reason string) *answer {
	escaped := strings.NewReplacer("%", "%25", " ", "%20", "\n", "%0A").Replace(message)
	if c.headRefusal {
		h := http.Header{"Grpc-Status": {fmt.Sprint(code)}, "Grpc-Message": {escaped}}
		if reason != "" {
			h.Set("X-Boxd-Error-Reason", reason)
		}
		return &answer{header: h}
	}
	text := fmt.Sprintf("grpc-status:%d\r\ngrpc-message:%s\r\n", code, escaped)
	if reason != "" {
		text += "x-boxd-error-reason:" + reason + "\r\n"
	}
	return &answer{body: framed(0x80, text)}
}

// unframe reads what a client sent. A request has no trailer.
func unframe(b []byte) ([][]byte, error) {
	var out [][]byte
	for len(b) > 0 {
		if len(b) < 5 || b[0] != 0 || uint64(binary.BigEndian.Uint32(b[1:5])) > uint64(len(b)-5) {
			return nil, fmt.Errorf("a broken frame: %.20x", b)
		}
		size := 5 + int(binary.BigEndian.Uint32(b[1:5]))
		out, b = append(out, b[5:size]), b[size:]
	}
	return out, nil
}

// handle checks one request against the vendor and answers it.
func (c *cluster) handle(ctx context.Context, r *http.Request, body []byte) *answer {
	r2 := request{host: r.Host, method: strings.TrimPrefix(r.URL.Path, "/boxd.api.v1.BoxdApi/"), header: r.Header.Clone()}
	rpc, known := c.v.calls[r2.method]
	if !known || r.Method != "POST" || r.URL.RawQuery != "" {
		c.t.Errorf("sent %s %s", r.Method, r.URL)
		return &answer{status: 404}
	}
	for k, want := range map[string]string{"Content-Type": "application/grpc-web+proto", "X-Grpc-Web": "1", "Accept-Encoding": "identity", "Authorization": "Bearer " + testKey, "User-Agent": "burst/test"} {
		if got := r.Header.Values(k); len(got) != 1 || got[0] != want {
			c.t.Errorf("%s sent %s %q", r2.method, k, got)
		}
	}
	if r.ContentLength != int64(len(body)) {
		c.t.Errorf("%s promised %d bytes and sent %d", r2.method, r.ContentLength, len(body))
	}
	messages, err := unframe(body)
	if err != nil || len(messages) == 0 || !rpc.inStream && len(messages) != 1 {
		c.t.Errorf("%s sent %d messages: %v", r2.method, len(messages), err)
		return &answer{status: 400}
	}
	for i, m := range messages {
		n, err := c.v.decode(rpc.in, m, true)
		if err != nil {
			c.t.Errorf("%s: %v", r2.method, err)
			return &answer{status: 400}
		}
		if i == 0 {
			r2.in = n
		} else {
			r2.pieces = append(r2.pieces, n)
		}
	}
	c.mu.Lock()
	c.reqs = append(c.reqs, r2)
	c.mu.Unlock()
	if over := c.over[r2.method]; over != nil {
		if a := over(r2); a != nil {
			return a
		}
	}
	return c.answer(ctx, r2)
}

// RoundTrip answers without a socket, so that a test can run in virtual time.
func (c *cluster) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		var err error
		if body, err = io.ReadAll(r.Body); err != nil {
			return nil, err
		}
		r.Body.Close()
	}
	r = r.Clone(r.Context())
	r.Host = r.URL.Host
	a := c.handle(r.Context(), r, body)
	if a.wait > 0 {
		select {
		case <-time.After(a.wait):
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
	if err := r.Context().Err(); err != nil || a.lost {
		return nil, errors.Join(err, errors.New("connection reset"))
	}
	out := io.Reader(strings.NewReader(a.body))
	if a.cut {
		out = io.MultiReader(out, iotest.ErrReader(io.ErrUnexpectedEOF))
	}
	if a.torn {
		out = io.MultiReader(out, iotest.ErrReader(errors.Join(io.EOF, io.ErrUnexpectedEOF)))
	}
	h := http.Header{"Content-Type": {"application/grpc-web+proto"}}
	for k, v := range a.header {
		h[k] = v
	}
	return &http.Response{StatusCode: max(a.status, 200), Header: h, Body: io.NopCloser(out)}, nil
}

// serve answers on a real TLS socket. The transport reaches it under every host name.
func (c *cluster) serve(h2 bool) http.RoundTripper {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.ProtoMajor == 2) != h2 {
			c.t.Errorf("the request came over %s", r.Proto)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return // the client gave up
		}
		a := c.handle(r.Context(), r, body)
		if a.lost {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "application/grpc-web+proto")
		for k, v := range a.header {
			w.Header()[k] = v
		}
		w.WriteHeader(max(a.status, 200))
		io.WriteString(w, a.body)
		if a.cut {
			http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}
	}))
	srv.EnableHTTP2 = h2
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	c.t.Cleanup(srv.Close)
	base, ok := srv.Client().Transport.(*http.Transport)
	if !ok {
		c.t.Fatal("no transport")
	}
	tr := httpx.NewTransport()
	tr.TLSClientConfig = &tls.Config{RootCAs: base.TLSClientConfig.RootCAs, ServerName: "example.com"}
	tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	c.t.Cleanup(tr.CloseIdleConnections)
	return tr
}

func (c *cluster) here(host string) string {
	if len(c.regions) == 0 {
		return ""
	}
	if name, below := strings.CutSuffix(host, "."+simHost); below {
		return name
	}
	return c.regions[0]
}

func regionNode(id string, home bool) node {
	return node{"id": id, "name": "Region " + id, "zone": id + ".boxd.test", "api_endpoint": "https://" + id + "." + simHost, "latitude": 1.5, "longitude": -2.5, "home": home, "org_state": "enabled"}
}

func (c *cluster) directory(host string) node {
	var rows []node
	for i, id := range c.regions {
		rows = append(rows, regionNode(id, i == 0))
	}
	return node{"regions": rows, "org_id": testOrg, "this_region": c.here(host)}
}

// find returns a living machine by its ID or its name, like boxd does.
func (c *cluster) find(region string, id any) *simVM {
	for _, vm := range c.vms {
		if vm.region == region && (vm.node["vm_id"] == id || vm.node["name"] == id) {
			return vm
		}
	}
	return nil
}

func (c *cluster) show(vm *simVM) node {
	n := node{}
	for k, v := range vm.node {
		n[k] = v
	}
	if c.change != nil {
		c.change(n)
	}
	return n
}

func (c *cluster) answer(ctx context.Context, r request) *answer {
	c.mu.Lock()
	defer c.mu.Unlock()
	region := c.here(r.host)
	text := func(key string) string { s, _ := r.in[key].(string); return s }
	switch r.method {
	case "ListOrgs":
		return c.good("ListOrgsResponse", node{"orgs": []node{{"id": "other", "name": "Other", "slug": "other"}, {"id": testOrg, "name": "Burst", "slug": "burst-ci", "is_admin": !c.member}}, "default_org_id": "other"})
	case "ListVars":
		if o := text("org"); o != "" && o != "burst-ci" {
			return c.refuse(5, "org not found: "+o, "")
		}
		rows := c.vars[text("org")+"/"+text("kind")]
		if text("org") == "" && text("kind") == "secret" { // live boxd.sh shows those of the org here too
			rows = slices.Concat(rows, c.vars["burst-ci/secret"])
		}
		return c.good("VarListReply", node{"vars": c.bound(rows)})
	}
	if org := text("org") + text("org_id"); org != "" && org != testOrg {
		return c.refuse(7, "you are no member of "+org, "")
	}
	switch r.method {
	case "ListRegions":
		return c.good("ListRegionsResponse", c.directory(r.host))
	case "GetOrgMachineDefaults":
		return c.good("GetOrgMachineDefaultsResponse", node{"vcpu": 2, "memory_bytes": 8 << 30, "ceiling_vcpu": 4, "ceiling_memory_bytes": 16 << 30})
	case "GetOrgMachineLimit":
		return c.good("GetOrgMachineLimitResponse", node{"org_id": testOrg, "org_name": "Burst", "max_vms": 10, "vm_count": len(c.vms)})
	case "GetOrgProxyAuthDefault":
		if text("org_id") != testOrg {
			c.t.Errorf("asked about the proxies of %q", text("org_id")) // without an ID boxd answers for the home org
		}
		return c.good("GetOrgProxyAuthDefaultResponse", node{"enabled": !c.open})
	case "CreateVm":
		return c.create(region, r.in)
	case "ListVms":
		var rows, peers []node
		counts := map[string]int{}
		for _, vm := range c.vms {
			if vm.region == region {
				rows = append(rows, c.show(vm))
			} else {
				counts[vm.region]++
			}
		}
		for _, id := range c.regions {
			if id != region {
				peers = append(peers, node{"region": id, "count": counts[id]})
			}
		}
		return c.good("ListVmsResponse", node{"vms": rows, "ssh_host_key": "ssh-ed25519 AAAA", "elsewhere": peers})
	}
	vm := c.find(region, text("vm_id"))
	if vm == nil {
		return c.refuse(5, "no machine "+text("vm_id"), "")
	}
	switch r.method {
	case "GetVm":
		if vm.polls++; vm.polls > c.bootPolls && vm.node["status"] == "starting" {
			vm.node["status"] = "running"
		}
		return c.good("GetVmResponse", c.show(vm))
	case "DestroyVm":
		c.vms = slices.DeleteFunc(c.vms, func(x *simVM) bool { return x == vm })
		if vm.guest != nil {
			vm.guest.Destroy()
		}
		return c.good("DestroyVmResponse", node{})
	}
	if vm.node["status"] != "running" || vm.guest == nil {
		return c.refuse(9, "the machine is not running", "")
	}
	c.mu.Unlock() // a command takes time
	defer c.mu.Lock()
	switch r.method {
	case "Exec":
		return c.exec(ctx, vm.guest, text("command"))
	case "FsWrite":
		return c.write(vm.guest, r)
	}
	return c.read(vm.guest, r)
}

// bound adds how many machines have each secret.
func (c *cluster) bound(rows []node) []node {
	var out []node
	for _, row := range rows {
		row, n := maps.Clone(row), 0
		for _, vm := range c.vms {
			spec, _ := vm.node["spec"].(node)
			if names, _ := spec["secrets"].([]string); slices.Contains(names, fmt.Sprint(row["name"])) {
				n++
			}
		}
		if n > 0 {
			row["bound_machines"] = n
		}
		out = append(out, row)
	}
	return out
}

// env is what a new machine gets: each secret that it asked for, and all that reach every machine.
// Only a secret with hosts comes as a placeholder.
func (c *cluster) env(asked []string) (env []string, missing bool) {
	found := 0
	for _, s := range c.vars["burst-ci/secret"] {
		wanted := slices.Contains(asked, fmt.Sprint(s["name"]))
		if wanted {
			found++
		}
		if !wanted && s["scope"] == "unattached" {
			continue
		}
		value := "raw-" + hidden
		if hosts, _ := s["domains"].([]string); len(hosts) > 0 {
			value = placeholder
		}
		env = append(env, fmt.Sprint(s["name"], "=", value))
	}
	return env, found != len(asked)
}

// posixShell is the strictest sh that this host has. The one of boxd is dash.
func posixShell() string {
	if path, err := exec.LookPath("dash"); err == nil {
		return path
	}
	return "/bin/sh"
}

func (c *cluster) create(region string, in node) *answer {
	spec, _ := in["spec"].(node)
	config, _ := in["config"].(node)
	labels, _ := spec["labels"].(map[string]string)
	seconds, _ := in["delete_after_secs"].(uint64)
	size, _ := spec["size"].(string)
	var cpus, gib int
	if _, err := fmt.Sscanf(size, "%dx%d", &cpus, &gib); err != nil || spec["version"] != uint64(1) || config == nil || seconds == 0 {
		return c.refuse(3, "spec: broken", "")
	}
	if c.find(region, in["name"]) != nil {
		return c.refuse(6, "the name is taken", "")
	}
	secrets, _ := spec["secrets"].([]string)
	env, missing := c.env(secrets)
	if missing {
		return c.refuse(3, "spec.secrets: no such secret", "")
	}
	c.made++
	now := time.Now()
	vm := &simVM{region: region, node: node{
		"vm_id": fmt.Sprintf("vm_%s-%d", region, c.made), "name": in["name"], "status": "starting", "vcpu": cpus, "memory_bytes": gib << 30, "created_at": now.Unix(), "org": "Burst", "billing_org": "Burst",
		"org_id": testOrg, "billing_org_id": testOrg, "source": "standalone", "isolated": spec["isolated"], "egress_allow": spec["egress"], "delete_at_ms": now.Add(time.Duration(seconds) * time.Second).UnixMilli(),
		"labels": labels, "spec": typed(spec), "created_spec": typed(spec), "ssh_disabled": true, "region": region, "os": in["os"],
	}}
	if vm.node["egress_allow"] == nil {
		delete(vm.node, "egress_allow")
	}
	if in["shared"] != true {
		c.t.Error("the machine is private")
		delete(vm.node, "org_id")
	}
	if c.guests {
		vm.guest = providertest.NewShellGuest(c.t)
		vm.guest.Alias, vm.guest.Shell = workDir, []string{posixShell(), "-c"}
		vm.guest.Env = env
	}
	c.vms = append(c.vms, vm)
	return c.good("CreateVmResponse", node{"vm_id": vm.node["vm_id"], "name": in["name"], "status": "starting", "machine": c.show(vm)})
}

// typed copies a decoded spec, so that a test can edit one of the two.
func typed(spec node) node {
	n := node{}
	for k, v := range spec {
		n[k] = v
	}
	return n
}

func (c *cluster) exec(ctx context.Context, g *providertest.ShellGuest, script string) *answer {
	res, err := g.Exec(ctx, provider.Command{Script: script, Timeout: time.Minute})
	if err != nil {
		if f := provider.AsFault(err); f != nil && f.Code == "truncated" {
			res.Stdout = bytes.Repeat([]byte("x"), provider.MaxExecOutput+1)
		} else {
			return &answer{lost: true}
		}
	}
	var b strings.Builder
	for part := range slices.Chunk(res.Stdout, 32<<10) {
		b.WriteString(framed(0, string(c.v.encode("ExecChunk", node{"data": part}))))
	}
	if len(res.Stderr) > 0 {
		b.WriteString(framed(0, string(c.v.encode("ExecChunk", node{"data": res.Stderr, "is_stderr": true}))))
	}
	b.WriteString(framed(0, string(c.v.encode("ExecChunk", node{"exit_code": res.Exit}))) + framed(0x80, goodEnd))
	return &answer{body: b.String()}
}

func (c *cluster) write(g *providertest.ShellGuest, r request) *answer {
	var data bytes.Buffer
	for _, p := range r.pieces {
		part, _ := p["data"].([]byte)
		data.Write(part)
	}
	path, _ := r.in["path"].([]byte)
	if r.in["mode"] != uint64(0o600) || r.in["expected_size"] != uint64(data.Len()) {
		return c.refuse(9, "size mismatch", "size_mismatch")
	}
	if err := g.Put(string(path), bytes.NewReader(data.Bytes()), int64(data.Len())); err != nil {
		return c.refuse(7, err.Error(), "permission_denied")
	}
	return c.good("FsWriteResponse", node{"bytes_written": data.Len(), "entry": node{"path": path, "type": 1, "target_type": 1, "size": data.Len(), "mode": 0o600}})
}

func (c *cluster) read(g *providertest.ShellGuest, r request) *answer {
	path, _ := r.in["path"].([]byte)
	var data bytes.Buffer
	if _, err := g.Get(string(path), &data, 1<<30); err != nil {
		return c.refuse(5, "no such file", "not_found")
	}
	body := framed(0, string(c.v.encode("FsReadChunk", node{"entry": node{"path": path, "type": 1, "target_type": 1, "size": data.Len()}})))
	total := data.Len()
	for part := range slices.Chunk(data.Bytes(), 256<<10) {
		body += framed(0, string(c.v.encode("FsReadChunk", node{"data": part})))
	}
	return &answer{body: body + framed(0, string(c.v.encode("FsReadChunk", node{"eof": true, "bytes_read": total}))) + framed(0x80, goodEnd)}
}
