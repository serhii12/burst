package boxd

import (
	"encoding/hex"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fullSpec() node {
	return node{
		"version": 1, "base": node{"snapshot": "s"}, "size": "2x8", "labels": map[string]string{"a": "b", "c": ""}, "networks": []string{"n1", "n2"},
		"isolated": true, "egress": []string{"a.example", "b.example"}, "env": map[string]string{"X": "hidden", "Y": "hidden", "Z": ""},
		"connections": map[string]string{"slack": "personal"}, "agents": []string{"a1", "a2", "a3", "a4"}, "assign_to": "u", "secrets": []string{"s1", "s2", "s3", "s4", "s5"},
		"packages": []string{"p1", "p2", "p3", "p4", "p5", "p6"},
	}
}

func fullMachine() node {
	return node{
		"vm_id": "vm_1", "name": "b-l1", "image_ref": "i", "public_ip": "192.0.2.1", "status": "running", "restart_policy": "r", "disk_bytes": 1, "auto_suspend_timeout_secs": 8, "ssh_port": 9,
		"org": "o", "billing_org": "bo", "access_domain": "ad", "auto_hibernate_timeout_secs": 13, "source": "standalone", "vcpu": 15, "memory_bytes": 16, "created_at": 17, "hibernated_at_ms": 18,
		"auto_destroy_timeout_secs": 19, "boot_time_ms": 20, "last_connected_ms": 21, "org_id": "oid", "billing_org_id": "bid", "source_info": node{"kind": "fork"}, "networks": []string{"n1", "n2", "n3"},
		"isolated": true, "custom_domains": []node{{"domain": "d"}}, "egress_allow": []string{"none"}, "bot_protection": true, "delete_at_ms": 30, "delete_after_cron": "c", "idle_ignore_outbound": true,
		"bot_protection_mode": "on", "labels": map[string]string{"k": "v", "k2": "v2"}, "spec": fullSpec(), "created_spec": node{"size": "4x16"}, "created_by": "u", "created_by_name": "un",
		"requirements": []node{{"kind": "agent", "met": true}}, "packages": []node{{"command": "c", "exit_code": 0}}, "ssh_disabled": true, "region": "fra", "os": "linux", "rdp_port": 44,
		"rdp_disabled": true, "rdp_password_set": true, "failure_reason": "why",
	}
}

func wantMachine() machine {
	return machine{
		id: "vm_1", name: "b-l1", status: "running", org: "oid", payer: "bid", region: "fra", os: "linux", failure: "why", size: machineSize{15, 16}, created: 17, deleteAt: 30,
		suspendAfter: 8, hibernateAfter: 13, isolated: true, noSSH: true, copied: true, networks: 3, egress: []string{"none"}, labels: map[string]string{"k": "v", "k2": "v2"},
		spec: &machineSpec{
			version: 1, size: "2x8", labels: map[string]string{"a": "b", "c": ""}, isolated: true, egress: []string{"a.example", "b.example"}, based: true, assigned: true,
			networks: 2, env: 3, connections: 1, agents: 4, secrets: []string{"s1", "s2", "s3", "s4", "s5"}, afterBoot: 6,
		},
		born: &machineSpec{size: "4x16"},
	}
}

// reader turns a decoder into one that a table can hold.
func reader[T any](decode func([]byte) (T, error)) func([]byte) (any, error) {
	return func(b []byte) (any, error) { return decode(b) }
}

// decoders are all replies by the name of their message.
func decoders() map[string]func([]byte) (any, error) {
	return map[string]func([]byte) (any, error){
		"ListOrgsResponse": reader(decodeOrgs), "VarListReply": reader(decodeVars), "ListRegionsResponse": reader(decodeRegions), "GetOrgMachineDefaultsResponse": reader(decodeSizes),
		"GetOrgMachineLimitResponse": reader(decodeLimit), "GetOrgProxyAuthDefaultResponse": reader(decodeProxyAuth), "CreateVmResponse": reader(decodeCreated), "GetVmResponse": reader(decodeOneMachine), "ListVmsResponse": reader(decodeRows),
		"DestroyVmResponse": reader(decodeNothing), "ExecChunk": reader(decodeOutput), "FsReadChunk": reader(decodePiece), "FsWriteResponse": reader(decodeWritten),
	}
}

// TestWireMatchesVendor checks each number and each kind against the document of the vendor.
func TestWireMatchesVendor(t *testing.T) {
	v := readVendor(t)
	m := wantMachine()
	entry := node{"name": []byte("f"), "path": []byte("/d/f"), "type": 1, "target_type": 3, "size": 5, "mode": 6, "mtime_ns": int64(-7), "uid": 8, "gid": 9, "symlink_target": []byte("s")}
	wantEntry := &fileEntry{name: []byte("f"), path: []byte("/d/f"), kind: 1, target: 3, size: 5, mode: 6}
	replies := map[string]struct {
		in   node
		want any
	}{
		"ListOrgsResponse": {node{"orgs": []node{{"id": "o1", "name": "n", "is_admin": true, "slug": "s"}, {"id": "o2"}}, "default_org_id": "o2"},
			orgsReply{orgs: []orgRow{{id: "o1", name: "n", slug: "s", admin: true}, {id: "o2"}}, fallback: "o2"}},
		"VarListReply": {node{"vars": []node{{"name": "A", "value": "hidden"}, {}}}, 2},
		"ListRegionsResponse": {node{"regions": []node{{"id": "fra", "name": "Frankfurt", "zone": "fra.boxd.sh", "api_endpoint": "https://fra.boxd.sh:9443", "console_endpoint": "c", "latitude": 50.1, "longitude": 8.7, "home": true, "org_state": "enabled"}}, "org_id": "o", "this_region": "fra"},
			regionsReply{regions: []regionRow{{id: "fra", endpoint: "https://fra.boxd.sh:9443", state: "enabled", home: true}}, org: "o", here: "fra"}},
		"GetOrgMachineDefaultsResponse": {node{"set": true, "vcpu": 2, "memory_bytes": 3, "ceiling_vcpu": 4, "ceiling_memory_bytes": 5, "granted_sizes": []node{{"vcpu": 6, "memory_bytes": 7}}, "region": "fra"},
			sizesReply{usual: machineSize{2, 3}, ceiling: machineSize{4, 5}, granted: []machineSize{{6, 7}}}},
		"GetOrgMachineLimitResponse": {node{"org_id": "o", "org_name": "n", "max_vms": 3, "vm_count": 4, "is_owner": true, "requested_at": 6, "requested_max_vms": 7},
			limitReply{org: "o", most: 3, now: 4, owner: true}},
		"GetOrgProxyAuthDefaultResponse": {node{"enabled": true}, true},
		"CreateVmResponse": {node{"vm_id": "vm_1", "name": "n", "public_ip": "192.0.2.1", "url": "u", "image": "i", "status": "starting", "boot_time_ms": 7, "paused_automations": 8, "machine": fullMachine()},
			createReply{id: "vm_1", name: "n", status: "starting", machine: &m}},
		"GetVmResponse": {fullMachine(), m},
		"ListVmsResponse": {node{"vms": []node{fullMachine(), {"vm_id": "vm_2"}}, "ssh_host_key": "ssh-ed25519 AAAA", "elsewhere": []node{{"region": "nyc", "count": 2}}},
			rowsReply{machines: []machine{m, {id: "vm_2"}}, elsewhere: []peerCount{{"nyc", 2}}}},
		"DestroyVmResponse": {node{}, struct{}{}},
		"ExecChunk": {node{"data": []byte("d"), "stdin": true, "tty": true, "command": "c", "vm_id": "v", "exit_code": -6, "cols": 7, "rows": 8, "window_change": true, "is_stderr": true, "device_id": "x"},
			output{data: []byte("d"), stderr: true, exit: -6, hasExit: true}},
		"FsReadChunk":     {node{"entry": entry, "data": []byte("d"), "eof": true, "bytes_read": 4}, piece{entry: wantEntry, data: []byte("d"), last: true, total: 4}},
		"FsWriteResponse": {node{"bytes_written": 1, "entry": entry}, writeReply{written: 1, entry: wantEntry}},
	}
	for message, decode := range decoders() {
		tt, ok := replies[message]
		if got, err := decode(v.encode(message, tt.in)); !ok || err != nil || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s:\n got %+v %v\nwant %+v", message, got, err, tt.want)
		}
		if got, err := decode(nil); err != nil {
			t.Errorf("an empty %s: %+v %v", message, got, err)
		}
	}
	for message, n := range map[string]node{"GetVmResponse": fullMachine(), "MachineSpec": fullSpec()} {
		for _, f := range v.messages[message] {
			if _, there := n[f.name]; !there {
				t.Errorf("the test leaves out %s of %s", f.name, message)
			}
		}
	}

	rows, err := decodeSecrets(v.encode("VarListReply", node{"vars": []node{
		{"name": "A_KEY", "kind": "secret", "scope": "unattached", "domains": []string{"a.example", "b.example"}, "bound_machines": 7, "replace_in": []string{"headers", "url"}},
		{"name": "B_KEY", "value": "hidden"}, {},
	}}))
	if want := []secretRow{{name: "A_KEY", kind: "secret", scope: "unattached", domains: []string{"a.example", "b.example"}, replaceIn: []string{"headers", "url"}}, {name: "B_KEY", valued: true}, {}}; err != nil || !reflect.DeepEqual(rows, want) {
		t.Errorf("secrets:\n got %+v %v\nwant %+v", rows, err, want)
	}

	create := createRequest{name: "b-l1", org: "o", size: "2x8", labels: map[string]string{"a": "b", "c": "d"}, egress: []string{"a.example", "b.example"}, deleteAfter: 3900}
	agent := create
	agent.secrets = []string{"A_KEY", "B_TOKEN"}
	for name, tt := range map[string]struct {
		message string
		got     []byte
		want    node
	}{
		"orgs":     {"ListOrgsRequest", nil, node{}},
		"vars":     {"ListVarsRequest", encodeVarsRequest("o", "env"), node{"org": "o", "kind": "env"}},
		"my vars":  {"ListVarsRequest", encodeVarsRequest("", "secret"), node{"kind": "secret"}},
		"regions":  {"ListRegionsRequest", encodeName("o"), node{"org_id": "o"}},
		"sizes":    {"GetOrgMachineDefaultsRequest", encodeName("o"), node{"org_id": "o"}},
		"limit":    {"GetOrgMachineLimitRequest", encodeName("o"), node{"org_id": "o"}},
		"proxies":  {"GetOrgProxyAuthDefaultRequest", encodeName("o"), node{"org_id": "o"}},
		"machine":  {"GetVmRequest", encodeName("v"), node{"vm_id": "v"}},
		"destroy":  {"DestroyVmRequest", encodeName("v"), node{"vm_id": "v"}},
		"rows":     {"ListVmsRequest", encodeRowsRequest("o"), node{"org": "o", "with_elsewhere": true}},
		"command":  {"ExecChunk", encodeCommand("v", "true"), node{"command": "true", "vm_id": "v"}},
		"download": {"FsReadRequest", encodeReadRequest("v", "/f"), node{"vm_id": "v", "path": []byte("/f")}},
		"upload":   {"FsWriteChunk", encodeWriteHead("v", "/f", 0), node{"vm_id": "v", "path": []byte("/f"), "mode": uint64(0o600), "expected_size": uint64(0)}},
		"create": {"CreateVmRequest", create.encode(), node{
			"name": "b-l1", "org": "o", "shared": true, "delete_after_secs": uint64(3900), "os": "linux",
			"config": node{"srf": node{"auto_suspend_timeout_secs": uint64(0)}, "network": node{"ssh": false}, "idle_ignore_outbound": false},
			"spec":   node{"version": uint64(1), "size": "2x8", "labels": map[string]string{"a": "b", "c": "d"}, "isolated": true, "egress": []string{"a.example", "b.example"}},
		}},
		"create with secrets": {"CreateVmRequest", agent.encode(), node{
			"name": "b-l1", "org": "o", "shared": true, "delete_after_secs": uint64(3900), "os": "linux",
			"config": node{"srf": node{"auto_suspend_timeout_secs": uint64(0)}, "network": node{"ssh": false}, "idle_ignore_outbound": false},
			"spec": node{"version": uint64(1), "size": "2x8", "labels": map[string]string{"a": "b", "c": "d"}, "isolated": true, "egress": []string{"a.example", "b.example"},
				"secrets": []string{"A_KEY", "B_TOKEN"}},
		}},
	} {
		got, err := v.decode(tt.message, tt.got, true)
		if err != nil || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s:\n got %+v %v\nwant %+v", name, got, err, tt.want)
		}
		if again := v.encode(tt.message, tt.want); string(again) != string(tt.got) {
			t.Errorf("%s: an official encoder writes %x, not %x", name, again, tt.got)
		}
	}
}

// TestStrictCreateKeepsItsBytes: a profile without secrets sends what it sent before there were any.
func TestStrictCreateKeepsItsBytes(t *testing.T) {
	const golden = "0a04622d6c31 42" + "0a 22020800 2a020800 3800" + "4a016f 5001 7a" + "2f 0801 1a03327838 22060a01611201622206 0a0163120164 3001 3a09612e6578616d706c65 3a09622e6578616d706c65" + "8001bc1e 9201056c696e7578"
	got := createRequest{name: "b-l1", org: "o", size: "2x8", labels: map[string]string{"a": "b", "c": "d"}, egress: []string{"a.example", "b.example"}, deleteAfter: 3900}.encode()
	if want := unhex(t, golden); string(got) != string(want) {
		t.Errorf("sent %x, want %x", got, want)
	}
}

func TestSecretsAreReadStrictly(t *testing.T) {
	for name, tt := range map[string]struct {
		in string
		ok bool
	}{
		"nothing": {"", true}, "an empty row": {"0a00", true}, "a count": {"0a023807", true}, "an empty value": {"0a022200", true},
		"a new field of the list": {"1200", false}, "a new field of a row": {"0a024a00", false}, "the field that is gone": {"0a022a00", false}, "a row that is none": {"0a01ff", false},
		"two scopes": {"0a041a001a00", false}, "two names": {"0a040a000a00", false}, "two values": {"0a0422002200", false}, "hosts as a number": {"0a023001", false}, "a row as a number": {"0801", false},
	} {
		if _, err := decodeSecrets(unhex(t, tt.in)); (err == nil) != tt.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseIsStrict(t *testing.T) {
	deep := []byte{}
	for range maxDepth {
		deep = appendMessage(nil, 9, deep) // the machine in a create reply, but deeper than any message goes
	}
	label := func(k, v string) []byte { return appendMessage(nil, 34, appendText(appendText(nil, 1, k), 2, v)) }
	many := func(n int, one []byte) []byte { return []byte(strings.Repeat(string(one), n)) }
	for name, tt := range map[string]struct {
		message string
		in      []byte
		ok      bool
	}{
		"unknown fields of all kinds":     {"GetVmResponse", unhex(t, "0a0176 c03e01 c13e0000000000000000 c23e00 c53e00000000"), true},
		"any order":                       {"GetVmResponse", unhex(t, "120161 0a0176"), true},
		"a long form of a number":         {"GetVmResponse", unhex(t, "40 8000"), true},
		"a tag that breaks off":           {"GetVmResponse", unhex(t, "80"), false},
		"field zero":                      {"GetVmResponse", unhex(t, "0001"), false},
		"a field number that is too high": {"GetVmResponse", unhex(t, "808080801001"), false},
		"a group":                         {"GetVmResponse", unhex(t, "0b0c"), false},
		"a number that breaks off":        {"GetVmResponse", unhex(t, "40 80"), false},
		"a number of eleven bytes":        {"GetVmResponse", unhex(t, "8001 8080808080808080808001"), false},
		"the largest uint32":              {"GetVmResponse", unhex(t, "40 ffffffff0f"), true},
		"above a uint32":                  {"GetVmResponse", unhex(t, "40 8080808010"), false},
		"a text that is too long":         {"GetVmResponse", unhex(t, "0a 02 76"), false},
		"eight bytes that break off":      {"GetVmResponse", unhex(t, "c13e00"), false},
		"four bytes that break off":       {"GetVmResponse", unhex(t, "c53e00"), false},
		"no UTF-8":                        {"GetVmResponse", unhex(t, "0a01ff"), false},
		"a network that is no UTF-8":      {"GetVmResponse", unhex(t, "ca0101ff"), false},
		"a flag of two":                   {"GetVmResponse", unhex(t, "d00102"), false},
		"a flag of one":                   {"GetVmResponse", unhex(t, "d00101"), true},
		"an ID that comes twice":          {"GetVmResponse", unhex(t, "0a0176 0a0176"), false},
		"an unknown field that does":      {"GetVmResponse", unhex(t, "1a0176 1a0176"), true},
		"a flag that comes twice":         {"GetVmResponse", unhex(t, "d00101 d00100"), false},
		"a source that comes twice":       {"GetVmResponse", unhex(t, "c20100 c20100"), false},
		"a spec that comes twice":         {"GetVmResponse", unhex(t, "a20200 a20200"), false},
		"an ID as a number":               {"GetVmResponse", unhex(t, "0801"), false},
		"a flag as a text":                {"GetVmResponse", unhex(t, "d20100"), false},
		"a number in eight bytes":         {"GetVmResponse", unhex(t, "410000000000000000"), false},
		"two labels":                      {"GetVmResponse", append(label("a", "b"), label("c", "d")...), true},
		"one label twice":                 {"GetVmResponse", append(label("burst.sig", "x"), label("burst.sig", "y")...), false},
		"a label with two keys":           {"GetVmResponse", appendMessage(nil, 34, unhex(t, "0a0161 0a0162")), false},
		"a label with a third part":       {"GetVmResponse", appendMessage(nil, 34, unhex(t, "0a0161 1801")), false},
		"a label without a value":         {"GetVmResponse", label("a", ""), true},
		"a label that is too long":        {"GetVmResponse", label("a", strings.Repeat("x", maxLabel+1)), false},
		"too many labels": {"GetVmResponse", func() (b []byte) {
			for i := range maxLabels + 1 {
				b = append(b, label(strings.Repeat("a", i+1), "")...)
			}
			return b
		}(), false},
		"the longest ID":             {"GetVmResponse", appendText(nil, 1, strings.Repeat("v", maxID)), true},
		"an ID above it":             {"GetVmResponse", appendText(nil, 1, strings.Repeat("v", maxID+1)), false},
		"all egress entries":         {"GetVmResponse", many(maxEgress, appendText(nil, 28, "a")), true},
		"one more":                   {"GetVmResponse", many(maxEgress+1, appendText(nil, 28, "a")), false},
		"all regions":                {"ListRegionsResponse", many(maxRegions, appendMessage(nil, 1, nil)), true},
		"one region more":            {"ListRegionsResponse", many(maxRegions+1, appendMessage(nil, 1, nil)), false},
		"all rows":                   {"ListVmsResponse", many(maxRows, appendMessage(nil, 1, nil)), true},
		"one row more":               {"ListVmsResponse", many(maxRows+1, appendMessage(nil, 1, nil)), false},
		"a new field of a list":      {"ListVmsResponse", unhex(t, "220174"), false},
		"two host keys of a list":    {"ListVmsResponse", unhex(t, "1200 1200"), false},
		"a new field of the vars":    {"VarListReply", unhex(t, "1200"), false},
		"vars as a number":           {"VarListReply", unhex(t, "0801"), false},
		"a var that is no message":   {"VarListReply", unhex(t, "0a01ff"), true}, // counted, never read
		"a word after a deletion":    {"DestroyVmResponse", unhex(t, "0801"), false},
		"an exit above an int32":     {"ExecChunk", unhex(t, "30 8080808008"), false},
		"the largest exit":           {"ExecChunk", unhex(t, "30 ffffffff07"), true},
		"an exit of 32 signed bits":  {"ExecChunk", unhex(t, "30 ffffffff0f"), false},
		"output that comes twice":    {"ExecChunk", unhex(t, "0a0161 0a0162"), false},
		"two exits":                  {"ExecChunk", unhex(t, "3000 3000"), false},
		"two entries of one file":    {"FsReadChunk", unhex(t, "0a00 0a00"), false},
		"nested deeper than allowed": {"depth", deep, false},
	} {
		decode := decoders()[tt.message]
		if tt.message == "depth" {
			var down func(b []byte, depth int) error
			down = func(b []byte, depth int) error {
				return parse(b, depth, func(f field) error { return down(f.data, f.depth+1) })
			}
			decode = func(b []byte) (any, error) { return nil, down(b, 1) }
			if _, err := decode(deep[2:]); err != nil {
				t.Errorf("one level less: %v", err)
			}
		}
		_, err := decode(tt.in)
		if _, known := errors.AsType[wireError](err); (err == nil) != tt.ok || err != nil && !known {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// FuzzParse: no input may panic, and whatever is accepted means the same to the codec that
// follows the document of the vendor.
func FuzzParse(f *testing.F) {
	v := readVendor(f)
	names := []string{
		"ListOrgsResponse", "VarListReply", "ListRegionsResponse", "GetOrgMachineDefaultsResponse", "GetOrgMachineLimitResponse", "CreateVmResponse",
		"GetVmResponse", "ListVmsResponse", "DestroyVmResponse", "ExecChunk", "FsReadChunk", "FsWriteResponse", "GetOrgProxyAuthDefaultResponse",
	}
	f.Add(uint8(6), v.encode("GetVmResponse", fullMachine()))
	f.Add(uint8(7), v.encode("ListVmsResponse", node{"vms": []node{fullMachine()}, "elsewhere": []node{{"region": "nyc", "count": 2}}}))
	f.Add(uint8(5), v.encode("CreateVmResponse", node{"vm_id": "v", "machine": fullMachine()}))
	f.Add(uint8(9), v.encode("ExecChunk", node{"data": []byte("x"), "exit_code": -1, "is_stderr": true}))
	f.Add(uint8(10), v.encode("FsReadChunk", node{"entry": node{"path": []byte("/f"), "size": 3}, "eof": true}))
	f.Add(uint8(1), v.encode("VarListReply", node{"vars": []node{{"name": "A_KEY", "kind": "secret", "scope": "unattached", "domains": []string{"a.example"}, "replace_in": []string{"headers"}}}}))
	f.Add(uint8(1), unhex(f, "0a01ff"))     // a row that is none
	f.Add(uint8(1), unhex(f, "0a033201ff")) // a host that is no UTF-8
	f.Add(uint8(2), v.encode("ListRegionsResponse", node{"regions": []node{{"id": "fra", "latitude": 1.5}}, "org_id": "o"}))
	f.Add(uint8(12), v.encode("GetOrgProxyAuthDefaultResponse", node{"enabled": true}))
	f.Add(uint8(12), unhex(f, "08010800")) // on, and then off
	f.Add(uint8(12), unhex(f, "08011001")) // and a field that nobody knows
	f.Add(uint8(12), unhex(f, "088100"))   // on, in more bytes than it needs
	f.Add(uint8(12), unhex(f, "880001"))   // the same for the number of the field
	all := decoders()
	f.Fuzz(func(t *testing.T, which uint8, b []byte) {
		message := names[int(which)%len(names)]
		var rows []secretRow
		var broken error
		if message == "VarListReply" { // before the codec, which gives up on a broken row
			rows, broken = decodeSecrets(b)
		}
		got, err := all[message](b)
		if err != nil {
			return
		}
		n, err := v.decode(message, b, false)
		if err != nil {
			return // broken in a field that burst never reads
		}
		text := func(n node, name string) string { s, _ := n[name].(string); return s }
		if message == "VarListReply" {
			if broken != nil {
				return
			}
			vars, _ := n["vars"].([]node)
			if len(vars) != len(rows) || got != len(rows) {
				t.Fatalf("%x: %+v is not %+v", b, rows, n)
			}
			for i, s := range rows {
				hosts, _ := vars[i]["domains"].([]string)
				places, _ := vars[i]["replace_in"].([]string)
				if s.name != text(vars[i], "name") || s.kind != text(vars[i], "kind") || s.scope != text(vars[i], "scope") || s.valued != (text(vars[i], "value") != "") || !slices.Equal(hosts, s.domains) || !slices.Equal(places, s.replaceIn) {
					t.Fatalf("%x: %+v is not %+v", b, s, vars[i])
				}
			}
			return
		}
		switch got := got.(type) {
		case machine:
			labels, _ := n["labels"].(map[string]string)
			if got.id != text(n, "vm_id") || got.org != text(n, "org_id") || got.payer != text(n, "billing_org_id") || got.status != text(n, "status") || len(labels) != len(got.labels) || len(labels) > 0 && !reflect.DeepEqual(labels, got.labels) || got.copied != (n["source_info"] != nil) || (got.born != nil) != (n["created_spec"] != nil) {
				t.Fatalf("%x: %+v is not %+v", b, got, n)
			}
		case rowsReply:
			rows, _ := n["vms"].([]node)
			peers, _ := n["elsewhere"].([]node)
			if len(rows) != len(got.machines) || len(peers) != len(got.elsewhere) {
				t.Fatalf("%x: %+v is not %+v", b, got, n)
			}
		case output:
			data, _ := n["data"].([]byte)
			if _, there := n["exit_code"]; string(data) != string(got.data) || there != got.hasExit {
				t.Fatalf("%x: %+v is not %+v", b, got, n)
			}
		case bool:
			_, unknown := v.decode(message, b, true)
			if on, _ := n["enabled"].(bool); on != got || unknown != nil {
				t.Fatalf("%x: %v is not %+v %v", b, got, n, unknown)
			}
		case struct{}:
			if len(b) != 0 {
				t.Fatalf("%x passed for an empty message", b)
			}
		}
	})
}
