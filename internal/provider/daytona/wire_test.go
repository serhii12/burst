package daytona

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) { providertest.Main(m) }

// documented holds what each sandbox must have and burst only checks.
const documented = `"name":"n","class":"linux","cpu":1,"cores_max":1,"memory_mib":4096,"disk_mib":10240,"region_id":"us"`

const running = `{"id":"sbx_1",` + documented + `,"status":"running","version":3,"persistent":false,"spot":false,"kvm":false,"port_map":[],
"created_at":"2027-01-01T10:00:00Z","create_timeout_at":null,"labels":{"a":"b"},"toolbox_proxy_url":"https://api.daytona.com/toolbox",
"lifecycle_policy":{"on_timeout":"delete","timeout_at":"2027-01-01T11:02:00Z","idle_expiry_seconds":null,"idle_timeout_at":null,"wake_on_request":false},
"error":null,"forked_from":null,"new_field":{"x":[1]}}`

func parsed(text string) (machine, error) {
	r := read([]byte(text))
	m := r.machine()
	return m, r.err()
}

func TestAMachineIsRead(t *testing.T) {
	m, err := parsed(running)
	at := func(text string) time.Time {
		v, err := time.Parse(time.RFC3339, text)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	want := machine{
		id: "sbx_1", status: "running", version: 3, labels: map[string]string{"a": "b"}, created: instant{at: at("2027-01-01T10:00:00Z"), set: true}, ephemeral: true,
		toolbox: "https://api.daytona.com/toolbox", life: lifecycle{action: "delete", end: instant{at: at("2027-01-01T11:02:00Z"), set: true}},
	}
	if err != nil || !reflect.DeepEqual(m, want) {
		t.Errorf("%+v %v, want %+v", m, err, want)
	}
	for change, holds := range map[string]func(machine) bool{
		`"persistent":false>"persistent":true`:                                func(m machine) bool { return !m.ephemeral },
		`"persistent":false>"persistent":null`:                                func(m machine) bool { return !m.ephemeral },
		`"spot":false,>`:                                                      func(m machine) bool { return !m.ephemeral },
		`"kvm":false>"kvm":true`:                                              func(m machine) bool { return !m.ephemeral },
		`"forked_from":null>"forked_from":"sbx_0"`:                            func(m machine) bool { return m.origin == "forked_sandbox" },
		`"forked_from":null>"imported_from":{}`:                               func(m machine) bool { return m.origin == "imported_sandbox" },
		`"port_map":[]>"port_map":[{}]`:                                       func(m machine) bool { return m.ports == 1 },
		`"idle_expiry_seconds":null>"idle_expiry_seconds":-1`:                 func(m machine) bool { return !m.life.idle },
		`"idle_expiry_seconds":null>"idle_expiry_seconds":60`:                 func(m machine) bool { return m.life.idle },
		`"idle_timeout_at":null>"idle_timeout_at":"2027-01-01T10:30:00Z"`:     func(m machine) bool { return m.life.idle },
		`"idle_timeout_at":null>"idle_timeout_at":"0001-01-01T00:00:00Z"`:     func(m machine) bool { return m.life.idle },
		`"idle_timeout_at":null,>`:                                            func(m machine) bool { return m.life.idle },
		`"idle_expiry_seconds":null,>`:                                        func(m machine) bool { return m.life.idle },
		`"version":3,>`:                                                       func(m machine) bool { return m.version == -1 },
		`"labels":{"a":"b"}>"labels":null`:                                    func(m machine) bool { return m.labels == nil },
		`"labels":{"a":"b"}>"labels":{"Env":"1","env":"2"}`:                   func(m machine) bool { return len(m.labels) == 2 },
		`"create_timeout_at":null>"create_timeout_at":"2027-01-01T10:02:00Z"`: func(m machine) bool { return m.startBy.set },
	} {
		old, now, _ := strings.Cut(change, ">")
		if m, err := parsed(strings.Replace(running, old, now, 1)); err != nil || !holds(m) {
			t.Errorf("%s: %+v %v", change, m, err)
		}
	}
}

func refused(t *testing.T, changes ...string) {
	t.Helper()
	for _, change := range changes {
		old, now, _ := strings.Cut(change, ">")
		if !strings.Contains(running, old) {
			t.Fatalf("%q is not in the reply", old)
		}
		if m, err := parsed(strings.Replace(running, old, now, 1)); err == nil || strings.Contains(err.Error(), "sbx_1") {
			t.Errorf("%s: %+v %v", change, m, err)
		}
	}
}

// TestCaseVariantKeyIsRefused: encoding/json would take each of these for the real field.
func TestCaseVariantKeyIsRefused(t *testing.T) {
	refused(t, `"id">"ID"`, `"status">"Status"`, `"status">"ſtatus"`, `"version">"VERSION"`, `"forked_from":null>"Forked_From":"sbx_0"`, `"persistent">"Persistent"`, `"timeout_at">"Timeout_At"`, `"labels">"Labels"`)
}

func TestBadUTF8IsRefused(t *testing.T) {
	refused(t, "sbx_1>sbx_\xff", "\"a\":\"b\">\"a\":\"\xc3\"", "\"new_field\">\"\xfe\"")
}

func TestLoneSurrogateIsRefused(t *testing.T) {
	refused(t, `"a":"b">"a":"\ud83d"`, `"a":"b">"a":"\ude00"`, `"a":"b">"a":"\ud83dx"`, `"a":"b">"a":"\ud83d\ud83d"`, `"a":"b">"a":"\uDE00\uD83D"`, `"a":"b">"\ud83d":"b"`)
	for _, text := range []string{`\ud83d\ude00`, `\\ud83d`, `\u00e9`, `\"\\\ud83d\ude00\\`, `\uD83D\uDE00`} {
		if _, err := parsed(strings.Replace(running, `"b"`, `"`+text+`"`, 1)); err != nil {
			t.Errorf("%s is a whole text: %v", text, err)
		}
	}
}

func TestNullIsNotMissing(t *testing.T) {
	refused(t, `"id":"sbx_1">"id":null`, `"status":"running">"status":null`, `"labels":{"a":"b"}>"labels":{"a":null}`)
	page := read([]byte(`{"ports":[],"none":null,"some":["a",null],"rows":[null]}`))
	if got := page.texts("ports"); got == nil || len(got) != 0 || page.err() != nil {
		t.Errorf("an empty list: %v %v", got, page.err())
	}
	for about, take := range map[string]func(record){
		"a null for a list":        func(r record) { need[[]int64](r, "none") },
		"a missing list":           func(r record) { need[[]int64](r, "gone") },
		"a null in a list":         func(r record) { r.texts("some") },
		"a null for a row":         func(r record) { r.rows("rows") },
		"a null for the whole":     func(r record) { *r.flaw = *read([]byte(`null`)).flaw },
		"a list for the whole":     func(r record) { *r.flaw = *read([]byte(`[]`)).flaw },
		"a text that is no number": func(r record) { need[int64](r, "ports") },
	} {
		r := record{fields: page.fields, flaw: new(wireError)}
		if take(r); r.err() == nil {
			t.Errorf("%s passes", about)
		}
	}
}

func TestWrongTypesAreRefused(t *testing.T) {
	refused(t, `"sbx_1">1`, `"version":3>"version":"3"`, `"version":3>"version":3.5`, `"version":3>"version":-1`, `"version":3>"version":1e99`, `"persistent":false>"persistent":"false"`,
		`"port_map":[]>"port_map":{}`, `"labels":{"a":"b"}>"labels":{"a":1}`, `"labels":{"a":"b"}>"labels":["a"]`, `"2027-01-01T11:02:00Z">"tomorrow"`, `"2027-01-01T10:00:00Z">1767261600`,
		`"status":"running">"status":""`, `"lifecycle_policy":{>"lifecycle_policy":[{`)
}

// TestOnlyRealDatesAreRead: package time takes most of the bad ones for RFC 3339.
func TestOnlyRealDatesAreRead(t *testing.T) {
	for text, good := range map[string]bool{
		"2027-01-01T10:00:00Z": true, "2027-01-01T10:00:00.5Z": true, "2027-01-01T10:00:00.123456789Z": true, "2027-01-01T10:00:00+23:59": true, "2027-01-01T10:00:00.25-00:00": true, "0001-01-01T00:00:00Z": true,
		"2027-01-01T1:00:00Z": false, "2027-01-01T10:00:00+24:00": false, "2027-01-01T10:00:00,123Z": false, "2027-01-01T10:00:00+10:60": false, "2027-01-01T10:00:00+1:00": false, "2027-01-01T10:00:00+0100": false,
		"2027-01-01t10:00:00Z": false, "2027-01-01T10:00:00z": false, "2027-01-01 10:00:00Z": false, "2027-01-01T10:00:00": false, "2027-01-01T10:00:00.Z": false, "2027-01-01T10:00:00.5": false, "2027-01-01T10:00:00ZZ": false,
		"2027-02-30T10:00:00Z": false, "2027-13-01T10:00:00Z": false, "2027-01-01T24:00:00Z": false, "2027-01-01T10:00:60Z": false, "2027-01-01": false, " 2027-01-01T10:00:00Z": false, "2027-01-01T10:00:00Z\\n": false, "": false,
	} {
		for _, field := range []string{`"created_at":"2027-01-01T10:00:00Z"`, `"create_timeout_at":null`, `"timeout_at":"2027-01-01T11:02:00Z"`, `"idle_timeout_at":null`, `"new_field":`} {
			name, _, _ := strings.Cut(field, ":")
			now := name + `:"` + text + `"`
			if name == `"new_field"` {
				now = `"deleted_at":"` + text + `","new_field":`
			}
			if _, err := parsed(strings.Replace(running, field, now, 1)); (err == nil) != good {
				t.Errorf("%s: %v", now, err)
			}
		}
	}
}

func TestOnlyRealDaysAreRead(t *testing.T) {
	for day, good := range map[string]bool{
		`"2026-02-28"`: true, `"2028-02-29"`: true, `"0001-01-01"`: true, `null`: true,
		`"2026-02-31"`: false, `"2026-02-29"`: false, `"2026-13-01"`: false, `"2026-00-10"`: false, `"2026-01-00"`: false, `"2026-2-01"`: false, `"2026-02-1"`: false, `"26-02-01"`: false, `"2026/02/01"`: false, `"20260201"`: false,
		`"2026-02-01 "`: false, `" 2026-02-01"`: false, `"2026-02-01Z"`: false, `"2026-02-01T00:00:00Z"`: false, `"+026-02-01"`: false, `""`: false, `20260201`: false, `["2026-02-01"]`: false, `false`: false,
	} {
		r := read([]byte(`{"day":` + day + `}`))
		if r.date("day"); (r.err() == nil) != good {
			t.Errorf("%s: %v", day, r.err())
		}
	}
}

// TestOddPortsAreMarked: the owner stays readable, and the caller refuses the record.
func TestOddPortsAreMarked(t *testing.T) {
	const port = `{"vm_port":1,"host_port":65535,"proto":"udp"}`
	for ports, odd := range map[string]bool{
		port: false, port + `,{"vm_port":22,"host_port":22,"proto":"tcp","new":1}`: false,
		`{}`: true, port + `,{}`: true, `{},` + port: true, `{"host_port":1,"proto":"tcp"}`: true, `{"vm_port":1,"proto":"tcp"}`: true, `{"vm_port":1,"host_port":1}`: true,
		`{"vm_port":0,"host_port":1,"proto":"tcp"}`: true, `{"vm_port":1,"host_port":65536,"proto":"tcp"}`: true, `{"vm_port":-1,"host_port":1,"proto":"tcp"}`: true, `{"vm_port":1.5,"host_port":1,"proto":"tcp"}`: true,
		`{"vm_port":"1","host_port":1,"proto":"tcp"}`: true, `{"vm_port":null,"host_port":1,"proto":"tcp"}`: true, `{"vm_port":1,"host_port":1,"proto":"TCP"}`: true, `{"vm_port":1,"host_port":1,"proto":null}`: true, `{"VM_Port":1,"host_port":1,"proto":"tcp"}`: true,
	} {
		m, err := parsed(strings.Replace(running, `"port_map":[]`, `"port_map":[`+ports+`]`, 1))
		if err != nil || m.odd() != odd || m.ports == 0 || m.labels["a"] != "b" {
			t.Errorf("%s: %+v %v", ports, m, err)
		}
	}
}

func TestEachDocumentedFieldIsWanted(t *testing.T) {
	refused(t, `"name":"n",>`, `"class":"linux",>`, `"cpu":1,>`, `"cores_max":1,>`, `"memory_mib":4096,>`, `"disk_mib":10240,>`, `,"region_id":"us">`, `"port_map":[],>`, `,"wake_on_request":false>`,
		`"name":"n">"name":null`, `"class":"linux">"class":1`, `"class":"linux">"class":"toaster"`, `"cpu":1>"cpu":"1"`, `"cores_max":1>"cores_max":null`, `"memory_mib":4096>"memory_mib":40960000000`, `"disk_mib":10240>"disk_mib":1.5`,
		`"region_id":"us">"region_id":["us"]`, `"port_map":[]>"port_map":null`, `"port_map":[]>"port_map":[null]`, `"wake_on_request":false>"wake_on_request":null`, `"wake_on_request":false>"wake_on_request":"no"`, `"idle_expiry_seconds":null>"idle_expiry_seconds":"-1"`)
	if _, err := parsed(strings.Replace(running, `"cpu":1`, `"cpu":0.5`, 1)); err != nil {
		t.Errorf("half a core: %v", err)
	}
}

func TestIDs(t *testing.T) {
	for id, good := range map[string]bool{
		"sbx_7fJk2mQpXv9dLc3RtY": true, "sbx_1-us": true, "a": true, "a.b": true, "gpu1": true, strings.Repeat("a", 128): true,
		"": false, "a/b": false, `a\b`: false, "a%2fb": false, "..": false, "a..b": false, ".a": false, "a b": false, "a\n": false, "a?b": false, "a#b": false, "ä": false, strings.Repeat("a", 129): false,
		"search": false, "Search": false, "batch-wait": false, "from-snapshot": false, "gpu": false, "macos": false, "windows": false,
	} {
		if sandboxID(id) != good {
			t.Errorf("sandbox %q: %v", id, !good)
		}
	}
	for id, good := range map[string]bool{
		providertest.ProjectID: true, "0b6c5c43-7a52-4c1f-9a42-3f0c3d7f2a11": true, "": false, "00000000-0000-0000-0000-000000000000": false, "0B6C5C43-7a52-4c1f-9a42-3f0c3d7f2a11": false,
		"0b6c5c437a524c1f9a423f0c3d7f2a11": false, "0b6c5c43-7a52-4c1f-9a42-3f0c3d7f2a1g": false, "0b6c5c43-7a524-c1f-9a42-3f0c3d7f2a11": false, "0b6c5c43-7a52-4c1f-9a42-3f0c3d7f2a1-": false,
	} {
		if tenantID(id) != good {
			t.Errorf("tenant %q: %v", id, !good)
		}
	}
}

// FuzzReadSandbox compares the reader with a plain decoder. It may refuse more, but what it takes must
// mean the same to both.
func FuzzReadSandbox(f *testing.F) {
	for _, seed := range []string{running, `{}`, `null`, `{"id":"a","ID":"b","status":"deleted"}`, `{"id":"\ud83d","status":"x"}`, sandboxJSON("a", "deleted", `,"deleted_at":"2027-01-01T10:00:00.5+01:00"`), sandboxJSON("a", "deleted", `,"deleted_at":"2027-01-01T1:00:00Z"`)} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		r := read(raw)
		m := r.machine()
		if r.err() != nil || httpx.Unambiguous(raw) != nil {
			return
		}
		var plain struct {
			ID       string            `json:"id"`
			Status   string            `json:"status"`
			Version  *int64            `json:"version"`
			Labels   map[string]string `json:"labels"`
			Deleted  *time.Time        `json:"deleted_at"`
			Forked   *string           `json:"forked_from"`
			Imported json.RawMessage   `json:"imported_from"`
		}
		if err := json.Unmarshal(raw, &plain); err != nil {
			t.Fatalf("%q is no sandbox to encoding/json: %v", raw, err)
		}
		forked := plain.Forked != nil && *plain.Forked != "" || plain.Imported != nil && string(plain.Imported) != "null"
		switch {
		case m.id != plain.ID || m.status != plain.Status || m.status == "", len(m.labels) != len(plain.Labels),
			(plain.Version == nil) != (m.version == -1), plain.Version != nil && *plain.Version != m.version,
			plain.Deleted != nil && !plain.Deleted.Equal(m.deleted.at), (plain.Deleted != nil) != m.deleted.set, forked != (m.origin != ""):
			t.Errorf("%q: %+v, but %+v", raw, m, plain)
		}
		for k, v := range m.labels {
			if plain.Labels[k] != v || strings.ContainsRune(v, '\uFFFD') && !slices.Contains([]rune(string(raw)), '\uFFFD') && !strings.Contains(strings.ToLower(string(raw)), `\ufffd`) {
				t.Errorf("%q: label %q = %q", raw, k, v)
			}
		}
	})
}
