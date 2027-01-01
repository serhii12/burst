package daytona

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

type wireError string

func (e wireError) Error() string { return string(e) }

const (
	errEncoding = wireError("the reply holds broken text")
	errFields   = wireError("a field of the reply is missing, or it is not what the document says")
)

// A record gives out fields by their exact names. encoding/json alone takes "ID" for "id", a null
// for an empty value, and half a character for a whole one.
type record struct {
	fields map[string]json.RawMessage
	flaw   *wireError
}

func read(raw []byte) record {
	r := record{flaw: new(wireError)}
	switch {
	case !utf8.Valid(raw) || !paired(raw):
		*r.flaw = errEncoding
	case json.Unmarshal(raw, &r.fields) != nil || r.fields == nil:
		*r.flaw = errFields
	}
	return r
}

func (r record) err() error {
	if *r.flaw == "" {
		return nil
	}
	return *r.flaw
}

// apart keeps a flaw of one field from spoiling the rest, which still says whose sandbox it is.
func (r record) apart() record { return record{fields: r.fields, flaw: new(wireError)} }

func (r record) refuse() {
	if *r.flaw == "" {
		*r.flaw = errFields
	}
}

func (r record) at(name string) json.RawMessage {
	if raw, ok := r.fields[name]; ok {
		return raw
	}
	for other := range r.fields {
		if strings.EqualFold(other, name) {
			r.refuse()
		}
	}
	return nil
}

// A cloud can leave a field out, send a null or send a value, and has takes the last two.
func (r record) has(name string) bool { return r.at(name) != nil }

func (r record) null(name string) bool { return string(r.at(name)) == "null" }

func (r record) present(names ...string) {
	for _, name := range names {
		if !r.has(name) {
			r.refuse()
		}
	}
}

// filled is for fields that burst reads only to see that the reply is the documented one.
func filled[T any](r record, names ...string) {
	for _, name := range names {
		need[T](r, name)
	}
}

// For maybe and either a null counts as missing.
func maybe[T any](r record, name string) *T {
	raw := r.at(name)
	if raw == nil {
		return nil
	}
	var v *T
	if json.Unmarshal(raw, &v) != nil {
		r.refuse()
		return nil
	}
	return v
}

func need[T any](r record, name string) (v T) {
	if got := maybe[T](r, name); got != nil {
		return *got
	}
	r.refuse()
	return v
}

func either[T any](r record, name string) (v T) {
	if got := maybe[T](r, name); got != nil {
		return *got
	}
	return v
}

// An instant keeps a date apart from none, because the first second of the year 1 is a date too.
type instant struct {
	at  time.Time
	set bool
}

func (r record) when(name string) instant {
	text := maybe[string](r, name)
	if text == nil {
		return instant{}
	}
	at, ok := rfc3339(*text)
	if !ok {
		r.refuse()
		return instant{}
	}
	return instant{at: at, set: true}
}

// date wants a day of the calendar, such as 2027-01-31.
func (r record) date(name string) {
	day := maybe[string](r, name)
	if day == nil {
		return
	}
	if _, ok := rfc3339(*day + "T00:00:00Z"); !ok || len(*day) != len(time.DateOnly) {
		r.refuse()
	}
}

func (r record) whenever(name string) instant {
	at := r.when(name)
	if !at.set {
		r.refuse()
	}
	return at
}

// Package time takes "T1:00:00Z", "00,5Z" and "+24:00" for RFC 3339, also in JSON.
func rfc3339(s string) (time.Time, bool) {
	const day = "0000-00-00T00:00:00"
	digit := func(c byte) bool { return c >= '0' && c <= '9' }
	like := func(s, form string) bool {
		for i := range len(form) {
			if form[i] == '0' && !digit(s[i]) || form[i] != '0' && form[i] != s[i] {
				return false
			}
		}
		return true
	}
	if len(s) <= len(day) || !like(s, day) {
		return time.Time{}, false
	}
	zone := s[len(day):]
	if zone[0] == '.' {
		rest := strings.TrimLeft(zone[1:], "0123456789")
		if len(rest) == len(zone)-1 {
			return time.Time{}, false
		}
		zone = rest
	}
	if zone != "Z" && (len(zone) != 6 || !like(zone, "+00:00") && !like(zone, "-00:00") || zone[1:3] > "23" || zone[4:] > "59") {
		return time.Time{}, false
	}
	at, err := time.Parse(time.RFC3339, s)
	return at, err == nil
}

func (r record) inner(name string) (record, bool) {
	fields := maybe[map[string]json.RawMessage](r, name)
	if fields == nil {
		return record{flaw: r.flaw}, false
	}
	return record{fields: *fields, flaw: r.flaw}, true
}

func (r record) rows(name string) []record {
	var out []record
	for _, fields := range need[[]map[string]json.RawMessage](r, name) {
		if fields == nil {
			r.refuse()
		}
		out = append(out, record{fields: fields, flaw: r.flaw})
	}
	return out
}

func (r record) texts(name string) []string {
	out := []string{}
	for _, text := range either[[]*string](r, name) {
		if text == nil {
			r.refuse()
			return nil
		}
		out = append(out, *text)
	}
	return out
}

func (r record) labels() map[string]string {
	values := maybe[map[string]*string](r, "labels")
	if values == nil {
		return nil
	}
	out := map[string]string{}
	for k, v := range *values {
		if v == nil {
			r.refuse()
			return nil
		}
		out[k] = *v
	}
	return out
}

// paired wants both halves of each escaped character in a text that is valid JSON.
func paired(raw []byte) bool {
	half := func(at int) rune {
		if at+6 > len(raw) || raw[at] != '\\' || raw[at+1] != 'u' {
			return -1
		}
		var b [2]byte
		if _, err := hex.Decode(b[:], raw[at+2:at+6]); err != nil {
			return -1
		}
		return rune(b[0])<<8 | rune(b[1])
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		if r := half(i); utf16.IsSurrogate(r) {
			if utf16.DecodeRune(r, half(i+6)) == unicode.ReplacementChar {
				return false
			}
			i += 6
		}
		i++
	}
	return true
}

func plainID(s string) bool {
	if s == "" || len(s) > 128 || s[0] == '.' || strings.Contains(s, "..") {
		return false
	}
	return !strings.ContainsFunc(s, func(c rune) bool {
		return (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' && c != '.'
	})
}

// The other names are routes next to the one of a sandbox.
func sandboxID(s string) bool {
	switch strings.ToLower(s) {
	case "search", "batch-wait", "from-snapshot", "gpu", "macos", "windows":
		return false
	}
	return plainID(s)
}

func uuid(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return false
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	return err == nil && len(raw) == 16
}

func tenantID(s string) bool {
	return uuid(s) && strings.ToLower(s) == s && strings.Trim(s, "0-") != ""
}

type machine struct {
	id, status, cause string
	version           int64 // -1 when the reply has none
	labels            map[string]string
	created           instant
	startBy           instant
	undated           bool // the deadline of its create is there, but it is no date
	deleted           instant
	ephemeral         bool
	origin            string // what it is a copy of
	ports             int
	oddPorts          bool // one of them is not what the document says
	toolbox           string
	life              lifecycle
}

type lifecycle struct {
	action string
	end    instant
	idle   bool // also when the reply doesn't say that no idle timer runs
}

func (r record) lifecycle(name string) lifecycle {
	life, ok := r.inner(name)
	if !ok {
		return lifecycle{}
	}
	filled[bool](life, "wake_on_request")
	life.when("idle_timeout_at")
	idle := maybe[int32](life, "idle_expiry_seconds")
	off := life.null("idle_timeout_at") && (life.null("idle_expiry_seconds") || idle != nil && *idle == -1)
	return lifecycle{action: either[string](life, "on_timeout"), end: life.when("timeout_at"), idle: !off}
}

// odd is a flaw that Inspect reports next to the owner. Nobody else may trust such a record.
func (m machine) odd() bool { return m.undated || m.oddPorts }

func (m machine) queued() bool {
	switch m.status {
	case "queued", "pending", "assigned", "booting":
		return true
	}
	return false
}

func (r record) ports() (n int, odd bool) {
	rows := r.rows("port_map")
	for _, row := range rows {
		p := row.apart()
		for _, side := range []string{"vm_port", "host_port"} {
			if port := need[int32](p, side); port < 1 || port > 65535 {
				p.refuse()
			}
		}
		if proto := need[string](p, "proto"); proto != "tcp" && proto != "udp" {
			p.refuse()
		}
		odd = odd || p.err() != nil
	}
	return len(rows), odd
}

func (r record) machine() machine {
	start := r.apart()
	m := machine{
		id: need[string](r, "id"), status: need[string](r, "status"), cause: either[string](r, "error"), version: -1,
		labels: r.labels(), created: r.when("created_at"), startBy: start.when("create_timeout_at"), deleted: r.when("deleted_at"),
		toolbox: either[string](r, "toolbox_proxy_url"), life: r.lifecycle("lifecycle_policy"),
	}
	m.ports, m.oddPorts = r.ports()
	if m.undated = start.err() != nil; m.undated && !m.queued() {
		r.refuse()
	}
	filled[string](r, "name", "region_id")
	filled[float64](r, "cpu", "cores_max")
	filled[int32](r, "memory_mib", "disk_mib")
	switch need[string](r, "class") {
	case "linux", "windows", "gpu", "macos":
	default:
		r.refuse()
	}
	if m.status == "" {
		r.refuse()
	}
	if v := maybe[int64](r, "version"); v != nil {
		if m.version = *v; *v < 0 {
			r.refuse()
		}
	}
	persistent, spot := maybe[bool](r, "persistent"), maybe[bool](r, "spot")
	m.ephemeral = persistent != nil && !*persistent && spot != nil && !*spot && !either[bool](r, "kvm")
	if either[string](r, "forked_from") != "" {
		m.origin = "forked_sandbox"
	} else if _, ok := r.inner("imported_from"); ok {
		m.origin = "imported_sandbox"
	}
	return m
}

// No request has an omitempty on what closes the sandbox, because the cloud reads a missing field as
// its default.
type createRequest struct {
	Name           string            `json:"name"`
	IdempotencyKey string            `json:"idempotency_key"`
	Labels         map[string]string `json:"labels"`
	Image          string            `json:"image"`
	Region         string            `json:"region_id,omitempty"`
	User           string            `json:"user"`
	CPU            int               `json:"cpu"`
	MaxCPU         int               `json:"cores_max"`
	Memory         int               `json:"memory_mib"`
	MaxMemory      int               `json:"memory_max_mib"`
	Disk           int               `json:"disk_mib"`
	MaxDisk        int               `json:"disk_max_mib"`
	Persistent     bool              `json:"persistent"`
	Spot           bool              `json:"spot"`
	KVM            bool              `json:"kvm"`
	CreateTimeout  int64             `json:"create_timeout_seconds"`
	Wait           int64             `json:"wait_seconds"`
	Lifecycle      lifecycleRequest  `json:"lifecycle_policy"`
	Network        rules             `json:"network_policy"`
}

type lifecycleRequest struct {
	Timeout int64  `json:"timeout_seconds"`
	Action  string `json:"on_timeout"`
	Idle    int64  `json:"idle_expiry_seconds"`
	Wake    bool   `json:"wake_on_request"`
}

// A null list of domains means that names are not filtered, and an empty one that none is allowed.
type rules struct {
	BlockAll    bool     `json:"block_all"`
	Domains     []string `json:"allow_domains"`
	CIDRs       []string `json:"allow_cidrs"`
	Passthrough []string `json:"passthrough_domains"`
}

type mintRequest struct {
	Operations []string `json:"operations"`
	Ports      []int    `json:"ports"`
	TTL        int64    `json:"ttl_seconds"`
}

type processRequest struct {
	Argv    []string `json:"argv"`
	Timeout int64    `json:"timeoutMs"`
	Tag     string   `json:"tag"`
}
