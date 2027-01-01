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

// A null counts as missing, also where the field may be.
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

func tenantID(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' || strings.ToLower(s) != s {
		return false
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	return err == nil && len(raw) == 16 && strings.Trim(s, "0-") != ""
}

type machine struct {
	id, status, cause string
	version           int64 // -1 when the reply has none
	labels            map[string]string
	created           time.Time
	startBy           time.Time
	deleted           time.Time
	ephemeral         bool
	origin            string // what it is a copy of
	ports             int    // -1 when the reply has none
	toolbox           string
	life              lifecycle
}

type lifecycle struct {
	action string
	end    time.Time
	idle   bool
}

func (r record) machine() machine {
	m := machine{
		id: need[string](r, "id"), status: need[string](r, "status"), cause: either[string](r, "error"), version: -1,
		labels: r.labels(), created: either[time.Time](r, "created_at"), startBy: either[time.Time](r, "create_timeout_at"),
		deleted: either[time.Time](r, "deleted_at"), toolbox: either[string](r, "toolbox_proxy_url"),
		ports: -1,
	}
	if open := maybe[[]json.RawMessage](r, "port_map"); open != nil {
		m.ports = len(*open)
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
	if life, ok := r.inner("lifecycle_policy"); ok {
		idle := maybe[int64](life, "idle_expiry_seconds")
		armed := idle != nil && *idle != -1 || !either[time.Time](life, "idle_timeout_at").IsZero()
		m.life = lifecycle{action: either[string](life, "on_timeout"), end: either[time.Time](life, "timeout_at"), idle: armed}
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
