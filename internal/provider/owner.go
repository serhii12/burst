package provider

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"strconv"
	"strings"
	"time"
)

// Label keys of every sandbox. They are written in the create request, so no
// sandbox exists without them.
const (
	LabelVersion = "burst.v"
	LabelPool    = "burst.pool"
	LabelLease   = "burst.lease"
	LabelExpires = "burst.exp"
	LabelKeyID   = "burst.kid"
	LabelSig     = "burst.sig"

	labelSchema = "1"
)

// Owner says which pool and lease a sandbox belongs to, and proves it.
type Owner struct {
	Provider  string
	AccountID string
	Pool      string    // "p" and 16 lowercase hex digits
	Lease     string    // "l" and 20 lowercase hex digits
	Expires   time.Time // UTC, whole seconds
	KeyID     string
	Sig       string // unpadded base64url HMAC-SHA256
}

// Name is the sandbox name. It holds no host, user, repo or path.
func (o Owner) Name() string { return "b-" + o.Lease }

// NewPoolID returns a fresh pool ID.
func NewPoolID() string { return "p" + randomHex(8) }

// NewLeaseID returns a fresh lease ID.
func NewLeaseID() string { return "l" + randomHex(10) }

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b) // never fails since Go 1.24
	return hex.EncodeToString(b)
}

// ValidPool reports whether s has the form of a pool ID.
func ValidPool(s string) bool { return validID(s, 'p', 16) }

// ValidLease reports whether s has the form of a lease ID.
func ValidLease(s string) bool { return validID(s, 'l', 20) }

func validID(s string, prefix byte, digits int) bool {
	if len(s) != digits+1 || s[0] != prefix {
		return false
	}
	for _, c := range []byte(s[1:]) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func validKeyID(s string) bool {
	if len(s) < 1 || len(s) > 16 {
		return false
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// Labels returns the six ownership labels of o.
func (o Owner) Labels() map[string]string {
	return map[string]string{
		LabelVersion: labelSchema,
		LabelPool:    o.Pool,
		LabelLease:   o.Lease,
		LabelExpires: strconv.FormatInt(o.Expires.Unix(), 10),
		LabelKeyID:   o.KeyID,
		LabelSig:     o.Sig,
	}
}

// OwnerFromLabels reads the labels that a provider returned. It gives the zero
// Owner when any label is missing or malformed. It does not check the proof.
func OwnerFromLabels(k AccountKey, labels map[string]string) Owner {
	raw := labels[LabelExpires]
	exp, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || exp <= 0 || strconv.FormatInt(exp, 10) != raw {
		return Owner{}
	}
	o := Owner{
		Provider: k.Provider, AccountID: k.AccountID,
		Pool: labels[LabelPool], Lease: labels[LabelLease],
		Expires: time.Unix(exp, 0).UTC(),
		KeyID:   labels[LabelKeyID], Sig: labels[LabelSig],
	}
	if labels[LabelVersion] != labelSchema || !ValidPool(o.Pool) || !ValidLease(o.Lease) ||
		!validKeyID(o.KeyID) || len(o.Sig) != 43 {
		return Owner{}
	}
	return o
}

// Keyring signs with the active key and verifies with every known key, so a
// rotation doesn't orphan running sandboxes.
type Keyring struct {
	active string
	keys   map[string][]byte
}

// NewKeyring builds a Keyring. Each key needs at least 32 bytes.
func NewKeyring(active string, keys map[string][]byte) (*Keyring, error) {
	if _, ok := keys[active]; !ok {
		return nil, fmt.Errorf("reap key %q is active but not listed", active)
	}
	for id, key := range keys {
		if !validKeyID(id) {
			return nil, fmt.Errorf("reap key ID %q: want 1 to 16 of a-z 0-9 _ -", id)
		}
		if len(key) < 32 {
			return nil, fmt.Errorf("reap key %q is shorter than 32 bytes", id)
		}
	}
	return &Keyring{active: active, keys: maps.Clone(keys)}, nil
}

// Sign returns o with a key ID and a proof. The expiry is cut to whole seconds.
func (k *Keyring) Sign(o Owner) (Owner, error) {
	o.Expires = o.Expires.UTC().Truncate(time.Second)
	if o.Provider == "" || o.AccountID == "" || !ValidPool(o.Pool) || !ValidLease(o.Lease) || o.Expires.Unix() <= 0 {
		return Owner{}, errors.New("sign owner: incomplete owner")
	}
	o.KeyID = k.active
	o.Sig = proof(k.keys[k.active], o)
	return o, nil
}

// Verify checks the proof of o.
func (k *Keyring) Verify(o Owner) error {
	key, ok := k.keys[o.KeyID]
	if !ok {
		return fmt.Errorf("unknown reap key %q", SafeCode(o.KeyID))
	}
	if !hmac.Equal([]byte(proof(key, o)), []byte(o.Sig)) {
		return errors.New("owner proof does not match")
	}
	return nil
}

func proof(key []byte, o Owner) string {
	m := hmac.New(sha256.New, key)
	for _, part := range []string{"burst-v1", o.Provider, o.AccountID, o.Pool, o.Lease, strconv.FormatInt(o.Expires.Unix(), 10)} {
		fmt.Fprintf(m, "%d:%s", len(part), part)
	}
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// Find scans the pool once for one lease. A second match is an error, also one that is
// gone, because a copied sandbox must never be adopted or deleted by guess.
func Find(ctx context.Context, p Provider, pool, lease string) (Sandbox, bool, error) {
	var hit Sandbox
	n, gone := 0, 0
	for sb, err := range p.List(ctx, pool) {
		switch {
		case err != nil:
			return Sandbox{}, false, err
		case sb.RawLabels[LabelLease] != lease:
		case sb.Phase == PhaseGone:
			gone++
		default:
			hit = sb
			n++
		}
	}
	if n > 1 || n == 1 && gone > 0 {
		return Sandbox{}, false, fmt.Errorf("lease %s has %d sandboxes", lease, n+gone)
	}
	return hit, n == 1, nil
}

// JailPath accepts p only when it is a clean absolute path strictly inside
// workDir. Adapters call it before any request.
func JailPath(workDir, p string) error {
	if workDir == "" || workDir == "/" || !path.IsAbs(workDir) || path.Clean(workDir) != workDir {
		return fmt.Errorf("work dir %q is not a clean absolute path", workDir)
	}
	if path.Clean(p) != p || !strings.HasPrefix(p, workDir+"/") || strings.ContainsAny(p, "\x00\n\r") {
		return fmt.Errorf("path %q is not inside %s", p, workDir)
	}
	return nil
}

// CheckCommand validates cmd before an Adapter sends it. limit is the largest
// script that the cloud accepts.
func CheckCommand(cmd Command, limit int) error {
	if len(cmd.CallID) < 1 || len(cmd.CallID) > 64 {
		return errors.New("call ID: want 1 to 64 characters")
	}
	for _, c := range []byte(cmd.CallID) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') && c != '-' {
			return errors.New("call ID: want only a-z 0-9 -")
		}
	}
	if cmd.Script == "" || len(cmd.Script) > min(limit, MaxCommandBytes) {
		return fmt.Errorf("script has %d bytes, want 1 to %d", len(cmd.Script), min(limit, MaxCommandBytes))
	}
	if strings.IndexByte(cmd.Script, 0) >= 0 {
		return errors.New("script holds a NUL byte")
	}
	if cmd.Timeout < time.Second || cmd.Timeout > MaxExecTimeout {
		return fmt.Errorf("timeout %s: want 1s to %s", cmd.Timeout, MaxExecTimeout)
	}
	return nil
}

// Tail keeps the last MaxStderr bytes of b.
func Tail(b []byte) []byte {
	if len(b) > MaxStderr {
		return b[len(b)-MaxStderr:]
	}
	return b
}

// CeilSeconds rounds d up to whole seconds within [lo, hi].
func CeilSeconds(d time.Duration, lo, hi int64) int64 {
	return min(max(int64((d+time.Second-1)/time.Second), lo), hi)
}
