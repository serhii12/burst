package lease

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// Receipt is a deletion that has begun. It is on the disk before the request leaves, until the
// sandbox is gone. If the labels of a sandbox change, each lease has a receipt of its own.
type Receipt struct {
	Account  provider.AccountKey `json:"account"`
	RemoteID string              `json:"remote_id"`
	DeleteOp string              `json:"delete_op,omitempty"` // empty while no request is known to run
	Lease    string              `json:"lease,omitempty"`
	Asked    time.Time           `json:"asked"`           // of the last request
	Looked   time.Time           `json:"looked,omitzero"` // of the last question about a hidden sandbox
}

// Ref returns the handle that asks about the deletion.
func (r Receipt) Ref() provider.Ref { return provider.Ref{ID: r.RemoteID, DeleteOp: r.DeleteOp} }

func (s *Store) receiptDir() string { return filepath.Join(s.dir, "deletions") }

// receiptFile names one file per sandbox, so a new request replaces the old one. The
// name also seals the fields that say which sandbox it is.
func (s *Store) receiptFile(r Receipt) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q %q", r.Account.Provider, r.Account.AccountID, r.RemoteID))
	return filepath.Join(s.receiptDir(), hex.EncodeToString(sum[:16])+".json")
}

// rivalFile is where r goes while another lease has the first file. Its name seals the lease too.
func (s *Store) rivalFile(r Receipt) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q %q %q", r.Account.Provider, r.Account.AccountID, r.RemoteID, r.Lease))
	return filepath.Join(s.receiptDir(), hex.EncodeToString(sum[:16])+".json")
}

// mine reports whether the first file of the sandbox is free for r, or already its own. One
// that nobody can read may be the word of another lease.
func (s *Store) mine(r Receipt) (bool, error) {
	old, err := s.readReceipt(s.receiptFile(r))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return true, nil
	case err != nil:
		return false, err
	}
	return old.Lease == r.Lease || old.Lease == "", nil
}

// KeepReceipt stores r in place of the last one for its sandbox and its lease. It survives a
// crash and a power cut.
func (s *Store) KeepReceipt(r Receipt) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encode receipt: %w", err)
	}
	file := s.rivalFile(r)
	if !s.disk.Exists(file) {
		if mine, _ := s.mine(r); mine {
			file = s.receiptFile(r)
		}
	}
	return s.disk.WriteAtomic(file, append(raw, '\n'), 0o600, true)
}

// DropReceipt removes the receipt of a sandbox that is surely gone. The one of another lease
// for the same sandbox stays.
func (s *Store) DropReceipt(r Receipt) error {
	mine, err := s.mine(r)
	if mine {
		err = s.disk.RemoveAll(s.receiptFile(r))
	}
	return errors.Join(err, s.disk.RemoveAll(s.rivalFile(r)))
}

func (s *Store) readReceipt(file string) (Receipt, error) {
	var r Receipt
	raw, err := s.disk.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(raw, &r)
	}
	if err == nil && (r.RemoteID == "" || s.receiptFile(r) != file && s.rivalFile(r) != file) {
		err = errors.New("its name doesn't belong to the sandbox in it")
	}
	return r, err
}

// Owes reports whether a deletion is open for a sandbox of the lease. With an error,
// a damaged receipt may be the one.
func (s *Store) Owes(id string) (bool, error) {
	open, err := s.Receipts()
	return slices.ContainsFunc(open, func(r Receipt) bool { return r.Lease == id }), err
}

// Receipts returns the open deletions, oldest first. Any other file is an error next
// to them, because it may be a damaged one. Only a leading dot marks unfinished work.
func (s *Store) Receipts() ([]Receipt, error) {
	entries, err := s.disk.Entries(s.receiptDir())
	if err != nil {
		return nil, fmt.Errorf("list receipts: %w", err)
	}
	var out []Receipt
	var errs []error
	for _, e := range entries {
		if e.Dir || strings.HasPrefix(e.Name, ".") {
			continue
		}
		file := filepath.Join(s.receiptDir(), e.Name)
		r, err := s.readReceipt(file)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("receipt %s is damaged: %w", file, err))
			continue
		}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b Receipt) int {
		return cmp.Or(a.Asked.Compare(b.Asked), a.Looked.Compare(b.Looked))
	})
	return merged(out), errors.Join(errs...)
}

// merged leaves the last word about each sandbox and lease, because older versions could leave
// two. A receipt without a lease belongs to any other one of its sandbox.
func merged(rs []Receipt) []Receipt {
	var out []Receipt
	for _, r := range rs {
		i := slices.IndexFunc(out, func(o Receipt) bool {
			return o.Account == r.Account && o.RemoteID == r.RemoteID && (o.Lease == r.Lease || o.Lease == "" || r.Lease == "")
		})
		if i >= 0 {
			r.Lease = cmp.Or(r.Lease, out[i].Lease)
			out = slices.Delete(out, i, i+1)
		}
		out = append(out, r)
	}
	return out
}
