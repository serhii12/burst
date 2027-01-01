package lease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	rosterFile = "jobs.json"
	maxRoster  = 4 << 20
	maxJobs    = 10_000
	maxJobName = 96
)

// Roster names each job of a wave, also the ones that have no lease yet. It is written once.
type Roster struct {
	Version  int              `json:"version"`
	Wave     string           `json:"wave"`
	Created  time.Time        `json:"created"`
	Parallel int              `json:"parallel"`
	Profiles []string         `json:"profiles"`
	Posture  provider.Posture `json:"posture,omitempty"`
	Jobs     []Job            `json:"jobs"`
}

type Job struct {
	Index     int    `json:"index"`
	Name      string `json:"name,omitempty"`
	TimeoutNS int64  `json:"timeout_ns,omitempty"`
}

func ValidWave(id string) bool {
	rest, ok := strings.CutPrefix(id, "w")
	return ok && provider.ValidLease("l"+rest)
}

func (s *Store) PostJobs(r Roster) error {
	if !validWave(r.Wave) {
		return errNoWave()
	}
	path := filepath.Join(s.WaveDir(r.Wave), rosterFile)
	if s.disk.Exists(path) {
		return fmt.Errorf("list the jobs: %w", fs.ErrExist)
	}
	r.Version, r.Created = 1, time.Now().UTC().Round(0)
	jobs := make([]Job, len(r.Jobs))
	for i, j := range r.Jobs {
		j.Name = Clip(j.Name, maxJobName)
		jobs[i] = j
	}
	r.Jobs = jobs
	if err := r.check(r.Wave); err != nil {
		return err
	}
	var raw strings.Builder
	enc := json.NewEncoder(&raw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return fmt.Errorf("list the jobs: %w", err)
	}
	if raw.Len() > maxRoster {
		return fmt.Errorf("the list of jobs is larger than %d bytes", maxRoster)
	}
	return s.disk.WriteAtomic(path, []byte(raw.String()), 0o600, false)
}

func errNoWave() error { return fmt.Errorf("%w: that is no wave ID", ErrNotFound) }

// Stamp tells two versions of a file apart without reading it.
type Stamp struct {
	Changed time.Time
	Size    int64
}

func (s *Store) JobsStamp(ctx context.Context, wave string) (Stamp, error) {
	if err := ctx.Err(); err != nil {
		return Stamp{}, err
	}
	if !validWave(wave) {
		return Stamp{}, errNoWave()
	}
	info, err := os.Lstat(filepath.Join(s.WaveDir(wave), rosterFile))
	if err != nil {
		return Stamp{}, err
	}
	return Stamp{info.ModTime(), info.Size()}, nil
}

func (s *Store) Jobs(wave string) (Roster, error) {
	if !validWave(wave) {
		return Roster{}, ErrNotFound
	}
	raw, err := fsx.ReadPrivate(s.WaveDir(wave), rosterFile, maxRoster)
	if err != nil {
		return Roster{}, err
	}
	return readRoster(raw, wave)
}

func readRoster(raw []byte, wave string) (Roster, error) {
	var r Roster
	if err := json.Unmarshal(raw, &r); err != nil {
		return Roster{}, fmt.Errorf("the list of jobs is damaged: %w", err)
	}
	if err := r.check(wave); err != nil {
		return Roster{}, err
	}
	return r, nil
}

func (r Roster) check(wave string) error {
	switch {
	case !validWave(r.Wave):
		return errors.New("the list of jobs names no wave")
	case r.Version != 1:
		return fmt.Errorf("the list of jobs has version %d, this burst reads 1", r.Version)
	case r.Wave != wave:
		return errors.New("the list of jobs names another wave")
	case len(r.Jobs) == 0 || len(r.Jobs) > maxJobs:
		return fmt.Errorf("the list has %d jobs, want 1 to %d", len(r.Jobs), maxJobs)
	}
	for i, j := range r.Jobs {
		if j.Index != i || len(j.Name) > maxJobName || j.TimeoutNS < 0 {
			return fmt.Errorf("job %d of the list is damaged", i)
		}
	}
	return nil
}

func Clip(text string, size int) string {
	if len(text) <= size {
		return text
	}
	for size > 0 && !utf8.RuneStart(text[size]) {
		size--
	}
	return text[:size]
}
