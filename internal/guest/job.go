package guest

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Job is the work of one sandbox. Set either Argv or Command.
type Job struct {
	Argv    []string // run without any shell
	Command string   // run with bash
	Setup   string   // run with bash before the job
	Env     []EnvVar
	Timeout time.Duration
	MaxLog  int64
}

// EnvVar is one variable of an --env-file.
type EnvVar struct{ Key, Value string }

// Files are the uploads of one job.
type Files struct {
	Script []byte
	Env    []byte // nil when the job has no variables
}

// Validate checks j without contacting a guest.
func (j Job) Validate() error {
	switch {
	case (len(j.Argv) == 0) == (j.Command == ""):
		return errors.New("job: set either argv or command")
	case len(j.Argv) > 0 && j.Argv[0] == "":
		return errors.New("job: argv[0] is empty")
	case j.Timeout < time.Second:
		return errors.New("job: timeout is shorter than 1s")
	case j.MaxLog <= 0:
		return errors.New("job: log limit must be positive")
	case strings.IndexByte(j.Command+j.Setup, 0) >= 0 || slices.ContainsFunc(j.Argv, func(a string) bool { return strings.IndexByte(a, 0) >= 0 }):
		return errors.New("job: a command holds a NUL byte")
	}
	for _, v := range j.Env {
		if !validKey(v.Key) || strings.IndexByte(v.Value, 0) >= 0 {
			return fmt.Errorf("job: variable %q is not valid", v.Key)
		}
	}
	return nil
}

// JobFiles renders the wrapper script and the env file. The payloads are
// base64, so no user text is ever parsed as part of the wrapper.
func (g *Guest) JobFiles(j Job, hasTimeout bool) (Files, error) {
	var f Files
	if err := j.Validate(); err != nil {
		return f, err
	}
	if !validWork(g.work) {
		return f, errors.New("job: no work directory")
	}
	var argv strings.Builder
	for _, a := range j.Argv {
		argv.WriteString(a)
		argv.WriteByte(0)
	}
	enc := func(s string) string { return "'" + base64.StdEncoding.EncodeToString([]byte(s)) + "'\n" }
	f.Script = []byte("#!/usr/bin/env bash\n" +
		"W=" + quote(g.work) + "\n" +
		"LIMIT=" + strconv.FormatInt(int64((j.Timeout+time.Second-1)/time.Second), 10) + "\n" +
		"MAXLOG=" + strconv.FormatInt(j.MaxLog, 10) + "\n" +
		"HAS_TIMEOUT=" + flag(hasTimeout) + "\n" +
		"ARGV64=" + enc(argv.String()) + "SETUP64=" + enc(j.Setup) + "CMD64=" + enc(j.Command) + jobScript)
	if len(j.Env) > 0 {
		var b strings.Builder
		for _, v := range j.Env {
			b.WriteString("export " + v.Key + "=" + quote(v.Value) + "\n")
		}
		f.Env = []byte(b.String())
	}
	return f, nil
}

// ParseEnv reads KEY=VALUE lines. It takes a value literally, except for one
// pair of matching outer quotes. Empty lines and # lines are skipped.
func ParseEnv(text string) ([]EnvVar, error) {
	var out []EnvVar
	seen := map[string]bool{}
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if t := strings.TrimSpace(line); t == "" || t[0] == '#' {
			continue
		}
		key, val, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		if !ok || !validKey(key) || seen[key] {
			return nil, fmt.Errorf("env file line %d: want a unique KEY=VALUE", i+1)
		}
		if n := len(val); n >= 2 && (val[0] == '\'' || val[0] == '"') && val[n-1] == val[0] {
			val = val[1 : n-1]
		}
		seen[key] = true
		out = append(out, EnvVar{key, val})
	}
	return out, nil
}

func validKey(k string) bool {
	for i, c := range []byte(k) {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && c != '_' && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return k != ""
}
