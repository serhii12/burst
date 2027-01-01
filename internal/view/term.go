package view

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	// Enter opens the second screen without line wrap and cursor, and Leave takes all of it back.
	Enter = "\x1b[?1049h\x1b[?7l\x1b[?25l\x1b[H"
	Leave = "\x1b[?25h\x1b[?7h\x1b[?1049l"

	maxFrame = 500
	maxTable = 200
	columns  = "%5s  %-24s %-14s %-14s %6s  %-8s %-9s %s"
)

// Frame is one screen. Its height is unknown, and a cursor that only moves down never scrolls: rows
// without room overwrite each other on the last line, and the summary overwrites them.
func Frame(s Snapshot, now time.Time) []byte {
	var b strings.Builder
	line := func(text string) { b.WriteString("\r\x1b[2K" + text + "\r\x1b[1B") }
	b.WriteString("\x1b[H")
	line(title(s))
	line(heading())
	rows := slices.Clone(s.Rows)
	slices.SortStableFunc(rows, func(a, b Row) int { return rank(a) - rank(b) })
	for _, r := range rows[:min(len(rows), maxFrame)] {
		line(rowText(r, now))
	}
	for _, text := range sessionLines(s, now) {
		line(text)
	}
	b.WriteString("\r\x1b[2K" + Summary(s))
	if s.Live {
		b.WriteString(". Stop it: burst cancel --wave " + s.Wave)
	}
	b.WriteString("\x1b[J")
	return []byte(b.String())
}

func rank(r Row) int {
	switch {
	case r.Active || r.State == Stalled:
		return 0
	case r.State == Queued || r.State == Unplaced:
		return 1
	}
	return 2
}

func title(s Snapshot) string {
	text := "wave " + s.Wave
	if len(s.Profiles) > 0 {
		text += " on " + strings.Join(s.Profiles, ", ")
	}
	switch {
	case s.Problem != "":
		text += " (queued jobs unknown: " + s.Problem + ")"
	case s.Partial:
		text += " (queued jobs unknown)"
	}
	return text
}

func heading() string {
	return fmt.Sprintf(columns, "#", "TASK", "PROFILE", "STATE", "LEFT", "REVIEW", "CLEANUP", "LAST LOG")
}

func rowText(r Row, now time.Time) string {
	left := ""
	if r.Active || r.State == Stalled {
		left = countdown(r.Expires.Sub(now))
	}
	return strings.TrimRight(fmt.Sprintf(columns, number(r), short(r.Name, 24), short(r.Profile, 14), short(string(r.State), 14), left, short(r.Verdict, 8), short(r.Cleanup, 9), r.Last), " ")
}

func number(r Row) string {
	if r.Index < 0 {
		return "?"
	}
	return fmt.Sprint(r.Index + 1)
}

func short(text string, width int) string {
	if runes := []rune(text); len(runes) > width {
		return string(runes[:width-1]) + "…"
	}
	return text
}

func countdown(d time.Duration) string {
	switch {
	case d <= 0:
		return "over"
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < 100*time.Minute:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%dh", int(d.Hours()))
}

func Summary(s Snapshot) string {
	parts := make([]string, 0, len(s.Counts)+1)
	for _, state := range slices.SortedFunc(maps.Keys(s.Counts), func(a, b State) int {
		return cmp.Or(s.Counts[b]-s.Counts[a], strings.Compare(string(a), string(b)))
	}) {
		parts = append(parts, fmt.Sprintf("%d %s", s.Counts[state], state))
	}
	if s.Damaged > 0 {
		parts = append(parts, fmt.Sprintf("%d unreadable leases", s.Damaged))
	}
	if s.Unreadable > 0 {
		parts = append(parts, fmt.Sprintf("%d unreadable leases of unknown waves", s.Unreadable))
	}
	if s.Pending > 0 {
		parts = append(parts, fmt.Sprintf("%d leases not read yet", s.Pending))
	}
	if len(parts) == 0 {
		return "no job yet"
	}
	return fmt.Sprintf("%d jobs: %s", s.Total, strings.Join(parts, ", "))
}

// Table has no escape code.
func Table(s Snapshot, now time.Time) string {
	var b strings.Builder
	b.WriteString(title(s) + "\n" + heading() + "\n")
	for _, r := range s.Rows[:min(len(s.Rows), maxTable)] {
		b.WriteString(rowText(r, now) + "\n")
	}
	if more := len(s.Rows) - maxTable; more > 0 {
		fmt.Fprintf(&b, "%d more jobs, see: burst status --wave %s\n", more, s.Wave)
	}
	b.WriteString(Summary(s) + "\n")
	for _, text := range sessionLines(s, now) {
		b.WriteString(text + "\n")
	}
	return b.String()
}

func sessionLines(s Snapshot, now time.Time) []string {
	if len(s.Sessions) == 0 {
		return nil
	}
	out := []string{"Open sessions, end one with: burst down LEASE"}
	for _, x := range s.Sessions {
		out = append(out, fmt.Sprintf("  %-21s  %-24s %-14s %-14s %6s", x.Lease, short(x.Name, 24), short(x.Profile, 14), x.State, countdown(x.Expires.Sub(now))))
	}
	return out
}

// Changes gives one line for each job whose state moved. The first look names no queued job.
func Changes(old, next Snapshot) []string {
	var out []string
	first := old.Wave == ""
	if first || old.Partial != next.Partial {
		out = append(out, title(next)+": "+Summary(next))
	}
	before := make(map[string]State, len(old.Rows))
	for _, r := range old.Rows {
		before[key(r)] = r.State
	}
	for _, r := range next.Rows {
		was, known := before[key(r)]
		if known && was == r.State || !known && r.State == Queued {
			continue
		}
		name := cmp.Or(r.Name, "job "+number(r))
		if !known {
			out = append(out, fmt.Sprintf("%s %s", name, r.State))
			continue
		}
		out = append(out, fmt.Sprintf("%s %s -> %s", name, was, r.State))
	}
	return out
}

func key(r Row) string {
	if r.Index < 0 {
		return r.Lease
	}
	return number(r)
}
