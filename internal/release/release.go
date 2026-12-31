// Package release is the Module that finds and installs a published burst release.
//
// Its Interface is Latest, Upgrade and Manager. Its Implementation knows the pages of GitHub,
// follows one redirect to one known host, checks the digest before it reads an archive,
// and hands a complete binary to fsx, which swaps it in one step.
package release

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/httpx"
)

// Error is a reason that a caller can compare with errors.Is.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// Each of these leaves the installed binary as it was.
const (
	ErrNoRelease = Error("no release is published yet")
	ErrChecksum  = Error("the download doesn't match SHA256SUMS, nothing was replaced")
	ErrArchive   = Error("the release archive doesn't match the burst release format")
	ErrRedirect  = Error("GitHub sent the download somewhere unexpected")
	ErrTarget    = Error("this binary can't be replaced safely")
	ErrBusy      = Error("another burst upgrade is already running")
	ErrManaged   = Error("this binary is managed by a package manager")
	ErrDevBuild  = Error("this build wasn't installed from an official release")
)

// Package managers that own the files they install.
const (
	Homebrew = "homebrew"
	Nix      = "nix"
)

const (
	github     = "https://github.com"
	pages      = "/serhii12/burst/releases"
	assetStore = "https://release-assets.githubusercontent.com/github-production-release-asset/"
)

// Options configures a Client.
type Options struct {
	Transport http.RoundTripper // nil means httpx.NewTransport()
	UserAgent string
	Origin    string // tests only; "" means "https://github.com"
}

// Client talks to the release pages without any credential.
type Client struct {
	http   *httpx.Client
	origin string
	stores []string // where an asset may come from
}

// New builds a Client. It opens no connection.
func New(o Options) *Client {
	c := &Client{origin: github, stores: []string{assetStore}}
	if o.Origin != "" {
		c.origin = strings.TrimRight(o.Origin, "/")
		c.stores = append(c.stores, c.origin+"/")
	}
	c.http = httpx.New(httpx.Options{BaseURL: c.origin, Transport: o.Transport, UserAgent: o.UserAgent})
	return c
}

// Version is a release number.
type Version struct{ Major, Minor, Patch int }

// Parse reads "vMAJOR.MINOR.PATCH", also without the v. It takes no suffix, no leading zero and
// at most 9 digits per part.
func Parse(text string) (Version, bool) {
	parts := strings.Split(strings.TrimPrefix(text, "v"), ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	var n [3]int
	for i, p := range parts {
		if p == "" || len(p) > 9 || p[0] == '0' && len(p) > 1 || strings.Trim(p, "0123456789") != "" {
			return Version{}, false
		}
		n[i], _ = strconv.Atoi(p) // up to 9 digits always fit
	}
	return Version{n[0], n[1], n[2]}, true
}

// String returns "MAJOR.MINOR.PATCH".
func (v Version) String() string { return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch) }

// Tag returns "vMAJOR.MINOR.PATCH".
func (v Version) Tag() string { return "v" + v.String() }

// Newer compares the numbers, not the text.
func (v Version) Newer(than Version) bool {
	return slices.Compare([]int{v.Major, v.Minor, v.Patch}, []int{than.Major, than.Minor, than.Patch}) > 0
}

// Request says which binary to replace.
type Request struct {
	Exe           string // os.Executable()
	Current       Version
	OfficialBuild bool // true only for a binary that a release has stamped
	GOOS, GOARCH  string
}

// Report is the result of Upgrade. It is filled as far as Upgrade got.
type Report struct {
	From, To          Version
	Path              string
	Manager           string // "", Homebrew or Nix
	Changed           bool
	DurabilityWarning string
}

// Manager names the package manager that owns exe, or "". It looks at the path as it was
// called and at the file behind it.
func Manager(ctx context.Context, exe string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if m := detectManager(exe, exe); m != "" {
		return m, nil
	}
	resolved, err := filepath.EvalSymlinks(exe)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrTarget, err)
	}
	return detectManager(exe, resolved), nil
}

func detectManager(lexical, resolved string) string {
	for _, p := range []string{filepath.Clean(lexical), filepath.Clean(resolved)} {
		if strings.HasPrefix(p, "/nix/store/") {
			return Nix
		}
		// Homebrew keeps both below its prefix. /opt/burst itself is a directory of the user.
		parts := strings.Split(p, "/")
		for i := 2; i+1 < len(parts)-1; i++ {
			if (parts[i] == "Cellar" || parts[i] == "opt") && parts[i+1] == "burst" {
				return Homebrew
			}
		}
	}
	return ""
}

// Latest asks for the newest release with one request.
func (c *Client) Latest(ctx context.Context) (Version, error) {
	resp, err := c.get(ctx, pages+"/latest")
	if err == nil {
		resp.Body.Close()
		return Version{}, fmt.Errorf("%w: HTTP %d for the latest release", ErrRedirect, resp.StatusCode)
	}
	se, ok := errors.AsType[*httpx.StatusError](err)
	switch {
	case !ok:
		return Version{}, err
	case se.Status == http.StatusNotFound:
		return Version{}, ErrNoRelease
	case se.Status != http.StatusFound:
		return Version{}, fmt.Errorf("GitHub answered: %w", err)
	}
	where := se.Header["Location"]
	if len(where) != 1 {
		return Version{}, fmt.Errorf("%w: %d targets for the latest release", ErrRedirect, len(where))
	}
	if where[0] == c.origin+pages { // the list of releases, which is empty
		return Version{}, ErrNoRelease
	}
	tag, ok := strings.CutPrefix(where[0], c.origin+pages+"/tag/")
	v, valid := Parse(tag)
	if !ok || !valid || tag != v.Tag() {
		return Version{}, fmt.Errorf("%w: the latest release has no valid tag", ErrRedirect)
	}
	return v, nil
}

// Upgrade replaces req.Exe with the latest release, if that is newer. It classifies the binary
// before the first request, and never goes back to an older version.
func (c *Client) Upgrade(ctx context.Context, req Request) (Report, error) {
	rep := Report{From: req.Current, Path: req.Exe}
	var life upgradeStage
	manager, err := Manager(ctx, req.Exe)
	rep.Manager = manager
	switch {
	case err != nil:
		return rep, err
	case manager != "":
		return rep, ErrManaged
	case !req.OfficialBuild:
		return rep, ErrDevBuild
	}
	target, err := fsx.CheckExecutableTarget(req.Exe)
	if err != nil {
		return rep, fmt.Errorf("%w: %w", ErrTarget, err)
	}
	rep.Path = target.Path
	if life, err = life.after(eventAllowed); err != nil {
		return rep, err
	}

	if rep.To, err = c.Latest(ctx); err != nil {
		return rep, err
	}
	if !rep.To.Newer(req.Current) {
		_, err = life.after(eventCurrent)
		return rep, err
	}
	if life, err = life.after(eventNewer); err != nil {
		return rep, err
	}

	binary, err := c.verified(ctx, rep.To.Tag(), req.GOOS+"_"+req.GOARCH)
	if err != nil {
		return rep, err
	}
	if life, err = life.after(eventVerified); err != nil {
		return rep, err
	}
	committed, unsynced, err := fsx.ReplaceExecutable(ctx, rep.Path, bytes.NewReader(binary), int64(len(binary)))
	return settle(ctx, rep, life, committed, unsynced, err)
}

// settle turns the answer of fsx into the last stages. A rename that happened is never reported
// as a failure, because the new binary is what runs next.
func settle(ctx context.Context, rep Report, life upgradeStage, committed bool, unsynced, err error) (Report, error) {
	if !committed {
		switch {
		case ctx.Err() != nil:
			return rep, ctx.Err()
		case errors.Is(err, fsx.ErrBusy):
			return rep, ErrBusy
		}
		return rep, fmt.Errorf("%w: %w", ErrTarget, err)
	}
	events := []upgradeEvent{eventStaged, eventRenamed, eventSynced}
	if unsynced != nil {
		events = events[:2]
		rep.DurabilityWarning = "a power cut in the next seconds could bring the old version back: " + unsynced.Error()
	}
	for _, e := range events {
		if life, err = life.after(e); err != nil {
			return rep, err
		}
	}
	rep.Changed = life.changed()
	return rep, nil
}

// verified downloads one archive and returns the binary in it. It reads the archive only after
// its digest was right.
func (c *Client) verified(ctx context.Context, tag, target string) ([]byte, error) {
	from, asset := pages+"/download/"+tag+"/", assetName(tag, target)
	sums, err := c.download(ctx, from+"SHA256SUMS", maxSums, ErrChecksum)
	if err != nil {
		return nil, err
	}
	want, err := digestOf(sums, tag, asset)
	if err != nil {
		return nil, err
	}
	raw, err := c.download(ctx, from+asset, maxArchive, ErrArchive)
	if err != nil {
		return nil, err
	}
	if digest(raw) != want {
		return nil, ErrChecksum
	}
	return unpack(ctx, raw)
}

// download takes at most one redirect. A longer reply than max gives the error over.
func (c *Client) download(ctx context.Context, path string, max int64, over error) ([]byte, error) {
	resp, err := c.get(ctx, path)
	if se, ok := errors.AsType[*httpx.StatusError](err); ok && se.Status == http.StatusFound {
		next, err := c.store(se.Header["Location"])
		if err != nil {
			return nil, err
		}
		resp, err = c.get(ctx, next)
		if err != nil {
			return nil, refused(err)
		}
		return body(resp, max, over)
	}
	if err != nil {
		return nil, refused(err)
	}
	return body(resp, max, over)
}

func (c *Client) get(ctx context.Context, path string) (*http.Response, error) {
	return c.http.Stream(ctx, httpx.Req{Method: http.MethodGet, Path: path, NoAuth: true, Header: http.Header{"Accept-Encoding": {"identity"}}})
}

// refused tells a redirect that nobody may follow from an ordinary bad status.
func refused(err error) error {
	if se, ok := errors.AsType[*httpx.StatusError](err); ok && se.Status/100 == 3 {
		return fmt.Errorf("%w: HTTP %d", ErrRedirect, se.Status)
	}
	return fmt.Errorf("download: %w", err)
}

func body(resp *http.Response, max int64, over error) ([]byte, error) {
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: HTTP %d", ErrRedirect, resp.StatusCode)
	}
	for _, coding := range resp.Header.Values("Content-Encoding") {
		if coding != "" && coding != "identity" {
			return nil, fmt.Errorf("%w: the reply is encoded", ErrRedirect)
		}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil {
		return nil, fmt.Errorf("download: %w", err)
	}
	if int64(len(raw)) > max {
		return nil, fmt.Errorf("%w: the download is larger than %d bytes", over, max)
	}
	return raw, nil
}

// store returns the target of a redirect when it is a file in the store of GitHub. The exact
// prefix leaves no room for a port, a user or another host.
func (c *Client) store(where []string) (string, error) {
	if len(where) != 1 {
		return "", fmt.Errorf("%w: %d targets", ErrRedirect, len(where))
	}
	to := where[0]
	for i := range len(to) {
		if to[i] <= ' ' || to[i] > '~' || to[i] == '\\' || to[i] == '#' {
			return "", ErrRedirect
		}
	}
	u, err := url.Parse(to)
	if err != nil || strings.Contains(u.EscapedPath(), "%") || !filepath.IsLocal(strings.TrimPrefix(u.Path, "/")) || filepath.Clean(u.Path) != u.Path {
		return "", ErrRedirect
	}
	for _, prefix := range c.stores {
		if strings.HasPrefix(to, prefix) && len(u.Path) > 1 {
			return to, nil
		}
	}
	return "", ErrRedirect
}
