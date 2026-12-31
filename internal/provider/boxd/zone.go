package boxd

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"

	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	callPort = "9443"
	enabled  = "enabled" // the org may use the region
)

// lane is the way to one region. A cluster in one place has a single lane without an ID.
type lane struct {
	id   string
	http *httpx.Client
}

// client returns a client for one host of the cluster.
func (a *Adapter) client(host, port string) *httpx.Client {
	return httpx.New(httpx.Options{
		BaseURL: "https://" + net.JoinHostPort(host, cmp.Or(port, callPort)), Transport: a.c.Transport, Pacer: a.c.Pacer, UserAgent: a.c.UserAgent,
		Fault: func(se *httpx.StatusError) *provider.Fault { return refusal("", se) },
	})
}

// directory is what a cluster says about its regions.
type directory struct {
	single bool
	base   lane
	home   string // new machines go here unless the config says otherwise
	rows   map[string]regionRow
	lanes  map[string]lane // without a region whose host lies outside of the cluster
}

// load asks for the directory. The reply also names the org of the key, so that a key of
// another org can't make a machine look deleted. Without it, ListOrgs has to show membership.
func (a *Adapter) load(ctx context.Context, e errand, member bool) (*directory, error) {
	r, err := unary(ctx, a, call{errand: e, method: listRegions, lane: a.base, message: encodeName(a.c.Account.AccountID), replay: true}, decodeRegions)
	if f := provider.AsFault(err); f != nil && f.Kind == provider.FaultConfig && f.Status == http.StatusNotImplemented {
		err = nil // older than regions, so it has none
	}
	if err != nil {
		return nil, err
	}
	if r.org != "" && r.org != a.c.Account.AccountID {
		return nil, wrongOrg(e.op)
	}
	if r.org == "" && !member {
		if err := a.member(ctx, e); err != nil {
			return nil, err
		}
	}
	d := &directory{single: r.here == "" && len(r.regions) == 0, base: a.base, home: r.here, rows: map[string]regionRow{}, lanes: map[string]lane{}}
	homes := 0
	for _, row := range r.regions {
		if _, twice := d.rows[row.id]; twice || !regionID(row.id) {
			return nil, e.broken(ctx, replyError("has a region without an ID of its own"))
		}
		if row.home {
			d.home = row.id
			homes++
		}
		d.rows[row.id] = row
		if l, ok := a.inZone(row, r.here); ok {
			d.lanes[row.id] = l
		}
	}
	if _, known := d.rows[r.here]; homes > 1 || r.here != "" && !known {
		return nil, e.broken(ctx, replyError("has regions that contradict each other"))
	}
	a.dir.Store(d)
	return d, nil
}

func wrongOrg(op string) *provider.Fault {
	f := provider.Reject(provider.FaultConfig, name, op, "the key belongs to another org than account_id")
	f.Status, f.Code = http.StatusOK, "wrong_org"
	return f
}

// inZone builds the lane of a region. The key goes there, so its host must be the one of the
// config or one below it. An address has nothing below it.
func (a *Adapter) inZone(row regionRow, here string) (lane, bool) {
	if row.endpoint == "" && row.id == here {
		return lane{id: row.id, http: a.base.http}, true
	}
	address := row.endpoint
	if !strings.Contains(address, "://") {
		address = "https://" + address
	}
	host, port, err := httpx.Origin(address)
	if err != nil {
		return lane{}, false
	}
	if host != a.host {
		if _, err := netip.ParseAddr(a.host); err == nil || !strings.HasSuffix(host, "."+a.host) {
			return lane{}, false
		}
	}
	return lane{id: row.id, http: a.client(host, port)}, true
}

// lane returns the way to a region that the directory knows.
func (d *directory) lane(op, region string) (lane, error) {
	if d.single {
		return d.base, nil
	}
	l, ok := d.lanes[region]
	if !ok {
		f := provider.Reject(provider.FaultConfig, name, op, "the address of region %q lies outside of base_url, so it doesn't get the key", provider.SafeCode(region))
		f.Status, f.Code = http.StatusOK, "region_outside_zone"
		return lane{}, f
	}
	return l, nil
}

// target returns the lane for new machines.
func (d *directory) target(op, region string) (lane, error) {
	if d.single && region != "" {
		return lane{}, provider.Reject(provider.FaultConfig, name, op, "the cluster has no regions, leave region out")
	}
	region = cmp.Or(region, d.home)
	if row, ok := d.rows[region]; !d.single && (!ok || row.state != enabled) {
		return lane{}, provider.Reject(provider.FaultConfig, name, op, "region %q is not enabled for this org", provider.SafeCode(region))
	}
	return d.lane(op, region)
}

// enabled returns the regions in which the org can have machines, the home region first.
func (d *directory) enabled() []string {
	if d.single {
		return []string{""}
	}
	var out []string
	for _, id := range slices.Sorted(maps.Keys(d.rows)) {
		switch {
		case id == d.home:
			out = slices.Insert(out, 0, id)
		case d.rows[id].state == enabled:
			out = append(out, id)
		}
	}
	return out
}

// directory returns the last directory that came, or asks for one.
func (a *Adapter) directory(ctx context.Context, e errand) (d *directory, fresh bool, err error) {
	if d := a.dir.Load(); d != nil {
		return d, false, nil
	}
	d, err = a.load(ctx, e, false)
	return d, true, err
}

// find returns the lane of a machine and its ID there. A region that nobody knows may be a new
// one, so it is worth one more question. It proves nothing about the machine.
func (a *Adapter) find(ctx context.Context, e errand, ref string) (lane, string, error) {
	region, id, err := splitRef(ref)
	if err != nil {
		return lane{}, "", provider.Reject(provider.FaultTerminal, name, e.op, "%w", err)
	}
	d, fresh, err := a.directory(ctx, e)
	if err != nil {
		return lane{}, "", err
	}
	if d.single != (region == "") {
		return lane{}, "", provider.Reject(provider.FaultTerminal, name, e.op, "sandbox %q is from a cluster with other regions", provider.SafeCode(ref))
	}
	if _, known := d.rows[region]; !d.single && !known && !fresh {
		if d, err = a.load(ctx, e, false); err != nil {
			return lane{}, "", err
		}
	}
	if _, known := d.rows[region]; d.single != (region == "") || !d.single && !known {
		f := provider.Reject(provider.FaultConfig, name, e.op, "the cluster has no region %q any more", provider.SafeCode(region))
		f.Code = "unknown_region"
		return lane{}, "", f
	}
	l, err := d.lane(e.op, region)
	return l, id, err
}

// joinRef names a machine for the rest of burst. provider.SafeCode drops the slash, so a
// report shows "fravm_1" while each lease and receipt keeps "fra/vm_1".
func joinRef(region, id string) string {
	if region == "" {
		return id
	}
	return region + "/" + id
}

func splitRef(ref string) (region, id string, err error) {
	region, id, split := strings.Cut(ref, "/")
	if !split {
		region, id = "", ref
	}
	if split && !regionID(region) || !machineID(id) {
		return "", "", fmt.Errorf("%q is no ID of a sandbox", provider.SafeCode(ref))
	}
	return region, id, nil
}

// machineID keeps anything out that a name could mean something else with.
func machineID(s string) bool {
	if len(s) < 1 || len(s) > maxID || s == "." || s == ".." {
		return false
	}
	for _, c := range []byte(s) {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("_.:-", rune(c)) {
			return false
		}
	}
	return true
}

// regionID accepts the short code of a region.
func regionID(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for _, c := range []byte(s) {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

// name returns the full ID of a machine in a reply from l. It refuses one without an ID, and one
// that says it lives in another region.
func (l lane) name(op, asked string, m machine) (string, error) {
	if !machineID(m.id) {
		return "", named(op, asked, "")
	}
	if m.region != "" && m.region != l.id {
		elsewhere := joinRef(m.region, m.id)
		return elsewhere, named(op, asked, elsewhere)
	}
	return joinRef(l.id, m.id), nil
}

// named is provider.Named for a reply that did come, so that its fault is no outage.
func named(op, asked, id string) error {
	err := provider.Named(name, op, asked, id)
	if f := provider.AsFault(err); f != nil {
		f.Status = http.StatusOK
	}
	return err
}
