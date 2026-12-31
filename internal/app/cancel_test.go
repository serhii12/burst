package app

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/httpx"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/boat"
	"github.com/serhii12/burst/internal/provider/providertest"
	"github.com/serhii12/burst/internal/source"
)

// boatWire answers like Boat, without a socket, so it works in virtual time.
type boatWire struct {
	mu    sync.Mutex
	calls []string
}

func (b *boatWire) RoundTrip(r *http.Request) (*http.Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, r.Method+" "+r.URL.Path)
	reply := `{"ok":true,"type":"limits.info","canStart":true,"starts":{"unlimited":true}}`
	if r.URL.Path != "/limits" {
		reply = `{"ok":true,"type":"sandbox.created","sandbox":{"id":"bx_aaaaaaaa","state":"provisioning"}}`
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}, nil
}

// TestCanceledWaveNeverSendsItsQueuedCreate joins the real Engine, Pacer and
// Boat Adapter. The create may leave after 20 seconds, the cancel comes after 1.
func TestCanceledWaveNeverSendsItsQueuedCreate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		disk, wire, key := fsx.NewMemDisk(), &boatWire{}, provider.AccountKey{Provider: "boat", AccountID: "me"}
		store, err := lease.OpenOn(disk, "/state")
		if err != nil {
			t.Fatal(err)
		}
		cloud, err := boat.New(boat.Config{Account: key, Key: func() string { return "k" }, Endpoint: "https://x.invalid", Transport: wire, Pacer: httpx.NewPacer(4, 1, 3)})
		if err != nil {
			t.Fatal(err)
		}
		lock, err := store.NewWave(t.Context(), "w1")
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Unlock()
		e := engine.New(engine.Options{Store: store, Keys: providertest.TestKeyring(t), Pool: provider.NewPoolID(), Policy: patch.DefaultPolicy(), Profiles: []engine.Profile{{Name: "boat", Provider: cloud}}})
		start := time.Now()
		time.AfterFunc(time.Second, func() {
			if err := store.CancelWave("w1"); err != nil {
				t.Error(err)
			}
		})
		res, err := e.Wave(t.Context(), engine.WaveSpec{
			Source: engine.Source{Wave: "w1", Dir: store.WaveDir("w1"), Manifest: source.Manifest{Bytes: 1}}, Size: provider.SizeSmall, TTL: time.Hour, Parallel: 2, MaxAttempts: 3,
			Tasks: []engine.Task{{Name: "a", Job: guest.Job{Command: "true", Timeout: time.Minute}}, {Name: "b", Job: guest.Job{Command: "true", Timeout: time.Minute}}},
		})
		if err != nil || time.Since(start) > 3*time.Second {
			t.Errorf("the wave ended after %s (%v)", time.Since(start), err)
		}
		for _, r := range res {
			if r.Lease.Outcome != lease.OutcomeCanceled || r.Lease.Phase != lease.Abandoned || r.Debt() {
				t.Errorf("%+v %v", r.Lease, r.Err)
			}
		}
		time.Sleep(time.Hour)
		if len(wire.calls) != 1 || wire.calls[0] != "GET /limits" {
			t.Errorf("the cloud saw %v", wire.calls)
		}
	})
}
