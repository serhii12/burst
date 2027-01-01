package app

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net"
	"net/netip"
	"time"

	"github.com/serhii12/burst/internal/engine"
	"github.com/serhii12/burst/internal/view"
)

const uiIdle = 30 * time.Minute

func (a *app) ui(ctx context.Context, args []string) (int, error) {
	f := a.flags("ui")
	addr := f.String("addr", "127.0.0.1:0", "address on this machine, 127.0.0.1:PORT or [::1]:PORT")
	var wave waveFlag
	f.Var(&wave, "wave", "this wave `ID`, by default the one that runs or the newest")
	pos, tail, err := a.parse(ctx, f, args)
	if err != nil {
		return 0, err
	}
	if len(pos) > 0 || len(tail) > 0 {
		return 0, badUsage("want: burst ui [--wave ID] [--addr 127.0.0.1:0]")
	}
	at, ok := ownAddress(*addr)
	if !ok {
		return 0, badUsage("--addr must be 127.0.0.1:PORT or [::1]:PORT, because nobody else may reach the page")
	}
	r, id, err := a.viewer(ctx, wave)
	if err != nil {
		return 0, err
	}
	var listen net.ListenConfig
	ln, err := listen.Listen(ctx, "tcp", at.String())
	if err != nil {
		return engine.ExitInfra, &codedError{codeInfra, "", err}
	}
	if _, ok := ownAddress(ln.Addr().String()); !ok {
		return engine.ExitInfra, errors.Join(errors.New("the system gave another address than the one that was asked for"), ln.Close())
	}
	var key [32]byte
	rand.Read(key[:])
	token := base64.RawURLEncoding.EncodeToString(key[:])
	a.printf("http://%s/#%s\n", ln.Addr(), token)
	a.errorf("wave %s, only to look at. It ends with Ctrl-C, or after %d minutes without a reader", id, int(uiIdle.Minutes()))
	err = view.Serve(ctx, ln, r, view.Site{Wave: id, Token: token, Idle: uiIdle, Warn: func(text string) { a.errorf("%s", a.scrub(text)) }})
	switch {
	case ctx.Err() != nil:
		return engine.ExitInterrupted, nil
	case err != nil:
		return engine.ExitInfra, &codedError{codeInfra, "", err}
	}
	return engine.ExitOK, nil
}

// A name such as localhost is refused too, because a file decides what it means.
func ownAddress(text string) (netip.AddrPort, bool) {
	at, err := netip.ParseAddrPort(text)
	if err != nil || at.String() != text {
		return at, false
	}
	ip := at.Addr()
	return at, ip.IsLoopback() && (ip == netip.AddrFrom4([4]byte{127, 0, 0, 1}) || ip == netip.IPv6Loopback())
}
