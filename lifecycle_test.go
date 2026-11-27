package forwardlisten

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx/memnet"
	"github.com/djylb/netx/socks5"
	"github.com/djylb/timeshim"
)

type dialFunc func(context.Context, string, string) (net.Conn, error)

func (f dialFunc) DialContext(ctx context.Context, n, a string) (net.Conn, error) {
	return f(ctx, n, a)
}

func TestConfig(t *testing.T) {
	cfg := Config{}
	if err := cfg.defaults(); err != nil || cfg.Mode != TCP || cfg.Address != defaultAddress || cfg.UDPFlows != 1024 || cfg.UDPIdle != time.Minute {
		t.Fatalf("defaults %+v: %v", cfg, err)
	}
	for _, cfg := range []Config{{Address: ":-1"}, {Address: "bad"}, {Address: "localhost:"}, {Target: "bad"}, {Mode: Proxy, Target: "db:1"}, {UDPIdle: -1}, {Mode: UDP, Authenticate: socks5.Credentials(nil).Check}} {
		if _, err := Listen(t.Context(), cfg, &net.Dialer{}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("expected invalid config: %v", err)
		}
	}
	if _, err := Listen(t.Context(), Config{}, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal(err)
	}
	if _, err := Listen(t.Context(), Config{Mode: "unknown"}, &net.Dialer{}); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	l := start(t, Config{Address: ":0"}, &net.Dialer{})
	if ap := netip.MustParseAddrPort(l.Addr()); !ap.Addr().IsLoopback() || ap.Port() == 0 {
		t.Fatal(ap)
	}
}

type faultNet struct {
	*memnet.Net
	packet func(context.Context, string, string) (net.PacketConn, error)
}

func (n faultNet) ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error) {
	return n.packet(ctx, network, addr)
}

func TestPairBind(t *testing.T) {
	for _, tc := range []struct {
		addr     string
		cause    error
		attempts int
		ok       bool
	}{
		{":0", ErrAddressInUse, 2, true},
		{":1234", ErrAddressInUse, 1, false},
		{":0", os.ErrPermission, 1, false},
	} {
		network := memnet.New()
		var tried []string
		fault := faultNet{network, func(ctx context.Context, n, a string) (net.PacketConn, error) {
			tried = append(tried, a)
			if len(tried) == 1 {
				return nil, tc.cause
			}
			return network.ListenPacket(ctx, n, a)
		}}
		l, err := Listen(t.Context(), Config{Mode: Proxy, Address: tc.addr, Network: fault}, &backend{})
		if tc.ok {
			if err != nil {
				t.Fatal(err)
			}
			_ = l.Close()
		} else if _, ok := errors.AsType[*BindError](err); !ok || !errors.Is(err, tc.cause) {
			t.Fatal(err)
		}
		if len(tried) != tc.attempts {
			t.Fatalf("tried %v", tried)
		}
		for _, a := range tried {
			ln, err := network.Listen(t.Context(), "tcp", a)
			if err != nil {
				t.Fatal("TCP still bound", a, err)
			}
			_ = ln.Close()
		}
	}
}

func TestReservationAndGroupRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := memnet.New()
		const first = "127.0.0.1:8001"
		denied := os.ErrPermission
		var calls []string
		var opened atomic.Int32
		var dialErr error
		done := make(chan struct{})
		cfg := Config{Address: first, Network: network, Reserve: func(a string) (func(), error) {
			calls = append(calls, a)
			return func() { calls = append(calls, "release "+a) }, nil
		}}
		second := cfg
		second.Address = ":0"
		second.Reserve = func(a string) (func(), error) {
			calls = append(calls, a)
			if a == defaultAddress {
				return func() { calls = append(calls, "release "+a) }, nil
			}
			go func() {
				defer close(done)
				c, err := network.Dial(t.Context(), "tcp", first)
				dialErr = err
				if err == nil {
					_ = c.Close()
				}
			}()
			synctest.Wait()
			return nil, denied
		}
		d := dialFunc(func(context.Context, string, string) (net.Conn, error) { opened.Add(1); return nil, denied })
		ls, err := ListenGroup(t.Context(), []Config{cfg, second}, d)
		if ls != nil || !errors.Is(err, denied) || opened.Load() != 0 {
			t.Fatalf("group %v error %v opened %d", ls, err, opened.Load())
		}
		<-done
		if dialErr == nil {
			t.Fatal("accepted while group was binding")
		}
		if len(calls) != 5 || calls[0] != first || calls[1] != defaultAddress || !slices.Equal(calls[3:], []string{"release " + calls[1], "release " + first}) {
			t.Fatalf("reservations %v", calls)
		}
		for _, addr := range []string{first, calls[2]} {
			ln, err := network.Listen(t.Context(), "tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			_ = ln.Close()
		}
	})
}

func TestConcurrentCloseWaitsForRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		entered, release := make(chan struct{}), make(chan struct{})
		cfg := Config{Network: memnet.New(), Address: "127.0.0.1:4444", Reserve: func(string) (func(), error) {
			return func() { close(entered); <-release }, nil
		}}
		l, err := Listen(ctx, cfg, &backend{})
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		<-entered
		returned := make(chan struct{})
		go func() { _ = l.Close(); close(returned) }()
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("returned before release")
		default:
		}
		close(release)
		<-returned
		<-l.Drain()
	})
}

func TestReadyAndPendingDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := memnet.New()
		ready := make(chan struct{})
		entered, ended := make(chan struct{}), make(chan struct{})
		d := dialFunc(func(ctx context.Context, _, _ string) (net.Conn, error) {
			close(entered)
			<-ctx.Done()
			close(ended)
			return nil, ctx.Err()
		})
		l := start(t, Config{Network: network, Ready: ready}, d)
		peer := make(chan net.Conn, 1)
		go func() {
			c, err := network.Dial(t.Context(), "tcp", l.Addr())
			if err != nil {
				t.Error(err)
			}
			peer <- c
		}()
		synctest.Wait()
		if l.Flows() != 0 {
			t.Fatal("admitted before ready")
		}
		close(ready)
		c := <-peer
		defer func() { _ = c.Close() }()
		<-entered
		done := l.Drain()
		if l.Flows() != 1 {
			t.Fatal("pending dial must count")
		}
		_ = l.Close()
		<-done
		select {
		case <-ended:
		default:
			t.Fatal("drain finished before dial")
		}
	})
}

func udpClient(t *testing.T, network *memnet.Net) net.PacketConn {
	t.Helper()
	p, err := network.ListenPacket(t.Context(), "udp", defaultAddress)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestUDPDrainAndLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := memnet.New()
		clk := timeshim.NewFake(time.Unix(0, 0))
		f := &backend{}
		l := start(t, Config{Mode: TCPUDP, Network: network, Clock: clk, UDPFlows: 1, UDPIdle: time.Second}, f)
		old, other := udpClient(t, network), udpClient(t, network)
		dst := memAddr(l.Addr())
		send := func(p net.PacketConn, msg string) {
			if _, err := p.WriteTo([]byte(msg), dst); err != nil {
				t.Fatal(err)
			}
		}
		echo := func(msg string) {
			send(old, msg)
			buf := make([]byte, 32)
			n, _, err := old.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "|"+msg {
				t.Fatalf("reply %q %v", buf[:n], err)
			}
		}
		echo("")
		send(other, "over limit")
		synctest.Wait()
		if l.Flows() != 1 || len(f.streams()) != 1 {
			t.Fatal("extra flow admitted")
		}
		done := l.Drain()
		send(other, "new source")
		echo("after drain")
		synctest.Wait()
		if len(f.streams()) != 1 {
			t.Fatal("dialed after drain")
		}
		clk.Advance(time.Second)
		<-done
		pc, err := network.ListenPacket(t.Context(), "udp", l.Addr())
		if err != nil {
			t.Fatal("UDP still bound", err)
		}
		_ = pc.Close()
	})
}

func TestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(0, 0))
		r := NewRetry(clk, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var attempts int
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = r.Run(ctx, func(next func() time.Time) error {
				attempts++
				if at := next(); at != next() || at.Sub(clk.Now()) != 2*time.Second {
					t.Errorf("second deadline %v", at)
				}
				return ErrAddressInUse
			})
		}()
		synctest.Wait()
		if attempts != 0 || r.First().Sub(clk.Now()) != time.Second {
			t.Fatal("first delay")
		}
		clk.AdvanceTo(r.First())
		synctest.Wait()
		cancel()
		<-done
		if attempts != 1 || len(clk.Deadlines()) != 0 {
			t.Fatalf("%d attempts, timers %v", attempts, clk.Deadlines())
		}
	})
}

func TestRetryConflictRecoveryAndPermanentError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addr := "localhost:1234"
		network := memnet.New()
		held, err := network.Listen(t.Context(), "tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Address: addr, Network: network}
		// Use an application reservation for a portable, typed conflict.
		occupied := true
		cfg.Reserve = func(string) (func(), error) {
			if occupied {
				return nil, ErrAddressInUse
			}
			return func() {}, nil
		}
		if _, err = Listen(t.Context(), cfg, &backend{}); !errors.Is(err, ErrAddressInUse) {
			t.Fatal(err)
		}
		clock := timeshim.NewFake(time.Unix(0, 0))
		r := NewRetry(clock, nil)
		attempts := 0
		done := make(chan error, 1)
		go func() {
			done <- r.Run(t.Context(), func(next func() time.Time) error {
				attempts++
				l, bindErr := Listen(t.Context(), cfg, &backend{})
				if bindErr == nil {
					return l.Close()
				}
				if next() != clock.Now().Add(2*time.Second) {
					t.Error("wrong next deadline")
				}
				return bindErr
			})
		}()
		synctest.Wait()
		clock.Advance(time.Second)
		synctest.Wait()
		_ = held.Close()
		occupied = false
		clock.Advance(2 * time.Second)
		if err := <-done; err != nil || attempts != 2 {
			t.Fatalf("after release: %v, %d attempts", err, attempts)
		}
		r = NewRetry(clock, func() time.Duration { return 0 })
		clock.Advance(time.Second)
		if err := r.Run(t.Context(), func(func() time.Time) error { return os.ErrPermission }); !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
	})
}

func TestUDPIdleDuringDialAndEmptyDatagrams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(0, 0))
		network := memnet.New()
		opened := 0
		d := dialFunc(func(ctx context.Context, _, _ string) (net.Conn, error) {
			opened++
			if opened == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &echoConn{p: new(backend).newPackets()}, nil
		})
		l := start(t, Config{Network: network, Mode: UDP, Clock: clk, UDPIdle: time.Second}, d)
		c := udpClient(t, network)
		send := func() {
			if _, err := c.WriteTo(nil, memAddr(l.Addr())); err != nil {
				t.Fatal(err)
			}
		}
		send()
		synctest.Wait()
		clk.Advance(time.Second)
		synctest.Wait()
		if l.Flows() != 0 {
			t.Fatal("stalled dial held slot")
		}
		send()
		var buf [1]byte
		for range 3 {
			n, _, err := c.ReadFrom(buf[:])
			if err != nil || n != 0 {
				t.Fatalf("empty reply: %d %v", n, err)
			}
			synctest.Wait()
			clk.Advance(time.Second * 3 / 4)
			send()
		}
		synctest.Wait()
		if opened != 2 {
			t.Fatalf("empty datagrams did not keep flow alive: %d dials", opened)
		}
		done := l.Drain()
		other := udpClient(t, network)
		if _, err := other.WriteTo(nil, memAddr(l.Addr())); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if opened != 2 {
			t.Fatalf("draining admitted a new source: %d dials", opened)
		}
		clk.Advance(time.Second)
		<-done
	})
}

func TestProxyCapabilities(t *testing.T) {
	l := start(t, Config{Mode: Proxy}, dialFunc(new(backend).DialContext))
	ctx := deadline(t)
	d := socks5.Dialer{ProxyAddr: l.Addr(), SOCKS4: true}
	c, err := d.DialContext(ctx, "tcp", "service.test:80")
	if err != nil {
		t.Fatal(err)
	}
	readLine(t, c, "service.test:80|")
	_ = c.Close()
	d.SOCKS4 = false
	if pc, err := d.ListenPacket(ctx); err == nil {
		_ = pc.Close()
		t.Fatal("association accepted without packet dialer")
	}
}

type acceptFault struct {
	*memnet.Net
	ln net.Listener
}

func (n *acceptFault) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	ln, err := n.Net.Listen(ctx, network, address)
	n.ln = ln
	return ln, err
}

func TestAcceptFailureReleasesReservation(t *testing.T) {
	network := &acceptFault{Net: memnet.New()}
	var held atomic.Bool
	failed := make(chan error, 1)
	l := start(t, Config{Address: "localhost:8011", Network: network, Mode: TCPUDP,
		Reserve: func(string) (func(), error) { held.Store(true); return func() { held.Store(false) }, nil },
		OnAcceptError: func(err error) {
			if held.Load() {
				t.Error("reservation still held")
			}
			failed <- err
		}}, &backend{})
	if err := network.ln.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failed:
		if err == nil {
			t.Fatal("lost accept error")
		}
	case <-deadline(t).Done():
		t.Fatal("no accept notification")
	}
	<-l.Drain()
	pc, err := network.ListenPacket(t.Context(), "udp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	_ = pc.Close()
}
