package forwardlisten

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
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
	cfg := Config{Dialer: &net.Dialer{}}
	if err := cfg.defaults(); err != nil || cfg.Mode != TCP || cfg.Address != defaultAddress || cfg.UDPFlows != 1024 || cfg.UDPIdle != time.Minute {
		t.Fatalf("defaults %+v: %v", cfg, err)
	}
	for _, cfg := range []Config{{Address: ":-1"}, {Address: "bad"}, {Address: "localhost:"}, {Target: "bad"}, {Mode: Proxy, Target: "db:1"}, {UDPIdle: -1}, {Mode: UDP, Authenticate: func(context.Context, net.Conn, Credentials) (bool, error) { return true, nil }}} {
		if _, err := listenWith(t.Context(), cfg, &net.Dialer{}); !errors.Is(err, ErrInvalid) {
			t.Errorf("expected invalid config: %v", err)
		}
	}
	if _, err := Listen(t.Context(), Config{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := listenWith(t.Context(), Config{Mode: "unknown"}, &net.Dialer{}); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	l := start(t, Config{Address: ":0"}, &net.Dialer{})
	if ap := netip.MustParseAddrPort(l.Address()); !ap.Addr().IsLoopback() || ap.Port() == 0 {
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
		{":0", os.ErrPermission, 2, true},
		{":1234", os.ErrPermission, 1, false},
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
		l, err := listenWith(t.Context(), Config{Mode: Proxy, Address: tc.addr, Network: fault}, &backend{})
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
			ln, err := network.Listen(t.Context(), string(TCP), a)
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
				c, err := network.Dial(t.Context(), string(TCP), first)
				dialErr = err
				if err == nil {
					_ = c.Close()
				}
			}()
			synctest.Wait()
			return nil, denied
		}
		d := dialFunc(func(context.Context, string, string) (net.Conn, error) { opened.Add(1); return nil, denied })
		ls, err := ListenGroup(t.Context(), []Config{withDialer(cfg, d), withDialer(second, d)})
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
			ln, err := network.Listen(t.Context(), string(TCP), addr)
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
		l, err := listenWith(ctx, cfg, &backend{})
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
		<-drain(l)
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
			c, err := network.Dial(t.Context(), string(TCP), l.Address())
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
		done := drain(l)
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
	p, err := network.ListenPacket(t.Context(), string(UDP), defaultAddress)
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
		dst := memAddr(l.Address())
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
		done := drain(l)
		send(other, "new source")
		echo("after drain")
		synctest.Wait()
		if len(f.streams()) != 1 {
			t.Fatal("dialed after drain")
		}
		clk.Advance(time.Second)
		<-done
		pc, err := network.ListenPacket(t.Context(), string(UDP), l.Address())
		if err != nil {
			t.Fatal("UDP still bound", err)
		}
		_ = pc.Close()
	})
}

func TestReservationConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addr := "localhost:1234"
		network := memnet.New()
		held, err := network.Listen(t.Context(), string(TCP), addr)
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
		if _, err = listenWith(t.Context(), cfg, &backend{}); !errors.Is(err, ErrAddressInUse) {
			t.Fatal(err)
		}
		_ = held.Close()
		occupied = false
		l, err := listenWith(t.Context(), cfg, &backend{})
		if err != nil {
			t.Fatal(err)
		}
		_ = l.Close()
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
			if _, err := c.WriteTo(nil, memAddr(l.Address())); err != nil {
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
		done := drain(l)
		other := udpClient(t, network)
		if _, err := other.WriteTo(nil, memAddr(l.Address())); err != nil {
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
	d := socks5.Dialer{ProxyAddr: l.Address(), SOCKS4: true}
	c, err := d.DialContext(ctx, string(TCP), "service.test:80")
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
	l := start(t, Config{Address: "localhost:8011", Network: network, Mode: TCPUDP,
		Reserve: func(string) (func(), error) { held.Store(true); return func() { held.Store(false) }, nil },
	}, &backend{})
	if err := network.ln.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-l.Done():
		if l.Err() == nil {
			t.Fatal("lost accept error")
		}
		if held.Load() {
			t.Error("reservation still held")
		}
	case <-deadline(t).Done():
		t.Fatal("no accept notification")
	}
	pc, err := network.ListenPacket(t.Context(), string(UDP), l.Address())
	if err != nil {
		t.Fatal(err)
	}
	_ = pc.Close()
}

// exclusionNet models per-protocol reserved ranges with sequential system
// picks, as Windows does: TCP picks walk through a range UDP refuses.
type exclusionNet struct {
	*memnet.Net
	next    map[string]int
	refused map[string]func(int) bool
	tries   int
}

// firstOpen is the first port from the protocol's cursor it does not refuse.
func (n *exclusionNet) firstOpen(network string) int {
	port := n.next[network]
	for port <= 65535 && n.refused[network](port) {
		port++
	}
	return port
}

func (n *exclusionNet) bind(network, addr string) (string, error) {
	n.tries++
	host, p, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(p)
	if port == 0 {
		// A system pick skips the protocol's own reserved ports.
		port = n.firstOpen(network)
		if port > 65535 {
			return "", os.ErrPermission
		}
		n.next[network] = port + 1
	} else if n.refused[network](port) {
		return "", os.ErrPermission
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func (n *exclusionNet) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	a, err := n.bind(network, addr)
	if err != nil {
		return nil, err
	}
	return n.Net.Listen(ctx, network, a)
}

func (n *exclusionNet) ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error) {
	a, err := n.bind(network, addr)
	if err != nil {
		return nil, err
	}
	return n.Net.ListenPacket(ctx, network, a)
}

func TestPairBindExcludedRange(t *testing.T) {
	inUDPRange := func(p int) bool { return p >= 64000 && p < 64300 }
	never := func(int) bool { return false }
	high := func(p int) bool { return p >= 60000 }
	low := func(p int) bool { return p < 60000 }
	for _, tc := range []struct {
		name     string
		addr     string
		udp, tcp func(int) bool
		tries    int
		ok       bool
	}{
		{"udp picks around tcp walk", defaultAddress, inUDPRange, never, 4, true},
		{"tcp picks around udp walk", defaultAddress, never, inUDPRange, 2, true},
		{"bounded", defaultAddress, high, low, 2 * ephemeralAttempts, false},
		{"fixed port not retried", "127.0.0.1:64001", inUDPRange, never, 2, false},
	} {
		n := &exclusionNet{
			Net:     memnet.New(),
			next:    map[string]int{string(TCP): 64000, string(UDP): 50000},
			refused: map[string]func(int) bool{string(TCP): tc.tcp, string(UDP): tc.udp},
		}
		l, err := listenWith(t.Context(), Config{Mode: TCPUDP, Address: tc.addr, Network: n}, &backend{})
		if tc.ok != (err == nil) {
			t.Fatal(tc.name, err)
		}
		if err == nil {
			if _, p, _ := net.SplitHostPort(l.Address()); inUDPRange(mustAtoi(t, p)) {
				t.Fatal(tc.name, "paired inside excluded range", l.Address())
			}
			_ = l.Close()
		} else if !errors.Is(err, os.ErrPermission) {
			t.Fatal(tc.name, err)
		}
		if n.tries != tc.tries {
			t.Fatal(tc.name, "tries", n.tries)
		}
	}
}

func mustAtoi(t *testing.T, s string) int {
	t.Helper()
	v, err := strconv.Atoi(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
