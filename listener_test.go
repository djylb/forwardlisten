package forwardlisten

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/netx/memnet"
	"github.com/djylb/netx/socks5"
	"github.com/djylb/netx/udpflow"
	"github.com/djylb/timeshim"
)

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type backend struct {
	mu      sync.Mutex
	tcp     []string
	packets []*echoPackets
	fail    error
}

func (d *backend) DialContext(_ context.Context, network, to string) (net.Conn, error) {
	if d.fail != nil {
		return nil, d.fail
	}
	if network == string(UDP) {
		p := d.newPackets()
		return &echoConn{p: p, prefix: to + "|"}, nil
	}
	a, b := net.Pipe()
	d.mu.Lock()
	d.tcp = append(d.tcp, to)
	d.mu.Unlock()
	go func() { defer func() { _ = b.Close() }(); _, _ = io.WriteString(b, to+"|"); _, _ = io.Copy(b, b) }()
	return a, nil
}

type packet struct {
	addr netx.Addr
	data []byte
}
type echoPackets struct {
	queue  chan packet
	closed chan struct{}
	once   sync.Once
}

func (d *backend) newPackets() *echoPackets {
	p := &echoPackets{queue: make(chan packet, 1), closed: make(chan struct{})}
	d.mu.Lock()
	d.packets = append(d.packets, p)
	d.mu.Unlock()
	return p
}
func (d *backend) streams() []*echoPackets {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*echoPackets(nil), d.packets...)
}
func (d *backend) DialPacket(_ context.Context) (socks5.PacketConn, error) {
	if d.fail != nil {
		return nil, d.fail
	}
	return d.newPackets(), nil
}
func (p *echoPackets) WriteTo(b []byte, to netx.Addr) (int, error) {
	select {
	case p.queue <- packet{to, append([]byte(nil), b...)}:
		return len(b), nil
	case <-p.closed:
		return 0, net.ErrClosed
	}
}
func (p *echoPackets) ReadFrom(b []byte) (int, netx.Addr, error) {
	select {
	case pk := <-p.queue:
		return copy(b, pk.data), pk.addr, nil
	case <-p.closed:
		return 0, netx.Addr{}, net.ErrClosed
	}
}
func (p *echoPackets) Close() error { p.once.Do(func() { close(p.closed) }); return nil }

type echoConn struct {
	p      *echoPackets
	prefix string
}

func (c *echoConn) LocalAddr() net.Addr                { return &net.UDPAddr{} }
func (c *echoConn) RemoteAddr() net.Addr               { return &net.UDPAddr{} }
func (c *echoConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *echoConn) SetWriteDeadline(_ time.Time) error { return nil }
func (c *echoConn) SetDeadline(_ time.Time) error      { return nil }
func (c *echoConn) Close() error                       { return c.p.Close() }
func (c *echoConn) Read(b []byte) (int, error)         { n, _, err := c.p.ReadFrom(b); return n, err }
func (c *echoConn) Write(b []byte) (int, error) {
	_, err := c.p.WriteTo(append([]byte(c.prefix), b...), netx.Addr{})
	return len(b), err
}

func withDialer(cfg Config, d Dialer) Config {
	cfg.Dialer = d
	return cfg
}

func listenWith(ctx context.Context, cfg Config, d Dialer) (*Listener, error) {
	return Listen(ctx, withDialer(cfg, d))
}

func drain(l *Listener) <-chan struct{} {
	l.Drain()
	return l.Done()
}

func start(t *testing.T, cfg Config, d Dialer) *Listener {
	t.Helper()
	l, err := listenWith(t.Context(), cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
		select {
		case <-l.Done():
		case <-time.After(5 * time.Second):
			t.Error("flows still active after close")
		}
	})
	return l
}
func readLine(t *testing.T, c net.Conn, want string) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != want {
		t.Fatalf("read %q, want %q: %v", got, want, err)
	}
}

func TestTCP(t *testing.T) {
	l := start(t, Config{Target: "db:5432"}, &backend{})
	c, err := (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = c.Write([]byte("hi"))
	readLine(t, c, "db:5432|hi")
}

// udp: one stream per source address, packets both ways; a flow idle for
// UDPIdle (on the injected clock) is released, its stream ended.
func TestUDPFlowsAndIdle(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(0, 0))
	network := memnet.New()
	f := &backend{}
	l := start(t, Config{Network: network, Clock: clk, Mode: UDP}, f)
	dst := memAddr(l.Address())
	cs := make([]net.PacketConn, 0, 2)
	for range 2 {
		c, err := network.ListenPacket(t.Context(), string(UDP), "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		cs = append(cs, c)
	}
	for _, c := range cs {
		for _, msg := range []string{"a", "b"} {
			packetRoundTrip(t, c, dst, msg)
		}
	}
	ss := f.streams()
	if len(ss) != 2 || l.Flows() != 2 {
		t.Fatalf("%d streams, %d flows; want 2", len(ss), l.Flows())
	}
	// Each flow's idle timer is pending; half the idle time passes, a
	// packet of the first source keeps it, the second is released.
	if err := clk.WaitPending(deadline(t), 2); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute / 2)
	packetRoundTrip(t, cs[0], dst, "c")
	clk.Advance(time.Minute/2 + time.Second)
	select {
	case <-ss[1].closed:
	case <-time.After(5 * time.Second):
		t.Fatal("idle flow's stream not ended")
	}
	if err := clk.WaitPending(deadline(t), 1); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	select {
	case <-ss[0].closed:
	case <-time.After(5 * time.Second):
		t.Fatal("first flow's stream not ended")
	}
	// A later datagram of a released source starts a new flow.
	packetRoundTrip(t, cs[1], dst, "d")
	if ss := f.streams(); len(ss) != 3 {
		t.Fatalf("%d streams, want 3", len(ss))
	}
}

func packetRoundTrip(t *testing.T, c net.PacketConn, dst net.Addr, msg string) {
	t.Helper()
	if _, err := c.WriteTo([]byte(msg), dst); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	var buf [128]byte
	n, _, err := c.ReadFrom(buf[:])
	if err != nil || string(buf[:n]) != "|"+msg {
		t.Fatalf("reply %q, error %v", buf[:n], err)
	}
}

type memAddr string

func (memAddr) Network() string  { return string(UDP) }
func (a memAddr) String() string { return string(a) }

const testHTTPScheme = "http"

// proxy: SOCKS5 CONNECT, UDP ASSOCIATE (one addressed stream), HTTP
// CONNECT and a forwarded request on one port, the target from the
// request; accounts refuse clients without them.
func TestProxy(t *testing.T) {
	f := &backend{}
	l := start(t, Config{Mode: Proxy, Authenticate: func(ctx context.Context, c net.Conn, cred Credentials) (bool, error) {
		return socks5.Credentials(map[string]string{"u": "p"}).Check(ctx, c, cred.User, cred.Password)
	}}, f)
	ctx := deadline(t)

	checkSOCKS(ctx, t, l.Address(), f)
	checkHTTPConnect(ctx, t, l.Address())
	checkForwardedRequest(ctx, t, l.Address(), f)
	t.Run("auth refused", func(t *testing.T) { checkAuthRefused(ctx, t, l.Address()) })
}

// checkHTTPConnect tunnels through an authenticated CONNECT and relays bytes.
func checkHTTPConnect(ctx context.Context, t *testing.T, addr string) {
	t.Helper()
	hc, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hc.Close() }()
	_, _ = hc.Write([]byte("CONNECT 10.1.2.3:22 HTTP/1.1\r\nHost: 10.1.2.3:22\r\nProxy-Authorization: Basic dTpw\r\n\r\n"))
	br := bufio.NewReader(hc)
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT: %v %v", resp, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = hc.Write([]byte("h1"))
	got := make([]byte, len("10.1.2.3:22|h1"))
	if _, err = io.ReadFull(br, got); err != nil || string(got) != "10.1.2.3:22|h1" {
		t.Fatalf("CONNECT relay %q %v", got, err)
	}
}

// checkForwardedRequest sends a plain proxied request; the fake backend
// records the host it was asked to dial.
func checkForwardedRequest(ctx context.Context, t *testing.T, addr string, f *backend) {
	t.Helper()
	pu := &url.URL{Scheme: testHTTPScheme, User: url.UserPassword("u", "p"), Host: addr}
	cl := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: http.ProxyURL(pu)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://plain.example:8080/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := cl.Do(req)
	if err == nil {
		_ = r.Body.Close()
	}
	f.mu.Lock()
	tcp := strings.Join(f.tcp, ",")
	f.mu.Unlock()
	if !strings.Contains(tcp, "plain.example:8080") {
		t.Fatalf("forwarded request not dialled to its host: %s (%v)", tcp, err)
	}
}

// checkAuthRefused expects SOCKS5 and HTTP clients without valid accounts to be refused.
func checkAuthRefused(ctx context.Context, t *testing.T, addr string) {
	t.Helper()
	if _, err := (&socks5.Dialer{ProxyAddr: addr}).DialContext(ctx, "tcp", "example.com:80"); err == nil {
		t.Fatal("socks5 without credentials accepted")
	}
	if _, err := (&socks5.Dialer{ProxyAddr: addr, Username: "u", Password: "x"}).DialContext(ctx, "tcp", "example.com:80"); err == nil {
		t.Fatal("socks5 with a wrong password accepted")
	}
	hc, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hc.Close() }()
	_, _ = hc.Write([]byte("CONNECT 10.1.2.3:22 HTTP/1.1\r\nHost: 10.1.2.3:22\r\n\r\n"))
	resp, err := http.ReadResponse(bufio.NewReader(hc), nil)
	if err != nil || resp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("CONNECT without credentials: %v %v", resp, err)
	}
	_ = resp.Body.Close()
}

func checkSOCKS(ctx context.Context, t *testing.T, addr string, f *backend) {
	t.Helper()
	d := &socks5.Dialer{ProxyAddr: addr, Username: "u", Password: "p"}
	c, err := d.DialContext(ctx, "tcp", "example.com:80")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write([]byte("s5"))
	readLine(t, c, "example.com:80|s5")
	_ = c.Close()

	u, err := d.ListenPacket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	to := netx.AddrFromAddrPort(netip.MustParseAddrPort("198.51.100.9:53"))
	if _, err = u.WriteTo([]byte("q"), to); err != nil {
		t.Fatal(err)
	}
	_ = u.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	n, from, err := u.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "q" || from.String() != to.String() {
		t.Fatalf("udp associate: %q from %v: %v", buf[:n], from, err)
	}
	_ = u.Close()
	if streams := f.streams(); len(streams) != 1 {
		t.Fatalf("UDP association count %d", len(streams))
	}
}

// A stream that fails is SOCKS general failure / HTTP 502; the reason is
// reported.
func TestProxyFailure(t *testing.T) {
	denied := os.ErrPermission
	f := &backend{fail: denied}
	var mu sync.Mutex
	var reasons []error
	l := start(t, Config{Mode: Proxy, OnDialError: func(err error) { mu.Lock(); reasons = append(reasons, err); mu.Unlock() }}, f)
	ctx := deadline(t)
	_, err := (&socks5.Dialer{ProxyAddr: l.Address()}).DialContext(ctx, "tcp", "example.com:80")
	var re *socks5.ReplyError
	if !errors.As(err, &re) || re.Reply != socks5.ReplyGeneralFailure {
		t.Fatalf("socks5: %v", err)
	}
	hc, err := (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hc.Close() }()
	_, _ = hc.Write([]byte("CONNECT 10.1.2.3:22 HTTP/1.1\r\nHost: 10.1.2.3:22\r\n\r\n"))
	resp, err := http.ReadResponse(bufio.NewReader(hc), nil)
	if err != nil || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("CONNECT: %v %v", resp, err)
	}
	_ = resp.Body.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(reasons) != 2 || !errors.Is(reasons[0], denied) || !errors.Is(reasons[1], denied) {
		t.Fatalf("reasons %v", reasons)
	}
}

// fakeTransparent listens on loopback and reports dst as the original
// destination of every connection but the first.
type fakeTransparent struct {
	dst netip.AddrPort
	mu  sync.Mutex
	n   int
}

func (f *fakeTransparent) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	return (&net.ListenConfig{}).Listen(ctx, network, addr)
}

func (f *fakeTransparent) OriginalDestination(_ net.Conn) (netip.AddrPort, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	return f.dst, f.n > 1, nil
}

func (f *fakeTransparent) ListenUDP(ctx context.Context, addr string) (net.Listener, error) {
	pc, err := (&net.ListenConfig{}).ListenPacket(ctx, string(UDP), addr)
	if err != nil {
		return nil, err
	}
	return redirectedUDP{udpflow.NewPacketListener(pc), net.UDPAddrFromAddrPort(f.dst)}, nil
}

// redirectedUDP reports dst as the original destination of every flow.
type redirectedUDP struct {
	*udpflow.PacketListener
	dst *net.UDPAddr
}

func (r redirectedUDP) Accept() (net.Conn, error) {
	c, err := r.PacketListener.Accept()
	if err != nil {
		return nil, err
	}
	return dstConn{c, r.dst}, nil
}

type dstConn struct {
	net.Conn
	dst net.Addr
}

func (c dstConn) LocalAddr() net.Addr { return c.dst }

// transparent: the original destination is the stream's target; a
// connection that was not redirected is closed. Without a platform
// implementation the listener is UNSUPPORTED.
func TestTransparent(t *testing.T) {
	f := &backend{}
	tn := &fakeTransparent{dst: netip.MustParseAddrPort("[::ffff:192.0.2.7]:443")}
	l := start(t, Config{Mode: Transparent, Transparent: tn}, f)
	direct, err := (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	_ = direct.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, readErr := direct.Read(make([]byte, 8)); n != 0 || readErr == nil {
		t.Fatalf("not redirected: %d %v", n, readErr)
	}
	_ = direct.Close()
	c, err := (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = c.Write([]byte("t"))
	readLine(t, c, "192.0.2.7:443|t")

	// A UDP flow on the same port: its stream's fixed target is the
	// original destination.
	u, err := (&net.Dialer{}).DialContext(deadline(t), string(UDP), l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = u.Close() }()
	_, _ = u.Write([]byte("u"))
	_ = u.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	if n, err := u.Read(buf); err != nil || string(buf[:n]) != "192.0.2.7:443|u" {
		t.Fatalf("udp flow: %q %v", buf[:n], err)
	}

	if !TransparentSupported() {
		_, err := listenWith(t.Context(), Config{Mode: Transparent}, f)
		if !errors.Is(err, ErrUnsupported) {
			t.Fatalf("transparent without a platform: %v", err)
		}
	}
}

// A SOCKS5 UDP association idle for UDPIdle on the injected clock ends,
// its stream with it.
func TestProxyUDPIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(0, 0))
		network := memnet.New()
		f := &backend{}
		l := start(t, Config{Clock: clk, Network: network, Mode: Proxy}, f)
		ctl, err := network.Dial(t.Context(), "tcp", l.Address())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close() }()
		u := udpClient(t, network)
		source := netx.AddrFromNetAddr(u.LocalAddr())
		relay, err := (&socks5.Dialer{}).Handshake(t.Context(), ctl, socks5.CmdUDPAssociate, source)
		if err != nil {
			t.Fatal(err)
		}
		dst := netx.AddrFromAddrPort(netip.MustParseAddrPort("198.51.100.9:53"))
		msg, err := socks5.AppendDatagram(nil, dst, []byte("q"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = u.WriteTo(msg, memAddr(relay.String())); err != nil {
			t.Fatal(err)
		}
		if _, _, err = u.ReadFrom(make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
		// The relay records activity after delivering the reply. Let both
		// directions settle before advancing the idle clock.
		synctest.Wait()
		ss := f.streams()
		if len(ss) != 1 {
			t.Fatalf("%d streams", len(ss))
		}
		clk.Advance(time.Minute)
		<-ss[0].closed
	})
}

// Config.Admit: a refused source's connection is closed before any
// stream opens; an admitted one is served.
func TestSourceFilter(t *testing.T) {
	f := &backend{}
	var admit sync.Mutex
	ok := false
	l := start(t, Config{Target: "db:5432", Admit: func(a netip.Addr) bool {
		admit.Lock()
		defer admit.Unlock()
		return ok && a == netip.MustParseAddr("127.0.0.1")
	}}, f)
	c, err := (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, readErr := c.Read(make([]byte, 1)); n != 0 || readErr == nil {
		t.Fatalf("refused source: read %d, %v; want closed", n, readErr)
	}
	_ = c.Close()
	f.mu.Lock()
	opened := len(f.tcp)
	f.mu.Unlock()
	if opened != 0 {
		t.Fatalf("refused source opened %d streams", opened)
	}
	admit.Lock()
	ok = true
	admit.Unlock()
	c, err = (&net.Dialer{}).DialContext(deadline(t), "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = c.Write([]byte("hi"))
	readLine(t, c, "db:5432|hi")
}

func TestTCPDrainKeepsAcceptedFlow(t *testing.T) {
	network := memnet.New()
	l := start(t, Config{Network: network}, &backend{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := network.Dial(ctx, "tcp", l.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	readLine(t, c, "|")
	done := drain(l)
	if extra, err := network.Dial(ctx, "tcp", l.Address()); err == nil {
		_ = extra.Close()
		t.Fatal("accepted a new connection after drain")
	}
	if _, err := c.Write([]byte("existing flow")); err != nil {
		t.Fatal(err)
	}
	readLine(t, c, "existing flow")
	_ = c.Close()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("listener did not finish draining")
	}
}
