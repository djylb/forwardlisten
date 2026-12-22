package forwardlisten

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/djylb/lifecycle"
	"github.com/djylb/netx"
	"github.com/djylb/netx/udpflow"
	"github.com/djylb/timeshim"
)

// Listener owns the bound sockets, their reservation and the admitted flows.
type Listener struct {
	groupReady <-chan struct{}
	onRelease  func(*Listener) // after the sockets and the reservation are released

	cfg       Config
	acceptErr error
	sc        *lifecycle.Scope
	addr      string
	tcp       net.Listener
	udp       net.Listener
	proxy     *proxyServer
	release   func()
	closeErr  error
	mu        sync.Mutex
	udpFlows  int
	flows     int64
	closed    chan struct{}
	closing   bool
	draining  bool
}

// Listen binds all required sockets before admitting any flow. It returns
// after setup. The listener runs until ctx ends (or Scope closes), Drain
// completes, Close is called or accepting fails. A failed setup releases all
// acquisitions.
func Listen(ctx context.Context, cfg Config) (*Listener, error) {
	return listen(ctx, cfg, nil, nil)
}

// ListenGroup binds several listeners transactionally. Results follow the
// input order and can be drained individually. No member admits a flow
// until all binds succeed and its own Ready gate opens. Use a Set to keep
// the listeners that opened when others fail.
func ListenGroup(ctx context.Context, configs []Config) ([]*Listener, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ready := make(chan struct{})
	listeners := make([]*Listener, 0, len(configs))
	for _, cfg := range configs {
		l, err := listen(ctx, cfg, ready, nil)
		if err != nil {
			closeListeners(listeners)
			return nil, err
		}
		listeners = append(listeners, l)
	}
	for _, l := range listeners {
		if err := l.sc.Context().Err(); err != nil {
			closeListeners(listeners)
			return nil, err
		}
	}
	close(ready)
	return listeners, nil
}

func closeListeners(listeners []*Listener) {
	for _, l := range listeners {
		if l != nil {
			_ = l.Close()
		}
	}
}

func listen(ctx context.Context, cfg Config, ready <-chan struct{}, onRelease func(*Listener)) (*Listener, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	l := &Listener{cfg: cfg, groupReady: ready, onRelease: onRelease, closed: make(chan struct{})}
	if cfg.Scope == nil {
		l.sc = lifecycle.New(ctx, lifecycle.CancelOnError())
	} else {
		sc, err := cfg.Scope.Child("forwardlisten", lifecycle.CancelOnError())
		if err != nil {
			return nil, err
		}
		l.sc = sc
	}
	bindCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.sc.Context(), cancel) //nolint:contextcheck // The bind must stop when either the caller or the owning scope ends.
	defer func() { stop(); cancel() }()
	if err := l.open(bindCtx); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err := bindCtx.Err(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if _, err := l.sc.Add(l); err != nil {
		return nil, err
	}
	if err := l.start(); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}

func (l *Listener) reserve(addr string) error {
	if l.cfg.Reserve == nil {
		return nil
	}
	release, err := l.cfg.Reserve(addr)
	if err != nil {
		return &BindError{Err: err, Address: addr}
	}
	if l.release != nil {
		l.release()
	}
	l.release = release
	return nil
}

func (l *Listener) open(ctx context.Context) error {
	addr := l.cfg.Address
	if err := l.reserve(addr); err != nil {
		return err
	}
	tcp := func(a string) (net.Listener, error) { return l.cfg.Network.Listen(ctx, "tcp", a) }
	udp := func(a string) (net.PacketConn, error) { return l.cfg.Network.ListenPacket(ctx, "udp", a) }
	var pc net.PacketConn
	var err error
	switch l.cfg.Mode {
	case TCP:
		l.tcp, err = tcp(addr)
	case UDP:
		pc, err = udp(addr)
	case Proxy, TCPUDP:
		l.tcp, pc, err = listenPair(ctx, addr, tcp, udp, net.PacketConn.LocalAddr)
	case Transparent:
		if l.cfg.Transparent == nil {
			l.cfg.Transparent = systemTransparent(l.cfg)
		}
		if l.cfg.Transparent == nil {
			return ErrUnsupported
		}
		tn := l.cfg.Transparent
		l.tcp, l.udp, err = listenPair(ctx, addr, func(a string) (net.Listener, error) { return tn.Listen(ctx, "tcp", a) }, func(a string) (net.Listener, error) { return tn.ListenUDP(ctx, a) }, net.Listener.Addr)
	default:
		return ErrUnsupported
	}
	if err != nil {
		return &BindError{Err: err, Address: addr}
	}
	if pc != nil {
		l.addr = pc.LocalAddr().String()
		if l.cfg.Mode == Proxy {
			l.proxy = l.newProxy(pc)
		} else {
			l.udp = udpflow.NewPacketListener(pc, udpflow.WithPacketMaxConns(l.cfg.UDPFlows))
		}
	}
	if l.tcp != nil {
		l.addr = l.tcp.Addr().String()
	}
	if l.addr != addr {
		return l.reserve(l.addr)
	}
	return nil
}

// ephemeralAttempts bounds the port-0 pair search independently of the
// longer-lived bind retry.
//
// For port 0 one protocol lets the system pick the port and the other binds
// the same number; when that second bind fails the port is ours, not the
// caller's, so the pair is dropped and another tried. The picking protocol
// alternates: each system pick avoids only its own protocol's reserved
// ranges (Windows excluded port ranges are per protocol and refuse the
// other protocol with WSAEACCES), and Windows hands out ephemeral ports
// sequentially, so a run of picks by one protocol can walk straight through
// a range the other one excludes.
const ephemeralAttempts = 32

// listenPair binds a TCP listener and its UDP companion on one address.
// udpAddr reports the bound address of the UDP side.
func listenPair[U io.Closer](ctx context.Context, addr string, tcp func(string) (net.Listener, error), udp func(string) (U, error), udpAddr func(U) net.Addr) (net.Listener, U, error) {
	var zero U
	_, port, _ := net.SplitHostPort(addr)
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, zero, err
		}
		var (
			ln    net.Listener
			u     U
			final bool
			err   error
		)
		if port != "0" || attempt%2 == 1 {
			ln, u, final, err = tcpFirst(addr, tcp, udp)
		} else {
			ln, u, final, err = udpFirst(addr, tcp, udp, udpAddr)
		}
		if err == nil {
			return ln, u, nil
		}
		if final || port != "0" || attempt == ephemeralAttempts {
			return nil, zero, err
		}
	}
}

// tcpFirst binds TCP on addr, then UDP on the address TCP got. final reports
// that the first bind failed, which ends the search; a failed second bind
// releases the first and leaves the retry to the caller.
func tcpFirst[U io.Closer](addr string, tcp func(string) (net.Listener, error), udp func(string) (U, error)) (net.Listener, U, bool, error) {
	var zero U
	ln, err := tcp(addr)
	if err != nil {
		return nil, zero, true, err
	}
	u, err := udp(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		return nil, zero, false, err
	}
	return ln, u, false, nil
}

// udpFirst is tcpFirst with the protocols swapped.
func udpFirst[U io.Closer](addr string, tcp func(string) (net.Listener, error), udp func(string) (U, error), udpAddr func(U) net.Addr) (net.Listener, U, bool, error) {
	var zero U
	u, err := udp(addr)
	if err != nil {
		return nil, zero, true, err
	}
	ln, err := tcp(udpAddr(u).String())
	if err != nil {
		_ = u.Close()
		return nil, zero, false, err
	}
	return ln, u, false, nil
}

func (l *Listener) start() error {
	if l.udp != nil {
		if err := l.accept(l.udp, true, l.serveUDP); err != nil {
			return err
		}
	}
	if l.tcp == nil {
		return nil
	}
	if l.proxy != nil {
		return l.accept(l.tcp, false, l.proxy.serve)
	}
	return l.accept(l.tcp, false, l.serveTCP)
}

func (l *Listener) accept(ln net.Listener, udp bool, serve func(context.Context, net.Conn)) error {
	return l.sc.Go("accept", func(ctx context.Context) error {
		for _, gate := range []<-chan struct{}{l.groupReady, l.cfg.Ready} {
			if gate == nil {
				continue
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return nil
			}
		}
		for {
			c, err := netx.Accept(ctx, ln)
			if err != nil {
				l.acceptFailed(ctx, err)
				return nil
			}
			if !l.admit(c, udp) {
				continue
			}
			if err := l.sc.Go("flow", func(ctx context.Context) error {
				defer l.finishFlow(udp)
				stop := context.AfterFunc(ctx, func() { _ = c.Close() })
				defer stop()
				defer func() { _ = c.Close() }()
				serve(ctx, c)
				return nil
			}); err != nil {
				_ = c.Close()
				l.finishFlow(udp)
				return err
			}
		}
	})
}

func (l *Listener) acceptFailed(ctx context.Context, err error) {
	l.mu.Lock()
	active := !l.draining && ctx.Err() == nil
	if active {
		l.draining = true
	}
	if active {
		l.acceptErr = err
	}
	l.mu.Unlock()
	if active {
		_ = l.Close()
	}
}

// admit counts c as a flow, or closes it if it is refused or Admit panics.
func (l *Listener) admit(c net.Conn, udp bool) bool {
	admitted := false
	defer func() {
		if !admitted {
			_ = c.Close()
		}
	}()
	if l.cfg.Admit != nil {
		src := netx.AddrFromNetAddr(c.RemoteAddr()).IP
		if !src.IsValid() || !l.cfg.Admit(src.Unmap()) {
			return false
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.draining || (udp && l.cfg.UDPFlows > 0 && l.udpFlows >= l.cfg.UDPFlows) {
		return false
	}
	if udp {
		l.udpFlows++
	}
	l.flows++
	admitted = true
	return true
}

func (l *Listener) finishFlow(udp bool) {
	l.mu.Lock()
	if udp {
		l.udpFlows--
	}
	l.flows--
	last := l.draining && l.flows == 0
	l.mu.Unlock()
	if last {
		_ = l.Close()
	}
}

// Address returns the bound host:port.
func (l *Listener) Address() string { return l.addr }

// Flows counts admitted connections and UDP flows, including pending dials.
func (l *Listener) Flows() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.flows
}

// Drain stops admission, lets existing flows finish and then releases the
// listener. Done closes after sockets, reservations and flows end.
func (l *Listener) Drain() {
	l.mu.Lock()
	start := !l.draining
	l.draining = true
	idle := l.flows == 0
	l.mu.Unlock()
	switch {
	case !start:
	case idle:
		_ = l.Close()
	default:
		if l.tcp != nil {
			_ = l.tcp.Close()
		}
		if l.proxy != nil {
			l.proxy.drain(l.sc)
		}
	}
}

// Done closes after the listener has stopped and its sockets, reservations,
// flow goroutines and callbacks have finished, whatever stopped it.
func (l *Listener) Done() <-chan struct{} { return l.sc.Finished() }

// Err returns the accept error that stopped an active listener. It is nil
// while the listener runs and after a stop by Close, Drain or cancellation.
func (l *Listener) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.acceptErr
}

// Close cancels in-flight dials and flows. Concurrent callers all wait for
// socket closure and reservation release. Done also waits for flow
// goroutines and callbacks to return.
func (l *Listener) Close() error {
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		<-l.closed
		return l.closeErr
	}
	l.closing, l.draining = true, true
	l.mu.Unlock()
	l.sc.Close(nil)
	defer close(l.closed)
	var errs []error
	closeOne := func(c io.Closer) {
		if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	if l.tcp != nil {
		closeOne(l.tcp)
	}
	if l.udp != nil {
		closeOne(l.udp)
	}
	if l.proxy != nil {
		closeOne(l.proxy)
	}
	if l.release != nil {
		l.release()
	}
	l.closeErr = errors.Join(errs...)
	if l.onRelease != nil {
		l.onRelease(l)
	}
	return l.closeErr
}

func (l *Listener) fail(err error) {
	if l.cfg.OnDialError != nil {
		l.cfg.OnDialError(err)
	} else {
		l.cfg.Log.Info("outbound dial failed", "err", err)
	}
}
func (l *Listener) serveTCP(ctx context.Context, c net.Conn) {
	target := l.cfg.Target
	if l.cfg.Mode == Transparent {
		dst, redirected, err := l.cfg.Transparent.OriginalDestination(c)
		if err != nil || !redirected || !dst.IsValid() {
			l.cfg.Log.Debug("no redirected TCP destination", "err", err)
			return
		}
		target = netip.AddrPortFrom(dst.Addr().Unmap(), dst.Port()).String()
	}
	remote, err := normalizeDialResult(l.cfg.Dialer.DialContext(ctx, "tcp", target))
	if err != nil {
		l.fail(err)
		return
	}
	if _, _, err := netx.Relay(ctx, c, remote, netx.WithRelayHalfClose()); err != nil {
		l.cfg.Log.Debug("TCP relay ended", "err", err)
	}
}
func (l *Listener) serveUDP(ctx context.Context, c net.Conn) {
	target := l.cfg.Target
	if l.cfg.Mode == Transparent {
		dst, ok := c.LocalAddr().(*net.UDPAddr)
		if !ok || !dst.AddrPort().IsValid() {
			return
		}
		target = netx.AddrFromAddrPort(dst.AddrPort()).String()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := l.cfg.Clock.AfterFunc(l.cfg.UDPIdle, func() { cancel(netx.ErrRelayIdle) })
	defer timer.Stop()
	remote, err := normalizeDialResult(l.cfg.Dialer.DialContext(ctx, "udp", target))
	if err != nil {
		l.fail(err)
		return
	}
	packets := &activePackets{Conn: remote, timer: timer, idle: l.cfg.UDPIdle}
	if _, _, err := netx.Relay(ctx, c, packets); err != nil {
		l.cfg.Log.Debug("UDP relay ended", "err", err)
	}
}

// The idle interval counts datagrams, including a successful zero-byte
// read or write. The same timer bounds an outbound dial that has stalled.
type activePackets struct {
	net.Conn
	timer timeshim.Timer
	idle  time.Duration
}

func (p *activePackets) Read(b []byte) (int, error) {
	n, err := p.Conn.Read(b)
	if err == nil {
		p.timer.Reset(p.idle)
	}
	return n, err
}
func (p *activePackets) Write(b []byte) (int, error) {
	n, err := p.Conn.Write(b)
	if err == nil {
		p.timer.Reset(p.idle)
	}
	return n, err
}
func (p *activePackets) Abort(err error) { netx.Abort(p.Conn, err) }
