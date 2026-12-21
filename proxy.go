package forwardlisten

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/djylb/lifecycle"
	"github.com/djylb/netx"
	"github.com/djylb/netx/httpproxy"
	"github.com/djylb/netx/socks5"
	"github.com/djylb/portmux"
)

type proxyServer struct {
	socks *socks5.Server
	http  *httpproxy.Server
	sniff *portmux.Peeker
}

func (p *proxyServer) serve(ctx context.Context, c net.Conn) {
	conn, protocol, err := p.sniff.Peek(c)
	if err != nil {
		return
	}
	if protocol == 0 {
		_ = p.http.ServeConn(ctx, conn)
	} else {
		_ = p.socks.ServeConn(ctx, conn)
	}
}

func (p *proxyServer) drain(sc *lifecycle.Scope) {
	for _, shutdown := range []func(context.Context) error{p.http.Shutdown, p.socks.Shutdown} {
		_ = sc.Go("proxy.drain", func(ctx context.Context) error { _ = shutdown(ctx); return nil })
	}
}
func (p *proxyServer) Close() error { return errors.Join(p.socks.Close(), p.http.Close()) }

func (l *Listener) newProxy(socket net.PacketConn) *proxyServer {
	s := &socks5.Server{SOCKS4: true, UDPSocket: socket, UDPIdleTimeout: l.cfg.UDPIdle, Clock: l.cfg.Clock}
	h := &httpproxy.Server{}
	if auth := l.cfg.Authenticate; auth != nil {
		check := func(ctx context.Context, c net.Conn, user, password string) (bool, error) {
			return auth(ctx, c, Credentials{User: user, Password: password})
		}
		s.Auth = []socks5.Authenticator{socks5.UserPassAuth{Check: check}}
		h.Auth = []httpproxy.Authenticator{httpproxy.BasicAuth{Check: check}}
	}
	dial := func(ctx context.Context, c net.Conn, dst netx.Addr) (net.Conn, error) {
		remote, err := normalizeDialResult(l.cfg.Dialer.DialContext(ctx, "tcp", dst.String()))
		if err != nil {
			l.fail(err)
			return nil, err
		}
		// Virtual transports may have no bound address to report in a SOCKS reply.
		if remote.LocalAddr() == nil {
			return netx.NewAddrOverrideConn(remote, c.LocalAddr(), c.RemoteAddr()), nil
		}
		return remote, nil
	}
	s.Dial = func(ctx context.Context, r *socks5.Request) (net.Conn, error) {
		c, err := dial(ctx, r.Conn, r.Dst)
		if err != nil {
			return nil, &socks5.ReplyError{Reply: socks5.ReplyGeneralFailure, Err: err}
		}
		return c, nil
	}
	h.Dial = func(ctx context.Context, r *httpproxy.Request) (net.Conn, error) {
		c, err := dial(ctx, r.Conn, r.Dst)
		if err != nil {
			return nil, &httpproxy.StatusError{Code: http.StatusBadGateway, Err: err}
		}
		return c, nil
	}
	s.DialPacket = func(ctx context.Context, _ *socks5.Request) (socks5.PacketConn, error) {
		var pc socks5.PacketConn
		err := ErrUnsupported
		if d, ok := l.cfg.Dialer.(PacketDialer); ok {
			pc, err = normalizeDialResult(d.DialPacket(ctx))
		}
		if err != nil {
			l.fail(err)
			return nil, &socks5.ReplyError{Reply: socks5.ReplyGeneralFailure, Err: err}
		}
		return pc, nil
	}
	logError := func(c net.Conn, err error) {
		l.cfg.Log.Debug("proxy request failed", "peer", c.RemoteAddr(), "err", err)
	}
	s.OnError, h.OnError = logError, logError
	return &proxyServer{socks: s, http: h, sniff: portmux.NewPeeker([]portmux.Matcher{portmux.HTTP1(), portmux.SOCKS5(), portmux.SOCKS4()}, portmux.WithSniffTimeout(socks5.DefaultHandshakeTimeout))}
}
