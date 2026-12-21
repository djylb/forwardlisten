package forwardlisten

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/djylb/netx/httpproxy"
	"github.com/djylb/netx/socks5"
)

// These are application callback results, not network inputs. A failed
// transport setup may still return an acquired resource that needs closing.
type auditResultConn struct {
	net.Conn
	closes int
}

func (c *auditResultConn) Close() error { c.closes++; return nil }

type auditResultPacket struct {
	socks5.PacketConn
	closes int
}

func (c *auditResultPacket) Close() error { c.closes++; return nil }

type auditPacketDialer struct {
	dialFunc
	packet socks5.PacketConn
	err    error
}

func (d auditPacketDialer) DialPacket(context.Context) (socks5.PacketConn, error) {
	return d.packet, d.err
}

func TestAuditDialErrorReleasesConnection(t *testing.T) {
	for _, mode := range []string{"tcp", "udp", "http", "socks"} {
		t.Run(mode, func(t *testing.T) {
			remote := new(auditResultConn)
			cause := errors.New("transport setup did not finish")
			observed := 0
			cfg := Config{
				Dialer: dialFunc(func(context.Context, string, string) (net.Conn, error) {
					return remote, cause
				}),
				OnDialError: func(err error) {
					observed++
					if !errors.Is(err, cause) {
						t.Errorf("lost dial cause: %v", err)
					}
				},
			}
			if err := cfg.defaults(); err != nil {
				t.Fatal(err)
			}
			l := &Listener{cfg: cfg}
			switch mode {
			case "tcp":
				l.serveTCP(t.Context(), nil)
			case "udp":
				l.serveUDP(t.Context(), nil)
			case "http":
				_, _ = l.newProxy(nil).http.Dial(t.Context(), new(httpproxy.Request))
			case "socks":
				_, _ = l.newProxy(nil).socks.Dial(t.Context(), new(socks5.Request))
			}
			if remote.closes != 1 || observed != 1 {
				t.Fatalf("connection closes = %d, error notifications = %d; want 1 each", remote.closes, observed)
			}
		})
	}
}

func TestAuditProxyRejectsMissingConnection(t *testing.T) {
	for _, kind := range []string{"nil", "typed_nil"} {
		t.Run(kind, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("missing callback result must produce an error, panicked: %v", p)
				}
			}()
			l := &Listener{cfg: Config{Dialer: dialFunc(func(context.Context, string, string) (net.Conn, error) {
				if kind == "typed_nil" {
					return (*auditResultConn)(nil), nil
				}
				return nil, nil
			})}}
			if err := l.cfg.defaults(); err != nil {
				t.Fatal(err)
			}
			conn, err := l.newProxy(nil).socks.Dial(t.Context(), new(socks5.Request))
			if conn != nil || err == nil {
				t.Fatalf("dial = (%T, %v), want nil and error", conn, err)
			}
		})
	}
}

func TestAuditPacketDialErrorReleasesConnection(t *testing.T) {
	remote := new(auditResultPacket)
	cause := errors.New("packet setup did not finish")
	l := &Listener{cfg: Config{Dialer: auditPacketDialer{packet: remote, err: cause}}}
	if err := l.cfg.defaults(); err != nil {
		t.Fatal(err)
	}
	packet, err := l.newProxy(nil).socks.DialPacket(t.Context(), new(socks5.Request))
	if packet != nil || !errors.Is(err, cause) || remote.closes != 1 {
		t.Fatalf("dial = (%T, %v), closes = %d; want original error and one close", packet, err, remote.closes)
	}
}
