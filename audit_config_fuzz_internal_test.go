package forwardlisten

import (
	"context"
	"net"
	"strconv"
	"testing"

	"github.com/djylb/netx/socks5"
)

// Exercise normal, valid configurations without binding a socket.
func FuzzAuditValidConfig(f *testing.F) {
	f.Add(uint16(0), uint16(80), uint8(0), true)
	f.Add(uint16(65535), uint16(65535), uint8(4), false)
	f.Fuzz(func(t *testing.T, listenPort, targetPort uint16, selection uint8, emptyHost bool) {
		modes := []Mode{TCP, UDP, TCPUDP, Proxy, Transparent}
		mode := modes[int(selection)%len(modes)]
		host := "127.0.0.1"
		if emptyHost {
			host = ""
		}
		port := strconv.FormatUint(uint64(listenPort), 10)
		cfg := Config{Dialer: &net.Dialer{}, Mode: mode, Address: net.JoinHostPort(host, port)}
		if mode != Proxy && mode != Transparent {
			cfg.Target = net.JoinHostPort("192.0.2.1", strconv.FormatUint(uint64(max(targetPort, 1)), 10))
		}
		if err := cfg.defaults(); err != nil {
			t.Fatal(err)
		}
		if cfg.Address != net.JoinHostPort("127.0.0.1", port) {
			t.Fatal("loopback default changed the requested port")
		}
		address, target := cfg.Address, cfg.Target
		if err := cfg.defaults(); err != nil || cfg.Address != address || cfg.Target != target {
			t.Fatal("defaulting is not stable")
		}
	})
}

type auditBenchmarkConn struct {
	net.Conn
	addr net.Addr
}

func (c *auditBenchmarkConn) LocalAddr() net.Addr { return c.addr }

func BenchmarkAuditProxyDial(b *testing.B) {
	remote := &auditBenchmarkConn{addr: &net.TCPAddr{}}
	l := &Listener{cfg: Config{Dialer: dialFunc(func(context.Context, string, string) (net.Conn, error) {
		return remote, nil
	})}}
	if err := l.cfg.defaults(); err != nil {
		b.Fatal(err)
	}
	proxy := l.newProxy(nil)
	req := new(socks5.Request)
	ctx := b.Context()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := proxy.socks.Dial(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}
