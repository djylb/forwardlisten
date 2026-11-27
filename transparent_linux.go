//go:build linux

package forwardlisten

import (
	"context"
	"net"
	"net/netip"

	"github.com/djylb/netx/transparent"
)

type redirectSockets struct{ maxFlows int }

func systemTransparent(c Config) TransparentBackend { return redirectSockets{c.UDPFlows} }

// TransparentSupported reports whether the system backend supports TCP and UDP redirection.
func TransparentSupported() bool { return true }
func (redirectSockets) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	return transparent.Listen(ctx, network, addr)
}
func (redirectSockets) OriginalDestination(c net.Conn) (netip.AddrPort, bool, error) {
	return transparent.OriginalDestination(c)
}
func (s redirectSockets) ListenUDP(ctx context.Context, addr string) (net.Listener, error) {
	ln, err := transparent.ListenUDPFlows(ctx, "udp", addr, transparent.WithFlowMaxConns(s.maxFlows))
	if err != nil {
		return nil, err
	}
	return ln, nil
}
