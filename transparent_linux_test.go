//go:build linux

package forwardlisten

import (
	"errors"
	"net"
	"os"
	"testing"
)

// The system backend either binds the actual TCP/UDP pair or preserves the
// kernel error on a host without transparent socket privileges.
func TestSystemTransparentBind(t *testing.T) {
	l, err := listenWith(t.Context(), Config{Mode: Transparent}, &net.Dialer{})
	if err != nil {
		if _, ok := errors.AsType[*BindError](err); !ok || !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
		t.Logf("transparent socket privilege unavailable: %v", err)
		return
	}
	ap := l.Address()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	n := &net.ListenConfig{}
	tcp, err := n.Listen(t.Context(), "tcp", ap)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tcp.Close() }()
	udp, err := n.ListenPacket(t.Context(), "udp", ap)
	if err != nil {
		t.Fatal(err)
	}
	_ = udp.Close()
}
