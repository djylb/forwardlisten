// Package forwardlisten serves local stream and datagram listeners with an
// application-supplied outbound transport.
package forwardlisten

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/djylb/lifecycle"
	"github.com/djylb/netx"
	"github.com/djylb/netx/socks5"
	"github.com/djylb/timeshim"
)

// Mode selects how to obtain the destination of a flow.
type Mode string

// Supported listener modes.
const (
	TCP         Mode = "tcp"
	UDP         Mode = "udp"
	TCPUDP      Mode = "tcp+udp"     // fixed TCP and UDP on the same port
	Proxy       Mode = "proxy"       // HTTP and SOCKS on the same port
	Transparent Mode = "transparent" // original destination of a redirected flow
)

// Dialer opens a connection for network "tcp" or "udp". An empty address
// requests the backend's own fixed destination. UDP connections must preserve
// each datagram (including empty ones) and report a UDP LocalAddr.
// A *net.Dialer can be used directly with explicit destinations.
// The listener owns a returned connection, including one returned with an
// error. A nil connection with no error is treated as a failed dial.
type Dialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// PacketDialer is an optional additional capability of a Dialer. Proxy mode
// refuses UDP ASSOCIATE when it is absent. Each association owns its outbound
// connection. Names remain unresolved until the backend handles the packet.
// Returned connections follow the same ownership rules as Dialer.
type PacketDialer interface {
	DialPacket(ctx context.Context) (socks5.PacketConn, error)
}

// Network supplies listening sockets. A *net.ListenConfig implements it.
type Network interface {
	Listen(ctx context.Context, network, address string) (net.Listener, error)
	ListenPacket(ctx context.Context, network, address string) (net.PacketConn, error)
}

// TransparentBackend opens redirected flows for Transparent mode. ListenUDP returns a listener whose
// accepted connections preserve datagrams, report the original destination
// as a *net.UDPAddr in LocalAddr, and reply from that address.
type TransparentBackend interface {
	Listen(ctx context.Context, network, address string) (net.Listener, error)
	ListenUDP(ctx context.Context, address string) (net.Listener, error)
	OriginalDestination(conn net.Conn) (netip.AddrPort, bool, error)
}

// Credentials are the username and password presented by a proxy client
// through HTTP Basic or SOCKS5 username/password authentication.
type Credentials struct {
	User     string
	Password string
}

// Config describes one listener. Callbacks may run concurrently.
type Config struct {
	// Dialer opens every outbound flow. It is required.
	Dialer Dialer
	// Mode selects the destination source. Zero selects TCP.
	Mode Mode
	// Address is the listening host:port. An empty address or empty host
	// selects loopback; port 0 allocates a port.
	Address string
	// Target is a fixed host:port for TCP, UDP and TCPUDP, or empty for the
	// dialer's own default destination.
	Target string
	// Network supplies listening sockets. Nil uses system sockets.
	Network Network
	// Clock drives UDP idle timers. Nil uses system time.
	Clock timeshim.Clock
	// Transparent opens redirected sockets in Transparent mode. Nil uses the
	// system implementation on Linux.
	Transparent TransparentBackend
	// Scope optionally owns the listener and all flow tasks. When supplied,
	// the context passed to Listen only bounds setup.
	Scope *lifecycle.Scope
	// Ready gates admission until closed, for atomic configuration changes.
	Ready <-chan struct{}
	// Reserve acquires an address before serving. On a change of address
	// (such as port zero), the actual address is acquired before releasing
	// the requested one. Each successful reservation is released once.
	Reserve func(address string) (release func(), err error)
	// Admit checks the source of each new connection or UDP flow.
	Admit func(netip.Addr) bool
	// Authenticate checks HTTP Basic and SOCKS5 username/password credentials.
	// nil permits unauthenticated proxy clients (including SOCKS4).
	Authenticate func(ctx context.Context, c net.Conn, cred Credentials) (bool, error)
	// OnDialError observes outbound failures before protocol error replies.
	OnDialError func(err error)
	// Log receives protocol and relay diagnostics. Nil discards diagnostics.
	Log *slog.Logger
	// UDPIdle bounds inactivity in either direction, including associations.
	// Zero selects one minute. Negative durations are invalid.
	UDPIdle time.Duration
	// UDPFlows bounds fixed and transparent UDP flows. Zero selects 1024,
	// negative selects unlimited.
	UDPFlows int
}

// Errors returned by listener setup. A BindError additionally matches
// ErrAddressInUse when the underlying network or reservation reports a conflict.
// ErrUnsupported also matches errors.ErrUnsupported.
var (
	ErrAddressInUse = errors.New("forwardlisten: address already in use")
	ErrInvalid      = errors.New("forwardlisten: invalid configuration")
	ErrUnsupported  = fmt.Errorf("forwardlisten: unsupported mode or capability: %w", errors.ErrUnsupported)
)

// BindError wraps a failed socket bind or a refused reservation of Address.
type BindError struct {
	Err     error
	Address string
}

func (e *BindError) Error() string {
	return "forwardlisten: bind " + e.Address + ": " + e.Err.Error()
}

// Is recognizes a port conflict reported by the network.
func (e *BindError) Is(target error) bool {
	return target == ErrAddressInUse && netx.IsAddrInUse(e.Err)
}
func (e *BindError) Unwrap() error { return e.Err }

const defaultAddress = "127.0.0.1:0"

func (c *Config) defaults() error {
	if c.Dialer == nil {
		return fmt.Errorf("%w: nil dialer", ErrInvalid)
	}
	if c.Mode == "" {
		c.Mode = TCP
	}
	if c.Address == "" {
		c.Address = defaultAddress
	}
	host, port, err := net.SplitHostPort(c.Address)
	if err != nil {
		return fmt.Errorf("%w: listen address", ErrInvalid)
	}
	if _, err = strconv.ParseUint(port, 10, 16); err != nil {
		return fmt.Errorf("%w: listen port", ErrInvalid)
	}
	if host == "" {
		c.Address = net.JoinHostPort("127.0.0.1", port)
	}
	if c.Target != "" {
		if _, err := netx.ParseAddr(c.Target); err != nil || (c.Mode != TCP && c.Mode != UDP && c.Mode != TCPUDP) {
			return fmt.Errorf("%w: fixed destination", ErrInvalid)
		}
	}
	if c.Authenticate != nil && c.Mode != Proxy {
		return fmt.Errorf("%w: authentication requires proxy mode", ErrInvalid)
	}
	if c.UDPIdle < 0 {
		return fmt.Errorf("%w: negative UDP idle timeout", ErrInvalid)
	}
	if c.UDPIdle == 0 {
		c.UDPIdle = time.Minute
	}
	if c.UDPFlows == 0 {
		c.UDPFlows = 1024
	}
	if c.Network == nil {
		c.Network = &net.ListenConfig{}
	}
	if c.Log == nil {
		c.Log = slog.New(slog.DiscardHandler)
	}
	c.Clock = timeshim.Or(c.Clock)
	return nil
}
