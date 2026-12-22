package forwardlisten

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/lifecycle"
	"github.com/djylb/netx/memnet"
	"github.com/djylb/timeshim"
)

// busyNet types memnet's conflicts as a system network does and can refuse
// an address for another reason.
type busyNet struct {
	*memnet.Net
	mu     sync.Mutex
	denied map[string]error
	binds  int
}

func (n *busyNet) deny(addr string, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.denied == nil {
		n.denied = map[string]error{}
	}
	n.denied[addr] = err
}

func (n *busyNet) attempts() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.binds
}

func (n *busyNet) refusal(addr string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.binds++
	return n.denied[addr]
}

func (n *busyNet) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	if err := n.refusal(addr); err != nil {
		return nil, err
	}
	l, err := n.Net.Listen(ctx, network, addr)
	if err != nil {
		return nil, errors.Join(ErrAddressInUse, err)
	}
	return l, nil
}

func (n *busyNet) ListenPacket(ctx context.Context, network, addr string) (net.PacketConn, error) {
	if err := n.refusal(addr); err != nil {
		return nil, err
	}
	p, err := n.Net.ListenPacket(ctx, network, addr)
	if err != nil {
		return nil, errors.Join(ErrAddressInUse, err)
	}
	return p, nil
}

func newSet(t *testing.T, cfg SetConfig) *Set {
	t.Helper()
	s, err := NewSet(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
		<-s.Done()
	})
	return s
}

func addTo(t *testing.T, s *Set, configs ...Config) []*Member {
	t.Helper()
	members, err := s.Add(t.Context(), configs...)
	if err != nil {
		t.Fatal(err)
	}
	return members
}

const (
	setPort1 = "127.0.0.1:27015"
	setPort2 = "127.0.0.1:27016"
	setPort3 = "127.0.0.1:27017"
)

// checkMembers compares the members with their configurations: all listen
// except the one at index taken, which waits for its next attempt.
func checkMembers(t *testing.T, members []*Member, taken int, retryAt time.Time) {
	t.Helper()
	for i, m := range members {
		st, cfg := m.Status(), m.cfg
		if i != taken {
			if want := (MemberStatus{Mode: cfg.Mode, Requested: cfg.Address, Address: cfg.Address}); st != want {
				t.Fatalf("member %d: %+v", i, st)
			}
			continue
		}
		be, ok := errors.AsType[*BindError](st.Err)
		if !ok || be.Address != cfg.Address || !errors.Is(st.Err, ErrAddressInUse) {
			t.Fatal(st.Err)
		}
		st.Err = nil
		if want := (MemberStatus{Mode: cfg.Mode, Requested: cfg.Address, RetryAt: retryAt}); st != want {
			t.Fatalf("taken: %+v", st)
		}
	}
}

func TestSetKeepsOpenedAndRetriesTaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		clk := timeshim.NewFake(time.Unix(0, 0))
		held, err := network.ListenPacket(t.Context(), string(UDP), setPort2)
		if err != nil {
			t.Fatal(err)
		}
		var changes [][]*Member
		s := newSet(t, SetConfig{Clock: clk, RetryInterval: time.Second, OnChange: func(m []*Member) { changes = append(changes, m) }})
		cfg := Config{Dialer: &backend{}, Network: network}
		configs := make([]Config, 6)
		for i := range configs {
			cfg.Address, cfg.Mode = []string{setPort1, setPort2, setPort3}[i/2], []Mode{TCP, UDP}[i%2]
			configs[i] = cfg
		}
		members := addTo(t, s, configs...)
		const taken = 3 // UDP on the second port
		checkMembers(t, members, taken, clk.Now().Add(time.Second))
		c, err := network.Dial(t.Context(), string(TCP), setPort2)
		if err != nil {
			t.Fatal("neighbor protocol does not serve", err)
		}
		defer func() { _ = c.Close() }()
		if _, err = io.ReadFull(c, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if members[2].Flows() != 1 || members[taken].Flows() != 0 {
			t.Fatal("flows")
		}
		clk.Advance(time.Second) // still taken: no change to report
		synctest.Wait()
		checkMembers(t, members, taken, clk.Now().Add(time.Second))
		if len(changes) != 0 {
			t.Fatal("reported an unchanged failure")
		}
		_ = held.Close()
		clk.Advance(time.Second)
		synctest.Wait()
		checkMembers(t, members, -1, time.Time{})
		if len(changes) != 1 || !slices.Equal(changes[0], members[taken:taken+1]) {
			t.Fatal(changes)
		}
		attempts := network.attempts()
		clk.Advance(time.Hour)
		synctest.Wait()
		if network.attempts() != attempts {
			t.Fatal("retried with nothing to open")
		}
	})
}

// Only a conflict is worth an unattended attempt. A changed reason is a
// change, and Retry covers every failure.
func TestSetRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		clk := timeshim.NewFake(time.Unix(0, 0))
		changed := 0
		s := newSet(t, SetConfig{Clock: clk, OnChange: func(m []*Member) { changed += len(m) }})
		network.deny(setPort1, os.ErrPermission)
		network.deny(setPort2, ErrAddressInUse)
		cfg := Config{Dialer: &backend{}, Network: network}
		first, second := cfg, cfg
		first.Address, second.Address = setPort1, setPort2
		members := addTo(t, s, first, second)
		if st := members[0].Status(); !errors.Is(st.Err, os.ErrPermission) || !st.RetryAt.IsZero() {
			t.Fatal(st)
		}
		network.deny(setPort1, nil)
		network.deny(setPort2, os.ErrPermission)
		clk.Advance(defaultRetryInterval)
		synctest.Wait()
		if members[0].Status().Err == nil || !errors.Is(members[1].Status().Err, os.ErrPermission) || changed != 1 {
			t.Fatal(members[0].Status(), members[1].Status(), changed)
		}
		network.deny(setPort2, nil)
		if err := s.Retry(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if members[0].Status().Err != nil || members[1].Status().Err != nil || changed != 3 {
			t.Fatal(members[0].Status(), members[1].Status(), changed)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.Retry(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

type failingListener struct {
	net.Listener
	fail chan error
}

func (l failingListener) Accept() (net.Conn, error) { return nil, <-l.fail }

type failingNet struct {
	*busyNet
	fail  chan error
	first atomic.Bool
}

func (n *failingNet) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	l, err := n.busyNet.Listen(ctx, network, addr)
	if err != nil || n.first.Swap(true) {
		return l, err
	}
	return failingListener{l, n.fail}, nil
}

func TestSetReopensAfterAcceptFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &failingNet{busyNet: &busyNet{Net: memnet.New()}, fail: make(chan error, 1)}
		clk := timeshim.NewFake(time.Unix(0, 0))
		broken := io.ErrUnexpectedEOF
		var states []error
		s := newSet(t, SetConfig{Clock: clk, OnChange: func(m []*Member) { states = append(states, m[0].Status().Err) }})
		m := addTo(t, s, Config{Dialer: &backend{}, Network: network, Address: setPort1})[0]
		network.fail <- broken
		synctest.Wait()
		if st := m.Status(); !errors.Is(st.Err, broken) || !st.RetryAt.Equal(clk.Now().Add(defaultRetryInterval)) {
			t.Fatal(st)
		}
		clk.Advance(defaultRetryInterval)
		synctest.Wait()
		if st := m.Status(); st.Err != nil || len(states) != 2 || !errors.Is(states[0], broken) || states[1] != nil {
			t.Fatal(st, states)
		}
	})
}

// A panic in a callback stops one listener, which is reported and reopened.
func TestSetReopensAfterPanic(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode Mode
		set  func(*Config, func())
	}{
		{"dial", TCP, func(c *Config, fail func()) {
			c.Dialer = dialFunc(func(context.Context, string, string) (net.Conn, error) { fail(); return nil, net.ErrClosed })
		}},
		{"admit", TCP, func(c *Config, fail func()) { c.Admit = func(netip.Addr) bool { fail(); return false } }},
		{"authenticate", Proxy, func(c *Config, fail func()) {
			c.Authenticate = func(context.Context, net.Conn, Credentials) (bool, error) { fail(); return false, nil }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				network := &busyNet{Net: memnet.New()}
				clk := timeshim.NewFake(time.Unix(0, 0))
				var states []error
				s := newSet(t, SetConfig{Clock: clk, OnChange: func(m []*Member) { states = append(states, m[0].Status().Err) }})
				cfg := Config{Dialer: &backend{}, Network: network, Mode: tc.mode, Address: setPort1}
				other := cfg
				other.Address = setPort2
				tc.set(&cfg, func() { panic(io.ErrUnexpectedEOF) })
				members := addTo(t, s, cfg, other)
				c, err := network.DialFrom(t.Context(), string(TCP), netip.MustParseAddr("192.0.2.1"), setPort1)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = c.Close() }()
				go func() {
					_, _ = io.WriteString(c, "CONNECT a:1 HTTP/1.1\r\nHost: a:1\r\nProxy-Authorization: Basic dTpw\r\n\r\n")
				}()
				synctest.Wait()
				st := members[0].Status()
				if _, ok := errors.AsType[*lifecycle.PanicError](st.Err); !ok || !errors.Is(st.Err, io.ErrUnexpectedEOF) || !st.RetryAt.Equal(clk.Now().Add(defaultRetryInterval)) {
					t.Fatal(st)
				}
				if network.Listening(setPort1) || members[1].Status().Err != nil {
					t.Fatal("not confined to one listener")
				}
				if _, err = c.Read(make([]byte, 1)); err == nil {
					t.Fatal("connection left open")
				}
				clk.Advance(defaultRetryInterval)
				synctest.Wait()
				if st = members[0].Status(); st.Err != nil || len(states) != 2 || !errors.Is(states[0], io.ErrUnexpectedEOF) || states[1] != nil {
					t.Fatal(st, states)
				}
			})
		})
	}
}

// firedClock hands its calls to the test and stops none of them, like timers
// that have fired and whose calls have yet to run.
type firedClock struct{ calls []func() }

func (*firedClock) Now() time.Time { return time.Unix(0, 0) }

func (c *firedClock) AfterFunc(_ time.Duration, f func()) timeshim.Timer {
	c.calls = append(c.calls, f)
	return firedTimer{}
}

type firedTimer struct{}

func (firedTimer) Stop() bool               { return false }
func (firedTimer) Reset(time.Duration) bool { return false }

// A call of a replaced timer neither retries nor starts a second chain.
func TestSetIgnoresReplacedTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		clk := &firedClock{}
		s := newSet(t, SetConfig{Clock: clk})
		network.deny(setPort1, ErrAddressInUse)
		network.deny(setPort2, ErrAddressInUse)
		cfg := Config{Dialer: &backend{}, Network: network, Address: setPort1}
		addTo(t, s, cfg)
		network.deny(setPort1, nil)
		if err := s.Retry(t.Context()); err != nil {
			t.Fatal(err)
		}
		cfg.Address = setPort2
		waiting := addTo(t, s, cfg)[0]
		for i, want := range []struct{ binds, timers int }{{3, 2}, {4, 3}} {
			clk.calls[i]()
			synctest.Wait()
			if binds := network.attempts(); binds != want.binds || len(clk.calls) != want.timers || waiting.Status().RetryAt.IsZero() {
				t.Fatal(i, binds, len(clk.calls), waiting.Status())
			}
		}
	})
}

// Members can be replaced while others serve, and a removed member never
// comes back.
func TestSetReplaceAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		clk := timeshim.NewFake(time.Unix(0, 0))
		s := newSet(t, SetConfig{Clock: clk, OnChange: func([]*Member) { t.Error("reported a removal") }})
		cfg := Config{Dialer: &backend{}, Network: network, Address: setPort1}
		other := cfg
		other.Address = setPort2
		network.deny(setPort2, ErrAddressInUse)
		members := addTo(t, s, cfg, other)
		c, err := network.Dial(t.Context(), string(TCP), setPort1)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		old, waiting := members[0], members[1]
		old.Drain()
		waiting.Drain()
		network.deny(setPort2, nil)
		clk.Advance(time.Hour)
		synctest.Wait()
		if network.Listening(setPort1) || network.Listening(setPort2) || old.Flows() != 1 {
			t.Fatal("drain kept a listener or cut a flow")
		}
		for _, m := range members {
			if st := m.Status(); !errors.Is(st.Err, net.ErrClosed) || st.Address != "" || !st.RetryAt.IsZero() {
				t.Fatal(st)
			}
		}
		next := addTo(t, s, cfg)[0]
		if err = next.Status().Err; err != nil {
			t.Fatal(err)
		}
		s.Drain()
		synctest.Wait()
		select {
		case <-s.Done():
			t.Fatal("done with a flow left")
		default:
		}
		binds := network.attempts()
		_, err = s.Add(t.Context(), cfg)
		if retried := s.Retry(t.Context()); !errors.Is(err, net.ErrClosed) || !errors.Is(retried, net.ErrClosed) || network.attempts() != binds {
			t.Fatal(err, retried)
		}
		_ = c.Close()
		<-s.Done()
		if old.Flows() != 0 {
			t.Fatal("flow left")
		}
	})
}

// A removal or shutdown waits for a bind under way and leaves no socket.
func TestSetCloseDuringBind(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(*Set, *Member) error
	}{
		{"member", func(_ *Set, m *Member) error { return m.Close() }},
		{"set", func(s *Set, _ *Member) error { return s.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				network := &busyNet{Net: memnet.New()}
				var calls, released atomic.Int32
				entered, proceed := make(chan struct{}), make(chan struct{})
				cfg := Config{Dialer: &backend{}, Network: network, Address: setPort1, Reserve: func(string) (func(), error) {
					if calls.Add(1) == 1 {
						return nil, ErrAddressInUse
					}
					close(entered)
					<-proceed
					return func() { released.Add(1) }, nil
				}}
				clk := timeshim.NewFake(time.Unix(0, 0))
				s := newSet(t, SetConfig{Clock: clk})
				m := addTo(t, s, cfg)[0]
				clk.Advance(defaultRetryInterval)
				<-entered
				done := make(chan error, 1)
				go func() { done <- tc.close(s, m) }()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatal("returned during the bind", err)
				default:
				}
				close(proceed)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if network.Listening(setPort1) || released.Load() != 1 || !errors.Is(m.Status().Err, net.ErrClosed) {
					t.Fatal("bind survived", released.Load(), m.Status())
				}
			})
		})
	}
}

func TestSetRejectsWithoutAdding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		s := newSet(t, SetConfig{})
		good := Config{Dialer: &backend{}, Network: network, Address: setPort1}
		scoped, bad := good, good
		scoped.Scope, bad.Dialer = lifecycle.New(t.Context(), lifecycle.CancelOnError()), nil
		for _, cfg := range []Config{scoped, bad} {
			if m, err := s.Add(t.Context(), good, cfg); m != nil || !errors.Is(err, ErrInvalid) {
				t.Fatal(m, err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		stopping := good
		stopping.Address = setPort2
		stopping.Reserve = func(string) (func(), error) { cancel(); return func() {}, nil }
		if m, err := s.Add(ctx, good, stopping); m != nil || !errors.Is(err, context.Canceled) {
			t.Fatal(m, err)
		}
		if network.Listening(setPort1) || network.Listening(setPort2) {
			t.Fatal("a rejected call left a socket")
		}
		if _, err := NewSet(ctx, SetConfig{}); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestSetEndsWithItsOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := &busyNet{Net: memnet.New()}
		owner := lifecycle.New(t.Context(), lifecycle.CancelOnError())
		s := newSet(t, SetConfig{Scope: owner, OnChange: func([]*Member) { t.Error("reported the shutdown") }})
		m := addTo(t, s, Config{Dialer: &backend{}, Network: network, Address: setPort1})[0]
		owner.Close(nil)
		<-owner.Finished()
		if !errors.Is(m.Status().Err, net.ErrClosed) || network.Listening(setPort1) {
			t.Fatal(m.Status())
		}
		if _, err := NewSet(t.Context(), SetConfig{Scope: owner}); !errors.Is(err, lifecycle.ErrClosed) {
			t.Fatal(err)
		}
	})
}

// Concurrent use leaves no socket behind, whatever the interleaving.
func TestSetConcurrentUse(t *testing.T) {
	network := &busyNet{Net: memnet.New()}
	addrs := []string{setPort1, setPort2, setPort3}
	s := newSet(t, SetConfig{RetryInterval: time.Millisecond, OnChange: func(changed []*Member) {
		for _, m := range changed {
			_ = m.Status()
		}
	}})
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			for i := range 25 {
				members, err := s.Add(t.Context(), Config{Dialer: &backend{}, Network: network, Mode: TCPUDP, Address: addrs[(worker+i)%len(addrs)]})
				if err != nil {
					t.Error(err)
					return
				}
				if err = s.Retry(t.Context()); err != nil {
					t.Error(err)
				}
				if i%2 == 0 {
					members[0].Drain()
				} else if err = members[0].Close(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, addr := range addrs {
		if network.Listening(addr) {
			t.Error("listener left on", addr)
		}
	}
}

// On the system network a port held by another socket is a conflict on every
// platform, and its neighbors open.
func TestSetSystemPorts(t *testing.T) {
	ctx := deadline(t)
	held, err := (&net.ListenConfig{}).Listen(ctx, string(TCP), defaultAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	s := newSet(t, SetConfig{RetryInterval: -1})
	members := addTo(t, s, Config{Dialer: &net.Dialer{}}, Config{Dialer: &net.Dialer{}, Address: held.Addr().String()}, Config{Dialer: &net.Dialer{}, Mode: TCPUDP})
	if st := members[1].Status(); !errors.Is(st.Err, ErrAddressInUse) || !st.RetryAt.IsZero() {
		t.Fatal(st)
	}
	for _, m := range []*Member{members[0], members[2]} {
		if st := m.Status(); st.Err != nil {
			t.Fatal(st)
		}
	}
}
