package forwardlisten

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/djylb/lifecycle"
	"github.com/djylb/timeshim"
)

const defaultRetryInterval = 5 * time.Second

// SetConfig configures a Set. The zero value is ready to use.
type SetConfig struct {
	// Scope optionally owns the set. When supplied, the context passed to
	// NewSet is not retained.
	Scope *lifecycle.Scope
	// Clock drives the retry timer. Nil uses system time.
	Clock timeshim.Clock
	// OnChange receives the members that opened, failed, or failed for a
	// different reason since the last call. The outcome of Add and removals by
	// the caller are not reported. Calls are sequential, hold no lock and may
	// use the set, but must not wait for its Done. Read the present state
	// with Status: several transitions of one member can arrive as one call.
	//
	// Calls share one goroutine with the automatic retries, so a callback
	// that blocks delays them, and a slow bind delays the next call.
	OnChange func(changed []*Member)
	// RetryInterval separates attempts to open members whose address is in
	// use or whose listener failed while it served. One timer serves all of
	// them. Zero selects five seconds, negative leaves retries to Retry.
	RetryInterval time.Duration
}

// Set owns listeners that open independently. A member that cannot bind
// keeps its place and its error while the others serve, and the set retries
// it. Use ListenGroup when either all listeners or none must open.
//
// A listener that stops accepting, or whose Dialer, Admit or Authenticate
// panics, closes alone with its flows. Its member reports the error, a
// *lifecycle.PanicError for a panic, and is retried like a busy address, so
// one bad flow does not take the address out of service for good.
//
// A Reserve callback of a member runs while the set is binding and must not
// call the set or its members.
type Set struct {
	timer    timeshim.Timer
	closeErr error
	sc       *lifecycle.Scope
	live     map[*Listener]*Member // listeners whose sockets are not yet released
	wake     chan struct{}
	stop     chan struct{}
	closed   chan struct{}
	binding  chan struct{} // holds one token while a bind runs, taken before mu
	cfg      SetConfig
	retryAt  time.Time
	armed    uint64 // identifies the current timer, since a stopped one may still call
	members  []*Member
	changed  []*Member
	mu       sync.Mutex
	due      bool // the timer fired and its attempts have not finished
	stopping bool // no more members: draining or closing
	closing  bool
}

// Member is one listener of a Set.
type Member struct {
	// Guarded by set.mu.
	ln      *Listener
	err     error
	set     *Set
	cfg     Config
	retry   bool // the failure is worth an automatic attempt
	changed bool // queued for OnChange
	removed bool
}

// MemberStatus is the state of a member at one moment. The member is
// listening exactly when Err is nil.
type MemberStatus struct {
	// RetryAt is the time of the next automatic attempt, or zero if none is
	// scheduled.
	RetryAt time.Time
	// Err explains why the member is not listening. Bind failures are a
	// *BindError, and a listener that failed while serving reports what
	// stopped it. It matches net.ErrClosed once the member or the set is
	// drained or closed.
	Err error
	// Mode is the configured mode.
	Mode Mode
	// Requested is the configured listening address.
	Requested string
	// Address is the bound address, or empty unless listening.
	Address string
}

// NewSet returns an empty set. It runs until ctx ends (or Scope closes),
// Drain completes or Close is called.
func NewSet(ctx context.Context, cfg SetConfig) (*Set, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.RetryInterval == 0 {
		cfg.RetryInterval = defaultRetryInterval
	}
	cfg.Clock = timeshim.Or(cfg.Clock)
	s := &Set{cfg: cfg, live: map[*Listener]*Member{}, wake: make(chan struct{}, 1), stop: make(chan struct{}), closed: make(chan struct{}), binding: make(chan struct{}, 1)}
	if cfg.Scope == nil {
		s.sc = lifecycle.New(ctx, lifecycle.CancelOnError())
	} else {
		sc, err := cfg.Scope.Child("forwardlisten.set", lifecycle.CancelOnError())
		if err != nil {
			return nil, err
		}
		s.sc = sc
	}
	if _, err := s.sc.Add(s); err != nil {
		return nil, err
	}
	if err := s.sc.Go("retry", s.run); err != nil {
		return nil, err
	}
	return s, nil
}

// Add binds one member for each configuration and returns them in the same
// order, including those that failed to bind; Status tells them apart. None
// admits a flow before every bind was attempted. An error means that nothing
// was added: a configuration is invalid or names its own Scope, ctx ended,
// or the set is draining or closed.
func (s *Set) Add(ctx context.Context, configs ...Config) ([]*Member, error) {
	added := make([]*Member, len(configs))
	for i, cfg := range configs {
		if cfg.Scope != nil {
			return nil, fmt.Errorf("%w: listener %d: the set owns its members' scope", ErrInvalid, i)
		}
		if err := cfg.defaults(); err != nil {
			return nil, fmt.Errorf("listener %d: %w", i, err)
		}
		cfg.Scope = s.sc
		added[i] = &Member{set: s, cfg: cfg}
	}
	select {
	case s.binding <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-s.binding }()
	if err := s.ended(ctx); err != nil {
		return nil, err
	}
	ready := make(chan struct{})
	opened := make([]*Listener, len(added))
	for i, m := range added {
		opened[i], m.err = listen(ctx, m.cfg, ready, s.lost)
		if err := s.ended(ctx); err != nil {
			closeListeners(opened[:i+1])
			return nil, err
		}
	}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		closeListeners(opened)
		return nil, net.ErrClosed
	}
	for i, m := range added {
		s.settleLocked(m, opened[i], m.err)
	}
	s.members = append(s.members, added...)
	s.scheduleLocked()
	s.mu.Unlock()
	close(ready)
	return added, nil
}

// ended reports why binding must stop.
func (s *Set) ended(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.closedLocked() {
		return net.ErrClosed
	}
	return nil
}

// closedLocked reports whether the set's scope is closing. The scope has its
// cause before it closes the listeners' scopes, and its context ends only
// after them.
func (s *Set) closedLocked() bool { return s.sc.Cause() != nil }

// settleLocked records the outcome of a bind. The caller opens the ready
// gate afterwards, so accepting cannot have failed yet.
func (s *Set) settleLocked(m *Member, l *Listener, err error) {
	if err != nil {
		m.err, m.retry = err, errors.Is(err, ErrAddressInUse)
		return
	}
	m.ln, m.err, m.retry = l, nil, false
	s.live[l] = m
}

// lost observes the release of any listener opened for the set.
func (s *Set) lost(l *Listener) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.live[l]
	if m == nil {
		return
	}
	delete(s.live, l)
	m.ln = nil
	if m.removed {
		return
	}
	if s.closedLocked() {
		m.err = net.ErrClosed
		return
	}
	m.err, m.retry = l.Err(), true
	if m.err == nil { // a task of the listener failed, such as a panicking callback
		m.err = l.sc.Cause()
	}
	s.changedLocked(m)
	s.scheduleLocked()
}

func (s *Set) changedLocked(m *Member) {
	if s.cfg.OnChange == nil || m.changed {
		return
	}
	m.changed = true
	s.changed = append(s.changed, m)
	s.notify()
}

func (s *Set) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// scheduleLocked keeps one timer armed exactly while a member needs it.
func (s *Set) scheduleLocked() {
	waiting := !s.stopping && s.cfg.RetryInterval > 0 && slices.ContainsFunc(s.members, func(m *Member) bool { return m.retry })
	switch {
	case !waiting:
		if s.timer != nil {
			s.timer.Stop()
		}
		s.armed++
		s.timer, s.retryAt, s.due = nil, time.Time{}, false
	case s.timer == nil && !s.due:
		s.retryAt = s.cfg.Clock.Now().Add(s.cfg.RetryInterval)
		s.armed++
		armed := s.armed
		s.timer = s.cfg.Clock.AfterFunc(s.cfg.RetryInterval, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.armed != armed {
				return
			}
			s.timer, s.due = nil, true
			s.notify()
		})
	}
}

func (s *Set) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.stop:
			return nil
		case <-s.wake:
		}
		s.mu.Lock()
		due := s.due
		s.mu.Unlock()
		if due {
			s.attempt(ctx, false)
			s.mu.Lock()
			s.due = false
			s.scheduleLocked()
			s.mu.Unlock()
		}
		s.mu.Lock()
		changed := s.changed
		s.changed = nil
		for _, m := range changed {
			m.changed = false
		}
		changed = slices.DeleteFunc(changed, func(m *Member) bool { return m.removed })
		s.mu.Unlock()
		if len(changed) != 0 {
			s.cfg.OnChange(changed)
		}
	}
}

// attempt binds the failed members in order, all of them or only those due
// for an automatic retry.
func (s *Set) attempt(ctx context.Context, all bool) {
	s.mu.Lock()
	var failed []*Member
	for _, m := range s.members {
		if m.retry || all && m.err != nil {
			failed = append(failed, m)
		}
	}
	s.mu.Unlock()
	for _, m := range failed {
		if s.ended(ctx) != nil {
			return
		}
		s.rebind(ctx, m)
	}
}

func (s *Set) rebind(ctx context.Context, m *Member) {
	select {
	case s.binding <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-s.binding }()
	s.mu.Lock()
	skip := m.removed || m.ln != nil
	s.mu.Unlock()
	if skip {
		return
	}
	ready := make(chan struct{})
	l, err := listen(ctx, m.cfg, ready, s.lost)
	if err != nil && s.ended(ctx) != nil {
		return
	}
	s.mu.Lock()
	if m.removed {
		s.mu.Unlock()
		if l != nil {
			_ = l.Close()
		}
		return
	}
	before := m.err
	s.settleLocked(m, l, err)
	if m.err == nil || m.err.Error() != before.Error() {
		s.changedLocked(m)
	}
	s.mu.Unlock()
	close(ready)
}

// Retry attempts to open every member that is not listening, whatever its
// error, and returns after the last attempt. The outcome is in each
// member's Status. An error means that ctx ended first or
// the set is draining or closed.
func (s *Set) Retry(ctx context.Context) error {
	s.attempt(ctx, true)
	s.mu.Lock()
	s.scheduleLocked()
	s.mu.Unlock()
	return s.ended(ctx)
}

// removeAllLocked withdraws every member and returns the unreleased listeners.
func (s *Set) removeAllLocked() []*Listener {
	s.stopping = true
	for _, m := range s.members {
		m.withdrawLocked()
	}
	s.members = nil
	s.scheduleLocked()
	listeners := make([]*Listener, 0, len(s.live))
	for l := range s.live {
		listeners = append(listeners, l)
	}
	return listeners
}

// Drain stops admission on every member and lets established flows finish.
// Done closes once the last one has ended.
func (s *Set) Drain() {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return
	}
	listeners := s.removeAllLocked()
	s.mu.Unlock()
	close(s.stop)
	for _, l := range listeners {
		l.Drain()
	}
	s.awaitBind()
	s.sc.CloseWhenIdle()
}

// awaitBind waits for a bind that began before a removal to undo itself.
func (s *Set) awaitBind() {
	s.binding <- struct{}{}
	<-s.binding
}

// Close cancels all flows and waits until the sockets and reservations of
// all members are released. Done also waits for flows and callbacks.
func (s *Set) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		<-s.closed
		return s.closeErr
	}
	s.closing = true
	listeners := s.removeAllLocked()
	s.mu.Unlock()
	defer close(s.closed)
	s.sc.Close(nil)
	s.awaitBind()
	errs := make([]error, 0, len(listeners))
	for _, l := range listeners {
		errs = append(errs, l.Close())
	}
	s.closeErr = errors.Join(errs...)
	return s.closeErr
}

// Done closes after the set has stopped and all its listeners, flows and
// callbacks have finished.
func (s *Set) Done() <-chan struct{} { return s.sc.Finished() }

// Status returns the present state of the member.
func (m *Member) Status() MemberStatus {
	m.set.mu.Lock()
	defer m.set.mu.Unlock()
	st := MemberStatus{Mode: m.cfg.Mode, Requested: m.cfg.Address, Err: m.err}
	if m.err == nil {
		st.Address = m.ln.Address()
	}
	if m.retry {
		st.RetryAt = m.set.retryAt
	}
	return st
}

// Flows counts the admitted flows, including those of a draining member.
func (m *Member) Flows() int64 {
	m.set.mu.Lock()
	l := m.ln
	m.set.mu.Unlock()
	if l == nil {
		return 0
	}
	return l.Flows()
}

// withdrawLocked keeps the listener, which can still have flows.
func (m *Member) withdrawLocked() {
	m.removed, m.err, m.retry = true, net.ErrClosed, false
}

// remove takes the member out of the set and returns its listener, if any.
func (m *Member) remove() *Listener {
	s := m.set
	s.mu.Lock()
	if !m.removed {
		m.withdrawLocked()
		s.members = slices.DeleteFunc(s.members, func(x *Member) bool { return x == m })
		s.scheduleLocked()
	}
	l := m.ln
	s.mu.Unlock()
	if l == nil {
		s.awaitBind()
	}
	return l
}

// Drain removes the member from the set, stops its admission and lets its
// flows finish. An address whose sockets are still draining counts as in
// use for a new member.
func (m *Member) Drain() {
	if l := m.remove(); l != nil {
		l.Drain()
	}
}

// Close removes the member from the set, cancels its flows and waits until
// its sockets and reservation are released.
func (m *Member) Close() error {
	if l := m.remove(); l != nil {
		return l.Close()
	}
	return nil
}
