package forwardlisten

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// Retry schedules attempts for one desired bind. First is the initial
// deadline, suitable for publishing before Run starts.
type Retry struct {
	clock timeshim.Clock
	delay func() time.Duration
	first time.Time
}

// NewRetry starts a retry schedule. A nil delay doubles from one second to
// one minute. A custom delay (for example with jitter) must return a positive
// duration; nonpositive results use one second.
func NewRetry(clock timeshim.Clock, delay func() time.Duration) *Retry {
	if delay == nil {
		step := time.Second
		delay = func() time.Duration {
			d := step
			step = min(step+step, time.Minute)
			return d
		}
	}
	r := &Retry{clock: timeshim.Or(clock), delay: delay}
	r.first = r.next()
	return r
}

// First returns the time of the first retry.
func (r *Retry) First() time.Time { return r.first }
func (r *Retry) next() time.Time {
	d := r.delay()
	if d <= 0 {
		d = time.Second
	}
	return r.clock.Now().Add(d)
}

// Run waits until First and calls attempt. It repeats on ErrAddressInUse
// and returns on success, permanent failure or cancellation. attempt receives a function
// that schedules the next attempt when called, so its deadline can be
// reported together with the failure. Call Run once per Retry.
func (r *Retry) Run(ctx context.Context, attempt func(next func() time.Time) error) error {
	at := r.first
	for ctx.Err() == nil {
		wait, stop := timeshim.WithDeadline(ctx, r.clock, at)
		<-wait.Done()
		stop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		next := sync.OnceValue(r.next)
		if err := attempt(next); !errors.Is(err, ErrAddressInUse) {
			return err
		}
		at = next()
	}
	return ctx.Err()
}
