// Package clock hands the current time to the code from outside, so that a test can stop it, move it forward
// by an hour and see the retry schedule work without waiting (the same job as FakeTimeProvider in the .NET services).
package clock

import (
	"sync"
	"time"
)

// Clock tells the time. Production code takes a Clock and never calls time.Now itself.
// Only Now is here: the delivery code compares moments with next_attempt_at kept in the database, and does not
// need timers. A method is added when the first code needs it.
type Clock interface {
	Now() time.Time
}

// System is the real clock, in UTC like every moment in the contract of the webhooks.
type System struct{}

func (System) Now() time.Time { return time.Now().UTC() }

// Fake is a clock that stands still until a test moves it. Safe for use from several goroutines:
// workers of the delivery code read it while the test advances it.
type Fake struct {
	mu  sync.Mutex
	now time.Time
}

// NewFake starts a fake clock at the given moment.
func NewFake(start time.Time) *Fake { return &Fake{now: start.UTC()} }

func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Advance moves the clock forward. A negative step is a bug in the test, not a time machine.
func (f *Fake) Advance(d time.Duration) {
	if d < 0 {
		panic("clock: Advance with a negative duration")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}
