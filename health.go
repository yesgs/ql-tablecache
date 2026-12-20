package tablecache

import (
	"errors"
	"sync"
	"time"
)

// RecoveredPanic marks an error returned by a loader that already recovered
// and logged a panic. It follows the same retry policy as any other load error.
type RecoveredPanic string

func (e RecoveredPanic) Error() string { return string(e) }

// PhaseStats describes completed operations on this process. A successful
// check includes decoding and applying a changed snapshot.
type PhaseStats struct {
	Success, Failure, Panics, ConsecutiveFailures uint64
	LastSuccess, FirstAttempt                     time.Time
	LastDuration, TotalDuration                   time.Duration
}

func (p *PhaseStats) finish(start, now time.Time, err error) {
	if p.FirstAttempt.IsZero() {
		p.FirstAttempt = start
	}
	p.LastDuration = now.Sub(start)
	p.TotalDuration += p.LastDuration
	if err != nil {
		p.Failure++
		var recovered RecoveredPanic
		if errors.As(err, &recovered) {
			p.Panics++
		}
		p.ConsecutiveFailures++
		return
	}
	p.Success++
	p.ConsecutiveFailures = 0
	p.LastSuccess = now
}

// HealthSnapshot separates the local check from the elected publisher's work.
// Zero PublishedAt and MissingSince mean no successful Redis read yet.
type HealthSnapshot struct {
	Check, Refresh                PhaseStats
	PollInterval, RefreshInterval time.Duration
	PublishedAt, MissingSince     time.Time
	Updates                       uint64
	UpdateDuration                time.Duration
	// The polling worker also loads the source. Exclude that time from the
	// check delay, bounded by the lease deadline, to avoid masking stalls.
	CheckPause time.Duration
}

type healthState struct {
	mu             sync.Mutex
	data           HealthSnapshot
	refreshStarted time.Time
}

func (h *healthState) check(start, published time.Time, read, updated bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	h.data.Check.finish(start, now, err)
	if err == nil {
		h.data.CheckPause = 0
	}
	if read {
		h.data.PublishedAt = published
		if !published.IsZero() {
			h.data.MissingSince = time.Time{}
		} else if h.data.MissingSince.IsZero() {
			h.data.MissingSince = now
		}
	}
	if updated {
		h.data.Updates++
		h.data.UpdateDuration += now.Sub(start)
	}
}
func (h *healthState) beginRefresh(start time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.refreshStarted = start
}
func (h *healthState) finishRefresh(start time.Time, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.data.Refresh.finish(start, time.Now(), err)
	h.refreshStarted = time.Time{}
	h.data.CheckPause += h.data.Refresh.LastDuration
}

// If backoff panics the refresh failure was already recorded.
func (h *healthState) backoffPanic() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.data.Refresh.Panics++
}

func (h *healthState) published(at time.Time, updated bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.data.PublishedAt = at
	h.data.MissingSince = time.Time{}
	if updated {
		h.data.Updates++
		h.data.UpdateDuration += time.Since(h.refreshStarted)
	}
}

// Health reads local state only. It never polls Redis or acquires a lease.
func (c *Cache[K, V]) Health() HealthSnapshot {
	h := &c.health
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.data
	s.PollInterval = c.opts.PollInterval
	s.RefreshInterval = c.opts.RefreshInterval
	if !h.refreshStarted.IsZero() {
		s.CheckPause += time.Since(h.refreshStarted)
	}
	s.CheckPause = min(s.CheckPause, c.opts.LoadTimeout+2*c.opts.RedisTimeout)
	return s
}
