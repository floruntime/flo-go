package flo

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"
)

// RetryPolicy says how often a request the server refused without running
// it is sent again. Only a refusal whose status is overloaded or
// unavailable (or limit with ReasonStartRate or ReasonStartsBusy, which
// pass in moments) and whose Ran is RanNo is retried: the server says it never
// ran, so resending is safe for any operation, writes included. Each retry
// is a new request with a new id; the server routes it afresh. Two are not
// retried: an unavailable with ReasonShardHalted, since the shard stays
// halted until an operator repairs it, and an overloaded with
// ReasonGroupHeldFull, since resending the read won't free the group.
type RetryPolicy struct {
	// MaxAttempts counts the first try; 1 (or less) turns retrying off.
	// ReasonStartRate, ReasonStartsBusy and ReasonKeysBehind pass in moments:
	// they are retried for 5 seconds, or the client's timeout if shorter,
	// whatever the number of tries.
	MaxAttempts int
	// InitialBackoff is the ceiling of the first wait; each later ceiling
	// doubles, up to MaxBackoff. Each wait is uniform in [0, ceiling].
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// passesWithin is how long a refusal that passes by itself is waited out.
var passesWithin = 5 * time.Second

// within is d, or the client's timeout if shorter.
func (c *Client) within(d time.Duration) time.Duration {
	if c.timeout > 0 {
		return min(d, c.timeout)
	}
	return d
}

// passesSoon reports whether a refusal is of a kind that passes in moments,
// with nothing for anyone to do.
func passesSoon(resp *rawResponse) bool {
	var se *ServerError
	return errors.As(newServerError(resp.Status, resp.Data), &se) &&
		(se.Reason == ReasonStartRate || se.Reason == ReasonStartsBusy || se.Reason == ReasonKeysBehind)
}

// DefaultRetryPolicy waits at most about 350 ms in all before returning the
// refusal, save one that passes in moments (MaxAttempts).
var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts:    4,
	InitialBackoff: 50 * time.Millisecond,
	MaxBackoff:     time.Second,
}

// WithRetry sets how refused-but-not-run requests are retried.
// WithRetry(RetryPolicy{MaxAttempts: 1}) turns retrying off. A negative
// backoff counts as 0, and a MaxBackoff below InitialBackoff as
// InitialBackoff.
func WithRetry(p RetryPolicy) ClientOption {
	return func(c *Client) {
		c.retry = p.normalized()
	}
}

func (p RetryPolicy) normalized() RetryPolicy {
	p.InitialBackoff = max(p.InitialBackoff, 0)
	p.MaxBackoff = max(p.MaxBackoff, p.InitialBackoff)
	return p
}

// refusedUnrun reports whether a response is a refusal the server says it
// didn't run, of a kind worth sending again. A refusal whose body doesn't
// say whether it ran is not retried.
func refusedUnrun(resp *rawResponse) bool {
	if resp.Status != StatusOverloaded && resp.Status != StatusUnavailable && resp.Status != StatusLimit {
		return false
	}
	return isRefusedUnrun(newServerError(resp.Status, resp.Data))
}

// isRefusedUnrun reports whether err is a refusal the server says it didn't
// run, of a kind worth trying again later. A halted shard stays halted
// until an operator acts, and a full group stays full until records leave
// it (or, at the shard's cap, other groups and queues drain). Of the limits,
// only the two on starting runs pass by themselves.
func isRefusedUnrun(err error) bool {
	var se *ServerError
	if !errors.As(err, &se) {
		return false
	}
	if se.Status == StatusLimit {
		return se.Ran == RanNo && (se.Reason == ReasonStartRate || se.Reason == ReasonStartsBusy)
	}
	return (se.Status == StatusOverloaded || se.Status == StatusUnavailable) && se.Ran == RanNo &&
		se.Reason != ReasonShardHalted && se.Reason != ReasonGroupHeldFull
}

// backoff is a capped, doubling, fully jittered wait.
type backoff struct {
	initial, max time.Duration
	ceiling      time.Duration
}

// next returns the next wait and doubles the ceiling for the one after.
func (b *backoff) next() time.Duration {
	if b.ceiling == 0 {
		b.ceiling = b.initial
	}
	var d time.Duration
	if b.ceiling == math.MaxInt64 {
		d = time.Duration(rand.Int63())
	} else {
		d = time.Duration(rand.Int63n(int64(b.ceiling) + 1))
	}
	// Doubling saturates: a huge MaxBackoff must not wrap negative.
	if b.ceiling > b.max/2 {
		b.ceiling = b.max
	} else {
		b.ceiling = min(b.ceiling*2, b.max)
	}
	return d
}

// reset starts the waits again from the initial ceiling.
func (b *backoff) reset() { b.ceiling = 0 }

// Worker poll loops wait this way after a failed poll, and start again
// from the bottom after a poll that succeeds.
const (
	workerInitialBackoff = 100 * time.Millisecond
	workerMaxBackoff     = 5 * time.Second
)

func newWorkerBackoff() backoff {
	return backoff{initial: workerInitialBackoff, max: workerMaxBackoff}
}

// haltedMaxBackoff caps a worker's wait on a halted shard, which takes no
// writes until an operator repairs it.
const haltedMaxBackoff = 30 * time.Second

func newHaltedBackoff() backoff {
	return backoff{initial: workerInitialBackoff, max: haltedMaxBackoff}
}

// waitIfHalted reports whether err is a halted shard's refusal of a request
// it didn't run, and if so warns and waits the next backoff, or until ctx
// ends. A worker's registration and polls are retried this way
// until the shard is repaired, unlike a client's own requests, which return
// the refusal. An outcome_pending is not waited on: that request committed,
// and resending it would write it twice, or halt the shard again.
func waitIfHalted(ctx context.Context, logger Logger, what string, err error, b *backoff) bool {
	var se *ServerError
	if !errors.As(err, &se) || se.Status != StatusUnavailable || se.Ran != RanNo || se.Reason != ReasonShardHalted {
		return false
	}
	d := b.next()
	logger.Printf("Warning: %s refused, shard halted: %s; retrying in %v", what, se.Message, d)
	sleepCtx(ctx, d)
	return true
}

// waitAtStart reports whether a worker's registration refused with err is
// waited out: a halted shard's refusal, with the halted backoff, or one
// that didn't run and may pass (overloaded or unavailable, ran no), with
// the worker backoff. Any other refusal fails the start.
func waitAtStart(ctx context.Context, logger Logger, err error, halted, refused *backoff) bool {
	if waitIfHalted(ctx, logger, "worker registration", err, halted) {
		return true
	}
	if !isRefusedUnrun(err) {
		return false
	}
	d := refused.next()
	logger.Printf("Warning: worker registration refused: %v; retrying in %v", err, d)
	sleepCtx(ctx, d)
	return true
}

// sleepCtx waits d, or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// limitNotice backs a worker loop off a refusal no retry clears until the
// application acts: a limit (ErrLimit), or a group whose consumers hold too
// many records (ErrGroupHeldFull). It warns once per distinct reason, not
// on every wait, and waits with the halted backoff, so the loop neither
// spins nor stops.
type limitNotice struct {
	b      backoff
	warned map[Reason]bool
}

// wait reports whether err is a limit refusal, and if so warns the first
// time its reason is seen and waits the next backoff, or until ctx ends.
func (n *limitNotice) wait(ctx context.Context, logger Logger, what string, err error) bool {
	var se *ServerError
	if !errors.As(err, &se) || (se.Status != StatusLimit && !errors.Is(err, ErrGroupHeldFull)) {
		return false
	}
	if n.warned == nil {
		n.warned = map[Reason]bool{}
		n.b = newHaltedBackoff()
	}
	if !n.warned[se.Reason] {
		n.warned[se.Reason] = true
		why := "at a limit"
		if se.Status != StatusLimit {
			why = "with the group or its shard full"
		}
		logger.Printf("Warning: %s refused %s (%s): %s; retrying with backoff until it clears", what, why, se.Reason, se.Message)
	}
	sleepCtx(ctx, n.b.next())
	return true
}

// reset follows a request that succeeded: a limit seen again is warned of
// again.
func (n *limitNotice) reset() {
	n.warned = nil
}
