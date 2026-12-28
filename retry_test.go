package flo

import (
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

// refusalFrame is a refusal of requestID with status and ran.
func refusalFrame(requestID uint64, status StatusCode, ran Ran) []byte {
	body := refusalBody(ReasonUnclassified, ran, "busy")
	return statusFrame(requestID, status, body)
}

func statusFrame(requestID uint64, status StatusCode, body []byte) []byte {
	f := fakeReply(requestID, "")
	f = append(f[:HeaderSize], body...)
	binary.LittleEndian.PutUint32(f[4:8], uint32(len(body)))
	f[21] = byte(status)
	binary.LittleEndian.PutUint32(f[16:20], computeCRC32C(f[:HeaderSize], body))
	return f
}

// scripted answers the nth request (from 0) with reply(n, id), and records
// every request id it saw.
type scripted struct {
	mu  sync.Mutex
	ids []uint64
}

func (s *scripted) serve(t *testing.T, reply func(n int, id uint64) []byte) string {
	ln := serveAll(t, func(id uint64) []byte {
		s.mu.Lock()
		n := len(s.ids)
		s.ids = append(s.ids, id)
		s.mu.Unlock()
		return reply(n, id)
	})
	return ln.Addr().String()
}

func (s *scripted) seen() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.ids...)
}

var fastRetry = RetryPolicy{MaxAttempts: 4, InitialBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond}

func connectTo(t *testing.T, addr string, p RetryPolicy) *Client {
	t.Helper()
	c := NewClient(addr, WithTimeout(time.Second), WithRetry(p))
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestRefusedUnrunIsRetriedAsANewRequest(t *testing.T) {
	for _, status := range []StatusCode{StatusOverloaded, StatusUnavailable} {
		var s scripted
		addr := s.serve(t, func(n int, id uint64) []byte {
			if n == 0 {
				return refusalFrame(id, status, RanNo)
			}
			return fakeReply(id, "v")
		})
		c := connectTo(t, addr, fastRetry)
		got, err := c.KV.Get("k", nil)
		if err != nil {
			t.Fatalf("%s: %v", status, err)
		}
		if string(got.Value) != "v" {
			t.Fatalf("%s: got %q", status, got.Value)
		}
		ids := s.seen()
		if len(ids) != 2 || ids[0] == ids[1] {
			t.Fatalf("%s: request ids %v, want two different ones", status, ids)
		}
	}
}

func TestOnlyRefusalsThatDidNotRunAreRetried(t *testing.T) {
	cases := []struct {
		name  string
		reply func(id uint64) []byte
		want  error
	}{
		{"overloaded, may have run", func(id uint64) []byte { return refusalFrame(id, StatusOverloaded, RanUnknown) }, ErrOverloaded},
		{"unavailable, ran", func(id uint64) []byte { return refusalFrame(id, StatusUnavailable, RanYes) }, ErrUnavailable},
		{"conflict, not run", func(id uint64) []byte { return refusalFrame(id, StatusConflict, RanNo) }, ErrConflict},
		{"overloaded, no ran byte", func(id uint64) []byte { return statusFrame(id, StatusOverloaded, []byte{0, 0}) }, ErrIncompleteResponse},
	}
	for _, tc := range cases {
		var s scripted
		addr := s.serve(t, func(_ int, id uint64) []byte { return tc.reply(id) })
		c := connectTo(t, addr, fastRetry)
		if _, err := c.KV.Get("k", nil); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, err, tc.want)
		}
		if n := len(s.seen()); n != 1 {
			t.Fatalf("%s: sent %d times, want once", tc.name, n)
		}
	}
}

func TestRetriesStopAtMaxAttempts(t *testing.T) {
	for _, attempts := range []int{4, 1} {
		var s scripted
		addr := s.serve(t, func(_ int, id uint64) []byte { return refusalFrame(id, StatusOverloaded, RanNo) })
		p := fastRetry
		p.MaxAttempts = attempts
		c := connectTo(t, addr, p)
		_, err := c.KV.Get("k", nil)
		var se *ServerError
		if !errors.As(err, &se) || se.Status != StatusOverloaded || se.Ran != RanNo {
			t.Fatalf("MaxAttempts %d: got %v, want the overloaded refusal", attempts, err)
		}
		if n := len(s.seen()); n != attempts {
			t.Fatalf("MaxAttempts %d: sent %d times", attempts, n)
		}
	}
}

func TestBackoffStaysUnderItsDoublingCeiling(t *testing.T) {
	b := backoff{initial: 50 * time.Millisecond, max: time.Second}
	ceilings := []time.Duration{50, 100, 200, 400, 800, 1000, 1000}
	for i := 0; i < 200; i++ {
		b.reset()
		for j, c := range ceilings {
			if d := b.next(); d < 0 || d > c*time.Millisecond {
				t.Fatalf("round %d wait %d: %v, want at most %v", i, j, d, c*time.Millisecond)
			}
		}
	}
}

func TestOutOfRangeBackoffsAreNormalized(t *testing.T) {
	for _, p := range []RetryPolicy{
		{MaxAttempts: 4, InitialBackoff: -time.Second, MaxBackoff: -time.Millisecond},
		{MaxAttempts: 4, InitialBackoff: 50 * time.Millisecond, MaxBackoff: 0},
		{MaxAttempts: 4, InitialBackoff: 50 * time.Millisecond, MaxBackoff: 10 * time.Millisecond},
	} {
		c := NewClient("127.0.0.1:1", WithRetry(p))
		b := backoff{initial: c.retry.InitialBackoff, max: c.retry.MaxBackoff}
		ceiling := max(p.InitialBackoff, 0)
		for i := 0; i < 50; i++ {
			if d := b.next(); d < 0 || d > ceiling {
				t.Fatalf("%+v wait %d: %v, want within [0, %v]", p, i, d, ceiling)
			}
		}
	}
}

func TestAHugeMaxBackoffNeverWrapsNegative(t *testing.T) {
	b := backoff{initial: time.Second, max: time.Duration(1<<63 - 1)}
	for i := 0; i < 80; i++ {
		if d := b.next(); d < 0 {
			t.Fatalf("wait %d: %v", i, d)
		}
	}
}

func TestWorkerConnectionsKeepTheClientsRetryPolicy(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 7, InitialBackoff: 3 * time.Millisecond, MaxBackoff: 9 * time.Millisecond}
	addr := serveAll(t, func(id uint64) []byte { return fakeReply(id, "") }).Addr().String()
	sw, err := NewClient(addr, WithRetry(p)).NewStreamWorker(StreamWorkerOptions{
		Stream: "s",
	}, func(*StreamContext) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sw.Close() })
	aw, err := NewClient(addr, WithRetry(p)).NewActionWorker(ActionWorkerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { aw.Close() })
	for name, c := range map[string]*Client{"stream": sw.client, "stream ack": sw.ackClient, "action": aw.client, "action result": aw.resultClient} {
		if c.retry != p {
			t.Errorf("%s connection has %+v, want %+v", name, c.retry, p)
		}
	}
}

// A halted shard's refusals are never retried: unavailable with
// shard_halted waits on an operator, and outcome_pending is a committed
// write that resending would write twice.
func TestHaltedShardRefusalsAreSentOnce(t *testing.T) {
	cases := []struct {
		name   string
		status StatusCode
		ran    Ran
		is     func(error) bool
	}{
		{"unavailable, shard halted", StatusUnavailable, RanNo, IsUnavailable},
		{"outcome pending", StatusOutcomePending, RanUnknown, IsOutcomePending},
	}
	for _, tc := range cases {
		var s scripted
		addr := s.serve(t, func(_ int, id uint64) []byte {
			return statusFrame(id, tc.status, refusalBody(ReasonShardHalted, tc.ran, "halted"))
		})
		c := connectTo(t, addr, fastRetry)
		_, err := c.KV.Put("k", []byte("v"), nil)
		var se *ServerError
		if !tc.is(err) || !IsShardHalted(err) || !errors.As(err, &se) || se.Ran != tc.ran || se.Message != "halted" {
			t.Fatalf("%s: got %v", tc.name, err)
		}
		if n := len(s.seen()); n != 1 {
			t.Fatalf("%s: sent %d times, want once", tc.name, n)
		}
	}
	if IsOutcomePending(&ServerError{Status: StatusUnavailable, Reason: ReasonShardHalted}) {
		t.Error("an unavailable refusal reads as outcome pending")
	}
}

func limitFrame(id uint64, reason Reason) []byte {
	return statusFrame(id, StatusLimit, refusalBody(reason, RanNo, "at a limit"))
}

// soonPasses are the refusals waited out by time, not by tries.
var soonPasses = []struct {
	status StatusCode
	reason Reason
}{{StatusLimit, ReasonStartRate}, {StatusLimit, ReasonStartsBusy}, {StatusUnavailable, ReasonKeysBehind}}

func TestWhatPassesInMomentsIsRetriedForATime(t *testing.T) {
	const tries = 20 // far more than MaxAttempts
	for _, r := range soonPasses {
		var s scripted
		addr := s.serve(t, func(n int, id uint64) []byte {
			if n < tries {
				return statusFrame(id, r.status, refusalBody(r.reason, RanNo, "soon"))
			}
			return fakeReply(id, "v")
		})
		if _, err := connectTo(t, addr, fastRetry).KV.Get("k", nil); err != nil {
			t.Errorf("%s: %v", r.reason, err)
		}
		if n := len(s.seen()); n != tries+1 {
			t.Errorf("%s: sent %d times, want %d", r.reason, n, tries+1)
		}
	}
}

func TestWhatDoesntPassInTimeIsReturned(t *testing.T) {
	refuse := func(reason Reason, status StatusCode) func(int, uint64) []byte {
		return func(_ int, id uint64) []byte { return statusFrame(id, status, refusalBody(reason, RanNo, "soon")) }
	}
	for _, r := range soonPasses {
		for _, byTimeout := range []bool{false, true} {
			var s scripted
			addr := s.serve(t, refuse(r.reason, r.status))
			c := NewClient(addr, WithTimeout(100*time.Millisecond), WithRetry(fastRetry))
			if !byTimeout {
				shorten(t, 100*time.Millisecond)
				c = NewClient(addr, WithTimeout(time.Minute), WithRetry(fastRetry))
			} else {
				shorten(t, time.Minute)
			}
			if err := c.Connect(); err != nil {
				t.Fatal(err)
			}
			began := time.Now()
			_, err := c.KV.Get("k", nil)
			took := time.Since(began)
			c.Close()
			var se *ServerError
			if !errors.As(err, &se) || se.Status != r.status || se.Reason != r.reason {
				t.Errorf("%s, by timeout %v: got %v, want the refusal", r.reason, byTimeout, err)
			}
			if took < 90*time.Millisecond || took > 20*time.Second {
				t.Errorf("%s, by timeout %v: gave up after %v, want about 100 ms", r.reason, byTimeout, took)
			}
		}
	}
	// Retrying turned off is off for these too.
	var s scripted
	addr := s.serve(t, refuse(ReasonStartRate, StatusLimit))
	if _, err := connectTo(t, addr, RetryPolicy{MaxAttempts: 1}).KV.Get("k", nil); !IsLimit(err) || len(s.seen()) != 1 {
		t.Errorf("retries off: %v after %d requests", err, len(s.seen()))
	}
}

func TestOtherLimitsAreSentOnce(t *testing.T) {
	for _, reason := range []Reason{ReasonMemoryBudget, ReasonHistoryQuota, ReasonMemoryShare} {
		var s scripted
		addr := s.serve(t, func(_ int, id uint64) []byte { return limitFrame(id, reason) })
		c := connectTo(t, addr, fastRetry)
		if _, err := c.KV.Get("k", nil); !IsLimit(err) {
			t.Fatalf("%s: got %v, want a limit", reason, err)
		}
		if n := len(s.seen()); n != 1 {
			t.Fatalf("%s: sent %d times, want once", reason, n)
		}
	}
}

// A server that won't take a connection says why at once, with id 0, and
// closes it.
func TestARefusedConnectionSaysWhy(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		if conn, err := ln.Accept(); err == nil {
			conn.Write(limitFrame(0, ReasonConnectionsPerAddress))
			conn.Close()
		}
	}()
	c := connectTo(t, ln.Addr().String(), fastRetry)
	<-closed
	_, err = c.KV.Get("k", nil)
	var se *ServerError
	if !errors.As(err, &se) || !IsLimit(err) || se.Reason != ReasonConnectionsPerAddress {
		t.Fatalf("got %v, want the connections_per_address limit", err)
	}
	if c.IsConnected() {
		t.Error("still connected after the refusal")
	}
}
