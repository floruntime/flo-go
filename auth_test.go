package flo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

var testKey = apiKeyPrefix + strings.Repeat("0123456789abcdef", 5)

// keyOn is the key a recorded frame carries, "" for none. It fails the test
// if the frame's checksum doesn't cover the key.
func keyOn(t *testing.T, frame []byte) string {
	t.Helper()
	if binary.LittleEndian.Uint32(frame[16:20]) != computeCRC32C(frame[:HeaderSize], frame[HeaderSize:]) {
		t.Error("the checksum doesn't match the request")
	}
	if frame[23] == 0 {
		return ""
	}
	if frame[23] != requestHasKey {
		t.Errorf("flags %#x", frame[23])
	}
	return string(frame[len(frame)-apiKeyLen:])
}

func noKeyEnv(t *testing.T) {
	t.Helper()
	t.Setenv(apiKeyVar, "")
	t.Setenv(trustVar, "")
}

// elsewhere makes every connection look like one to another host.
func elsewhere(t *testing.T) {
	t.Helper()
	was := connectedTo
	connectedTo = func(net.Conn) net.Addr { return &net.TCPAddr{IP: net.IPv4(10, 0, 0, 7), Port: 9000} }
	t.Cleanup(func() { connectedTo = was })
}

func okServer(t *testing.T) (*frameServer, string) {
	return newFrameServer(t, func(OpCode, int) reply { return reply{} })
}

func TestTheKeyIsShownWhenConnectingAndNotAgain(t *testing.T) {
	noKeyEnv(t)
	s, addr := okServer(t)
	c := NewClient(addr, WithAPIKey(" "+testKey+"\n"))
	defer c.Close()
	for i, connect := range []func() error{c.Connect, c.Reconnect} {
		if err := connect(); err != nil {
			t.Fatal(err)
		}
		// Before any request.
		if n := len(s.got(OpSystemAuth)); n != i+1 {
			t.Fatalf("connection %d: the key was shown %d times", i, n)
		}
		if keyOn(t, s.got(OpSystemAuth)[i]) != testKey {
			t.Errorf("connection %d: another key shown", i)
		}
		for range [2]int{} {
			if err := c.workerClient("w").Deregister(nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i, f := range s.got(OpWorkerDeregister) {
		if keyOn(t, f) != "" {
			t.Errorf("request %d carries the key again", i)
		}
	}
	// An empty namespace, key and body, then the client's key.
	if f := s.got(OpSystemAuth)[0]; string(f[HeaderSize:]) != "\x00\x00\x00\x00"+testKey {
		t.Errorf("a payload of %d bytes, want %d", len(f)-HeaderSize, 4+apiKeyLen)
	}
}

func TestWithoutAKeyConnectingSendsNothing(t *testing.T) {
	noKeyEnv(t)
	s, addr := okServer(t)
	c := NewClient(addr)
	defer c.Close()
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconnect(); err != nil {
		t.Fatal(err)
	}
	if n := len(s.arrivals()); n != 0 {
		t.Errorf("%d requests sent", n)
	}
}

// keyServer answers system.auth with states in turn, the last one for good.
func keyServer(t *testing.T, states ...byte) (*frameServer, string) {
	return newFrameServer(t, func(op OpCode, n int) reply {
		if op == OpSystemAuth {
			return reply{body: keyStateBody(states[min(n, len(states)-1)])}
		}
		return reply{}
	})
}

func shorten(t *testing.T, d time.Duration) {
	t.Helper()
	was := passesWithin
	passesWithin = d
	t.Cleanup(func() { passesWithin = was })
}

func TestABadKeyFailsConnectAtOnce(t *testing.T) {
	noKeyEnv(t)
	s, addr := keyServer(t, keyBad)
	c := NewClient(addr, WithAPIKey(testKey))
	for i, connect := range []func() error{c.Connect, c.Reconnect} {
		err := connect()
		var se *ServerError
		if !errors.As(err, &se) || !IsUnauthorized(err) || se.Reason != ReasonBadKey || strings.Contains(err.Error(), testKey[8:]) {
			t.Errorf("connection %d: %v, want the refusal of the key, without its text", i, err)
		}
		if n := len(s.got(OpSystemAuth)); n != i+1 {
			t.Errorf("connection %d: asked %d times in all", i, n)
		}
		if c.IsConnected() {
			t.Errorf("connection %d: still connected", i)
		}
	}
}

func TestAKeyTheServerCantJudgeYetIsAskedAboutAgain(t *testing.T) {
	noKeyEnv(t)
	s, addr := keyServer(t, keyUnsettled, keyUnsettled, keyOK)
	c := NewClient(addr, WithAPIKey(testKey))
	defer c.Close()
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	frames := s.got(OpSystemAuth)
	if len(frames) != 3 || s.accepted.Load() != 1 {
		t.Fatalf("asked %d times on %d connections, want 3 on 1", len(frames), s.accepted.Load())
	}
	for i, f := range frames {
		if (keyOn(t, f) != "") != (i == 0) {
			t.Errorf("question %d: the key goes on the first alone", i)
		}
	}

	// Not for ever, and what it gives up with may pass.
	shorten(t, 150*time.Millisecond)
	_, addr = keyServer(t, keyUnsettled)
	c = NewClient(addr, WithAPIKey(testKey))
	err := c.Connect()
	if !IsUnavailable(err) || !isRefusedUnrun(err) || notForThisKey(err) || c.IsConnected() {
		t.Errorf("never settled: %v, want an unavailable that may pass", err)
	}

	// Nor past the client's own timeout.
	shorten(t, time.Minute)
	c = NewClient(addr, WithAPIKey(testKey), WithTimeout(150*time.Millisecond))
	began := time.Now()
	if err := c.Connect(); !IsUnavailable(err) || time.Since(began) > 5*time.Second {
		t.Errorf("with a short timeout: %v after %v", err, time.Since(began))
	}

	// One that runs out while the server is asked again says the same.
	s, addr = newFrameServer(t, func(op OpCode, n int) reply {
		return reply{body: keyStateBody(keyUnsettled), stall: n > 0}
	})
	c = NewClient(addr, WithAPIKey(testKey), WithTimeout(time.Second))
	if err := c.Connect(); !IsUnavailable(err) || !isRefusedUnrun(err) || len(s.got(OpSystemAuth)) != 2 {
		t.Errorf("asked again without an answer: %v after %d questions", err, len(s.got(OpSystemAuth)))
	}
}

func TestReconnectGoesOnUntilTheServerKnowsTheKey(t *testing.T) {
	noKeyEnv(t)
	shorten(t, time.Millisecond)
	s, addr := keyServer(t, keyUnsettled, keyOK)
	c := NewClient(addr, WithAPIKey(testKey))
	defer c.Close()
	if err := c.Reconnect(); err != nil || !c.IsConnected() {
		t.Fatalf("Reconnect: %v", err)
	}
	if n := s.accepted.Load(); n != 2 {
		t.Errorf("%d connections, want 2", n)
	}
}

func TestReconnectStopsWithItsContextWhileTheServerIsSilent(t *testing.T) {
	noKeyEnv(t)
	_, addr := newFrameServer(t, func(OpCode, int) reply { return reply{stall: true} })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	began := time.Now()
	err := NewClient(addr, WithAPIKey(testKey), WithTimeout(time.Minute)).ReconnectWithContext(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 10*time.Second {
		t.Errorf("%v after %v, want the context's end", err, time.Since(began))
	}
}

func TestAnAnswerWithNoKeyStateFailsConnect(t *testing.T) {
	noKeyEnv(t)
	for _, body := range [][]byte{{}, keyStateBody(2), keyStateBody(9)} {
		_, addr := newFrameServer(t, func(OpCode, int) reply { return reply{body: body} })
		if err := NewClient(addr, WithAPIKey(testKey)).Connect(); !errors.Is(err, ErrIncompleteResponse) {
			t.Errorf("answer %v: %v", body, err)
		}
	}
}

func TestTheKeyIsTheOptionsElseTheEnvironments(t *testing.T) {
	other := apiKeyPrefix + strings.Repeat("f", 80)
	for _, tc := range []struct {
		name, env string
		opts      []ClientOption
		want      string
	}{
		{"neither", "", nil, ""},
		{"environment", testKey + "\n", nil, testKey},
		{"option first", other, []ClientOption{WithAPIKey(testKey)}, testKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noKeyEnv(t)
			t.Setenv(apiKeyVar, tc.env)
			s, addr := okServer(t)
			c := NewClient(addr, tc.opts...)
			if err := c.Connect(); err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			got := ""
			for _, f := range s.got(OpSystemAuth) {
				got += keyOn(t, f)
			}
			if got != tc.want {
				t.Error("presented another key than wanted")
			}
		})
	}
}

func TestTextThatIsNoKeyFailsBeforeAnythingIsSent(t *testing.T) {
	for _, bad := range []string{
		"", "flo_key_", testKey[:len(testKey)-1], testKey + "0",
		strings.ToUpper(testKey), "flo_kez_" + testKey[8:], testKey[:len(testKey)-1] + "g",
	} {
		noKeyEnv(t)
		s, addr := okServer(t)
		c := NewClient(addr, WithAPIKey(bad))
		for name, err := range map[string]error{"Connect": c.Connect(), "Reconnect": c.Reconnect()} {
			if !errors.Is(err, ErrInvalidAPIKey) {
				t.Errorf("%s with a key of %d bytes: %v, want ErrInvalidAPIKey", name, len(bad), err)
			} else if len(bad) > len(apiKeyPrefix) && strings.Contains(err.Error(), bad[8:]) {
				t.Errorf("%s: the error holds the text given as a key", name)
			}
		}
		if n := s.accepted.Load(); n != 0 {
			t.Errorf("%d connections made", n)
		}
	}
	// The environment's too.
	t.Setenv(apiKeyVar, "secret")
	if err := NewClient("127.0.0.1:1").Connect(); !errors.Is(err, ErrInvalidAPIKey) || strings.Contains(err.Error(), "secret") {
		t.Errorf("Connect: %v, want ErrInvalidAPIKey without the text", err)
	}
}

func TestAKeyLeavesTheMachineOnlyOnATrustedNetwork(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  string
		opts []ClientOption
		ok   bool
	}{
		{"a key", "", []ClientOption{WithAPIKey(testKey)}, false},
		{"a key, another word in the variable", "yes", []ClientOption{WithAPIKey(testKey)}, false},
		{"a key, trusted by option", "", []ClientOption{WithAPIKey(testKey), WithTrustedNetwork()}, true},
		{"a key, trusted by variable", trustedNetwork, []ClientOption{WithAPIKey(testKey)}, true},
		{"no key", "", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noKeyEnv(t)
			t.Setenv(trustVar, tc.env)
			elsewhere(t)
			s, addr := okServer(t)
			c := NewClient(addr, tc.opts...)
			defer c.Close()
			for name, connect := range map[string]func() error{"Connect": c.Connect, "Reconnect": c.Reconnect} {
				err := connect()
				if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrKeyOffLoopback) {
					t.Errorf("%s: %v", name, err)
				}
				if c.IsConnected() != tc.ok {
					t.Errorf("%s: connected is %v", name, !tc.ok)
				}
				if err != nil && (strings.Contains(err.Error(), testKey[8:]) || !strings.Contains(err.Error(), "WithTrustedNetwork")) {
					t.Errorf("%s: the error should name the option and never the key", name)
				}
			}
			want := 0
			if tc.ok && tc.name != "no key" {
				want = 2 // one for each connection
			}
			if n := len(s.arrivals()); n != want {
				t.Errorf("%d requests sent, want %d", n, want)
			}
		})
	}
}

func TestOnlyALoopbackAddressIsThisMachine(t *testing.T) {
	c := &Client{apiKey: &testKey}
	was := connectedTo
	defer func() { connectedTo = was }()
	for ip, want := range map[string]bool{
		"127.0.0.1": true, "127.8.9.1": true, "::1": true, "::ffff:127.0.0.1": true,
		"10.0.0.7": false, "128.0.0.1": false, "::ffff:10.0.0.7": false, "fe80::1": false, "0.0.0.0": false,
	} {
		connectedTo = func(net.Conn) net.Addr { return &net.TCPAddr{IP: net.ParseIP(ip), Port: 9000} }
		if got := c.checkKeyMayCross(nil) == nil; got != want {
			t.Errorf("%s: a key may go there: %v, want %v", ip, got, want)
		}
	}
}

func TestPrintingAClientDoesNotPrintItsKey(t *testing.T) {
	noKeyEnv(t)
	c := NewClient("127.0.0.1:1", WithAPIKey(testKey))
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		if strings.Contains(fmt.Sprintf(verb, c), testKey[8:]) {
			t.Errorf("%s printed the key", verb)
		}
	}
}

// keyRefusals are the refusals that stay until someone changes the key, its
// grants or the namespace.
var keyRefusals = []struct {
	name   string
	status StatusCode
	reason Reason
	is     func(error) bool
}{
	{"no key", StatusUnauthorized, ReasonNoKey, IsUnauthorized},
	{"bad key", StatusUnauthorized, ReasonBadKey, IsUnauthorized},
	{"role too low", StatusForbidden, ReasonRoleTooLow, IsForbidden},
	{"no namespace", StatusNoNamespace, ReasonNotFound, IsNoNamespace},
}

func TestAKeysRefusalIsNeverSentAgain(t *testing.T) {
	noKeyEnv(t)
	for _, r := range keyRefusals {
		t.Run(r.name, func(t *testing.T) {
			var s scripted
			addr := s.serve(t, func(_ int, id uint64) []byte {
				return statusFrame(id, r.status, refusalBody(r.reason, RanNo, "says the server"))
			})
			_, err := connectTo(t, addr, fastRetry).KV.Get("k", nil)
			var se *ServerError
			if !r.is(err) || !errors.As(err, &se) || se.Reason != r.reason || se.Message != "says the server" {
				t.Errorf("got %v, want the server's refusal", err)
			}
			if n := len(s.seen()); n != 1 {
				t.Errorf("sent %d times, want once", n)
			}
		})
	}
}

func TestAKeyNotReadyYetIsRetried(t *testing.T) {
	noKeyEnv(t)
	for _, reason := range []Reason{ReasonKeyNotVisible, ReasonKeysBehind} {
		var s scripted
		addr := s.serve(t, func(n int, id uint64) []byte {
			if n == 0 {
				return statusFrame(id, StatusUnavailable, refusalBody(reason, RanNo, "not yet"))
			}
			return fakeReply(id, "v")
		})
		if _, err := connectTo(t, addr, fastRetry).KV.Get("k", nil); err != nil {
			t.Errorf("%s: %v", reason, err)
		}
		if n := len(s.seen()); n != 2 {
			t.Errorf("%s: sent %d times, want 2", reason, n)
		}
	}
}

func TestAWorkerPresentsItsClientsKeyAndStopsWhenItIsRefused(t *testing.T) {
	noKeyEnv(t)
	fastHeartbeats(t)
	for _, stream := range []bool{false, true} {
		poll := OpActionAwait
		if stream {
			poll = OpStreamGroupRead
		}
		for _, r := range keyRefusals {
			t.Run(fmt.Sprintf("%s, stream %v", r.name, stream), func(t *testing.T) {
				s, addr := newFrameServer(t, func(op OpCode, _ int) reply {
					switch op {
					case poll:
						return reply{status: r.status, body: refusalBody(r.reason, RanNo, "no")}
					case OpWorkerHeartbeat:
						return activeBeat()
					}
					return reply{}
				})
				c := NewClient(addr, WithTimeout(time.Second), WithAPIKey(testKey))
				start := keyedWorker(t, c, stream)
				if err := waitStart(t, startWorker(start)); !r.is(err) {
					t.Errorf("Start = %v, want the refusal", err)
				}
				if n := len(s.got(poll)); n != 1 {
					t.Errorf("polled %d times, want once", n)
				}
				// A connection for its polls and one for its results.
				shown := s.got(OpSystemAuth)
				if len(shown) != 2 || keyOn(t, shown[0]) != testKey || keyOn(t, shown[1]) != testKey {
					t.Errorf("%d of the worker's 2 connections showed the key", len(shown))
				}
			})
		}
	}
}

// A worker connects again by itself, by then perhaps with a key taken away.
func TestAWorkerStopsWhenItsKeyIsRefusedAtAReconnect(t *testing.T) {
	noKeyEnv(t)
	fastHeartbeats(t)
	for _, stream := range []bool{false, true} {
		s, addr := newFrameServer(t, func(op OpCode, n int) reply {
			switch op {
			case OpSystemAuth:
				if n >= 2 {
					return reply{body: keyStateBody(keyBad)}
				}
			case OpActionAwait, OpStreamGroupRead:
				return reply{hangUp: true}
			case OpWorkerHeartbeat:
				return activeBeat()
			}
			return reply{}
		})
		start := keyedWorker(t, NewClient(addr, WithTimeout(time.Second), WithAPIKey(testKey)), stream)
		if err := waitStart(t, startWorker(start)); !IsUnauthorized(err) {
			t.Errorf("stream %v: Start = %v, want the refusal of the key", stream, err)
		}
		// Its two connections, the reconnect, and one try for its goodbye.
		if n := len(s.got(OpSystemAuth)); n != 4 {
			t.Errorf("stream %v: the key was shown %d times, want 4", stream, n)
		}
	}
}

// A worker whose network stopped being one a key may cross can't connect
// again however often it tries.
func TestAWorkerStopsWhenItsKeyMayNoLongerCross(t *testing.T) {
	noKeyEnv(t)
	fastHeartbeats(t)
	for _, stream := range []bool{false, true} {
		moved := make(chan struct{}, 1)
		_, addr := newFrameServer(t, func(op OpCode, _ int) reply {
			switch op {
			case OpActionAwait, OpStreamGroupRead:
				<-moved
				return reply{hangUp: true}
			case OpWorkerHeartbeat:
				return activeBeat()
			}
			return reply{}
		})
		start := keyedWorker(t, NewClient(addr, WithTimeout(time.Second), WithAPIKey(testKey)), stream)
		elsewhere(t)
		moved <- struct{}{}
		if err := waitStart(t, startWorker(start)); !errors.Is(err, ErrKeyOffLoopback) {
			t.Errorf("stream %v: Start = %v, want ErrKeyOffLoopback", stream, err)
		}
		connectedTo = net.Conn.RemoteAddr
	}
}

// keyedWorker makes a worker of c, connected but not started.
func keyedWorker(t *testing.T, c *Client, stream bool) func(context.Context) error {
	t.Helper()
	if stream {
		sw, err := c.NewStreamWorker(StreamWorkerOptions{Stream: "s", Logger: &captureLogger{}}, func(*StreamContext) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sw.Close() })
		return sw.Start
	}
	w, err := c.NewActionWorker(ActionWorkerOptions{Logger: &captureLogger{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	w.MustRegisterAction("a", succeed, nil)
	return w.Start
}
