package flo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

const (
	apiKeyVar      = "FLO_API_KEY"
	trustVar       = "FLO_PLAINTEXT_CLIENTS"
	trustedNetwork = "trusted-network"

	apiKeyPrefix = "flo_key_"
	apiKeyLen    = len(apiKeyPrefix) + 16 + 64

	// requestHasKey is the header flag of a request whose payload ends with
	// the client's key.
	requestHasKey uint8 = 0x01
)

var (
	// ErrInvalidAPIKey: WithAPIKey or FLO_API_KEY holds something else than a
	// Flo key. Nothing was sent.
	ErrInvalidAPIKey = errors.New("flo: not a Flo key: it is " + apiKeyPrefix + " and 80 more letters and digits, as `flo auth key create` prints it")

	// ErrKeyOffLoopback: the client has a key, and the server's address isn't
	// on this machine. The connection isn't encrypted, so nothing was sent.
	ErrKeyOffLoopback = errors.New("flo: the connection isn't encrypted, so the key would cross the network in clear; if only trusted hosts can reach that network, use WithTrustedNetwork or set " + trustVar + "=" + trustedNetwork)
)

// WithAPIKey sets the key the client presents when it connects. Without it
// the client uses FLO_API_KEY, if set. Text that isn't a key fails Connect
// with ErrInvalidAPIKey. The client's workers present the same key.
//
// The connection isn't encrypted: a key goes only to a loopback address
// unless WithTrustedNetwork is given.
func WithAPIKey(key string) ClientOption {
	return func(c *Client) {
		c.apiKey = &key
	}
}

// WithTrustedNetwork says that only trusted hosts can reach the network
// between the client and the server, so a key may cross it unencrypted.
// FLO_PLAINTEXT_CLIENTS=trusted-network says the same.
func WithTrustedNetwork() ClientOption {
	return func(c *Client) {
		c.trusted = true
	}
}

// withKeyOf gives a worker's own connections its client's key.
func withKeyOf(parent *Client) ClientOption {
	return func(c *Client) {
		c.apiKey, c.trusted = parent.apiKey, parent.trusted
	}
}

// resolveKey settles the key once, when the client is made.
func (c *Client) resolveKey() {
	if c.apiKey == nil {
		if v := strings.TrimSpace(os.Getenv(apiKeyVar)); v != "" {
			c.apiKey = &v
		}
	} else {
		v := strings.TrimSpace(*c.apiKey)
		c.apiKey = &v
	}
	c.trusted = c.trusted || strings.TrimSpace(os.Getenv(trustVar)) == trustedNetwork
}

// checkKey refuses a key the client can't use at all. Its text is in no error.
func (c *Client) checkKey() error {
	if c.apiKey != nil && !isAPIKey(*c.apiKey) {
		return ErrInvalidAPIKey
	}
	return nil
}

// connectedTo is the address a connection reached; tests replace it.
var connectedTo = net.Conn.RemoteAddr

// checkKeyMayCross judges the address connected to, never the name given: a
// name can point anywhere.
func (c *Client) checkKeyMayCross(conn net.Conn) error {
	if c.apiKey == nil || c.trusted {
		return nil
	}
	to := connectedTo(conn)
	if tcp, ok := to.(*net.TCPAddr); ok && tcp.IP.IsLoopback() {
		return nil
	}
	return fmt.Errorf("%w (connected to %s)", ErrKeyOffLoopback, to)
}

// What the server makes of a key, as OpSystemAuth's answer says it first.
const (
	keyOK        = 1
	keyBad       = 3
	keyUnsettled = 4
)

// showKey presents the client's key, if it has one, on conn, and returns once
// the server accepts it. The server closes a connection that shows no key
// soon, so it doesn't wait for the first request. conn was asked for at start.
func (c *Client) showKey(ctx context.Context, conn net.Conn, start time.Time) error {
	if c.apiKey == nil {
		return nil
	}
	if err := c.checkKeyMayCross(conn); err != nil {
		return err
	}
	defer context.AfterFunc(ctx, func() { conn.Close() })()

	var deadline time.Time
	if c.timeout > 0 {
		deadline = start.Add(c.timeout)
	}
	until := time.Now().Add(passesWithin)
	if c.timeout > 0 && deadline.Before(until) {
		until = deadline
	}
	wait := backoff{initial: DefaultRetryPolicy.InitialBackoff, max: DefaultRetryPolicy.MaxBackoff}
	behind := &ServerError{Status: StatusUnavailable, Reason: ReasonKeysBehind, Ran: RanNo, Message: "the server doesn't know this key yet: try again, and check the key if that lasts"}
	for asked := false; ; asked = true {
		c.mu.Lock()
		id := c.nextRequestID()
		c.mu.Unlock()
		request, err := serializeRequest(id, OpSystemAuth, nil, nil, nil, nil)
		if err != nil {
			return err
		}
		if !asked {
			request = withKey(request, *c.apiKey)
		}
		resp, err := c.exchange(conn, request, id, deadline)
		if err != nil {
			if asked && ctx.Err() == nil && !deadline.IsZero() && !time.Now().Before(deadline) {
				// What ran out is the wait for the key.
				return behind
			}
			return err
		}
		if err := checkStatus(resp.Status, resp.Data, false); err != nil {
			return err
		}
		if len(resp.Data) == 0 {
			return fmt.Errorf("%w: no key state", ErrIncompleteResponse)
		}
		switch resp.Data[0] {
		case keyOK:
			return nil
		case keyBad:
			return &ServerError{Status: StatusUnauthorized, Reason: ReasonBadKey, Ran: RanNo, Message: "the server doesn't accept this key"}
		case keyUnsettled:
		default:
			return fmt.Errorf("%w: key state %d", ErrIncompleteResponse, resp.Data[0])
		}
		// No time to ask again after the wait.
		d := wait.next()
		if time.Until(until) <= d {
			return behind
		}
		sleepCtx(ctx, d)
	}
}

func isAPIKey(s string) bool {
	if len(s) != apiKeyLen || !strings.HasPrefix(s, apiKeyPrefix) {
		return false
	}
	for _, b := range []byte(s[len(apiKeyPrefix):]) {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

// withKey puts key at the end of a serialized request.
func withKey(request []byte, key string) []byte {
	request = append(request, key...)
	binary.LittleEndian.PutUint32(request[4:8], uint32(len(request)-HeaderSize))
	request[23] |= requestHasKey
	binary.LittleEndian.PutUint32(request[16:20], computeCRC32C(request[:HeaderSize], request[HeaderSize:]))
	return request
}

// notForThisKey reports a refusal, or a failed dial, that stays the same
// until someone changes the key, its grants, the namespace or the client's
// options. A worker stops on one: asking again gets the same answer.
func notForThisKey(err error) bool {
	return IsUnauthorized(err) || IsForbidden(err) || IsNoNamespace(err) ||
		errors.Is(err, ErrInvalidAPIKey) || errors.Is(err, ErrKeyOffLoopback)
}
