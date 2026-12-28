package flo

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Client is a Flo client for connecting to Flo servers.
type Client struct {
	endpoint  string
	namespace string
	timeout   time.Duration
	debug     bool
	retry     RetryPolicy
	// apiKey is a pointer so that printing a Client never prints it.
	apiKey  *string
	trusted bool

	conn net.Conn
	// live mirrors conn for readers that don't hold mu (IsConnected,
	// Interrupt), which a blocking request holds for its whole wait.
	live      atomic.Pointer[net.Conn]
	requestID uint64
	mu        sync.Mutex

	// Sub-clients for different operations — all accessed as fields for consistency.
	KV         *KVClient
	Queue      *QueueClient
	Stream     *StreamClient
	Action     *ActionClient
	Workflow   *WorkflowClient
	Processing *ProcessingClient
	TS         *TSClient
}

// ClientOption is a function that configures a Client.
type ClientOption func(*Client)

// WithNamespace sets the default namespace for operations.
func WithNamespace(namespace string) ClientOption {
	return func(c *Client) {
		c.namespace = namespace
	}
}

// WithTimeout sets the connection and operation timeout. After any I/O
// error, including a timeout, calls return ErrNotConnected until Reconnect.
func WithTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		c.timeout = timeout
	}
}

// WithDebug enables debug logging.
func WithDebug(debug bool) ClientOption {
	return func(c *Client) {
		c.debug = debug
	}
}

// NewClient creates a new Flo client.
func NewClient(endpoint string, opts ...ClientOption) *Client {
	c := &Client{
		endpoint:  endpoint,
		namespace: "default",
		timeout:   5 * time.Second,
		debug:     false,
		retry:     DefaultRetryPolicy,
	}

	for _, opt := range opts {
		opt(c)
	}
	c.resolveKey()

	c.KV = &KVClient{client: c}
	c.Queue = &QueueClient{client: c}
	c.Stream = &StreamClient{client: c}
	c.Action = &ActionClient{client: c}
	c.Workflow = &WorkflowClient{client: c}
	c.Processing = &ProcessingClient{client: c}
	c.TS = &TSClient{client: c}

	return c
}

// Connect establishes a connection to the server. With a key it also waits
// until the server has judged it: a key the server refuses fails Connect with
// that refusal (IsUnauthorized), and one it can't judge within 5 seconds, or
// the client's timeout if shorter, with one that may pass (IsUnavailable).
func (c *Client) Connect() error {
	if err := c.checkKey(); err != nil {
		return err
	}
	host, port, err := parseEndpoint(c.endpoint)
	if err != nil {
		return err
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	start := time.Now()
	dialer := net.Dialer{Timeout: c.timeout}

	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("%w: %s - %v", ErrConnectionFailed, c.endpoint, err)
	}
	if err := c.showKey(context.Background(), conn, start); err != nil {
		conn.Close()
		return err
	}

	c.conn = conn
	c.live.Store(&conn)

	if c.debug {
		log.Printf("[flo] Connected to %s", c.endpoint)
	}

	return nil
}

// Close closes the connection to the server.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		c.live.Store(nil)
		if c.debug {
			log.Printf("[flo] Disconnected")
		}
		return err
	}
	return nil
}

// Interrupt forcibly closes the underlying TCP connection without acquiring
// the mutex. This unblocks any in-flight sendRequest (e.g. a blocking Await)
// that is holding the mutex. The interrupted call will return an error, and
// the caller should not reuse the client afterward without reconnecting.
func (c *Client) Interrupt() {
	// net.Conn.Close is safe to call concurrently and more than once.
	if conn := c.live.Swap(nil); conn != nil {
		(*conn).Close()
	}
}

// Reconnect closes the existing connection and establishes a new one.
// Retries with exponential backoff for up to 5 minutes.
func (c *Client) Reconnect() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	return c.ReconnectWithContext(ctx)
}

// ReconnectWithContext closes the existing connection and establishes a new one,
// retrying with exponential backoff (1s → 2s → 4s → ... capped at 30s) until
// the connection succeeds or the context is cancelled. A key that can't be
// used (ErrInvalidAPIKey, ErrKeyOffLoopback) or that the server refuses
// (IsUnauthorized) fails it at once.
func (c *Client) ReconnectWithContext(ctx context.Context) error {
	if err := c.checkKey(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
		c.live.Store(nil)
	}
	c.mu.Unlock()

	host, port, err := parseEndpoint(c.endpoint)
	if err != nil {
		return err
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for attempt := 1; ; attempt++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		start := time.Now()
		dialer := net.Dialer{Timeout: c.timeout}
		conn, dialErr := dialer.DialContext(ctx, "tcp", addr)
		if dialErr == nil {
			if dialErr = c.showKey(ctx, conn, start); dialErr != nil {
				conn.Close()
				if notForThisKey(dialErr) {
					return dialErr
				}
			}
		}
		if dialErr == nil {
			c.mu.Lock()
			if c.live.Load() != nil {
				// A concurrent reconnect got there first; keep its connection.
				c.mu.Unlock()
				conn.Close()
				return nil
			}
			if c.conn != nil {
				c.conn.Close() // interrupted, but not yet dropped by a request
			}
			c.conn = conn
			c.live.Store(&conn)
			c.mu.Unlock()
			if c.debug {
				log.Printf("[flo] Reconnected to %s (attempt %d)", c.endpoint, attempt)
			}
			return nil
		}

		log.Printf("[flo] Reconnect attempt %d failed: %v, retrying in %v...", attempt, dialErr, backoff)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// IsConnected returns true if the client is connected. A request that fails
// (a timeout included) closes the connection, so callers must Reconnect.
func (c *Client) IsConnected() bool {
	return c.live.Load() != nil
}

// Namespace returns the default namespace.
func (c *Client) Namespace() string {
	return c.namespace
}

// parseEndpoint parses an endpoint string into host and port.
//
// An optional URI scheme is accepted: "flo://" (plaintext) is stripped, bare
// "host:port" remains valid, "flos://" (TLS) is reserved but not yet
// implemented, and any other scheme is rejected so it fails here rather than
// as a confusing DNS error at dial time.
func parseEndpoint(endpoint string) (string, int, error) {
	if idx := strings.Index(endpoint, "://"); idx != -1 {
		scheme := strings.ToLower(endpoint[:idx])
		switch scheme {
		case "flo":
			// Drop the scheme and any trailing path/query (reserved for future use).
			endpoint = endpoint[idx+3:]
			if slash := strings.IndexByte(endpoint, '/'); slash != -1 {
				endpoint = endpoint[:slash]
			}
		case "flos":
			return "", 0, fmt.Errorf("%w: %s (flos:// TLS is not yet supported)", ErrInvalidEndpoint, endpoint)
		default:
			return "", 0, fmt.Errorf("%w: %s (unsupported scheme %q://, expected flo:// or bare host:port)", ErrInvalidEndpoint, endpoint, scheme)
		}
	}

	// Handle IPv6 addresses in brackets
	if strings.HasPrefix(endpoint, "[") {
		idx := strings.LastIndex(endpoint, "]:")
		if idx == -1 {
			return "", 0, fmt.Errorf("%w: %s (expected [host]:port)", ErrInvalidEndpoint, endpoint)
		}
		host := endpoint[1:idx]
		portStr := endpoint[idx+2:]
		port, err := strconv.Atoi(portStr)
		if err != nil {
			return "", 0, fmt.Errorf("%w: invalid port %s", ErrInvalidEndpoint, portStr)
		}
		if port < 1 || port > 65535 {
			return "", 0, fmt.Errorf("%w: port out of range %d", ErrInvalidEndpoint, port)
		}
		return host, port, nil
	}

	// Handle IPv4 or hostname
	idx := strings.LastIndex(endpoint, ":")
	if idx == -1 {
		return "", 0, fmt.Errorf("%w: %s (expected host:port)", ErrInvalidEndpoint, endpoint)
	}

	host := endpoint[:idx]
	portStr := endpoint[idx+1:]

	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, fmt.Errorf("%w: invalid port %s", ErrInvalidEndpoint, portStr)
	}

	if port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("%w: port out of range %d", ErrInvalidEndpoint, port)
	}

	return host, port, nil
}

// nextRequestID returns the next request ID.
func (c *Client) nextRequestID() uint64 {
	c.requestID++
	return c.requestID
}

// getNamespace returns the effective namespace.
func (c *Client) getNamespace(override string) string {
	if override != "" {
		return override
	}
	return c.namespace
}

// sendRequest sends a request and receives the response, sending it again
// as c.retry allows while the server refuses it without running it. What
// passes in moments is waited out for passesWithin, however many tries that
// takes.
func (c *Client) sendRequest(opCode OpCode, namespace string, key, value, options []byte) (*rawResponse, error) {
	wait := backoff{initial: c.retry.InitialBackoff, max: c.retry.MaxBackoff}
	attempt := 1
	var until time.Time
	for {
		resp, err := c.sendOnce(opCode, namespace, key, value, options)
		if err != nil || c.retry.MaxAttempts <= 1 || !refusedUnrun(resp) {
			return resp, err
		}
		d := wait.next()
		if passesSoon(resp) {
			if until.IsZero() {
				until = time.Now().Add(c.within(passesWithin))
			}
			left := time.Until(until)
			if left <= 0 {
				return resp, nil
			}
			d = min(d, left)
		} else if attempt++; attempt > c.retry.MaxAttempts {
			return resp, nil
		}
		if c.debug {
			log.Printf("[flo] %s, not run: retrying in %v", resp.Status, d)
		}
		time.Sleep(d)
	}
}

// sendOnce sends a request, under a new request id, and receives its
// response.
func (c *Client) sendOnce(opCode OpCode, namespace string, key, value, options []byte) (*rawResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		return nil, ErrNotConnected
	}

	requestID := c.nextRequestID()

	// Serialize request
	request, err := serializeRequest(requestID, opCode, []byte(namespace), key, value, options)
	if err != nil {
		return nil, err
	}

	if c.debug {
		log.Printf("[flo] -> %d ns=%s key=%q", opCode, namespace, key)
	}

	var deadline time.Time
	if c.timeout > 0 {
		// Longer for a blocking operation (Stream Read, Queue Dequeue, Action
		// Await, a waiting KV Get), so it doesn't fire before the server's
		// blocking period ends.
		deadline = time.Now().Add(c.timeout + time.Duration(waitMS(opCode, value, options))*time.Millisecond)
	}
	resp, err := c.exchange(c.conn, request, requestID, deadline)
	if err != nil {
		// The server may still answer this request (e.g. after a client-side
		// deadline); on a reused connection that late reply would be read as
		// the next call's response, so drop the connection.
		c.conn.Close()
		c.conn = nil
		c.live.Store(nil)
		return nil, err
	}
	return resp, nil
}

// exchange writes a serialized request on conn, which nothing else uses
// meanwhile, and reads its response by deadline (zero: whenever it comes).
func (c *Client) exchange(conn net.Conn, request []byte, requestID uint64, deadline time.Time) (*rawResponse, error) {
	conn.SetDeadline(deadline)

	_, sendErr := conn.Write(request)
	resp, err := c.readResponse(conn)
	if err == nil && resp.RequestID == requestID && sendErr == nil {
		return resp, nil
	}
	if err == nil && resp.RequestID == 0 && resp.Status != StatusOK {
		// The server answers a request it can't parse with id 0, and says so
		// too when it won't take the connection, or won't keep it; then it
		// closes, which can fail the write. Its error says why.
		return nil, newServerError(resp.Status, resp.Data)
	}
	if sendErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnexpectedEOF, sendErr)
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: response is for request %d, expected %d", errResponseMismatch, resp.RequestID, requestID)
}

// readResponse reads one answer.
func (c *Client) readResponse(conn net.Conn) (*rawResponse, error) {
	// Read response header
	header := make([]byte, HeaderSize)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, fmt.Errorf("%w: reading header: %v", ErrUnexpectedEOF, err)
	}

	// Parse header
	status, dataLen, respRequestID, expectedCRC, err := parseResponseHeader(header)
	if err != nil {
		return nil, err
	}

	// A length past what the server ever sends is a broken stream, not an
	// allocation to make.
	if dataLen > maxAnswerData {
		return nil, fmt.Errorf("%w: answer of %d bytes, at most %d", ErrIncompleteResponse, dataLen, maxAnswerData)
	}

	// Read response data
	var data []byte
	if dataLen > 0 {
		data = make([]byte, dataLen)
		if _, err := io.ReadFull(conn, data); err != nil {
			return nil, fmt.Errorf("%w: reading data: %v", ErrUnexpectedEOF, err)
		}
	}

	// Verify CRC32C
	computedCRC := computeCRC32C(header, data)
	if computedCRC != expectedCRC {
		return nil, fmt.Errorf("%w: 0x%08X != 0x%08X", ErrInvalidChecksum, computedCRC, expectedCRC)
	}

	// The table hash pins both sides, so a flag this SDK doesn't know is
	// an answer it can't read.
	flags := header[22]
	if flags&^ResponseStale != 0 {
		return nil, fmt.Errorf("%w: unknown answer flags 0x%02x", ErrIncompleteResponse, flags)
	}

	if c.debug {
		log.Printf("[flo] <- %s %d bytes", status, len(data))
	}

	return &rawResponse{
		Status:    status,
		Data:      data,
		RequestID: respRequestID,
		Stale:     flags&ResponseStale != 0,
	}, nil
}

// sendAndCheck sends a request and checks the response status.
func (c *Client) sendAndCheck(opCode OpCode, namespace string, key, value, options []byte, allowNotFound bool) (*rawResponse, error) {
	resp, err := c.sendRequest(opCode, namespace, key, value, options)
	if err != nil {
		return nil, err
	}

	if err := checkStatus(resp.Status, resp.Data, allowNotFound); err != nil {
		return nil, err
	}

	return resp, nil
}
