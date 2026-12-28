package flo

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Base errors
var (
	// ErrNotConnected indicates the client is not connected to the server.
	ErrNotConnected = errors.New("flo: not connected to server")

	// ErrConnectionFailed indicates a connection failure.
	ErrConnectionFailed = errors.New("flo: connection failed")

	// ErrInvalidEndpoint indicates an invalid endpoint format.
	ErrInvalidEndpoint = errors.New("flo: invalid endpoint format")

	// ErrUnexpectedEOF indicates an unexpected end of stream.
	ErrUnexpectedEOF = errors.New("flo: unexpected end of stream")

	// ErrInvalidMagic indicates an invalid protocol magic number.
	ErrInvalidMagic = errors.New("flo: invalid protocol magic")

	// ErrTableMismatch matches a *TableMismatchError.
	ErrTableMismatch = errors.New("flo: server built from another protocol version or op table")

	// ErrInvalidChecksum indicates a CRC32C checksum validation failure.
	ErrInvalidChecksum = errors.New("flo: invalid checksum")

	// ErrIncompleteResponse indicates an incomplete response.
	ErrIncompleteResponse = errors.New("flo: incomplete response")

	// ErrNamespaceTooLarge indicates the namespace exceeds maximum size.
	ErrNamespaceTooLarge = errors.New("flo: namespace too large (max 255 bytes)")

	// ErrKeyTooLarge indicates the key exceeds maximum size.
	ErrKeyTooLarge = errors.New("flo: key too large (max 64 KB)")

	// ErrValueTooLarge indicates the value exceeds maximum size.
	ErrValueTooLarge = errors.New("flo: value too large (max 16 MB)")

	// ErrStaleNotFound: a stale shard (halted, diverged or blocked reading
	// the log) answered that the key doesn't exist as of its state; it may
	// exist since. Get, JsonGet, Stream.Read and TS.Read (and ReadAll)
	// return it wrapped with the server's not-found refusal, so IsNotFound
	// and IsStale both report it.
	ErrStaleNotFound = errors.New("flo: not found as of a stale shard's state")

	// ErrBlockTooLong indicates a BlockMS over MaxBlockMS. The server refuses
	// it with bad_request, so the SDK refuses it first.
	ErrBlockTooLong = fmt.Errorf("flo: a blocking wait (BlockMS) is at most %d ms (5 minutes)", MaxBlockMS)
)

// ServerError represents an error returned by the Flo server.
type ServerError struct {
	Status StatusCode
	// Reason says why; ReasonUnclassified when the server didn't say.
	Reason Reason
	// Ran says whether the request took effect.
	Ran     Ran
	Message string
}

// Error implements the error interface.
func (e *ServerError) Error() string {
	codes := e.Status.String()
	if e.Reason != ReasonUnclassified && e.Reason != 0 {
		codes += "/" + e.Reason.String()
	}
	if e.Message != "" {
		return fmt.Sprintf("flo: server error (%s): %s", codes, e.Message)
	}
	return fmt.Sprintf("flo: server error: %s", codes)
}

// Is implements error matching for errors.Is(): a target matches on its
// status, and on its reason too when it names one (ErrQueueFull,
// ErrGroupHeldFull).
func (e *ServerError) Is(target error) bool {
	if t, ok := target.(*ServerError); ok {
		return e.Status == t.Status && (t.Reason == 0 || e.Reason == t.Reason)
	}
	return false
}

// Predefined server errors for use with errors.Is()
var (
	// ErrNotFound indicates the requested resource was not found.
	ErrNotFound = &ServerError{Status: StatusNotFound}

	// ErrBadRequest indicates invalid request parameters.
	ErrBadRequest = &ServerError{Status: StatusBadRequest}

	// ErrConflict indicates a conflict (e.g., CAS version mismatch).
	ErrConflict = &ServerError{Status: StatusConflict}

	// ErrUnauthorized matches a request refused for its key: the server asks
	// for one and the client has none (ReasonNoKey), or the key isn't one
	// that works there (ReasonBadKey). Never sent again.
	ErrUnauthorized = &ServerError{Status: StatusUnauthorized}

	// ErrOverloaded indicates the server is overloaded.
	ErrOverloaded = &ServerError{Status: StatusOverloaded}

	// ErrUnavailable indicates the write reached no leader, or the shard
	// stopped taking writes, is offline or halted. Retryable, but an offline
	// or halted shard stays unavailable until an operator acts; the
	// server's message says which case it is. One with ReasonShardHalted
	// is never retried automatically.
	ErrUnavailable = &ServerError{Status: StatusUnavailable}

	// ErrInternal indicates an internal server error.
	ErrInternal = &ServerError{Status: StatusInternalError}

	// ErrOutcomePending matches a write that committed but hasn't applied,
	// because its shard halted; the message says whether it applies when
	// the shard resumes. It is never retried: resending it would write it
	// twice, or halt again.
	ErrOutcomePending = &ServerError{Status: StatusOutcomePending}

	// ErrNoNamespace indicates the namespace the request names doesn't
	// exist. ErrNotFound doesn't match it: that is a missing key, action or
	// other thing inside a namespace. Reads, lists and scans in a namespace
	// that was never created return it; a write creates the namespace. So
	// does any request whose key has no role on the namespace. Never sent
	// again.
	ErrNoNamespace = &ServerError{Status: StatusNoNamespace}

	// ErrForbidden matches a request refused because its key's role on the
	// namespace is too low (ReasonRoleTooLow); the error's Message is the
	// server's. Never sent again.
	ErrForbidden = &ServerError{Status: StatusForbidden}

	// ErrLimit matches a refusal from a node, shard or namespace at one of
	// its limits. The error is a *ServerError whose Reason names the limit
	// and whose Message is the server's. Retrying won't clear one until
	// something is deleted or the operator raises it, so the client doesn't
	// resend it, save one with ReasonStartRate or ReasonStartsBusy: those pass
	// in moments, and are returned once the client's retries ran out. It never ran.
	ErrLimit = &ServerError{Status: StatusLimit}

	// ErrQueueFull matches an enqueue refused because the queue, or the
	// shard's queues and groups together, are at their caps. It is also
	// ErrOverloaded: it drains as messages are acked, so the client retries
	// it as any overloaded refusal that didn't run, and a producer whose
	// retries ran out backs off and sends again.
	ErrQueueFull = &ServerError{Status: StatusOverloaded, Reason: ReasonQueueFull}

	// ErrGroupHeldFull matches a group read that took nothing new because
	// the group is at its caps, or the shard's queues and groups together
	// are at the shard's; the message says which. A group's cap counts its
	// ready, leased and dead records: acks and nacks free leased ones, but
	// dead ones stay until the group is deleted or a stream trim passes
	// them. The shard's cap counts every queue and group on the shard, this
	// one too, so it clears as any of them drain, this group's own acks
	// included. It is
	// also ErrOverloaded, but reading again won't clear either, so no read
	// retries it; the stream worker logs it once and backs off, as for
	// ErrLimit.
	ErrGroupHeldFull = &ServerError{Status: StatusOverloaded, Reason: ReasonGroupHeldFull}

	// ErrStaleReport matches a *StaleReportError.
	ErrStaleReport = errors.New("flo: stale report")
)

// StaleReportError is an action complete, fail or touch the server dropped
// because it names a delivery the run has moved on from: the lease expired,
// the run was delivered again or finished, or another worker holds it. The
// message says which. Don't resend it; the run is someone else's now. A
// resent report that already applied answers ok, not this.
type StaleReportError struct {
	*ServerError
}

func (e *StaleReportError) Unwrap() error { return e.ServerError }

func (e *StaleReportError) Is(target error) bool { return target == ErrStaleReport }

// IsStaleReport reports a report the server dropped as stale.
func IsStaleReport(err error) bool {
	return errors.Is(err, ErrStaleReport)
}

// newServerError reads a refusal's body: [reason:u16][ran:u8][message]. A
// reason this SDK doesn't know is kept as its number (Reason.Known), and a
// ran it doesn't know reads as RanUnknown, so nothing retries it.
func newServerError(status StatusCode, data []byte) error {
	if len(data) < 3 {
		return fmt.Errorf("%w: a refusal body of %d bytes", ErrIncompleteResponse, len(data))
	}
	reason := Reason(binary.LittleEndian.Uint16(data[0:2]))
	ran := Ran(data[2])
	if ran > RanUnknown {
		ran = RanUnknown
	}
	se := &ServerError{
		Status:  status,
		Reason:  reason,
		Ran:     ran,
		Message: string(data[3:]),
	}
	if status == StatusConflict && reason == ReasonStaleReport {
		return &StaleReportError{se}
	}
	return se
}

// errResponseMismatch is an answer carrying another request's id.
var errResponseMismatch = errors.New("flo: answer for another request")

// resultLost reports whether a result (complete, fail, ack, nack) may not
// have reached the server and is worth sending again on a new connection:
// the connection broke or timed out, or the answer was unreadable, which
// leaves the outcome unknown (the client drops the connection on each).
func resultLost(err error) bool {
	return IsConnectionError(err) || errors.Is(err, ErrInvalidChecksum) || errors.Is(err, errResponseMismatch)
}

// IsConnectionError returns true if the error indicates a broken connection
// that may be resolved by reconnecting.
func IsConnectionError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrUnexpectedEOF) || errors.Is(err, ErrNotConnected)
}

// checkStatus checks the response status and returns an error if not OK.
// If allowNotFound is true, StatusNotFound is not treated as an error.
func checkStatus(status StatusCode, data []byte, allowNotFound bool) error {
	if status == StatusOK {
		return nil
	}
	if allowNotFound && status == StatusNotFound {
		return nil
	}
	return newServerError(status, data)
}

// IsNotFound returns true if the error is a not found error.
func IsNotFound(err error) bool {
	return errors.Is(err, ErrNotFound)
}

// IsNoNamespace reports a request naming a namespace that doesn't exist.
func IsNoNamespace(err error) bool {
	return errors.Is(err, ErrNoNamespace)
}

// IsLimit reports a refusal from a node at a limit (ErrLimit).
func IsLimit(err error) bool {
	return errors.Is(err, ErrLimit)
}

// IsQueueFull reports an enqueue refused at its queue's or shard's caps
// (ErrQueueFull).
func IsQueueFull(err error) bool {
	return errors.Is(err, ErrQueueFull)
}

// IsGroupHeldFull reports a group read refused because the group's
// consumers hold too many records (ErrGroupHeldFull).
func IsGroupHeldFull(err error) bool {
	return errors.Is(err, ErrGroupHeldFull)
}

// IsConflict returns true if the error is a conflict error.
func IsConflict(err error) bool {
	return errors.Is(err, ErrConflict)
}

// NonRetryableError indicates a failure that should not be retried.
// Wrap or return this error in an action handler to signal the server
// that the task should fail permanently (retry=false).
type NonRetryableError struct {
	Err error
}

func (e *NonRetryableError) Error() string {
	return e.Err.Error()
}

func (e *NonRetryableError) Unwrap() error {
	return e.Err
}

// NewNonRetryableError wraps an error as non-retryable.
func NewNonRetryableError(err error) *NonRetryableError {
	return &NonRetryableError{Err: err}
}

// NewNonRetryableErrorf creates a non-retryable error with a formatted message.
func NewNonRetryableErrorf(format string, args ...interface{}) *NonRetryableError {
	return &NonRetryableError{Err: fmt.Errorf(format, args...)}
}

// IsNonRetryable returns true if the error is a NonRetryableError.
func IsNonRetryable(err error) bool {
	var nr *NonRetryableError
	return errors.As(err, &nr)
}

// ActionResult represents a named outcome from an action handler.
// Use this to route workflows based on business outcomes.
type ActionResult struct {
	// Outcome is the named outcome string (maps to workflow transition keys).
	Outcome string
	// Data is the result payload bytes.
	Data []byte
}

// IsBadRequest returns true if the error is a bad request error.
func IsBadRequest(err error) bool {
	return errors.Is(err, ErrBadRequest)
}

// IsUnauthorized reports a request refused for its key (ErrUnauthorized).
func IsUnauthorized(err error) bool {
	return errors.Is(err, ErrUnauthorized)
}

// IsForbidden reports a request refused because its key's role on the
// namespace is too low (ErrForbidden).
func IsForbidden(err error) bool {
	return errors.Is(err, ErrForbidden)
}

// IsOverloaded returns true if the error is an overloaded error.
func IsOverloaded(err error) bool {
	return errors.Is(err, ErrOverloaded)
}

// IsUnavailable returns true if the error is an unavailable error: no leader,
// or the shard isn't taking writes. Retryable, like overloaded, unless
// IsShardHalted.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrUnavailable)
}

// IsStale reports a not-found answer from a halted shard (ErrStaleNotFound).
func IsStale(err error) bool {
	return errors.Is(err, ErrStaleNotFound)
}

// IsOutcomePending reports a write that committed but hasn't applied
// because its shard halted. Don't resend it unchanged.
func IsOutcomePending(err error) bool {
	return errors.Is(err, ErrOutcomePending)
}

// IsShardHalted reports a refusal from a halted shard: an unavailable write
// that didn't run, or an outcome-pending one. Neither is retried; the
// shard takes no writes until an operator repairs it.
func IsShardHalted(err error) bool {
	var se *ServerError
	return errors.As(err, &se) && se.Reason == ReasonShardHalted
}

// IsRunLive reports a run delete refused because the run hasn't ended
// (ReasonRunLive): delete an action run once it ends, cancel a workflow
// run first.
func IsRunLive(err error) bool {
	var se *ServerError
	return errors.As(err, &se) && se.Reason == ReasonRunLive
}

// IsInternal returns true if the error is an internal server error. Not
// retryable: the server also uses it for a write that committed but wasn't
// applied, so resending it could apply it twice.
func IsInternal(err error) bool {
	return errors.Is(err, ErrInternal)
}

// TableMismatchError is returned when the server was built from another
// protocol version or op table than this SDK, so neither can read the
// other. Upgrade the SDK and the server together.
type TableMismatchError struct {
	ServerVersion uint8
	ServerTable   uint64
}

func (e *TableMismatchError) Error() string {
	if e.ServerVersion != Version {
		return fmt.Sprintf("flo: server protocol %d, client protocol %d: upgrade the client", e.ServerVersion, Version)
	}
	return fmt.Sprintf("flo: server table 0x%016x, client table 0x%016x: upgrade the client", e.ServerTable, TableHash)
}

func (e *TableMismatchError) Is(target error) bool { return target == ErrTableMismatch }
