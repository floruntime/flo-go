// Package flo provides a Go client SDK for the Flo distributed systems platform.
//
// Flo is a platform for building reliable and complex software with durable
// primitives for communication and state management. This SDK provides access
// to all Flo primitives: KV store, Queues, Streams, Actions, and Workers.
//
// All primitives are accessed as fields on a connected Client:
//
//	client := flo.NewClient("localhost:9000", flo.WithNamespace("myapp"))
//	client.Connect()
//	client.KV.Get("key", nil)
//	client.Queue.Enqueue("tasks", payload, nil)
//	client.Stream.Append("events", payload, nil)
//	client.Action.Invoke("process", input, nil)
package flo

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Protocol constants
const (
	Magic      uint32 = 0x004F4C46 // "FLO\0" in little-endian
	Version    uint8  = 0x04
	HeaderSize        = 32

	// TableHash is the hash of the op table this SDK was built for, written
	// into every request header. A server built from another table refuses
	// the request, and its answers carry its own hash, which this client
	// refuses. CI's live tests run against the flo commit in
	// .github/flo-ref.env: change both in one commit.
	TableHash uint64 = 0xc84007e59c007f95

	// Size limits (for client-side validation)
	MaxNamespaceSize = 255
	MaxKeySize       = 64 * 1024        // 64 KB
	MaxValueSize     = 16 * 1024 * 1024 // 16 MB practical limit

	// maxAnswerData is the most data one answer carries: the server's
	// largest answer frame, 256 KiB, less its header.
	maxAnswerData = 256*1024 - HeaderSize

	// MaxBlockMS is the longest blocking wait (BlockMS) the server accepts.
	MaxBlockMS uint32 = 300000 // 5 minutes

	defaultWorkerBlockMS uint32 = 30000
)

// OpCode represents operation codes for Flo protocol requests.
// Three-layer layout: Infra(0x000–0x0FF), Data(0x100–0x2FF), Compute(0x300–0x3FF)
type OpCode uint16

const (
	// ── System (0x000 – 0x00F) ──
	OpPing OpCode = 0x000
	// OpSystemAuth asks what the server makes of the connection's key.
	OpSystemAuth OpCode = 0x005

	// ── Namespace (0x010 – 0x02F) ──
	OpNamespaceCreate OpCode = 0x010
	OpNamespaceDelete OpCode = 0x011
	OpNamespaceList   OpCode = 0x012
	OpNamespaceInfo   OpCode = 0x013
	OpNamespaceAlter  OpCode = 0x014
	// OpNamespaceEnsure is sent shard to shard, never by a client.
	OpNamespaceEnsure OpCode = 0x016

	// Keys and who holds them: served on the server's admin socket alone.
	OpAuthPrincipalCreate  OpCode = 0x050
	OpAuthPrincipalDisable OpCode = 0x051
	OpAuthPrincipalEnable  OpCode = 0x052
	OpAuthPrincipalDelete  OpCode = 0x053
	OpAuthKeyCreate        OpCode = 0x054
	OpAuthKeyRevoke        OpCode = 0x055
	OpAuthKeyDelete        OpCode = 0x056
	OpAuthGrant            OpCode = 0x057
	OpAuthUngrant          OpCode = 0x058
	OpAuthList             OpCode = 0x059
	OpAuthWouldDeny        OpCode = 0x05A
	OpAuthDenyKey          OpCode = 0x05B

	// ── Cluster (0x030 – 0x04F) ──
	OpClusterStatus  OpCode = 0x030
	OpClusterMembers OpCode = 0x031
	OpClusterPromote OpCode = 0x032
	OpClusterRemove  OpCode = 0x033
	// OpClusterRepairSkip is served only on a node's admin socket.
	OpClusterRepairSkip OpCode = 0x034

	// ── KV (0x100 – 0x12F) ──
	OpKVPut     OpCode = 0x100
	OpKVGet     OpCode = 0x101
	OpKVMGet    OpCode = 0x102
	OpKVDelete  OpCode = 0x103
	OpKVScan    OpCode = 0x104
	OpKVHistory OpCode = 0x105
	// KV Extended (atomic counters, JSON ops)
	OpKVIncr    OpCode = 0x10B
	OpKVJsonGet OpCode = 0x10C
	OpKVJsonSet OpCode = 0x10D
	OpKVJsonDel OpCode = 0x10E
	// KV Per-Shard Transactions
	OpKVBeginTxn    OpCode = 0x110
	OpKVCommitTxn   OpCode = 0x111
	OpKVRollbackTxn OpCode = 0x112
	// KV Extended (TTL, exists)
	OpKVExpire OpCode = 0x113
	OpKVExists OpCode = 0x115

	// ── Streams (0x130 – 0x14F) ──
	OpStreamAppend OpCode = 0x130
	OpStreamRead   OpCode = 0x131
	OpStreamTrim   OpCode = 0x132
	OpStreamInfo   OpCode = 0x133
	OpStreamList   OpCode = 0x13B
	OpStreamCreate OpCode = 0x13D
	OpStreamAlter  OpCode = 0x13F
	OpStreamDelete OpCode = 0x140

	// ── Stream Consumer Groups (0x150 – 0x16F) ──
	OpStreamGroupCreate  OpCode = 0x150
	OpStreamGroupRead    OpCode = 0x153
	OpStreamGroupAck     OpCode = 0x154
	OpStreamGroupPending OpCode = 0x156
	OpStreamGroupNack    OpCode = 0x159
	OpStreamGroupTouch   OpCode = 0x15A
	OpStreamGroupInfo    OpCode = 0x15B
	OpStreamGroupDelete  OpCode = 0x15C
	OpStreamGroupList    OpCode = 0x15D
	OpStreamGroupMembers OpCode = 0x15E
	OpStreamGroupSteal   OpCode = 0x15F
	// A group's dead letters.
	OpStreamGroupDLQList    OpCode = 0x160
	OpStreamGroupDLQRequeue OpCode = 0x161
	OpStreamGroupDLQDelete  OpCode = 0x162

	// ── Queues (0x170 – 0x19F) ──
	OpQueueEnqueue    OpCode = 0x170
	OpQueueStats      OpCode = 0x17B
	OpQueuePurge      OpCode = 0x17F
	OpQueuePeek       OpCode = 0x180
	OpQueueDequeue    OpCode = 0x181
	OpQueueComplete   OpCode = 0x182
	OpQueueFail       OpCode = 0x183
	OpQueueTouch      OpCode = 0x184
	OpQueueDLQList    OpCode = 0x185
	OpQueueDLQRequeue OpCode = 0x186
	OpQueueDLQDelete  OpCode = 0x187
	OpQueueList       OpCode = 0x198

	// ── Time-Series (0x1A0 – 0x1BF) ──
	OpTSWrite     OpCode = 0x1A0
	OpTSRead      OpCode = 0x1A1
	OpTSQuery     OpCode = 0x1A2
	OpTSFloQL     OpCode = 0x1A3
	OpTSList      OpCode = 0x1A4
	OpTSDelete    OpCode = 0x1A5
	OpTSRetention OpCode = 0x1A6
	OpTSInfo      OpCode = 0x1A7

	// ── Actions (0x300 – 0x31F) ──
	OpActionRegister   OpCode = 0x300
	OpActionInvoke     OpCode = 0x301
	OpActionStatus     OpCode = 0x302
	OpActionList       OpCode = 0x303
	OpActionListRuns   OpCode = 0x304
	OpActionDelete     OpCode = 0x305
	OpActionAwait      OpCode = 0x30A
	OpActionComplete   OpCode = 0x30B
	OpActionFail       OpCode = 0x30C
	OpActionTouch      OpCode = 0x30D
	OpActionInfo       OpCode = 0x30F
	OpActionHistory    OpCode = 0x310
	OpActionRunDelete  OpCode = 0x311
	OpActionRunsDelete OpCode = 0x312

	// ── Workers (0x320 – 0x33F) ──
	OpWorkerRegister   OpCode = 0x320
	OpWorkerHeartbeat  OpCode = 0x321
	OpWorkerDeregister OpCode = 0x322
	OpWorkerList       OpCode = 0x323
	OpWorkerInfo       OpCode = 0x324
	OpWorkerDrain      OpCode = 0x325

	// ── Workflows (0x340 – 0x35F) ──
	OpWorkflowCreate          OpCode = 0x340
	OpWorkflowStart           OpCode = 0x341
	OpWorkflowSignal          OpCode = 0x342
	OpWorkflowCancel          OpCode = 0x343
	OpWorkflowStatus          OpCode = 0x344
	OpWorkflowHistory         OpCode = 0x345
	OpWorkflowListRuns        OpCode = 0x346
	OpWorkflowGetDefinition   OpCode = 0x347
	OpWorkflowDisable         OpCode = 0x348
	OpWorkflowEnable          OpCode = 0x349
	OpWorkflowListDefinitions OpCode = 0x34A
	OpWorkflowRunDelete       OpCode = 0x34B
	OpWorkflowRunsDelete      OpCode = 0x34C

	// ── Processing (0x360 – 0x37F) ──
	OpProcessingSubmit OpCode = 0x360
	OpProcessingStop   OpCode = 0x361
	OpProcessingCancel OpCode = 0x362
	OpProcessingStatus OpCode = 0x363
	OpProcessingList   OpCode = 0x364
	OpProcessingRemove OpCode = 0x365
)

// StatusCode represents status codes for Flo protocol responses.
type StatusCode uint8

const (
	StatusOK                   StatusCode = 0
	StatusErrorGeneric         StatusCode = 1
	StatusNotFound             StatusCode = 2
	StatusBadRequest           StatusCode = 3
	StatusCrossCoreTransaction StatusCode = 4
	StatusNoActiveTransaction  StatusCode = 5
	StatusGroupLocked          StatusCode = 6
	StatusUnauthorized         StatusCode = 7
	StatusConflict             StatusCode = 8
	StatusInternalError        StatusCode = 9
	StatusOverloaded           StatusCode = 10
	StatusRateLimited          StatusCode = 11 // Request rate limit exceeded (WebSocket)
	StatusUnavailable          StatusCode = 12 // No leader, or the shard isn't taking writes; retryable
	// StatusOutcomePending: the write committed but hasn't applied, because
	// its shard halted at or before it. Never resend it unchanged.
	StatusOutcomePending StatusCode = 13
	// StatusNoNamespace: the namespace the request names doesn't exist.
	// Not StatusNotFound, which is a missing key.
	StatusNoNamespace StatusCode = 14
	// StatusLimit: the node, shard or namespace is at one of its limits
	// (ErrLimit). The reason names which; it never ran.
	StatusLimit StatusCode = 15
	// StatusForbidden: the key may act on the namespace, but its role there
	// is too low for the request (ErrForbidden). It never ran.
	StatusForbidden StatusCode = 16
)

// ResponseStale is the answer flag on a read served by a shard that can't
// apply what its group committed: halted, diverged, or blocked reading the
// log.
const ResponseStale uint8 = 0x01

// String returns a human-readable message for the status code.
func (s StatusCode) String() string {
	switch s {
	case StatusOK:
		return "OK"
	case StatusErrorGeneric:
		return "Generic error"
	case StatusNotFound:
		return "Not found"
	case StatusBadRequest:
		return "Bad request"
	case StatusCrossCoreTransaction:
		return "Cross-core transaction not supported"
	case StatusNoActiveTransaction:
		return "No active transaction"
	case StatusGroupLocked:
		return "Consumer group is locked"
	case StatusUnauthorized:
		return "Unauthorized"
	case StatusConflict:
		return "Conflict"
	case StatusInternalError:
		return "Internal server error"
	case StatusOverloaded:
		return "Server overloaded"
	case StatusRateLimited:
		return "Request rate limit exceeded"
	case StatusUnavailable:
		return "Unavailable: no leader or the shard isn't taking writes; retry"
	case StatusOutcomePending:
		return "Committed, not applied: its shard halted; don't resend it unchanged"
	case StatusNoNamespace:
		return "No such namespace"
	case StatusLimit:
		return "At a limit: delete something first, or give the node more memory"
	case StatusForbidden:
		return "Forbidden: the key's role on the namespace is too low"
	default:
		return fmt.Sprintf("Unknown status %d", uint8(s))
	}
}

// OptionTag represents option tags for TLV-encoded operation parameters.
type OptionTag uint8

const (
	// General Options (0x01 - 0x0F)
	OptLimit OptionTag = 0x05 // u32: Maximum number of results

	// Queue Options (0x10 - 0x1F)
	OptPriority OptionTag = 0x10 // u8: Message priority (0-255, lower is taken first)
	OptDelayMS  OptionTag = 0x11 // u64: How long before an enqueued message is ready (at most a day)
	OptCount    OptionTag = 0x15 // u32: Most records a stream read returns
	OptBlockMS  OptionTag = 0x17 // u32: Blocking timeout (0 = don't wait, max 300000)

	// Stream Options (0x20 - 0x2F) - StreamID-native ONLY
	// All stream positioning uses StreamID (timestamp_ms + sequence) - no legacy offset/timestamp modes
	// 0x20 reserved
	OptStreamStart    OptionTag = 0x21 // [16]u8: Read the records after this StreamID (exclusive)
	OptStreamEnd      OptionTag = 0x22 // [16]u8: End StreamID for reads (inclusive)
	OptStreamTail     OptionTag = 0x23 // void: Flag indicating tail read (start from end)
	OptPartition      OptionTag = 0x24 // u32: Explicit partition index
	OptPartitionKey   OptionTag = 0x25 // string: Key for partition routing
	OptMaxAgeSeconds  OptionTag = 0x26 // u64: Maximum age in seconds for retention
	OptDryRun         OptionTag = 0x28 // void: Flag to preview what would be deleted
	OptRetentionCount OptionTag = 0x29 // u64: A stream's retention: the most records it keeps
	OptRetentionAge   OptionTag = 0x2A // u64: A stream's retention: the oldest record it keeps, in seconds
	OptForce          OptionTag = 0x2C // void: Allow a destructive op, e.g. deleting a non-empty stream
	// Alter only: drop the stream's age bound / count bound.
	OptRetentionAgeClear   OptionTag = 0x2D // void
	OptRetentionCountClear OptionTag = 0x2E // void

	// Consumer Group Options (0x30 - 0x3F)
	OptAckTimeoutMS OptionTag = 0x30 // u32: A group's lease: a record not acked this long is delivered again (5 s to 12 h)
	OptMaxDeliver   OptionTag = 0x31 // u8: A group's attempts: a record nacked or expired this many times is dead (1 to 255)
	OptDead         OptionTag = 0x32 // void: A nack dead-letters its records now
	OptAbandon      OptionTag = 0x34 // void: A nack hands its records back unstarted: ready at once, no attempt spent

	// Time-Series Options (0x60 - 0x6F)
	OptTSFromNS      OptionTag = 0x60 // i64: A query's earliest time, inclusive, in Unix ns (0 = none)
	OptTSToNS        OptionTag = 0x61 // i64: A query's latest time, inclusive, in Unix ns (0 = none)
	OptTSWindowNS    OptionTag = 0x62 // i64: A query's window width in ns (absent = a minute; 0 refused)
	OptTSAggregation OptionTag = 0x63 // string: Aggregation function name (avg, sum, count, min, max)
	OptTSField       OptionTag = 0x64 // string: Field name filter (empty = "value")
	OptTSTags        OptionTag = 0x65 // string: Comma-separated tag filters "key=val,key2=val2"
	OptTSTimestampNS OptionTag = 0x67 // i64: A write's time in Unix ns (0 or absent = the server's; before 1970 refused)
	OptTSRawTTL      OptionTag = 0x68 // string: Raw data TTL (e.g., "7d")
	OptTSDownsample  OptionTag = 0x69 // string: refused: downsampling isn't supported
)

// ScanResult is one page of a KV scan: key names, and the cursor that
// reads the next page, nil on the last page.
type ScanResult struct {
	Keys   []string
	Cursor []byte
	// Stale: the read was served by a shard behind what its group
	// committed (halted, or blocked reading the log), from its state then.
	Stale bool
}

// HistoryResult is one page of a key's versions, newest first.
type HistoryResult struct {
	Versions []VersionEntry
	// More says older versions follow: ask again with BeforeVersion set to
	// the last version here.
	More bool
	// Stale: the read was served by a shard behind what its group
	// committed (halted, or blocked reading the log), from its state then.
	Stale bool
}

// ExistsResult says whether a key is present.
type ExistsResult struct {
	Exists bool
	// Stale: the read was served by a shard behind what its group
	// committed (halted, or blocked reading the log), from its state then.
	Stale bool
}

// VersionEntry is one version of a key from History.
type VersionEntry struct {
	Version uint64
	// AtMs is when the version was written, in Unix milliseconds.
	AtMs int64
	// Deleted is set on the version a delete wrote.
	Deleted bool
	Value   []byte
}

// IncrResult is a counter's value and version after an Incr.
type IncrResult struct {
	Value   int64
	Version uint64
}

// PutResult is returned by KV writes that succeed. The Version field is the
// new version assigned to the key by the server, suitable for CAS on the next
// write via PutOptions.CASVersion.
type PutResult struct {
	Version uint64
}

// KVCommitResult is returned by a successful KV transaction commit. CommitIndex
// is the Raft log index of the committed batch; OpCount is the number of
// buffered operations that were applied atomically.
type KVCommitResult struct {
	CommitIndex uint64
	OpCount     uint16
}

// GetResult is returned by KV reads that find a key. Get returns nil when the
// key is missing; callers should check for nil before dereferencing.
type GetResult struct {
	Value   []byte
	Version uint64
	// ExpiresAtMs is when the key's TTL runs out, in Unix milliseconds; nil
	// when it has none, and always nil from JsonGet.
	ExpiresAtMs *int64
	// Stale: the read was served by a shard behind what its group committed:
	// halted, from its state just before the entry it halted at, or blocked
	// reading the log, or diverged. The read succeeded; later writes aren't
	// in it.
	Stale bool
}

// MGetEntry is one entry in an MGet response. Found is false when the key did
// not exist; in that case Value is nil and Version is 0.
type MGetEntry struct {
	Key     string
	Value   []byte
	Version uint64
	Found   bool
	// Stale: the read was served by a shard behind what its group
	// committed (halted, or blocked reading the log), from its state then.
	Stale bool
}

// KVMGetOptions contains options for KV MGet operations.
type KVMGetOptions struct {
	Namespace string
}

// Message is a dequeued queue message. With its dequeue's QueueLease, Seq
// and Deliveries name its delivery: Complete, Fail and Touch name it back.
type Message struct {
	Seq      uint64
	Priority uint32
	// Deliveries counts the message's deliveries, this one included.
	Deliveries   uint32
	EnqueuedAtMS int64
	Payload      []byte
}

// Item is how a report names the message: its seq and the deliveries it
// was dequeued with.
func (m Message) Item() QueueItem { return QueueItem{Seq: m.Seq, Deliveries: m.Deliveries} }

// QueueItem names one delivered message in a report.
type QueueItem struct {
	Seq        uint64
	Deliveries uint32
}

// QueueLease names a dequeue's delivery: the consumer that took the
// messages and the log position the delivery was made at. A report must
// name the same.
type QueueLease struct {
	Consumer string
	Term     uint64
	Index    uint64
}

// DequeueResult is what a dequeue took: its messages, leased to the
// consumer until completed, failed or expired.
type DequeueResult struct {
	Messages []Message
	Lease    QueueLease
	// ExpiresAtMS is when the lease runs out without a touch, in Unix
	// milliseconds; 0 when nothing was taken, or with Ack.
	ExpiresAtMS int64
}

// Items names every message taken, for a report on all of them.
func (r *DequeueResult) Items() []QueueItem {
	items := make([]QueueItem, len(r.Messages))
	for i, m := range r.Messages {
		items[i] = m.Item()
	}
	return items
}

// QueueRefusalWhy says why a report applied nothing to a message.
type QueueRefusalWhy uint8

const (
	// QueueGone: no such message in the queue. For a complete it means
	// done: a resent complete whose first applied is answered this.
	QueueGone QueueRefusalWhy = 0
	// QueueDeliveredAgain: its lease ran out or it was failed, and it was
	// dequeued again; this delivery is over.
	QueueDeliveredAgain QueueRefusalWhy = 1
	// QueueOtherHolder: another consumer holds this delivery.
	QueueOtherHolder QueueRefusalWhy = 2
	// QueueExpired: its lease ran out, and it is ready again or dead.
	QueueExpired QueueRefusalWhy = 3
	// QueueReleased: it was failed, and is ready again or dead.
	QueueReleased QueueRefusalWhy = 4
	// QueueNotHeld: it isn't leased.
	QueueNotHeld QueueRefusalWhy = 5
	// QueueNotDead: a dead letter requeue or delete named it, and it isn't
	// dead.
	QueueNotDead QueueRefusalWhy = 6
	// QueueNotIdle: a group steal named it, and its holder moved its lease
	// within the idle time named.
	QueueNotIdle QueueRefusalWhy = 7
)

// maxQueueRefusalWhy is the last why this client knows; an answer carrying
// a later one is refused as unreadable, not mislabelled.
const maxQueueRefusalWhy = QueueNotIdle

var queueRefusalNames = [...]string{"gone", "delivered_again", "other_holder", "expired", "released", "not_held", "not_dead", "not_idle"}

func (w QueueRefusalWhy) String() string {
	if int(w) < len(queueRefusalNames) {
		return queueRefusalNames[w]
	}
	return fmt.Sprintf("why(%d)", uint8(w))
}

// QueueRefusal is a message a report applied nothing to.
type QueueRefusal struct {
	Seq uint64
	Why QueueRefusalWhy
	// Reason says the same for a person; read Why, not this.
	Reason string
}

// QueueReport is a complete's, fail's or touch's answer: per message, the
// server applies it or says why not, in an ok answer.
type QueueReport struct {
	Applied uint32
	Refused []QueueRefusal
	// ExpiresAtMS, for a touch, is when the lease runs out without another.
	ExpiresAtMS int64
}

// GetOptions contains options for KV get operations.
type GetOptions struct {
	Namespace string
	// WaitMs waits up to this long for what WaitFor names (0 = don't wait,
	// at most MaxWaitMS).
	WaitMs uint64
	// WaitFor is what a wait waits for: the key to exist (the default), or
	// its next version.
	WaitFor WaitFor
}

// WaitFor is what a Get with WaitMs waits for.
type WaitFor uint8

const (
	// WaitForExists answers at once if the key exists, else once it's written.
	WaitForExists WaitFor = 0
	// WaitForChange answers the key's next version.
	WaitForChange WaitFor = 1
)

// MaxWaitMS is the longest a Get may wait.
const MaxWaitMS = 300000

// PutOptions contains options for KV put operations.
type PutOptions struct {
	Namespace string
	TTLMs     *uint64 // Time-to-live in milliseconds (nil or 0 = no expiration)
	// Condition says when the write may happen.
	Condition Condition
	// CASVersion, when set, must be the key's version; 0 means it doesn't exist.
	CASVersion *uint64
}

// Condition says when a Put may write.
type Condition uint8

const (
	ConditionAlways    Condition = 0
	ConditionIfAbsent  Condition = 1
	ConditionIfPresent Condition = 2
)

// DeleteOptions contains options for KV delete operations.
type DeleteOptions struct {
	Namespace string
	// CASVersion, when set, must be the key's version: only the owner
	// deletes a lock or lease.
	CASVersion *uint64
}

// ScanOptions contains options for KV scan operations.
type ScanOptions struct {
	Namespace string
	// Cursor is the previous page's Cursor; nil reads the first page.
	Cursor []byte
	// Limit is the most names in the page: 1..MaxScanLimit, default
	// MaxScanLimit.
	Limit *uint32
}

// HistoryOptions contains options for KV history operations.
type HistoryOptions struct {
	Namespace string
	// Limit is the most versions returned: 1..MaxHistoryLimit, default 10.
	Limit *uint32
	// BeforeVersion, when set, returns only versions older than it: the
	// previous page's last version reads the next page.
	BeforeVersion *uint64
}

// EnqueueOptions contains options for queue enqueue operations.
type EnqueueOptions struct {
	Namespace string
	Priority  uint8 // Lower is taken first
	// DelayMS is how long before the message is ready, at most
	// MaxQueueDelayMS.
	DelayMS uint64
}

// MaxQueueDelayMS is the longest an enqueue or a fail may delay a message.
const MaxQueueDelayMS = 24 * 60 * 60 * 1000

// DequeueOptions contains options for queue dequeue operations.
type DequeueOptions struct {
	Namespace string
	// Consumer is who takes the messages; a report on them must name the
	// same, and the result's Lease carries it.
	Consumer string
	// LeaseMS is how long the messages are held without a touch,
	// MinLeaseMS..MaxLeaseMS; nil is the server's 30 s.
	LeaseMS *uint64
	BlockMS *uint32 // Long-poll wait (nil or 0 = don't wait, max 300000)
	// Ack completes the messages as they're taken, a one-shot consume. If
	// the leader fails in between, they come back once their lease runs out.
	Ack bool
}

// QueueReportOptions contains options for a queue complete or touch.
type QueueReportOptions struct {
	Namespace string
}

// QueueFailOptions contains options for a queue fail.
type QueueFailOptions struct {
	Namespace string
	// DelayMS is how long before the messages are ready again, at most
	// MaxQueueDelayMS.
	DelayMS uint64
	// Dead dead-letters them now, whatever attempts are left.
	Dead bool
	// Error says why they failed, at most 1024 bytes.
	Error string
}

// PurgeOptions contains options for a queue purge.
type PurgeOptions struct {
	Namespace string
}

// DLQListOptions contains options for DLQ list operations.
type DLQListOptions struct {
	Namespace string
	// Limit is the most dead letters on the page, 1..MaxDLQPage; 0 is the
	// server's 20.
	Limit uint32
	// After continues a listing: the previous page's Cursor. nil reads the
	// first page.
	After *DLQCursor
}

// MaxDLQPage is the most dead letters one DLQList page holds, and the most
// one DLQRequeue or DLQDelete names or takes.
const MaxDLQPage = 100

// DLQCursor is where a DLQList page left off. It is opaque: pass it back
// as the next call's After.
type DLQCursor struct {
	deadNS uint64
	seq    uint64
}

// DeadLetter is one message in a queue's dead letters.
type DeadLetter struct {
	Seq      uint64
	Priority uint32
	// Deliveries counts the times it was delivered.
	Deliveries uint32
	// Failures counts the times it failed: failed by its consumer, or its
	// lease ran out.
	Failures     uint32
	EnqueuedAtMS int64
	// DeadAtMS is when it died, in Unix milliseconds.
	DeadAtMS int64
	// Size is the payload's whole length; Payload holds at most its first
	// 4 KiB.
	Size    uint32
	Payload []byte
	// Error is its last error, at most its first 256 bytes.
	Error string
}

// DLQPage is one page of a queue's dead letters, oldest dead first.
type DLQPage struct {
	Messages []DeadLetter
	// Cursor reads the next page, as DLQListOptions.After; nil on the last.
	Cursor *DLQCursor
}

// DLQRequeueOptions contains options for DLQRequeue.
type DLQRequeueOptions struct {
	Namespace string
	// All takes the oldest dead letters instead of naming them, up to
	// Limit; the report's More says whether others remain.
	All bool
	// Limit is, with All, the most one call takes, 1..MaxDLQPage; 0 is the
	// server's 100.
	Limit uint32
}

// DLQDeleteOptions contains options for DLQDelete.
type DLQDeleteOptions struct {
	Namespace string
	// All and Limit are as for DLQRequeueOptions.
	All   bool
	Limit uint32
	// DryRun deletes nothing: Applied counts what it would delete.
	DryRun bool
}

// DLQReport is a dead letter requeue's or delete's answer: how many it
// applied to, the rest and why (QueueGone, or QueueNotDead for one that
// isn't dead), and, with All, whether dead letters remain past this batch.
type DLQReport struct {
	Applied uint32
	Refused []QueueRefusal
	More    bool
}

// PeekOptions contains options for queue peek operations.
type PeekOptions struct {
	Namespace string
}

// MaxPeekLimit is the most messages one Peek may ask for.
const MaxPeekLimit = 100

// PeekedMessage is a ready message, as Peek shows it.
type PeekedMessage struct {
	Seq      uint64
	Priority uint32
	// Deliveries counts the times it was delivered.
	Deliveries   uint32
	EnqueuedAtMS int64
	// Size is the payload's whole length; Payload holds at most its first
	// 4 KiB.
	Size    uint32
	Payload []byte
}

// PeekResult is the next ready messages of a queue, in the order a dequeue
// takes them.
type PeekResult struct {
	Messages []PeekedMessage
	// More says more may follow: the limit, the answer's room or a run of
	// leased messages stopped it.
	More bool
}

// =============================================================================
// Stream Types
// =============================================================================

// StreamID represents a unique position in a stream (timestamp_ms + sequence).
// The StreamID format is: [timestamp_ms: u64][sequence: u64] = 16 bytes total.
type StreamID struct {
	TimestampMS uint64
	Sequence    uint64
}

// ToBytes serializes the StreamID to 16 bytes (big-endian for lexicographic sorting).
func (id StreamID) ToBytes() []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[0:8], id.TimestampMS)
	binary.BigEndian.PutUint64(buf[8:16], id.Sequence)
	return buf
}

// StreamIDFromBytes parses a StreamID from 16 bytes (big-endian).
func StreamIDFromBytes(data []byte) (StreamID, error) {
	if len(data) < 16 {
		return StreamID{}, fmt.Errorf("invalid StreamID: expected 16 bytes, got %d", len(data))
	}
	return StreamID{
		TimestampMS: binary.BigEndian.Uint64(data[0:8]),
		Sequence:    binary.BigEndian.Uint64(data[8:16]),
	}, nil
}

// String returns the StreamID in "timestamp-sequence" format (e.g. "1703350800000-3").
func (id StreamID) String() string {
	return fmt.Sprintf("%d-%d", id.TimestampMS, id.Sequence)
}

// Next returns the next StreamID in sequence (same timestamp, sequence + 1).
func (id StreamID) Next() StreamID {
	return StreamID{
		TimestampMS: id.TimestampMS,
		Sequence:    id.Sequence + 1,
	}
}

// StorageTier is the tier a stream record was served from. A code this
// SDK doesn't know is kept as it came; String names it unknown.
type StorageTier uint8

const (
	StorageTierHot  StorageTier = 0 // the in-memory log
	StorageTierWarm StorageTier = 1 // the warm store, after the record left the log
	StorageTierDisk StorageTier = 2 // read back from the log's segments on disk, past the warm store
)

func (t StorageTier) String() string {
	switch t {
	case StorageTierHot:
		return "hot"
	case StorageTierWarm:
		return "warm"
	case StorageTierDisk:
		return "disk"
	}
	return fmt.Sprintf("unknown(%d)", uint8(t))
}

// StreamRecord represents a single stream record.
type StreamRecord struct {
	ID      StreamID
	Tier    StorageTier
	Stream  string
	Payload []byte
	Headers map[string]string
}

// Into unmarshals the record payload (JSON) into the provided value.
func (r *StreamRecord) Into(v interface{}) error {
	if len(r.Payload) == 0 {
		return fmt.Errorf("no payload data")
	}
	return json.Unmarshal(r.Payload, v)
}

// StreamReadResult represents the result of a stream read operation.
type StreamReadResult struct {
	Records []StreamRecord
}

// PendingEntry is one of a consumer group's leased records, as
// GroupPending lists it.
type PendingEntry struct {
	ID       StreamID
	Consumer string
	// Deliveries counts the record's deliveries, this one included.
	Deliveries uint32
}

// StreamAppendResult represents the result of a stream append operation.
type StreamAppendResult struct {
	ID StreamID
}

// StreamInfo represents stream metadata.
type StreamInfo struct {
	FirstID        StreamID
	LastID         StreamID
	Count          uint64
	Bytes          uint64
	PartitionCount uint32
	// RetentionAgeS and RetentionCount are its retention, as a create or
	// an alter set them; 0 is none.
	RetentionAgeS  uint64
	RetentionCount uint64
}

// StreamAppendOptions contains options for stream append operations.
type StreamAppendOptions struct {
	Namespace string
	Headers   map[string]string
}

// StreamReadOptions contains options for stream read operations.
type StreamReadOptions struct {
	Namespace string
	Start     *StreamID // Read the records after this id (exclusive): pass the last id read
	End       *StreamID // End StreamID for reads (inclusive)
	Tail      bool      // Start from end of stream (mutually exclusive with Start)
	Partition *uint32   // Explicit partition index
	Count     *uint32   // Maximum number of records to return
	BlockMS   *uint32   // Long-poll wait (nil or 0 = don't wait, max 300000)
}

// StreamTrimOptions contains options for stream trim operations. Set exactly
// one of Before, MaxLen or MaxAgeSeconds; the server refuses none or several.
type StreamTrimOptions struct {
	Namespace     string
	Before        *StreamID // Remove records up to and including this id
	MaxLen        *uint64   // Keep only the newest N records (> 0)
	MaxAgeSeconds *uint64   // Remove records older than this (> 0)
	DryRun        bool      // Report what would be removed, removing nothing
}

// StreamTrimResult is what a trim removed, or with DryRun would remove.
type StreamTrimResult struct {
	Removed  uint64 // Records removed
	FirstSeq uint64 // Sequence of the first record left; meaningful only when records remain
}

// StreamDeleteOptions contains options for stream delete operations.
type StreamDeleteOptions struct {
	Namespace string
	Force     bool // Delete the stream even if it still holds records
}

// StreamCreateOptions contains options for stream create.
type StreamCreateOptions struct {
	Namespace string
	// Partitions is the stream's partition count; 0 is 1.
	Partitions uint32
	// RetentionAgeS is the oldest record the stream keeps, in seconds, and
	// RetentionCount the most records; 0 is no bound. An age over 100
	// years, or a count of math.MaxUint64, is ErrBadRequest.
	RetentionAgeS  uint64
	RetentionCount uint64
}

// StreamAlterOptions contains options for stream alter. Each retention
// bound that is non-zero replaces the stream's; 0 leaves it as it is.
// ClearRetentionAge and ClearRetentionCount drop a bound, leaving the
// stream with none; setting and clearing the same bound in one alter is
// refused (ErrBadRequest).
type StreamAlterOptions struct {
	Namespace           string
	RetentionAgeS       uint64
	RetentionCount      uint64
	ClearRetentionAge   bool
	ClearRetentionCount bool
}

// StreamInfoOptions contains options for stream info operations.
type StreamInfoOptions struct {
	Namespace string
}

// StreamGroup is one consumer group, as GroupList shows it.
type StreamGroup struct {
	Name string
	// Members counts the consumers holding its records now.
	Members uint32
	// Pending counts its records ready or leased, not yet acked.
	Pending     uint64
	CreatedAtMS int64
	// AckTimeoutMS is its lease.
	AckTimeoutMS uint32
	// MaxDeliver is how many times a record is nacked or expires before
	// it is dead.
	MaxDeliver uint8
	// LastDeliveredMS and LastDeliveredSeq are its cursor: the last of the
	// stream's records it has delivered.
	LastDeliveredMS  uint64
	LastDeliveredSeq uint64
}

// StreamGroupList is a stream's consumer groups.
type StreamGroupList struct {
	Groups []StreamGroup
	// More says the stream has more groups than the answer holds.
	More bool
}

// StreamGroupMember is one member of a consumer group: a consumer holding
// its records now. One with nothing leased isn't a member.
type StreamGroupMember struct {
	ID string
	// Leaving is a state the answer can carry; the server sends members
	// active.
	Leaving bool
	// Pending counts the records leased to it.
	Pending uint32
	// JoinedAtMS is when the earliest of them was delivered.
	JoinedAtMS int64
	// LastActiveMS is when the latest of them was delivered.
	LastActiveMS *int64
}

// StreamGroupMembers is a consumer group's members.
type StreamGroupMembers struct {
	Members []StreamGroupMember
	// More says the group has more members than the answer holds.
	More bool
}

// StreamGroupCreateOptions contains options for GroupCreate.
type StreamGroupCreateOptions struct {
	Namespace string
	// AckTimeoutMS is the group's lease, MinGroupAckTimeoutMS to
	// MaxGroupAckTimeoutMS; nil takes the server's 30 s.
	AckTimeoutMS *uint32
	// MaxDeliver is how many times a record is nacked or expires before it
	// is dead, 1 to 255; nil takes the server's 5.
	MaxDeliver *uint8
}

// StreamGroupReadOptions contains options for consumer group read.
type StreamGroupReadOptions struct {
	Namespace string
	// Count is the most records to lease; nil, 0 or past MaxGroupBatch
	// leases up to MaxGroupBatch.
	Count   *uint32
	BlockMS *uint32 // Long-poll wait (nil or 0 = don't wait, max 300000)
}

// StreamGroupLease names a group read's delivery: the consumer that took
// the records and the log position the delivery was made at. A report
// names the same.
type StreamGroupLease struct {
	Consumer string
	Term     uint64
	Index    uint64
}

// StreamGroupRecord is a record a group read leased.
type StreamGroupRecord struct {
	StreamRecord
	// Deliveries counts the record's deliveries, this one included.
	Deliveries uint32
}

// Item is how a report names the record: its id and the deliveries it was
// read with.
func (r StreamGroupRecord) Item() StreamGroupItem {
	return StreamGroupItem{ID: r.ID, Deliveries: r.Deliveries}
}

// StreamGroupItem names one leased record in a report.
type StreamGroupItem struct {
	ID         StreamID
	Deliveries uint32
}

// StreamGroupReadResult is what a group read leased: its records, until
// acked, nacked or expired.
type StreamGroupReadResult struct {
	Records []StreamGroupRecord
	Lease   StreamGroupLease
	// ExpiresAtMS is when the lease runs out without a touch, in Unix
	// milliseconds; 0 when nothing was leased.
	ExpiresAtMS int64
}

// Items names every record leased, for a report on all of them.
func (r *StreamGroupReadResult) Items() []StreamGroupItem {
	items := make([]StreamGroupItem, len(r.Records))
	for i, rec := range r.Records {
		items[i] = rec.Item()
	}
	return items
}

// GroupRefusalWhy says why a group report or operator command applied
// nothing to a record. The values are a queue report's: QueueGone (no such
// record in the group: acked already, or never leased), QueueDeliveredAgain,
// QueueOtherHolder, QueueExpired, QueueReleased (nacked) and QueueNotHeld;
// QueueNotIdle for a steal, and QueueNotDead for a dead letter requeue or
// delete.
type GroupRefusalWhy = QueueRefusalWhy

// StreamGroupRefusal is a record a group report applied nothing to.
type StreamGroupRefusal struct {
	ID  StreamID
	Why GroupRefusalWhy
	// Reason says the same for a person; read Why, not this. Ack, nack and
	// touch answers carry none.
	Reason string
}

// StreamGroupReport is an ack's, nack's or touch's answer: per record, the
// server applies it or says why not, in an ok answer. A stale report (one
// naming a delivery that moved on) applies nothing and is answered so.
type StreamGroupReport struct {
	Applied uint32
	Refused []StreamGroupRefusal
	// ExpiresAtMS, for a touch, is when the lease runs out without another.
	ExpiresAtMS int64
}

// StreamGroupAckOptions contains options for consumer group ack and touch.
type StreamGroupAckOptions struct {
	Namespace string
}

// StreamGroupNackOptions contains options for consumer group nack.
type StreamGroupNackOptions struct {
	Namespace string
	// DelayMS is how long before the records are ready again, at most
	// MaxQueueDelayMS.
	DelayMS uint64
	// Dead makes them dead now, whatever attempts are left.
	Dead bool
	// Error says why they failed, at most MaxGroupNackError bytes.
	Error string
	// Abandon hands the records back unstarted: ready again at once, the
	// delivery counted but no failure, so it never dead-letters them. Use
	// it only for records the consumer never started (it is stopping); a
	// consumer that abandons on errors cycles a poison record forever.
	// It takes no DelayMS, Dead or Error.
	Abandon bool
}

// StreamGroupStealOptions contains options for GroupSteal.
type StreamGroupStealOptions struct {
	Namespace string
	// LeaseMS is the lease the records are taken for, MinGroupAckTimeoutMS
	// to MaxGroupAckTimeoutMS; nil takes the group's.
	LeaseMS *uint64
}

// StreamGroupStealResult is what a steal took: the records with their new
// deliveries, leased to the consumer that stole them, and the rest with why.
type StreamGroupStealResult struct {
	// Stolen names each record taken with its new deliveries, for a report.
	Stolen []StreamGroupItem
	Lease  StreamGroupLease
	// ExpiresAtMS is when the new lease runs out without a touch, in Unix
	// milliseconds; 0 when nothing was taken.
	ExpiresAtMS int64
	// Refused: QueueNotIdle for a record its holder touched within the
	// idle time named; otherwise the delivery named moved on.
	Refused []StreamGroupRefusal
}

// StreamGroupDLQListOptions contains options for GroupDLQList.
type StreamGroupDLQListOptions struct {
	Namespace string
	// Limit is the most dead letters on the page, 1..MaxDLQPage; 0 is the
	// server's 20.
	Limit uint32
	// After continues a listing: the previous page's Cursor. nil reads the
	// first page.
	After *StreamGroupDLQCursor
}

// StreamGroupDLQCursor is where a GroupDLQList page left off. It is
// opaque: pass it back as the next call's After.
type StreamGroupDLQCursor struct {
	deadNS uint64
	id     StreamID
}

// StreamGroupDeadLetter is one of a consumer group's dead letters: a
// record nacked or expired MaxDeliver times, or nacked dead.
type StreamGroupDeadLetter struct {
	ID StreamID
	// Deliveries counts the times it was delivered.
	Deliveries uint32
	// Failures counts the times it failed: nacked, or its lease ran out.
	Failures uint32
	// DeadAtMS is when it died, in Unix milliseconds.
	DeadAtMS int64
	// Error is its last error, at most its first 256 bytes.
	Error string
}

// StreamGroupDLQPage is one page of a consumer group's dead letters,
// oldest dead first.
type StreamGroupDLQPage struct {
	Dead []StreamGroupDeadLetter
	// Cursor reads the next page, as StreamGroupDLQListOptions.After; nil on
	// the last.
	Cursor *StreamGroupDLQCursor
}

// StreamGroupDLQOptions contains options for GroupDLQRequeue.
type StreamGroupDLQOptions struct {
	Namespace string
	// All takes the oldest dead letters instead of naming them, up to
	// Limit; the report's More says whether others remain.
	All bool
	// Limit is, with All, the most one call takes, 1..MaxDLQPage; 0 is the
	// server's 100.
	Limit uint32
}

// StreamGroupDLQDeleteOptions contains options for GroupDLQDelete.
type StreamGroupDLQDeleteOptions struct {
	Namespace string
	// All and Limit are as for StreamGroupDLQOptions.
	All   bool
	Limit uint32
	// DryRun deletes nothing: Applied counts what it would delete.
	DryRun bool
}

// StreamGroupDLQReport is a group's dead letter requeue's or delete's
// answer: how many it applied to, the rest and why (QueueGone, or
// QueueNotDead for a record that isn't dead), and, with All, whether dead
// letters remain past this batch.
type StreamGroupDLQReport struct {
	Applied uint32
	Refused []StreamGroupRefusal
	More    bool
}

// StreamGroupInfo is a consumer group's counts. Ready, Leased, Dead and
// Trimmed add up to what the group holds; Trimmed counts records at or
// below a stream trim that the server hasn't removed yet.
type StreamGroupInfo struct {
	// Pending is Ready plus Leased.
	Pending uint64
	// Holders counts the consumers holding its records now.
	Holders     uint32
	CreatedAtNS uint64
	Ready       uint64
	Leased      uint64
	Dead        uint64
	Trimmed     uint64
}

// =============================================================================
// Action/Worker Types
// =============================================================================

// ActionType represents the type of action.
type ActionType uint8

const (
	ActionTypeUser ActionType = 0 // User-defined action (external worker processes tasks)
)

// RunStatus represents the status of an action run.
type RunStatus uint8

const (
	RunStatusPending   RunStatus = 0
	RunStatusRunning   RunStatus = 1
	RunStatusCompleted RunStatus = 2
	RunStatusFailed    RunStatus = 3
	RunStatusCancelled RunStatus = 4
	RunStatusTimedOut  RunStatus = 5
)

// Delivery names one delivery of a run to a worker. A complete, fail or
// touch names it back; one naming any other delivery of the run is refused
// as stale (IsStaleReport).
type Delivery struct {
	RunID string
	// Action is the action the run invokes; a report must name it.
	Action string
	// Deliveries counts the run's deliveries, this one included.
	Deliveries uint32
	// Term and Index are where in the log the delivery was made.
	Term  uint64
	Index uint64
}

// TaskID is the delivery as the flo CLI prints and parses it:
// run:deliveries:term:index:action.
func (d Delivery) TaskID() string {
	return fmt.Sprintf("%s:%d:%d:%d:%s", d.RunID, d.Deliveries, d.Term, d.Index, d.Action)
}

// ParseTaskID reads a task id as TaskID writes it. The action comes last,
// so it may hold colons; a run id holds none.
func ParseTaskID(s string) (Delivery, error) {
	parts := strings.SplitN(s, ":", 5)
	bad := fmt.Errorf("flo: %q is not a task id (run:deliveries:term:index:action)", s)
	if len(parts) != 5 || parts[0] == "" || parts[4] == "" {
		return Delivery{}, bad
	}
	deliveries, err1 := strconv.ParseUint(parts[1], 10, 32)
	term, err2 := strconv.ParseUint(parts[2], 10, 64)
	index, err3 := strconv.ParseUint(parts[3], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return Delivery{}, bad
	}
	return Delivery{RunID: parts[0], Deliveries: uint32(deliveries), Term: term, Index: index, Action: parts[4]}, nil
}

// Task is a delivery of a run to a worker, as an await answers it.
type Task struct {
	Delivery
	// Namespace is the run's namespace.
	Namespace   string
	CreatedAtMS int64
	// Attempt is the run's failures so far, plus one. A fail with Abandoned
	// set counts none, so the next delivery has the same attempt.
	Attempt uint32
	// LeaseMS is how long the worker holds the run without a touch.
	LeaseMS uint64
	// CallerRunID and CallerWorkflowName name the workflow run that invoked
	// it; empty when none did.
	CallerRunID        string
	CallerWorkflowName string
	Input              []byte
}

// ActionRunStatus represents the status of an action invocation.
type ActionRunStatus struct {
	RunID       string
	Status      RunStatus
	CreatedAt   int64  // ms since the epoch
	StartedAt   *int64 // ms; nil until a worker first claims it
	CompletedAt *int64 // ms; nil until it finishes
	// Attempt is how many attempts have begun, the current one included.
	Attempt uint32
	// Output is the first 256 bytes of what the worker completed it with;
	// nil until it completes. OutputTruncated says more were cut: the whole
	// is the detail of the run's action_settled history event.
	Output          []byte
	OutputTruncated bool
	// ErrorMessage is the first 256 bytes of why its last attempt failed, if
	// one did. ErrorTruncated says more were cut: the whole is in the run's
	// history.
	ErrorMessage   string
	ErrorTruncated bool
	// WorkerID is the worker holding the run, or that last held it; "" until
	// one takes it. Only the leader knows a take at once: another node
	// learns it at the run's next update.
	WorkerID string
	// Outcome is the outcome a completed run's worker named, which a
	// workflow step follows; "" for success.
	Outcome string
	// Held, when not "", says why the run's lease, past due, isn't ended
	// yet: its end waits for room on the calling workflow's shard. The run
	// isn't handed out again meanwhile.
	Held string
}

// ActionRegisterOptions contains options for action registration.
// Registering replaces the action's settings: the last registration wins.
type ActionRegisterOptions struct {
	Namespace string
	// TimeoutMS is the lease: how long a worker holds a run without
	// completing, failing or touching it before it's taken back. The server
	// takes MinLeaseMS..MaxLeaseMS; nil or 0 is its default, 300000.
	TimeoutMS *uint32
	// MaxRetries counts attempts in all, the first included, 1..1000. nil
	// sends 3, the server's default.
	MaxRetries *uint32
	Owner      string
}

// The lease an action's TimeoutMS may set, and the longest the server holds
// one delivery however often it is touched.
const (
	MinLeaseMS = 5000
	MaxLeaseMS = 12 * 60 * 60 * 1000
	MaxHoldMS  = 12 * 60 * 60 * 1000
)

// ActionInvokeOptions contains options for action invocation.
type ActionInvokeOptions struct {
	Namespace string
	Labels    string // Required worker labels as a JSON object, e.g. {"gpu":true}; empty means none
}

// ActionInvokeResult represents the result of an action invocation.
type ActionInvokeResult struct {
	RunID string // Unique run ID for tracking
}

// ActionStatusOptions contains options for action status query.
type ActionStatusOptions struct {
	Namespace string
}

// ActionListOptions contains options for listing actions.
type ActionListOptions struct {
	Namespace string
	// Limit is the most names on the page; 0 lets the server choose.
	Limit uint32
	// Cursor is the previous page's Cursor; nil reads the first page.
	Cursor []byte
	// Prefix, when set, lists only the actions whose names start with it.
	Prefix string
}

// ActionListEntry is one action in a list page.
type ActionListEntry struct {
	Name string
	// Version counts the action's registrations.
	Version     uint32
	Owner       string
	TimeoutMS   uint64
	MaxAttempts uint32
	CreatedAtMS int64
}

// ActionListResult is one page of a namespace's actions, in name order.
type ActionListResult struct {
	Actions []ActionListEntry
	// HasMore says another page follows; Cursor reads it.
	HasMore bool
	// Cursor is where the next page starts; nil on the last page.
	Cursor []byte
}

// ActionInfoOptions contains options for Action.Info.
type ActionInfoOptions struct {
	Namespace string
}

// ActionInfo is one action's settings and counts.
type ActionInfo struct {
	Owner string
	// Version counts the action's registrations.
	Version     uint32
	TimeoutMS   uint64
	MaxAttempts uint32
	CreatedAtMS int64
	// Pending counts the runs waiting for a worker, Running those a worker
	// holds; Completed, Failed and TimedOut the runs that ended so.
	Pending   uint64
	Running   uint64
	Completed uint64
	Failed    uint64
	TimedOut  uint64
	// The latencies are of the worker-completed runs among the action's
	// newest 10,000 runs, LatencyCount of them; nil while LatencyCount is 0.
	// LatencySampled says older runs weren't read.
	LatencySampled bool
	LatencyCount   uint64
	LatencyAvgMS   *uint64
	LatencyP50MS   *uint64
	LatencyP95MS   *uint64
	LatencyMaxMS   *uint64
}

// WorkerRegisterOptions contains options for registering a worker in the worker registry.
type WorkerRegisterOptions struct {
	Namespace      string
	WorkerType     WorkerType     // action or stream
	MaxConcurrency uint32         // Maximum concurrent tasks (default 10)
	Processes      []ProcessEntry // Actions/streams this worker handles
	Metadata       string         // Optional JSON metadata (labels, etc.)
	MachineID      string         // Optional machine/host identifier for grouping workers
}

// ProcessKind identifies what a registered process does.
type ProcessKind uint8

const (
	ProcessKindAction         ProcessKind = 0 // Handles an action
	ProcessKindStreamConsumer ProcessKind = 1 // Consumes a stream
)

// ProcessEntry describes a single process to register on a worker.
type ProcessEntry struct {
	Name string      // e.g. "process-image" or "events/processors"
	Kind ProcessKind // action or stream_consumer
}

// WorkerAwaitOptions contains options for an await.
type WorkerAwaitOptions struct {
	Namespace string
	BlockMS   *uint32 // Long-poll wait (nil = 30000, 0 = don't wait, max 300000)
	// RequestKey, at most MaxRequestKey bytes, makes a retried await safe:
	// one with the key an earlier await used gets the delivery that one
	// got, while its lease holds, not a second run.
	RequestKey string
}

// MaxRequestKey is the longest await request key.
const MaxRequestKey = 64

// WorkerCompleteOptions contains options for a complete.
type WorkerCompleteOptions struct {
	Namespace string
	Outcome   string // Named outcome a workflow step follows; "" is success
}

// WorkerFailOptions contains options for a fail.
type WorkerFailOptions struct {
	Namespace string
	// Retry runs it again while attempts are left; false fails the run now.
	Retry bool
	// Abandoned hands the run back untried: no failure is counted.
	Abandoned bool
	// DelayMS is how long before the run is ready again, at most a day.
	DelayMS uint64
}

// WorkerTouchOptions contains options for a touch.
type WorkerTouchOptions struct {
	Namespace string
}

// WorkerHeartbeatOptions contains options for worker heartbeat.
type WorkerHeartbeatOptions struct {
	Namespace string
}

// WorkerDeregisterOptions contains options for worker deregistration.
type WorkerDeregisterOptions struct {
	Namespace string
}

// WorkerDrainOptions contains options for draining a worker.
type WorkerDrainOptions struct {
	Namespace string
}

// WorkerListOptions contains options for listing workers.
type WorkerListOptions struct {
	Namespace string
	// Limit is the most workers on the page, at most MaxWorkerListLimit;
	// 0 means MaxWorkerListLimit.
	Limit uint32
	// Cursor is the previous page's Cursor; nil starts from the first worker.
	Cursor []byte
	// Action, when set, lists only the workers that run this action.
	Action string
}

// WorkerListResult is one page of a namespace's workers, in id order.
type WorkerListResult struct {
	Workers []WorkerInfo
	// Cursor is where the next page starts; nil on the last page.
	Cursor []byte
}

// WorkerInfoOptions contains options for getting worker info.
type WorkerInfoOptions struct {
	Namespace string
}

// WorkerType identifies the kind of worker.
type WorkerType uint8

const (
	WorkerTypeAction WorkerType = 0 // Processes action tasks
	WorkerTypeStream WorkerType = 1 // Processes stream records
)

// WorkerStatus represents the health state of a worker.
type WorkerStatus uint8

const (
	WorkerStatusActive    WorkerStatus = 0 // Actively processing
	WorkerStatusIdle      WorkerStatus = 1 // Connected, no current tasks
	WorkerStatusDraining  WorkerStatus = 2 // Finishing current tasks, accepting no new ones
	WorkerStatusUnhealthy WorkerStatus = 3 // Missed heartbeats
)

// WorkerInfo is a registered worker, as worker.list shows it.
type WorkerInfo struct {
	ID     string
	Type   WorkerType
	Status WorkerStatus
	// CurrentLoad is the running handlers the worker last reported; 0 once
	// it is unhealthy.
	CurrentLoad     uint32
	MaxConcurrency  uint32
	TasksCompleted  uint64
	TasksFailed     uint64
	RegisteredAtMS  int64
	LastHeartbeatMS int64
	MachineID       string // "" when the worker gave none
}

// WorkerDetails is one worker's record, from Client.WorkerInfo.
type WorkerDetails struct {
	Worker WorkerInfo
	// Metadata is what the worker registered with; "" when it gave none.
	Metadata  string
	Processes []WorkerProcess
}

// WorkerProcess is one process a worker registered, with its counts.
type WorkerProcess struct {
	Name        string
	Kind        ProcessKind
	RunCount    uint64
	FailCount   uint64
	LastRunAtMS int64 // 0 before its first run
}

// =============================================================================
// Workflow Types
// =============================================================================

// WorkflowCreateOptions contains options for creating a workflow.
type WorkflowCreateOptions struct {
	Namespace string
}

// WorkflowGetDefinitionOptions contains options for getting a workflow definition.
type WorkflowGetDefinitionOptions struct {
	Namespace string
	Version   string // If set, only returns if version matches
}

// WorkflowStartOptions contains options for starting a workflow run.
type WorkflowStartOptions struct {
	Namespace string
	Version   string // Workflow version (default: "latest")
	// IdempotencyKey prevents duplicate runs with the same key. Keys starting
	// with '_' are reserved for the server and refused.
	IdempotencyKey string
	RunID          string // Explicit run ID (auto-generated if empty)
}

// WorkflowStatusOptions contains options for workflow status queries.
type WorkflowStatusOptions struct {
	Namespace string
}

// WorkflowStatusResult contains parsed status of a workflow run.
type WorkflowStatusResult struct {
	RunID       string
	Workflow    string
	Version     string
	Status      string
	CurrentStep string
	// Input is empty once the run has ended; its history's first event
	// (workflow_started for a client's start) holds it.
	Input       []byte
	CreatedAt   int64
	StartedAt   *int64
	CompletedAt *int64
	WaitSignal  *string
	// Output is an ended run's first 256 bytes of output. OutputTruncated
	// says more were cut: the whole is the detail of the run's
	// workflow_output history event.
	Output          []byte
	OutputTruncated bool
}

// WorkflowSignalOptions contains options for sending a signal to a workflow.
type WorkflowSignalOptions struct {
	Namespace string
}

// WorkflowCancelOptions contains options for cancelling a workflow run.
type WorkflowCancelOptions struct {
	Namespace string
}

// WorkflowDisableOptions contains options for disabling a workflow.
type WorkflowDisableOptions struct {
	Namespace string
}

// WorkflowEnableOptions contains options for enabling a workflow.
type WorkflowEnableOptions struct {
	Namespace string
}

// WorkflowSyncOptions contains options for declarative workflow sync.
type WorkflowSyncOptions struct {
	Namespace string
}

// RunHistoryOptions pages a workflow or action run's history.
type RunHistoryOptions struct {
	Namespace string
	// Limit is the most events on the page; 0 lets the server choose (100),
	// and it answers at most MaxRunHistoryLimit.
	Limit uint32
	// Cursor is the previous page's Cursor; nil reads from the start (or,
	// with NewestFirst, from the end).
	Cursor *uint64
	// NewestFirst reads back from the cursor, newest event first.
	NewestFirst bool
}

// RunHistoryPage is one page of a run's history, in the order asked. A page
// can hold fewer than Limit while HasMore is set: keep reading until it is
// false.
type RunHistoryPage struct {
	Events []RunHistoryEvent
	// HasMore says another page follows; Cursor reads it.
	HasMore bool
	// Cursor is where the next page starts; nil on the last page.
	Cursor *uint64
}

// RunHistoryEvent is one thing that happened to a run. A gap shows as an
// event of type history_lost (events a repair skipped, or the log no
// longer holds) or history_missing (not landed by the read's deadline).
type RunHistoryEvent struct {
	// Type is what happened, e.g. workflow_started, action_settled.
	Type string
	// Detail is its detail: an input, a result, an error, a worker.
	Detail []byte
	// Extra is, for an action's action_settled event, the outcome its
	// worker named; for an action's delivery, retried failure or hand-back,
	// "truncated" when Detail is only the first 256 bytes; empty otherwise.
	Extra       string
	TimestampMS int64
}

// ActionListRunsOptions contains options for Action.ListRuns.
type ActionListRunsOptions struct {
	Namespace string
	// Limit is the most runs on the page; 0 lets the server choose (100).
	// At most MaxActionListRunsLimit.
	Limit uint32
	// After is the previous page's Cursor; nil reads the first page.
	After *ActionRunCursor
}

// MaxActionListRunsLimit is the most runs one Action.ListRuns page holds.
const MaxActionListRunsLimit = 1024

// ActionRunCursor names the run a page of action runs ended at.
type ActionRunCursor struct {
	CreatedAtMS int64
	RunID       string
}

// ActionRunEntry is one run in an Action.ListRuns page.
type ActionRunEntry struct {
	RunID       string
	Status      RunStatus
	CreatedAtMS int64
	// StartedAtMS is when a worker first took it; nil before that.
	StartedAtMS *int64
	// CompletedAtMS is when it ended; nil while it runs.
	CompletedAtMS *int64
}

// ActionRunListResult is one page of an action's runs, newest first. A
// page can hold fewer than Limit, even none, while Cursor is set: keep
// reading until it is nil.
type ActionRunListResult struct {
	Runs []ActionRunEntry
	// Cursor is where the next page starts; nil on the last page.
	Cursor *ActionRunCursor
}

// WorkflowListRunsOptions contains options for listing workflow runs.
type WorkflowListRunsOptions struct {
	Namespace string
	// Limit is the most runs on the page; 0 lets the server choose (100),
	// and it holds at most 1024.
	Limit uint32
	// Status keeps only runs in that status (e.g. "running", "completed",
	// "failed"); empty for any.
	Status string
	// Cursor is the previous page's Cursor; nil reads the first page.
	Cursor []byte
	// Search keeps only runs that match it, ignoring case; empty for all.
	Search string
}

// WorkflowRunEntry is one run in a list page.
type WorkflowRunEntry struct {
	RunID     string
	Workflow  string
	Status    string
	CreatedAt int64
}

// WorkflowRunListResult is one page of runs, newest first. A page can hold
// fewer than Limit, even none, while HasMore is set: keep reading until
// HasMore is false.
type WorkflowRunListResult struct {
	Runs []*WorkflowRunEntry
	// HasMore says another page follows; Cursor reads it.
	HasMore bool
	// Cursor is where the next page starts, opaque bytes to pass back; nil
	// on the last page.
	Cursor []byte
}

// WorkflowListDefinitionsOptions contains options for listing workflow definitions.
type WorkflowListDefinitionsOptions struct {
	Namespace string
	// Limit is the most definitions on the page; 0 means 100.
	Limit uint32
	// Cursor is the previous page's Cursor; nil reads the first page.
	Cursor []byte
}

// WorkflowDefinitionEntry is one workflow definition in a list page.
type WorkflowDefinitionEntry struct {
	Name      string
	Version   string
	CreatedAt int64
	// Enabled is false for a disabled definition, which starts no runs.
	Enabled bool
}

// WorkflowDefinitionListResult is one page of a namespace's workflow
// definitions. A page can hold fewer than Limit while HasMore is set: keep
// reading until HasMore is false.
type WorkflowDefinitionListResult struct {
	Definitions []*WorkflowDefinitionEntry
	// HasMore says another page follows; Cursor reads it.
	HasMore bool
	// Cursor is where the next page starts; nil on the last page.
	Cursor []byte
}

// =============================================================================
// Processing Types
// =============================================================================

// ProcessingSubmitOptions contains options for submitting a processing job.
type ProcessingSubmitOptions struct {
	Namespace string
}

// ProcessingStatusOptions contains options for getting processing job status.
type ProcessingStatusOptions struct {
	Namespace string
}

// ProcessingListOptions contains options for listing processing jobs.
type ProcessingListOptions struct {
	Namespace string
	// Limit is the most jobs on the page; 0 means 100.
	Limit uint32
	// Cursor is the previous page's Cursor; nil reads the first page.
	Cursor []byte
}

// ProcessingListResult is one page of a namespace's processing jobs. A page
// can hold fewer than Limit while HasMore is set: keep reading until HasMore
// is false.
type ProcessingListResult struct {
	Jobs []*ProcessingListEntry
	// HasMore says another page follows; Cursor reads it.
	HasMore bool
	// Cursor is where the next page starts; nil on the last page.
	Cursor []byte
}

// ProcessingStopOptions contains options for stopping a processing job.
type ProcessingStopOptions struct {
	Namespace string
}

// ProcessingCancelOptions contains options for cancelling a processing job.
type ProcessingCancelOptions struct {
	Namespace string
}

// ProcessingSyncOptions contains options for declarative processing sync.
type ProcessingSyncOptions struct {
	Namespace string
}

// ProcessingStatusResult contains the status of a processing job.
type ProcessingStatusResult struct {
	JobID            string
	Name             string
	Status           string
	BatchSize        uint32
	RecordsProcessed uint64
	CreatedAt        int64
	// Reason says why a failed job failed, or, for a running job this node
	// holds back, "held here: " and why; empty otherwise.
	Reason string
	// Running and what follows are the job's pipelines on the node that
	// answered, since that node started them; none of it is replicated.
	Running     bool
	RecordsIn   uint64
	RecordsOut  uint64
	WatermarkMS int64
	TickAvgUS   uint64
	TickMaxUS   uint64
	UptimeMS    uint64
	// Late counts the job's TS source fields' late points; nil when there
	// is no count (no TS source running here, or a window past an hour).
	Late *ProcessingLate
	// YAML is the definition the job was submitted with.
	YAML []byte
}

// ProcessingLate is a running job's late points: at least Points of its TS
// source fields' points came more than EdgeMS behind their field's newest
// point. A TS source reads its field up to its lateness window behind the
// newest point, so a point that late may come in behind what it has
// already read, and be missed. EdgeMS is the smallest of the server's
// fixed edges (0 s, 1 s, 5 s, 15 s, 30 s, 1 m, 5 m, 1 h) at or above the
// largest window among the job's TS sources; a window past an hour has no
// count.
type ProcessingLate struct {
	EdgeMS uint64
	Points uint64
}

// ProcessingListEntry represents a single entry in a processing job list.
type ProcessingListEntry struct {
	Name  string
	JobID string
	// Status is the job's status as the server words it: "RUNNING",
	// "FAILED: why", "RUNNING (held here: why)".
	Status           string
	CreatedAt        int64
	BatchSize        uint32
	RecordsProcessed uint64
}

// ProcessingRemoveOptions contains options for removing a processing job.
type ProcessingRemoveOptions struct {
	Namespace string
}

// Reason says why the server refused a request. It mirrors the server's
// list; the table hash covers it, so a server can't send one this SDK
// doesn't know.
type Reason uint16

const (
	ReasonUnknownOp           Reason = 1
	ReasonMalformed           Reason = 2
	ReasonFieldTooLong        Reason = 3
	ReasonOutOfRange          Reason = 4
	ReasonLeaderUnknown       Reason = 5
	ReasonShardBusy           Reason = 6
	ReasonTableMismatch       Reason = 7
	ReasonUnknownFlag         Reason = 8
	ReasonInternal            Reason = 9
	ReasonCommittedNotApplied Reason = 10
	ReasonAnswerLost          Reason = 11
	// ReasonUnclassified is a refusal from an op family the server hasn't
	// classified yet; its status and message say what happened.
	ReasonUnclassified Reason = 12
	// ReasonNotFound: what the request names doesn't exist.
	ReasonNotFound Reason = 13
	// ReasonReservedKey: the key is in a prefix the server keeps for itself.
	ReasonReservedKey Reason = 14
	// ReasonCASMismatch: the write's CASVersion isn't the key's version.
	ReasonCASMismatch Reason = 15
	// ReasonConditionFailed: the write's Condition didn't hold.
	ReasonConditionFailed Reason = 16
	// ReasonNoSuchTransaction: no open transaction has this id here.
	ReasonNoSuchTransaction Reason = 17
	// ReasonKeysNotColocated: the key routes elsewhere than the key the
	// transaction was begun with. Give every key in a transaction the same
	// {tag}.
	ReasonKeysNotColocated Reason = 18
	// ReasonTxnTooLarge: the transaction holds as many ops or bytes as it may.
	ReasonTxnTooLarge Reason = 19
	// ReasonTooManyWaiters: the shard holds as many waiting reads as it may.
	ReasonTooManyWaiters Reason = 20
	// ReasonConflictingFields: two fields given together that don't go together.
	ReasonConflictingFields Reason = 21
	// ReasonWritesStopped: the shard stopped taking writes until the node restarts.
	ReasonWritesStopped Reason = 22
	// ReasonTooManyProposals: too many writes wait for commit.
	ReasonTooManyProposals Reason = 23
	// ReasonWrongType: the key's value isn't what the op works on (a counter,
	// a JSON document).
	ReasonWrongType Reason = 24
	// ReasonTooManyTransactions: the shard holds as many open transactions
	// as it may.
	ReasonTooManyTransactions Reason = 25
	// ReasonStaleReport: an action complete, fail or touch naming a delivery
	// the run has moved on from (its lease expired, it was delivered again,
	// another worker holds it, or it finished otherwise). It was dropped. A
	// resent report that already applied answers ok instead.
	ReasonStaleReport Reason = 26
	// ReasonWorkerUnhealthy: an await from a worker that missed its
	// heartbeats; a heartbeat, or registering again, lets it take work.
	ReasonWorkerUnhealthy Reason = 27
	// ReasonWorkerDraining: an await from a worker that is draining.
	ReasonWorkerDraining Reason = 28
	// ReasonShardHalted: the shard halted at an entry and takes no writes
	// until an operator repairs it. With StatusUnavailable the write didn't
	// run; with StatusOutcomePending it committed and waits on the repair.
	ReasonShardHalted Reason = 29
	// ReasonAdminOnly: the op is served only on the node's admin socket.
	ReasonAdminOnly Reason = 30
	// ReasonJobRunning: a processing job that is still running can't be
	// removed; stop or cancel it first.
	ReasonJobRunning Reason = 31
	// ReasonMemoryBudget (with StatusLimit): the node's memory budget is
	// spent, by an action registration as by any other write. The message
	// names the node.
	ReasonMemoryBudget Reason = 32
	// ReasonQueueFull (with StatusOverloaded): the queue holds as many
	// messages or bytes as its caps allow, or the shard's queues and groups
	// together do. It drains as messages are acked, so it is retried like
	// any overloaded refusal that didn't run (ErrQueueFull).
	ReasonQueueFull Reason = 36
	// ReasonGroupHeldFull (with StatusOverloaded): a group read took
	// nothing new because the group is at its caps, counting its ready,
	// leased and dead records, or the shard's queues and groups together
	// are at the shard's. Reading again won't help, so it is not retried
	// (ErrGroupHeldFull).
	ReasonGroupHeldFull Reason = 37
	// ReasonSkippedByRepair (with StatusConflict): an operator's repair
	// skipped the log entry, or the message between shards, that carried
	// the request, so it never runs on any node. The message names the
	// repair's entry and the message's seq.
	ReasonSkippedByRepair Reason = 38
	// ReasonRunLive (with StatusBadRequest): a run delete named a run that
	// hasn't ended (IsRunLive). Delete an action run once it ends; cancel a
	// workflow run first.
	ReasonRunLive Reason = 39
	// ReasonHistoryQuota: Status limit: the namespace's run history on this
	// shard is at its part of the quota, or this run's could pass it. Delete
	// ended runs, or raise the quota.
	ReasonHistoryQuota Reason = 40
	// ReasonStartRate: Status limit: runs are being started faster than the
	// namespace's start rate allows. The client sends the start again after a
	// short wait, as it does for overloaded.
	ReasonStartRate Reason = 41
	// ReasonMemoryShare: Status limit: the namespace's runs are at its limit
	// on this shard, or the shard's memory for runs is full. Delete runs to
	// start more, or retry later.
	ReasonMemoryShare Reason = 42
	// ReasonConnectionsPerAddress: Status limit: this client's address already
	// holds as many connections as one address may. The server says so on the
	// new connection and closes it. Close some, or ask the operator to raise
	// max_connections_per_address.
	ReasonConnectionsPerAddress Reason = 43
	// ReasonUnsaved: On keys and grants: what was asked for isn't known to be
	// on the node's disk yet, so a crash now could undo it. Ask again before
	// relying on it.
	ReasonUnsaved Reason = 44
	// ReasonEarlierWrite: Status overloaded: a write sent earlier on this
	// connection hasn't applied yet, so this request was not run. The client
	// retries it; the write is answered on its own.
	ReasonEarlierWrite Reason = 45
	// ReasonStartsBusy: Status limit: the shard is starting runs as fast as
	// it may, for all its namespaces together. The client sends the start
	// again after a short wait, as it does for overloaded.
	ReasonStartsBusy Reason = 46
	// ReasonNoKey: Status unauthorized: the server asks for a key and this
	// connection sent none.
	ReasonNoKey Reason = 47
	// ReasonBadKey: Status unauthorized: the key isn't one that works here.
	// The operator can see why; the answer doesn't say.
	ReasonBadKey Reason = 48
	// ReasonKeyNotVisible: Status unavailable: the key is newer than what
	// this shard has of the keys. The client retries it.
	ReasonKeyNotVisible Reason = 49
	// ReasonKeysBehind: Status unavailable: the shard can't judge keys until
	// it has the newest list of them: it just started, or one was just
	// revoked. The client retries it.
	ReasonKeysBehind Reason = 50
	// ReasonRoleTooLow: Status forbidden: the key may act on the namespace,
	// but its role there is too low for this.
	ReasonRoleTooLow Reason = 51
)

var reasonNames = map[Reason]string{
	ReasonUnknownOp: "unknown_op", ReasonMalformed: "malformed", ReasonFieldTooLong: "field_too_long",
	ReasonOutOfRange: "out_of_range", ReasonLeaderUnknown: "leader_unknown", ReasonShardBusy: "shard_busy",
	ReasonTableMismatch: "table_mismatch", ReasonUnknownFlag: "unknown_flag", ReasonInternal: "internal",
	ReasonCommittedNotApplied: "committed_not_applied", ReasonAnswerLost: "answer_lost", ReasonUnclassified: "unclassified",
	ReasonNotFound: "not_found", ReasonReservedKey: "reserved_key", ReasonCASMismatch: "cas_mismatch",
	ReasonConditionFailed: "condition_failed", ReasonNoSuchTransaction: "no_such_transaction",
	ReasonKeysNotColocated: "keys_not_colocated", ReasonTxnTooLarge: "txn_too_large", ReasonTooManyWaiters: "too_many_waiters",
	ReasonConflictingFields: "conflicting_fields", ReasonWritesStopped: "writes_stopped", ReasonTooManyProposals: "too_many_proposals",
	ReasonWrongType: "wrong_type", ReasonTooManyTransactions: "too_many_transactions",
	ReasonStaleReport: "stale_report", ReasonWorkerUnhealthy: "worker_unhealthy", ReasonWorkerDraining: "worker_draining",
	ReasonShardHalted: "shard_halted", ReasonAdminOnly: "admin_only", ReasonJobRunning: "job_running",
	ReasonMemoryBudget: "memory_budget", ReasonQueueFull: "queue_full", ReasonGroupHeldFull: "group_held_full",
	ReasonSkippedByRepair: "skipped_by_repair", ReasonRunLive: "run_live",
	ReasonHistoryQuota: "history_quota", ReasonStartRate: "start_rate", ReasonMemoryShare: "memory_share",
	ReasonConnectionsPerAddress: "connections_per_address", ReasonUnsaved: "unsaved", ReasonEarlierWrite: "earlier_write",
	ReasonStartsBusy: "starts_busy", ReasonNoKey: "no_key", ReasonBadKey: "bad_key",
	ReasonKeyNotVisible: "key_not_visible", ReasonKeysBehind: "keys_behind", ReasonRoleTooLow: "role_too_low",
}

// Known reports whether this SDK knows the reason. A newer server's reason
// is kept as its number, with the server's message.
func (r Reason) Known() bool {
	_, ok := reasonNames[r]
	return ok
}

func (r Reason) String() string {
	if n, ok := reasonNames[r]; ok {
		return n
	}
	return fmt.Sprintf("reason(%d)", uint16(r))
}

// Ran says whether a refused request took effect: retry logic reads this,
// not the message.
type Ran uint8

const (
	RanNo Ran = 0
	// RanYes: it took effect; don't resend it.
	RanYes Ran = 1
	// RanUnknown: it may still take effect; check before resending.
	RanUnknown Ran = 2
)
