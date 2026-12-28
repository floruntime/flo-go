# Flo Go SDK

Go client SDK for the [Flo](https://github.com/floruntime/flo) distributed systems platform.

## Installation

```bash
go get github.com/floruntime/flo-go
```

## Quick Start

```go
package main

import (
    "fmt"
    "log"

    flo "github.com/floruntime/flo-go"
)

func main() {
    // Create and connect client
    client := flo.NewClient("localhost:9000",
        flo.WithNamespace("myapp"),
    )
    if err := client.Connect(); err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    // KV operations
    client.KV.Put("user:123", []byte("John Doe"), nil)
    value, _ := client.KV.Get("user:123", nil)
    fmt.Printf("Got: %s\n", value)

    // Queue operations
    client.Queue.Enqueue("tasks", []byte(`{"task":"process"}`), nil)
    result, _ := client.Queue.Dequeue("tasks", 10, &flo.DequeueOptions{Consumer: "worker-1"})
    for _, msg := range result.Messages {
        fmt.Printf("Processing: %s\n", msg.Payload)
    }
    // Complete within the lease, or the messages are delivered again
    client.Queue.Complete("tasks", result.Lease, result.Items(), nil)

    // Stream operations
    client.Stream.Append("events", []byte(`{"event":"login"}`), nil)
    records, _ := client.Stream.Read("events", nil)
    for _, rec := range records.Records {
        fmt.Printf("Event: %s\n", rec.Payload)
    }
}
```

## API Reference

### Client

```go
// Create a new client
client := flo.NewClient("localhost:9000",
    flo.WithNamespace("default"),    // Default namespace for operations
    flo.WithTimeout(5 * time.Second), // Connection/operation timeout
    flo.WithDebug(true),              // Enable debug logging
    flo.WithAPIKey(key),              // Key to present (default: FLO_API_KEY)
    flo.WithRetry(flo.DefaultRetryPolicy), // Retries of refused, not-run requests (the default)
)

// Connect to server
err := client.Connect()

// Close connection
client.Close()

// Check connection status
if client.IsConnected() { ... }
```

### Keys

A server that asks for keys refuses a client without one. Make a key with
`flo auth key create` on the server, and give it to the client:

```go
client := flo.NewClient("localhost:9000", flo.WithAPIKey(key))
```

Without `WithAPIKey` the client uses `FLO_API_KEY`, if set. Text that isn't a
key fails `Connect` with `flo.ErrInvalidAPIKey`. The client's workers present
the same key.

`Connect` waits until the server has judged the key. One it refuses fails
`Connect` and `Reconnect` at once with `flo.IsUnauthorized`. One it doesn't
know yet is asked about for up to 5 seconds, then fails with
`flo.IsUnavailable`: connecting again may work.

The connection isn't encrypted, so the client sends a key only to a loopback
address. To reach a server on another host, use a tunnel that ends on the
client's machine. If only trusted hosts can reach the network between them, use
`flo.WithTrustedNetwork()` or set `FLO_PLAINTEXT_CLIENTS=trusted-network`.
Otherwise `Connect` fails with `flo.ErrKeyOffLoopback`, and nothing is sent.

A request refused for its key (`flo.IsUnauthorized`), its role
(`flo.IsForbidden`) or its namespace (`flo.IsNoNamespace`) is never sent again,
and a worker that gets one stops: `Start` returns the error.

### Order of requests

A request sees every write that the same connection sent before it to the same
name on the same shard. No order is promised between different names, shards or
connections: where it matters, wait for the first answer before sending the next
request.

### KV Operations

#### Get

```go
// Simple get
value, err := client.KV.Get("key", nil)
if value == nil {
    // Key not found
}
if value != nil && value.ExpiresAtMs != nil {
    // The key's TTL runs out at *value.ExpiresAtMs, Unix milliseconds
}

// Get with namespace override
value, err := client.KV.Get("key", &flo.GetOptions{
    Namespace: "other-namespace",
})

// Wait up to 5 seconds for the key to exist (answers at once if it does)
value, err := client.KV.Get("key", &flo.GetOptions{
    WaitMs: 5000,
})

// Wait up to 5 seconds for the key's next version
value, err := client.KV.Get("key", &flo.GetOptions{
    WaitMs:  5000,
    WaitFor: flo.WaitForChange,
})
```

#### Put

```go
// Simple put; the answer carries the new version
res, err := client.KV.Put("key", []byte("value"), nil)

// Put with TTL (expires in 1 hour)
ttl := uint64(3_600_000) // milliseconds
res, err = client.KV.Put("key", []byte("value"), &flo.PutOptions{
    TTLMs: &ttl,
})

// Put with CAS (optimistic locking)
version := uint64(1)
res, err = client.KV.Put("key", []byte("new-value"), &flo.PutOptions{
    CASVersion: &version,
})
if flo.IsConflict(err) {
    // Version mismatch - value was modified by another client
}

// Put only if key doesn't exist
res, err = client.KV.Put("key", []byte("value"), &flo.PutOptions{
    Condition: flo.ConditionIfAbsent,
})

// Put only if key exists
res, err = client.KV.Put("key", []byte("value"), &flo.PutOptions{
    Condition: flo.ConditionIfPresent,
})
```

#### Delete

```go
// Deleting a missing key is not an error; existed says whether it was there
existed, err := client.KV.Delete("key", nil)

// Delete only if the key is still at the version you hold
existed, err := client.KV.Delete("lock", &flo.DeleteOptions{CASVersion: &version})
```

#### MGet

```go
// One entry per key, in order; Found is false for a missing key.
// Up to flo.MaxMGetKeys keys; the SDK follows up until every key is answered.
entries, err := client.KV.MGet([]string{"a", "b", "c"}, nil)
for _, e := range entries {
    fmt.Printf("%s found=%v v%d %s\n", e.Key, e.Found, e.Version, e.Value)
}
```

The keys may live on different shards: the server gathers them.

#### Scan

```go
// Scan returns key names, one page at a time (at most and by default 1024)
limit := uint32(100)
result, err := client.KV.Scan("user:", &flo.ScanOptions{Limit: &limit})
for {
    for _, key := range result.Keys {
        fmt.Println(key)
    }
    if result.Cursor == nil { // last page
        break
    }
    result, err = client.KV.Scan("user:", &flo.ScanOptions{Limit: &limit, Cursor: result.Cursor})
}
```

#### History

```go
// Versions newest first (default 10, at most 65); a missing key has none.
// A delete drops the versions before it, so history ends at its tombstone,
// and the server removes old tombstones in time.
page, err := client.KV.History("key", nil)
for _, entry := range page.Versions {
    if entry.Deleted {
        fmt.Printf("v%d at %d ms: deleted\n", entry.Version, entry.AtMs)
        continue
    }
    fmt.Printf("v%d at %d ms: %s\n", entry.Version, entry.AtMs, entry.Value)
}

// More says older versions follow: page back from the last one seen
limit := uint32(5)
opts := &flo.HistoryOptions{Limit: &limit}
for {
    page, err := client.KV.History("key", opts)
    if err != nil {
        return err
    }
    for _, entry := range page.Versions {
        process(entry)
    }
    if !page.More || len(page.Versions) == 0 {
        break
    }
    last := page.Versions[len(page.Versions)-1].Version
    opts.BeforeVersion = &last
}
```

#### Incr

```go
// Add 1 (or Delta) to a counter; a missing key starts at the delta
res, err := client.KV.Incr("hits", nil)
res, err := client.KV.Incr("hits", &flo.KVIncrOptions{Delta: flo.Int64Ptr(-5)})
fmt.Println(res.Value, res.Version)
```

#### Expire and Exists

```go
// Set an existing key's TTL in milliseconds; 0 clears it
err := client.KV.Expire("session:abc", 60_000, nil)
err := client.KV.Expire("session:abc", 0, nil)

// Renew a lease only if you still own it
err := client.KV.Expire("lease", 30_000, &flo.KVExpireOptions{CASVersion: &version})

res, err := client.KV.Exists("session:abc", nil) // res.Exists
```

#### JSON documents

```go
// Path "" or "$" is the whole document
put, err := client.KV.JsonSet("user:1", "$", []byte(`{"name":"Ada","age":36}`), nil)
doc, err := client.KV.JsonGet("user:1", "$.name", nil) // nil if key or path is missing
put, err = client.KV.JsonSet("user:1", "$.age", []byte(`37`), nil)
put, err = client.KV.JsonDel("user:1", "$.age", nil) // the new version
put, err = client.KV.JsonDel("user:1", "$", nil)     // deletes the key; put is nil
```

#### Transactions

A key routes by its `{tag}`, the part between its first `{` and the `}` after
it, or by the whole key when it has none. Keys stored together share a tag.

```go
// A transaction is pinned to the {tag} of the key it is begun with; every key
// in it must share that tag.
txn, err := client.KV.Begin("{user:1}:name", nil)
if err != nil {
    return err
}
defer txn.Rollback() // no-op after Commit

txn.Put("{user:1}:name", []byte("Ada"), nil)
txn.Incr("{user:1}:logins", 1)
txn.Expire("{user:1}:session", 60_000, nil)
txn.Delete("{user:1}:old", &flo.KVTxnCASOptions{CASVersion: &version})
res, err := txn.Commit()
```

A key that routes elsewhere is refused before it is buffered:
`flo.ErrBadRequest` with `ReasonKeysNotColocated`, ran no.

Scan, MGet, History and the JSON ops are not available inside a transaction.
The server holds a transaction to 64 ops and 256 KiB of keys and values
unless its operator sets otherwise. A `Condition`, `CASVersion` or `Incr` is
decided when the commit applies, not when its op is buffered: one that
doesn't hold refuses the `Commit`, and none of the transaction applies.
Outside a transaction too, a refused CAS or condition is decided as the write
applies, so it still costs a replicated commit.

### Queue Operations

Queues deliver at least once. A dequeue leases its messages to its consumer
(30 s unless `LeaseMS` says otherwise); they stay in the queue until
completed. Complete each within the lease, `Touch` to keep a long one, or
`Fail` it to make it ready again. A message whose lease runs out is
delivered again, with `Deliveries` counting up, and one failed or expired
five times is dead (see the DLQ). `Ack` in `DequeueOptions` completes them as
they're taken instead.

#### Enqueue

```go
// Simple enqueue
seq, err := client.Queue.Enqueue("tasks", []byte(`{"task":"process"}`), nil)

// With a priority (lower is taken first), ready a minute from now
seq, err := client.Queue.Enqueue("tasks", payload, &flo.EnqueueOptions{
    Priority: 10,
    DelayMS:  60_000,
})
```

A queue holds at most its caps of messages and bytes (ready, leased and
dead), and a shard's queues their cap of bytes; the server's operator sets
them. Past one, an enqueue is refused `overloaded` with ran no: the client
retries it briefly like any such refusal, then returns `flo.ErrOverloaded`
with the server's message. It succeeds again once the queue is consumed or
purged.

#### Dequeue, complete, fail, touch

```go
// Dequeue up to 10 messages, waiting up to 30 s for one
blockMS := uint32(30000)
result, err := client.Queue.Dequeue("tasks", 10, &flo.DequeueOptions{
    Consumer: "worker-1",
    BlockMS:  &blockMS,
})
var done, failed []flo.QueueItem
for _, msg := range result.Messages {
    if process(msg.Payload) == nil {
        done = append(done, msg.Item())
    } else {
        failed = append(failed, msg.Item())
    }
}
report, err := client.Queue.Complete("tasks", result.Lease, done, nil)
_, err = client.Queue.Fail("tasks", result.Lease, failed, &flo.QueueFailOptions{DelayMS: 5000})

// Keep a long one: with half its lease or less left, a touch renews it
_, err = client.Queue.Touch("tasks", result.Lease, result.Items(), nil)
```

A report names the dequeue's lease (consumer, term and index) and each
message by seq and deliveries. Its answer is ok, with `Applied` and, per
message it didn't apply to, a `QueueRefusal` whose `Why` says why. For a
complete, `flo.QueueGone` means done already (a resent complete); any other
`Why` means that delivery is over and the message was, or will be,
delivered again.

### Reading a stream that doesn't exist

Without `BlockMS`, `Stream.Read` of a stream that doesn't exist (never
created or appended to, or deleted) is `flo.ErrNotFound`, not an empty read;
one that exists with nothing past `Start` is ok and empty. A blocking read
of a stream not created yet waits for its first append. A consumer that may
start before its stream exists should catch not-found (`flo.IsNotFound`) and
start again. A not-found from a stale node is `flo.ErrStaleNotFound`
(`flo.IsStale`, and still `flo.IsNotFound`): the stream may exist but that
node hasn't seen it yet, so read again rather than treat it as gone; the
same holds for `TS.Read`.

### Creating and altering a stream

An append creates the stream it names, with one partition and no retention.
`Create` makes one with other settings, and `Alter` changes a stream's
retention; `Info` shows both.

```go
err := client.Stream.Create("events", &flo.StreamCreateOptions{Partitions: 4, RetentionCount: 1_000_000})
err = client.Stream.Alter("events", &flo.StreamAlterOptions{RetentionAgeS: 7 * 24 * 3600})
// Drop the count bound: the stream keeps any number of records
err = client.Stream.Alter("events", &flo.StreamAlterOptions{ClearRetentionCount: true})
```

An alter leaves a bound it doesn't name, or names as 0, as it is;
`ClearRetentionAge` and `ClearRetentionCount` drop one. Setting and clearing
the same bound in one alter is `flo.ErrBadRequest`, and only an alter can
clear. A retention count of `math.MaxUint64` is refused ("retention bound too
large"), as is an age over 100 years.

A create of a stream that exists is answered by its settings. With the same
partitions and retention it is ok and changes nothing, as a retry should be.
With others it is `flo.ErrConflict` ("the stream exists with other
settings"): change them with `Alter`. That holds once a stream has been
created or altered: after an alter, a create must name the settings the
stream has now, retention as the alter left it, or it is refused. Only a
stream an append made and nothing has altered takes a create's settings. A
stream an append made can be altered; an alter of one that doesn't exist is
`flo.ErrNotFound`. A create whose name's 64-bit hash matches another
stream's in the namespace is `flo.ErrConflict` too: choose another name.

### Stream consumer groups

A group reads a stream at least once. A group read leases records to its
consumer: first those ready again (their lease ran out, or they were
nacked), then the stream's past the group's cursor. Each record carries its
`Deliveries`, and the read its `Lease`; ack each within the lease (or touch
it to keep it), or nack it. A record not acked in time is ready for the next
read; one nacked or expired `MaxDeliver` times (default 5) is dead. The first
read of a group creates it with a 30 s lease; `GroupCreate` sets another
(5 s to 12 h) and the attempts, which only a create sets.

```go
lease, attempts := uint32(60_000), uint8(3)
_, err := client.Stream.GroupCreate("orders", "billing", &flo.StreamGroupCreateOptions{
    AckTimeoutMS: &lease, MaxDeliver: &attempts,
})

block := uint32(30_000)
read, err := client.Stream.GroupRead("orders", "billing", "worker-1", &flo.StreamGroupReadOptions{BlockMS: &block})
for _, rec := range read.Records {
    item := []flo.StreamGroupItem{rec.Item()}
    if process(rec.Payload) == nil {
        _, err = client.Stream.GroupAck("orders", "billing", read.Lease, item, nil)
    } else {
        _, err = client.Stream.GroupNack("orders", "billing", read.Lease, item, &flo.StreamGroupNackOptions{DelayMS: 5000})
    }
}
// Keep a long one: with half its lease or less left, a touch renews it
_, err = client.Stream.GroupTouch("orders", "billing", read.Lease, read.Items(), nil)
```

Ack, nack and touch name the read's lease (consumer, term and index) and each
record by id and deliveries. Their answer is ok, with `Applied` and, per
record it didn't apply to, a `StreamGroupRefusal` whose `Why` says why: a
report naming a delivery that moved on (the lease ran out, the record was
delivered again, or another consumer holds it) applies nothing. `GroupInfo`
counts a group's ready, leased and dead records; `GroupPending` lists its
leased ones. A group's leases are on the log, so a leader change keeps them.

The stream worker (`client.NewStreamWorker`) reads, runs a handler per
record, and acks it, or nacks it when the handler returns an error.
`AutoTouch` touches a read's records from when they arrive, those waiting
for a handler slot too, every sixth of the lease the read's expiry gives,
until each is acked or nacked. It paces by the expiry each touch answers,
retries a touch that fails for a passing reason, and stops only on a
conflict (a stale report), not found or bad request. Without it, call
`sctx.Touch()` from long handlers. `Stop` runs none of a read's records not
yet started, and cancels the running handlers' contexts. It abandons the
unstarted records, and, as with the action worker, after `Stop` a handler's
error or panic abandons its record: it is handed back ready at once with no
failure counted, so a stop never dead-letters it. A handler error or panic
while the worker isn't stopping is nacked as usual. A group read answered not found
stops the worker and `Start` returns that error (`flo.IsNotFound`): a
worker that may start before its stream exists should catch it and start
again.

`GroupNack` with `Abandon: true` does the same by hand. Abandon never
dead-letters, so use it only for records the consumer never started (it is
stopping); nack records that failed, or a poison record cycles forever. A
nack's `Error` is at most 1024 bytes. An ack, nack or touch to a group that
isn't there (deleted, say) is `flo.ErrNotFound`.

An operator can take records a consumer holds and has left idle with
`GroupSteal`: name each by id and the deliveries its holder has
(`GroupPending` lists them) and the idle time, since the holder last read,
stole or touched it. Each one taken gets a new delivery, leased to the
consumer named; report on it with the result's `Lease` and `Stolen`. One
whose holder touched it within the idle time is refused `flo.QueueNotIdle`.
A read takes expired records by itself, so stealing is for a holder that
keeps a lease alive without making progress. A steal naming no records is
answered at once, after the group and consumer checks: nothing stolen and a
lease of zeros.

```go
pending, _ := client.Stream.GroupPending("orders", "billing", "stuck-worker", nil)
items := make([]flo.StreamGroupItem, len(pending))
for i, p := range pending {
    items[i] = flo.StreamGroupItem{ID: p.ID, Deliveries: p.Deliveries}
}
stolen, err := client.Stream.GroupSteal("orders", "billing", "rescue", 300_000, items, nil)
_, err = client.Stream.GroupAck("orders", "billing", stolen.Lease, stolen.Stolen, nil)
```

A group's dead letters work as a queue's: `GroupDLQList` pages through them
(id, deliveries, failures, when it died, last error), and
`GroupDLQRequeue` and `GroupDLQDelete` take them by id or `All`, answering
`Applied`, refusals with why and `More`. A requeued record is ready for the
next read with its failures reset; one trimmed from the stream since is
gone.

A read refused with `flo.ErrGroupHeldFull` took nothing new, for one of two
reasons; the message says which. The group may be at its caps, which count
its ready, leased and dead records: acks and nacks free leased ones, but
dead ones stay until the group is deleted or a stream trim passes them. Or
the shard's queues and groups together may be at the shard's cap, which
clears as any of them drain, this group's own acks included. Reading again won't help, so no
read retries it; the stream worker logs it once and polls again with a
backoff.

#### Dead letters

A message failed or expired until its attempts ran out (or failed with
`Dead`) is a dead letter. `DLQList` pages through them, oldest dead first,
each with its deliveries, failures, when it died, its last error and up to
4 KiB of its payload. `DLQRequeue` makes dead letters ready again with their
failures reset; `DLQDelete` deletes them, and with `DryRun` only counts what
it would. Both take messages by seq, or with `All` the oldest, up to `Limit`
(at most 100), and answer `Applied`, the rest refused with why
(`flo.QueueNotDead` for one that isn't dead, `flo.QueueGone` for one that
isn't there) and, with `All`, `More` while others remain.

```go
// One page at a time; the cursor is opaque
opts := &flo.DLQListOptions{Limit: 50}
for {
    page, err := client.Queue.DLQList("tasks", opts)
    if err != nil {
        return err
    }
    for _, d := range page.Messages {
        fmt.Printf("seq=%d failures=%d error=%q\n", d.Seq, d.Failures, d.Error)
    }
    if page.Cursor == nil {
        break
    }
    opts.After = page.Cursor
}

// Requeue two by seq, then delete the rest a batch at a time
report, err := client.Queue.DLQRequeue("tasks", []uint64{41, 42}, nil)
for more := true; more; {
    report, err = client.Queue.DLQDelete("tasks", nil, &flo.DLQDeleteOptions{All: true})
    if err != nil {
        return err
    }
    more = report.More
}

// Remove every message, dead letters included
removed, err := client.Queue.Purge("tasks", nil)
```

#### Peek

```go
// The next ready messages, in the order a dequeue takes them, left in the
// queue; each payload holds at most its first 4 KiB (Size is the whole)
result, err := client.Queue.Peek("tasks", 10, nil)
for _, msg := range result.Messages {
    fmt.Printf("Peeking: seq=%d payload=%s\n", msg.Seq, msg.Payload)
}
```

### Time series

A point has a measurement, a field (`"value"` unless named), tags that pick
its series, a value and a time. Every time in the TS API is an `int64` of
Unix nanoseconds, and a query's window a `time.Duration`, also exact to the
nanosecond. `Time()` on points, buckets and write results gives a
`time.Time`, and `t.UnixNano()` goes the other way.

```go
// TimeNS 0 takes the server's time; a time before 1970 is refused
at := time.Now().UnixNano()
w, err := client.TS.Write("cpu", 0.42, &flo.TSWriteOptions{Tags: "host=web-1,dc=east", TimeNS: at})

// One page: up to Limit points (default and most 4096) of every series
// whose tags include the filter's, merged in time order then write order
from := at - int64(time.Hour)
page, err := client.TS.Read("cpu", &flo.TSReadOptions{Tags: "host=web-1", FromNS: &from, Limit: 1000})
// page.Cursor reads the next page; it is nil on the last one. A short page
// can still have more after it, so page until the cursor is nil.

// Every page, newest first
it := client.TS.ReadAll("cpu", &flo.TSReadOptions{Order: flo.TSNewestFirst})
for it.Next() {
    p := it.Point()
    fmt.Println(p.Time(), p.Value)
}
if err := it.Err(); err != nil { /* a refused page ends the walk */ }
```

A page continues strictly after the last page's cursor (before it, newest
first), so a point there for the whole read is answered exactly once. The
cursor is opaque. A tag filter that isn't `key=value` pairs, or a cursor
that isn't one a page answered, is refused as a bad request. A read is
not found when no series of the field matches the tag filter: a measurement
never written, and a filter that matches nothing, are `flo.ErrNotFound`,
not empty, and end a `ReadAll` walk with that error. A matching series with
no points in the range is ok and empty.

`client.TS.Query` aggregates a field into epoch-aligned windows:

```go
series, err := client.TS.Query("cpu", &flo.TSQueryOptions{
    FromNS: from, ToNS: at, Window: 5 * time.Minute, Aggregation: flo.TSMax,
})
// series[i].Buckets[j].StartNS is each window's start, in ns
```

A zero `FromNS` or `ToNS` leaves that end open, and a zero `Window` is a
minute. Only windows that hold points are answered, at most 1024; more is
refused as a bad request with the server's text, so widen the window or
narrow the range. `client.TS.Info` summarizes a measurement: its series,
fields, points, and its oldest and newest points' times in ns
(`OldestNS`, `NewestNS`); one with no series is `flo.ErrNotFound`.

`client.TS.FloQL(query, nil)` runs a FloQL query; its points' times are ns.
In the query text, a bare number in a range is Unix milliseconds, and
durations (`5m`, `30s`) are as written. An answer of more than 4096 raw
points is refused as a bad request with the server's text: aggregate them,
narrow the query, or page through them with `Read`.

### Run status and history

`client.Action.Status` and `client.Workflow.Status` show a run's output as
a preview: its first 256 bytes (an action's error message too), with
`OutputTruncated` (and `ErrorTruncated`) set when more were cut. An ended
workflow run's `Input` is empty. The whole of each is in the run's history:

```go
page, err := client.Action.History(runID, nil) // or client.Workflow.History
for _, ev := range page.Events {
    fmt.Println(ev.Type, string(ev.Detail), ev.Extra, ev.TimestampMS)
}
// page.HasMore: pass &flo.RunHistoryOptions{Cursor: page.Cursor} for the next page
```

Pages are oldest first unless `NewestFirst`; `Limit` 0 is the server's 100,
and a page holds at most 1000 events. An action's `action_settled` event
holds its whole result, with the outcome its worker named in `Extra`; its
delivery, retried failure or hand-back says `Extra == "truncated"` when
`Detail` is only the first 256 bytes. A workflow's `workflow_output` event
holds an ended run's whole output when it is longer than the preview. A gap
shows as a `history_lost` or `history_missing` event. The server may hold a
history read up to 5 s while the run's history catches up. A run the
server doesn't hold is `flo.ErrNotFound`.

### Listing and deleting runs

`client.Action.ListRuns` pages an action's runs, newest first; a page can
hold fewer than `Limit`, even none, while more follow:

```go
opts := &flo.ActionListRunsOptions{Limit: 100} // at most 1024; 0 is the server's 100
for {
    page, err := client.Action.ListRuns("process-image", opts)
    if err != nil { /* ... */ }
    for _, r := range page.Runs {
        fmt.Println(r.RunID, r.Status, r.CreatedAtMS, r.StartedAtMS, r.CompletedAtMS)
    }
    if page.Cursor == nil {
        break
    }
    opts.After = page.Cursor
}
```

`client.Action.Info` counts an action's runs by status (`Pending`,
`Running`, `Completed`, `Failed`, `TimedOut`), with latencies of the
worker-completed runs among its newest 10,000 runs (`LatencyCount` of
them; nil while `LatencyCount` is 0). `LatencySampled` says older runs
weren't read.

Run history is kept until you delete it. `client.Action.RunDelete(runID,
nil)` and `client.Workflow.RunDelete(runID, nil)` delete an ended run and its
history. A run that hasn't ended is refused (`flo.IsRunLive(err)`): an
action run once it ends, a workflow run after `Workflow.Cancel`. A deleted
action run's id may name a new run, and a deleted workflow run's id and
idempotency key may start one. A run the server doesn't hold, a delete resent
after it applied included, is `flo.ErrNotFound`.

Workflow and action names over 256 bytes are refused (`flo.ErrBadRequest`)
when the workflow is created or started, or the action registered; a step
that calls an action named longer than that fails.

## Error Handling

```go
// Check specific error types
value, err := client.KV.Get("key", nil)
if err != nil {
    if flo.IsNotFound(err) {
        // Key doesn't exist
    } else if flo.IsStaleReport(err) {
        // An action report for a delivery the run has moved on from
    } else if flo.IsConflict(err) {
        // CAS version mismatch
    } else if flo.IsBadRequest(err) {
        // Invalid request parameters
    } else if flo.IsUnauthorized(err) {
        // The server asks for a key and the client has none, or its key
        // doesn't work there
    } else if flo.IsForbidden(err) {
        // The key's role on the namespace is too low for this request
    } else if flo.IsNoNamespace(err) {
        // The namespace doesn't exist, or the key has no role on it
    } else if flo.IsQueueFull(err) {
        // The queue (or the shard's queues and groups) is at its caps, and
        // the client's retries ran out: it drains as messages are acked,
        // so back off and send again
    } else if flo.IsGroupHeldFull(err) {
        // A group read took nothing: the group (dead records count) or its
        // shard is full; see the message
    } else if flo.IsOverloaded(err) {
        // Server is overloaded, and the client's retries ran out
    } else if flo.IsOutcomePending(err) {
        // The write committed but hasn't applied: its shard halted. Never
        // resend it unchanged; the message says whether it applies when
        // the shard resumes
    } else if flo.IsUnavailable(err) {
        // No leader or the shard isn't taking writes, and the client's
        // retries ran out (the message says whether an operator must act
        // first); flo.IsShardHalted(err) when the shard halted
    } else if flo.IsLimit(err) {
        // The node, shard or namespace is at a limit (the reason says
        // which). Retrying won't clear it until something is deleted or
        // the operator raises it. Only flo.ReasonStartRate and
        // flo.ReasonStartsBusy pass by themselves, and the client's
        // retries of them ran out
    } else if flo.IsInternal(err) {
        // Internal server error
    }
}

// Use errors.Is for error matching
if errors.Is(err, flo.ErrNotConnected) {
    // Client not connected
}
if errors.Is(err, flo.ErrConnectionFailed) {
    // Connection failed
}
```

### Retries

When the server refuses a request as `overloaded` or `unavailable` and says it
didn't run it (`ServerError.Ran == flo.RanNo`), the client sends it again
itself, as a new request, after a jittered wait. Because the server never ran
it, this is safe for writes too. Any other refusal, or one that may have run,
comes straight back. A new leader still applying what earlier leaders
committed, or a node catching up after a restart, refuses reads and writes
this way (`unavailable` with reason `leader_unknown`), so those are retried
too; a long catch-up can outlast the retries. A stream read or group read of
records the server is reading back from disk is refused `unavailable`, ran
no, too, and leases nothing: the stream worker sends its group reads again,
with a backoff, past the client's own retries.

A full queue (`flo.ErrQueueFull`) is `overloaded`, ran no, and drains as
messages are acked, so the client retries it as above; `flo.ErrGroupHeldFull`
is not retried, since resending the read can't clear it.

A `limit` refusal (`flo.ErrLimit`) comes straight back: retrying won't clear
it until something is deleted or the operator raises the limit. The exceptions
are reasons `start_rate`, a run started faster than the start rate allows, and
`starts_busy`, a shard starting runs as fast as it may: they pass in moments,
so the client retries them as above and returns the refusal if the last try
gets it too. A worker's Start fails with the limit error; a limit hit while running is
logged and backed off: once per reason, polling again with a backoff of up
to 30 s.

The client never retries two refusals from a halted shard on your
requests. `unavailable` with reason `shard_halted` (`flo.IsShardHalted`)
didn't run, but the shard takes no writes until an operator repairs it, so a
retry can't succeed. `outcome_pending` (`flo.IsOutcomePending`) is a write that
committed and hasn't applied: sending it again would write it twice, or halt
the shard again.

The workers are different: their registration and polls are
theirs to retry. On `shard_halted` they wait, from 100 ms up to 30 s, logging
a warning with the server's message each time, and carry on by themselves once
the shard is repaired; a stop or drain ends the wait. A worker started during a
halt comes up once it's over. An `outcome_pending` on any of them ends `Start`
with that refusal after its one send: the call committed, and sending it again
would write it twice or halt the shard again. A registration refused
`overloaded` or `unavailable` with ran no is also waited out, from 100 ms up
to 5 s; any other refusal at registration fails `Start` with that error, and
the worker never carries on unregistered. Results and acks (complete, fail,
stream ack) refused by a halted shard aren't resent either; the task or record
comes back by its own timeout.

An action worker's complete or fail refused `overloaded` with ran no is sent
again, past the client's own retries, with a backoff from 100 ms up to 5 s
and a warning each time, until it is accepted or answered otherwise, for as
long as the worker may send results (two seconds past a stop). The server
refuses a report so when it would end a run a workflow step called and the
calling workflow's shard has no room for the run's end. It holds the run
meanwhile: the lease doesn't expire into a redelivery, and
`Action.Status` shows why in `Held`.

A halted shard still answers reads, from its state just before the entry it
halted at, and so does a node that is blocked reading a committed entry from
its log, or has diverged, from the state it has applied. Such a read succeeds
with `Stale` set on its result (`GetResult`, `MGetEntry`, `ScanResult`,
`HistoryResult`, `ExistsResult`): it is not an error, but it doesn't hold
anything written since. A key missing from such an answer is missing as of
that state, so `Get` and `JsonGet` return
`flo.ErrStaleNotFound` (`flo.IsStale` and `flo.IsNotFound` both hold) rather
than nil. Only the KV reads carry the flag for now: other reads (streams,
queues, actions, workers) drop it.

| `RetryPolicy` field | Default | |
|---|---|---|
| `MaxAttempts` | 4 | Tries in all, the first included; 1 turns retrying off |
| `InitialBackoff` | 50 ms | Ceiling of the first wait; it doubles each retry |
| `MaxBackoff` | 1 s | Largest ceiling |

Each wait is uniform between 0 and its ceiling, so with the defaults a refused
request is given back after at most about 350 ms of waiting. The request goes
again on the same connection; the server routes it afresh.

The action and stream workers wait the same way between failed polls, from
100 ms up to 5 s, starting again from 100 ms after a poll that succeeds.

```go
// Up to 8 tries, waiting at most 2 s between them
client := flo.NewClient("localhost:9000", flo.WithRetry(flo.RetryPolicy{
    MaxAttempts: 8, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 2 * time.Second,
}))

// No retries
client := flo.NewClient("localhost:9000", flo.WithRetry(flo.RetryPolicy{MaxAttempts: 1}))
```

## Thread Safety

The client uses a mutex to ensure thread-safe access to the connection. Multiple goroutines can safely use the same client instance. After any I/O error, including a timeout, calls return `ErrNotConnected` until `Reconnect`.

## Example: Worker Pattern

```go
// Create and connect client
client := flo.NewClient("localhost:9000",
    flo.WithNamespace("myapp"),
)
client.Connect()
defer client.Close()

// Create a worker from the client
w, err := client.NewActionWorker(flo.ActionWorkerOptions{
    Concurrency: 10,
    AutoTouch:   true,
})
if err != nil {
    log.Fatal(err)
}
defer w.Close()

// Register action handlers, each with the action's options (nil takes the
// server's defaults: a 300 s lease and 3 attempts). The timeout is the lease,
// 5 s to 12 h.
timeout := uint32(60000)
w.MustRegisterAction("process-order", func(actx *flo.ActionContext) (interface{}, error) {
    var input map[string]interface{}
    if err := actx.Into(&input); err != nil {
        return nil, flo.NewNonRetryableError(err)
    }
    // Process the order...
    return map[string]string{"status": "done"}, nil
}, &flo.ActionRegisterOptions{TimeoutMS: &timeout})

// Start blocks until Stop, a cancelled ctx, or a finished drain
w.Start(ctx)
```

`Drain` stops taking work and lets running handlers finish: the worker tells
the server, keeps heartbeating, and `Start` returns nil once the last handler
has reported. A drain an operator starts on the server does the same. `Stop`
cancels the handlers' contexts, also during a drain, and `Start` returns once
they have. Both workers have them, and a worker can be started again after
either.

A drain doesn't wait out a held poll. `Drain` closes the worker's own poll
connection, so either worker stops polling at once. When an operator drains
the worker on the server instead, the server answers an action worker's held
poll at once, refused with `ReasonWorkerDraining`. It doesn't wake a stream
worker's held read, which it keeps by consumer name, not worker id: the
stream worker learns of the drain from its next heartbeat, then closes its
poll connection the same way.

Each worker heartbeats every 30 s with the number of handlers running. One
the server hasn't heard from for long enough is refused work, and later
removed; the worker then registers again with the same options, telling the
server again if it is draining. `client.ListWorkers` pages through a
namespace's workers (`WorkerListOptions.Action` lists only those that run one
action), and `client.WorkerInfo` returns one worker's row with the
metadata it registered and its processes, each with its kind and run counts.
The server refuses a registration of more than 1024 processes
(`ReasonOutOfRange`), or a process name, machine id or process list past its
bound (`ReasonFieldTooLong`); the SDK checks none of these itself.

Registering an action replaces its settings, so workers that register one
action with different options leave it with whichever registered last.

A run whose handler goes past the action's `TimeoutMS`, its lease, without
touching it is taken back and run again, by this worker or another.
`AutoTouch` touches each run every sixth of its lease, counted from when the
task arrived, while the handler runs;
it's off by default. Without it, call `actx.Touch()` from long handlers. A
touch renews the lease once half of it is gone, and before that changes
nothing; both answer when the lease runs out. However often it is touched,
the server holds one delivery at most 12 hours (`flo.MaxHoldMS`) from when
it was given; then the run is taken back.

A handler that returns an error, panics or runs past `ActionTimeout`, a task
with no handler, and a result that doesn't marshal to JSON each fail the run
with retry, so the
action's max attempts bounds a handler that keeps failing; return a
`flo.NewNonRetryableError` to fail the run at once. `Stop` takes no more
tasks and cancels every running handler's context. After `Stop`, a
handler's error or panic abandons its run: it is handed back at once with no
failure counted. Results may still be sent for 2 s, after which an unsent
one waits out its lease.

`Close` (on either worker) waits up to 30 s for the running loop to send its
completes, acks and hand-backs, then closes the client; anything unsent is
redelivered when its lease expires. The 30 s is fixed.

Each task is one delivery of a run, named by its run id, delivery count,
term and log index (`actx.TaskID()` prints them as the flo CLI does,
`run:deliveries:term:index:action`). The worker's complete, fail and touch
name that delivery back. One for a delivery the run has moved on from, say
after its lease expired and another worker took it, is refused with a
`*flo.StaleReportError` (`flo.IsStaleReport`), and a resent one that already
applied answers ok. A worker that stops mid-run hands the run back with no
failure counted. Each poll carries a request key, kept until a poll is
answered, so a poll resent after a lost answer gets the task the first one
got.

The worker also stops any handler after its own `ActionTimeout` (5 minutes
by default) whatever the action's timeout, and fails the run with retry, so
raise it for actions that run longer.

Delivery is at-least-once: a handler may see a task or record again, for
example when a dropped connection loses its result, so make handlers safe to
run twice.

## License

Apache-2.0 - see [LICENSE](LICENSE) for details.
