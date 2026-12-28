# Changelog

All notable changes to the Flo Go SDK will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0-dev.27] - 2026-12-27

Works with flo v0.1.0-dev.25.

- Clients from before this release don't work with flo v0.1.0-dev.25, nor this
  one with an older server: upgrade the server and the SDK together.
- New reasons: `ReasonHistoryQuota` (40), `ReasonStartRate` (41),
  `ReasonMemoryShare` (42), `ReasonConnectionsPerAddress` (43), `ReasonUnsaved`
  (44), `ReasonEarlierWrite` (45), `ReasonStartsBusy` (46), `ReasonNoKey` (47),
  `ReasonBadKey` (48), `ReasonKeyNotVisible` (49), `ReasonKeysBehind` (50) and
  `ReasonRoleTooLow` (51).
- `WithAPIKey` sets the key the client presents when it connects; without it
  the client uses `FLO_API_KEY`. `Connect` and `Reconnect` wait until the server
  has judged the key: a refused key fails them at once (`IsUnauthorized`), and
  one the server doesn't know yet is asked about for up to 5 seconds. A key goes only to a loopback address unless
  `WithTrustedNetwork` or `FLO_PLAINTEXT_CLIENTS=trusted-network` says the
  network is trusted. New errors: `ErrInvalidAPIKey`, `ErrKeyOffLoopback`, and
  `ErrForbidden` for a role that is too low (`StatusForbidden`, 16).
- A worker stops, and `Start` returns the error, when its polls are refused for
  the key, its role or its namespace. Before, it kept asking.
- The client sends a request refused by the start rate (41), a busy shard (46)
  or a server still reading its keys (50) again for up to 5 seconds, or its
  timeout if shorter, then returns the refusal. Every other `limit` comes
  straight back.
- A connection the server won't take (`ReasonConnectionsPerAddress`) returns
  the server's error from the first call, also when sending it fails.

The server's op table hash is now `0xc84007e59c007f95`, the hash of flo v0.1.0-dev.25; this SDK and older servers refuse each other.

### Breaking

- `Workflow.History` returns a `*RunHistoryPage` instead of raw bytes and takes `*RunHistoryOptions` (`Limit`, `Cursor`, `NewestFirst`; each left out is the server's default) in place of `WorkflowHistoryOptions`. A page holds `Events` (`Type`, `Detail`, `Extra`, `TimestampMS`), `HasMore` and `Cursor`, nil on the last page; `Limit` 0 is the server's 100, and a page holds at most `MaxRunHistoryLimit` (1000) events. It is sent as a table op; the server refuses the old request.
- `ActionInfo` follows the server's new answer: plain counts `Pending`, `Running`, `Completed`, `Failed` and `TimedOut`, every run counted; `LatencyCount` is a plain count, and `LatencySampled` says the latencies are of the newest completed runs only. `Ready`, `ReadyCapped` and `TooManyRuns` are gone.
- `ReasonTooManyActions` (33), `ReasonTooManyWorkflowDefinitions` (34) and `ReasonTooManyWorkflowRuns` (35) are gone; no other reason renumbers. An action registration past the node's memory is refused `limit` with `ReasonMemoryBudget`, like any other write.

### Added

- `Action.ListRuns`: a page of an action's runs, newest first (`RunID`, `Status`, `CreatedAtMS`, `StartedAtMS`, `CompletedAtMS`), at most `MaxActionListRunsLimit` (1024) a page; pass the page's `Cursor` as the next `After`. A page can hold none while more follow.
- `Action.RunDelete` and `Workflow.RunDelete`: delete an ended run and its history. A run that hasn't ended is refused with `ReasonRunLive` (39), which `IsRunLive` reports; a run the server doesn't hold is `ErrNotFound`.
- A workflow `ListRuns` page can hold no runs while `HasMore` is set: keep reading until it isn't.
- `Action.History`: a page of an action run's history (its invoke, deliveries, failures and result), the same page as `Workflow.History`. `Extra` is the outcome its worker named on `action_settled`, and `"truncated"` on a delivery, retried failure or hand-back whose `Detail` is only the first 256 bytes. A history read may be held up to 5 s while the run's history catches up; gaps show as `history_lost` or `history_missing` events.
- `ActionRunStatus.OutputTruncated` and `ErrorTruncated`: `Output` and `ErrorMessage` are now their first 256 bytes, and the flags say more were cut. The whole output is the run's `action_settled` history event.
- `WorkflowStatusResult.OutputTruncated`: an ended run's `Output` is its first 256 bytes, the whole is its `workflow_output` history event; its `Input` is empty. The status decoder now refuses bytes past the answer.

### Changed

- A workflow step calling an action named longer than an action may be (256 bytes) fails the step. The docs now say that a workflow name or an action name over 256 bytes is refused (`ErrBadRequest`) when the workflow is created or started or the action registered.

## [0.1.0-dev.26] - 2026-11-24

Works with flo v0.1.0-dev.21.

The server's op table hash is now `0xe188239e79bb6bef`, the hash of flo `0f2bd2e2`; this SDK and older servers refuse each other. Run ids may now be up to 42 bytes (`{prefix}{bits}-{shard}-{term}`); treat them as opaque.

### Added

- `StreamAlterOptions.ClearRetentionAge` and `ClearRetentionCount` drop a stream's retention bound. Setting and clearing the same bound in one alter is `ErrBadRequest`; a bound left out or 0 is still unchanged. The server now refuses a retention count of `math.MaxUint64` ("retention bound too large") on create and alter.
- `ReasonSkippedByRepair` (38): an operator's repair skipped the log entry or message that carried the request, so it never runs.

### Changed

- A delete now drops a key's earlier versions: after put, delete, put, `history` is the new version and the delete's tombstone. The server removes old tombstones in time.
- A workflow signal is taken by one wait: a wait takes the oldest signal of its type the run holds, and a run keeps at most 64 that no wait has taken (one more is refused) until a wait takes them or the run ends.
- Idempotency keys starting with `_` are reserved for the server and refused on a workflow start.
- A stream deleted and made again under the same name keeps its ids rising past the old ones while the server still holds the deleted stream's tombstone; once the tombstone is forgotten, they start again.
- A `GroupSteal` naming no records is answered at once, after the group and consumer checks: nothing stolen, a lease of zeros, and nothing logged.
- The server refuses a processing job name over 4096 bytes and a workflow version over 256 bytes when the definition is submitted.

## [0.1.0-dev.25] - 2026-11-18

Works with flo v0.1.0-dev.19.

The server's op table changed, so `TableHash` is now `0xac07f1f7338c66bd`,
the hash of flo `1fd555dc`, which CI's live tests run against; this SDK no
longer talks to an older server.

### Breaking

- Queue dead letters moved to the server's new ops, and the old wire is
  gone. `DLQList` pages by an opaque `DLQCursor`: `DLQListOptions.After`
  takes the last page's `DLQPage.Cursor`, nil on the last page, and a
  `Limit` of 0 is the server's 20. `DLQPage.Total`, `HasMore` and `LastSeq`
  are gone. `DeadLetter.MovedAtMS` is `DeadAtMS`, `Priority` is a `uint32`,
  and it gains `Failures` and `Error` (its last error, up to 256 bytes). A
  queue that doesn't exist is not found
- `QueueRefusalWhy` (and `GroupRefusalWhy`) gains `QueueNotDead` (6) and
  `QueueNotIdle` (7); a decoder that met 6 or 7 used to refuse the answer
- `StreamInfo` reads the retention the answer always carried, and an info
  answer shorter than the server's is refused

### Added

- `Queue.DLQRequeue` and `Queue.DLQDelete` (with `DryRun`): dead letters by
  seq, or `All` up to `Limit`, answering `Applied`, refusals with why, and
  `More`
- `Stream.GroupSteal`: take records another consumer holds and has left
  idle, with a new delivery and lease; one not idle is refused
  `QueueNotIdle`
- `Stream.GroupDLQList`, `GroupDLQRequeue` and `GroupDLQDelete`: a consumer
  group's dead letters, paged by an opaque cursor, by id or `All`
- `Stream.Create` and `Stream.Alter`, and `StreamInfo.RetentionAgeS` and
  `RetentionCount`. An alter of a stream an append made now works; after an
  alter, a create must name the stream's settings or it is a conflict
  ("the stream exists with other settings"), and a create whose name's
  64-bit hash matches another stream's is a conflict
- `ActionRunStatus.Held`: why a run's lease, past due, isn't ended yet (its
  end waits for room on the calling workflow's shard)
- `StreamGroupRefusal.Reason`, from the operator commands' answers

### Changed

- The action worker sends a complete or fail refused overloaded (ran no)
  again with a backoff until it is accepted, for as long as it may send
  results; it used to drop it after the client's own retries. The server
  refuses so a report that would end a run a workflow step called while the
  caller's shard has no room, and holds the run until the report gets
  through
- The server no longer fails a workflow step whose action isn't registered:
  it waits for one and retries, up to the server's `[workflows]
  missing_action_wait_ms` (10 minutes by default)

## [0.1.0-dev.24] - 2026-11-16

These follow the server's wire. The server's op table changed with them, so
`TableHash` is now `0x17f3632347cd6dd9`, the hash of flo `ad198c29`, which CI's
live tests run against; this SDK no longer talks to an older server.

### Breaking

- `OptTSTimestamp` is `OptTSTimestampNS`: a write's time is an i64 of Unix
  nanoseconds, not milliseconds; 0 or none is the server's time, and one
  before 1970 is refused
- `OptTSFromMS`, `OptTSToMS` and `OptTSWindowMS` are `OptTSFromNS`,
  `OptTSToNS` and `OptTSWindowNS`: a query's bounds and window are i64 ns.
  0 or none is no bound; no window is a minute, and a window of 0 is
  refused
- `StreamClient.Read` returns a not-found answer as an error
  (`IsNotFound`), never as an empty read. The server now answers a
  non-blocking read of a stream that doesn't exist (never created, or
  deleted) not found; a stream with nothing past `Start` is still ok and
  empty, and a blocking read of a stream not created yet waits for its
  first append. `TSClient.Read` is not found when no series of the field
  matches the tag filter. On both, and on `ReadAll`, a stale node's
  not-found is `ErrStaleNotFound` (`IsStale`, still `IsNotFound`): the
  stream or series may exist but that node hasn't seen it yet, so read
  again. A stream worker whose group read is answered not found stops, and
  `Start` returns that error: a worker that may start before its stream
  exists should catch it and start again
- A group nack's error travels in its body, up to 1024 bytes
  (`MaxGroupNackError`); `OptErrorText` is gone. A report (ack, nack or
  touch) to a group that isn't there is `ErrNotFound`, not a refusal per
  record
- `PeekedMessage.Attempts` and `DeadLetter.Attempts` are `Deliveries`
- A refusal with a reason this SDK doesn't know is a `*ServerError` keeping
  the reason's number (`Reason.Known` says which) and the server's message;
  it used to be `ErrIncompleteResponse`. An unknown ran reads as
  `RanUnknown`
- `ServerError.Is` matches a target's reason too when the target names one,
  so `ErrQueueFull` and `ErrGroupHeldFull` match only their reason;
  `ErrOverloaded` still matches both
- Consumer groups lease records, at least once, and their leases are logged,
  so a leader change keeps them. `StreamClient.GroupRead` returns a
  `*StreamGroupReadResult`: records with their `Deliveries`, the read's
  `Lease` (consumer, term, index) and `ExpiresAtMS`. `GroupAck` and
  `GroupNack` name that lease and each record (`StreamGroupItem`: id and
  deliveries) and answer a `*StreamGroupReport` with per-record refusals
  (`GroupRefusalWhy`, the queue report's values); a report naming a delivery
  that moved on applies nothing. `StreamGroupNackOptions` takes `DelayMS`,
  `Dead` and `Error`; `StreamGroupAckOptions.Consumer` is gone (the lease
  names it). A record not acked within its group's lease is ready for the
  next read; one nacked or expired `MaxDeliver` times (default 5) is dead
- `GroupJoin`, `GroupLeave`, `GroupClaim`, `StreamGroupJoinOptions`,
  `StreamClaimResult`, `OpStreamGroupJoin`, `OpStreamGroupLeave`,
  `OpStreamGroupClaim` and `OpStreamGroupConfigureSweeper` are gone: the
  server refuses those ops. A read takes expired and nacked records before
  new ones; a group's members are the consumers holding its records
- `GroupPending` takes `*StreamInfoOptions` and lists up to 100 leased
  records; `PendingEntry.DeliveryCount` is `Deliveries`. A group name is at
  most 256 bytes (`MaxGroupNameSize`)
- The stream worker no longer joins, leaves or claims: its
  `RedeliverPendingOnReconnect` and `ClaimMinIdleMS` options are gone, since
  a lease that runs out redelivers by itself. It acks and nacks naming each
  record's delivery
- KV's routing key is gone: `RoutingKey` is removed from `GetOptions`,
  `PutOptions`, `DeleteOptions`, `HistoryOptions`, `KVMGetOptions`,
  `KVIncrOptions`, `KVExpireOptions`, `KVExistsOptions` and `KVJsonOptions`.
  A key routes by its `{tag}`, or the whole key when it has none; keys stored
  together share a tag. `MGet` gathers keys across shards on the server
- `KV.Begin` takes a key, and pins the transaction to its `{tag}` (the whole
  key without one). `ReasonWrongRoutingKey` is `ReasonKeysNotColocated`
  (18): a key in the transaction that routes elsewhere, refused as a bad
  request that didn't run
- `MaxKVValueSize` is 257,916 bytes and `MaxJSONDocumentSize` 256,918

- Queues are leased until completed, at least once. `QueueClient.Dequeue`
  (0x181) takes `DequeueOptions.Consumer`, `LeaseMS` and `Ack`, and returns
  messages with `Deliveries` (replacing `DeliveryCount`; `Priority` is a
  `uint32`), the dequeue's `Lease` and `ExpiresAtMS`. `Ack` and `Nack` are
  replaced by `Complete` (0x182), `Fail` (0x183, with `DelayMS`, `Dead` and
  `Error`) and the new `Touch` (0x184); each names the lease and its
  messages (`QueueItem`) and answers a `QueueReport` with per-message
  refusals (`QueueRefusalWhy`). Ops 0x171, 0x172 and 0x174 are gone
- `QueueClient.DLQRequeue` is gone: the server doesn't implement it
- `StorageTier` gains `StorageTierDisk` (2); a tier this SDK doesn't know is
  kept, not refused

- Action await, complete, fail and touch move to the server's typed ops
  0x30A-0x30D; 0x306-0x309 are gone. An await answers a `*Task` (replacing
  `TaskAssignment`): a `Delivery` (`RunID`, `Action`, `Deliveries`, `Term`,
  `Index`) plus `Namespace`, `CreatedAtMS`, `Attempt`, `LeaseMS`, the caller
  and `Input`. `WorkerClient.Complete`, `Fail` and `Touch` take that
  `Delivery`, keyed by the run. `Touch` takes no extend length and returns
  the lease's expiry; `ActionContext.Touch()` likewise. A complete's empty
  outcome is success (it used to send "success")
- A report naming a delivery the run has moved on from is a
  `*StaleReportError` (`IsStaleReport`, still a conflict); a resent report
  that already applied answers ok
- `WorkerFailOptions` gains `Abandoned` (no failure counted) and `DelayMS`;
  an action worker that stops mid-run hands the run back abandoned
- `ActionRegisterOptions.TimeoutMS` is the lease, 5 s to 12 h; nil sends 0,
  the server's default of 300 s (it used to send 30 s). `AutoTouch` touches
  every sixth of the task's lease
- `QueueClient.Peek` uses the server's `queue.peek` (0x180; 0x17C is gone),
  takes a `uint32` limit and returns a `*PeekResult`
- `QueueClient.DLQList` sends its limit and start in the request value, which
  the server reads (it ignored the options it used to send), takes
  `DLQListOptions.Limit` and `After`, and returns a `*DLQPage` (`Messages`,
  `Total`, `HasMore`, `LastSeq`)
- `ActionListResult.Names` is `Actions`, each with its version, owner,
  timeout, attempts and creation time
- `ProcessingStatusResult.FailureReason` is `Reason`, which also says why a
  node holds a running job back; the result gains the answering node's
  runtime counts and the job's YAML. `ProcessingListEntry` gains `BatchSize`
  and `RecordsProcessed`, `WorkflowDefinitionEntry` gains `Enabled`

- The cluster op codes follow the server's: `OpClusterStatus` (0x030),
  `OpClusterMembers` (0x031), `OpClusterPromote` (0x032), `OpClusterRemove`
  (0x033) and `OpClusterRepairSkip` (0x034). `OpClusterJoin`,
  `OpClusterLeave`, `OpClusterTransferLeader`, `OpClusterAddNode` and
  `OpClusterRemoveNode` are gone: the server has no such ops
- `WorkflowClient.ListDefinitions` returns a `*WorkflowDefinitionListResult`
  (parsed `Definitions`, `HasMore`, `Cursor`) instead of raw bytes, and
  `ProcessingClient.List` a `*ProcessingListResult` (`Jobs`, `HasMore`,
  `Cursor`) instead of a slice: both read one page, and a short page can
  still have more behind it
- `ActionListOptions.Limit` is a `uint32` instead of a `*uint32` (0 lets the
  server choose)
- A run id chosen at start (`WorkflowStartOptions.RunID`) is found by status,
  history, signal and cancel on any shard, and a later start of the same id
  on another workflow is refused with `ErrConflict`. Two starts of one id sent
  at once can both run; a lookup by the id then refuses it with `ErrConflict`.
- `WorkflowClient.ListRuns` returns a `*WorkflowRunListResult` (`Runs`, each
  with `RunID`, `Workflow`, `Status` and `CreatedAt`, newest first; `HasMore`;
  `Cursor`) instead of raw bytes. It reads one page, of one workflow's runs
  or, with an empty name, every workflow's; a short page can still have more
  behind it. `WorkflowListRunsOptions.Cursor` is the opaque `[]byte` a page
  returns instead of a string, and a `Limit` of 0 lets the server choose
- `StreamClient.Info` on a stream that doesn't exist returns `ErrNotFound`
  (the server now answers not_found); it used to return an all-zero
  `StreamInfo`
- Reads, lists and scans in a namespace that was never created return
  `ErrNoNamespace` (status 14) instead of answering as if it were empty:
  `KV.Get` no longer reports a plain not found there, and lists no longer
  come back empty. A write still creates the namespace
- `OpNamespaceConfigSet` (0x014) and `OpNamespaceConfigGet` (0x015) are gone:
  the server retired them

- An action handler that panics fails its run with retry, as one that
  returns an error does, so the action's max attempts bounds it (it used to
  fail the run at once)
- So does a handler that runs past the worker's `ActionTimeout` (it too used
  to fail the run at once); `NonRetryableError` is the one way to fail a run
  at once
- So do a task with no handler and a result that doesn't marshal to JSON
- `AutoTouch` touches at the task's arrival plus whole intervals, skipping a
  slot that passed during a slow touch; each touch's latency used to push
  the later ones back

### Added

- `client.TS`: `Write` (a point's time in ns, `TSWriteOptions.TimeNS`),
  `Read` (one page of a measurement field's points, oldest or newest first:
  `TSReadOptions` with `Field`, `Tags`, `FromNS`, `ToNS`, `Limit` up to
  4096, `Order` (`TSOldestFirst`, `TSNewestFirst`) and `Cursor`), `ReadAll`
  (a `TSPointIter` over every page, ending at the first page without a
  cursor, or on an error), `Query` (`TSQueryOptions` with `FromNS`, `ToNS`,
  `Window` as a `time.Duration` and `Aggregation`; answers `TSBucket`s with
  `StartNS`), `Info` (`TSInfo` with `OldestNS` and `NewestNS`) and `FloQL`
  (`FloQLPoint.TimeNS`). Every time and window is ns; `Time` and `Start` on
  the results give a `time.Time`
- `ProcessingStatusResult.Late`: at least how many of a running job's TS
  source fields' points came more than `EdgeMS` behind their field's newest
  point; nil when there is no count
- `StatusLimit` (15), `ErrLimit` and `IsLimit`, with `ReasonMemoryBudget`,
  `ReasonTooManyActions`, `ReasonTooManyWorkflowDefinitions` and
  `ReasonTooManyWorkflowRuns`: the node is at a limit built into the
  server, which no setting raises (actions are counted per shard). It is
  never retried: retrying won't clear it until something is deleted or the
  node is given more memory. A worker's Start fails with the limit
  error; a limit hit while running is logged and backed off, once per
  reason, polling again with a backoff of up to 30 s
- `StreamClient.GroupCreate` (lease 5 s to 12 h and attempts),
  `GroupTouch`, `GroupInfo` and `GroupDelete`; `OptDead`
- `StreamWorkerOptions.AutoTouch`, `StreamContext.Touch` and
  `StreamContext.Deliveries`. AutoTouch touches a read's records from
  arrival, waiting ones too, every sixth of the lease the read's expiry
  gives, paced by each touch answer's expiry; it stops only on a conflict,
  not found or bad request
- `StreamGroupNackOptions.Abandon` (`OptAbandon`, 0x34): hands records back
  unstarted, ready at once, the delivery counted but no failure, so it never
  dead-letters them. It takes no `DelayMS`, `Dead` or `Error`. Abandon only
  records never started: a consumer that abandons on errors cycles a poison
  record forever
- A stopped stream worker runs none of a read's unstarted records, and
  abandons them with one nack, spending none of their attempts. A handler
  that returns an error once the stop cancelled it is abandoned too; only
  an error while the worker isn't stopping is nacked
- `ReasonQueueFull` (36), `ErrQueueFull` and `IsQueueFull`: an enqueue at its
  queue's or shard's caps, under `overloaded`. It drains as messages are
  acked, so the client retries it like any overloaded refusal that didn't
  run
- `ReasonGroupHeldFull` (37), `ErrGroupHeldFull` and `IsGroupHeldFull`: a
  group read that took nothing new because the group is at its caps (its
  dead records count until the group is deleted or a trim passes them), or
  its shard's queues and groups are at the shard's. No read retries it; the
  stream worker logs it once and backs off, as for a limit
- A worker's registration waits out a halted shard or an overloaded or
  unavailable refusal that didn't run; any other refusal, a limit included,
  fails `Start` with it

- `EnqueueOptions.DelayMS`, which the server applies, and
  `QueueClient.Purge`
- The stream worker sends group reads refused `unavailable` (ran no), as
  when records are read back from disk, again with a backoff
- `Stale` also marks a read from a node blocked reading its log, or diverged

- `MaxHoldMS`: the longest the server holds one delivery, 12 h, however
  often it is touched

- `ActionClient.Info` (0x30F): an action's settings and run counts
- `ActionRunStatus.Outcome`: the outcome a completed run's worker named
- `StreamClient.GroupList` (0x15D) and `GroupMembers` (0x15E)
- `ProcessingClient.Remove` (0x365) and `ReasonJobRunning`
- `WorkerAwaitOptions.RequestKey`: a retried await gets the delivery the
  first got. The action worker keeps a poll's key until a poll is answered
- `Delivery.TaskID` and `ParseTaskID`, in the flo CLI's
  `run:deliveries:term:index:action` form

- `StatusNoNamespace` (14), `ErrNoNamespace` and `IsNoNamespace`: the
  namespace a request names doesn't exist. It is its own error, which
  `ErrNotFound` doesn't match
- `ReasonAdminOnly`: the op is served only on a node's admin socket
- `ActionClient.List`, paged: `ActionListOptions.Limit`, `Cursor` and
  `Prefix` in, `ActionListResult.Names`, `HasMore` and `Cursor` out
- `StreamClient.Delete` (`OpStreamDelete`, 0x140) removes a stream's records
  and metadata. A non-empty stream is refused with `ErrConflict` unless
  `StreamDeleteOptions.Force` is set (`OptForce`, 0x2C); deleting a missing
  stream succeeds
- `OpNamespaceEnsure` (0x016), so the op table matches the server's; no
  client call sends it, nor `OpClusterRepairSkip`

### Changed

- `ActionWorker.Close` and `StreamWorker.Close` wait up to 30 s for the
  running loop to send its completes, acks and hand-backs, then close the
  client; anything unsent is redelivered when its lease expires
- After `Stop`, a handler's error or panic abandons its message, on both
  workers: an action handler's non-context error or panic after the stop
  used to fail the run with retry, and a stream handler's panic was nacked
- A `kv.scan` cursor is up to 4098 bytes (a shard id and the last key read),
  up from 64, and its length prefix is a u16

