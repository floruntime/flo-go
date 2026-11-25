package flo

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

// live: action round trip. A worker's await, touch, complete and fail, as
// the server answers each: a retried await gets the same delivery, a report
// naming another delivery is a stale report, a resent complete is ok, and a
// fail either counts an attempt or, abandoned, doesn't.
func TestLiveActionRoundTrip(t *testing.T) {
	c := liveClient(t)
	lease, attempts := uint32(5000), uint32(3)
	if err := c.Action.Register("echo", ActionTypeUser, &ActionRegisterOptions{TimeoutMS: &lease, MaxRetries: &attempts}); err != nil {
		t.Fatal(err)
	}
	run, err := c.Action.Invoke("echo", []byte("ping"), nil)
	if err != nil {
		t.Fatal(err)
	}
	wc := c.workerClient("w1")
	block := uint32(5000)
	await := func(key string) *Task {
		t.Helper()
		task, err := wc.Await([]string{"echo"}, &WorkerAwaitOptions{BlockMS: &block, RequestKey: key})
		if err != nil {
			t.Fatalf("await %s: %v", key, err)
		}
		if task == nil {
			t.Fatalf("await %s: no task in %d ms", key, block)
		}
		return task
	}

	task := await("rk-1")
	if task.RunID != run.RunID || task.Namespace != c.Namespace() || task.Deliveries != 1 || task.Action != "echo" ||
		task.CreatedAtMS == 0 || task.Attempt != 1 || task.LeaseMS != 5000 || string(task.Input) != "ping" || task.Term == 0 || task.Index == 0 {
		t.Fatalf("task %+v, want run %s's first delivery", task, run.RunID)
	}
	if again := await("rk-1"); again.Delivery != task.Delivery {
		t.Fatalf("await with the same request key got %+v, want %+v", again.Delivery, task.Delivery)
	}

	expires, err := wc.Touch(task.Delivery, nil)
	if err != nil {
		t.Fatal(err)
	}
	if now := time.Now().UnixMilli(); expires <= now || expires > now+5000 {
		t.Fatalf("touch: expires at %d, now %d with a 5000 ms lease", expires, now)
	}
	if again, err := wc.Touch(task.Delivery, nil); err != nil || again != expires {
		t.Fatalf("second touch: %d, %v; with most of the lease left want %d unchanged", again, err, expires)
	}

	stale := task.Delivery
	stale.Deliveries = 2
	err = wc.Complete(stale, []byte("pong"), nil)
	if !IsStaleReport(err) || !strings.HasPrefix(err.(*StaleReportError).Message, "stale report:") {
		t.Fatalf("complete naming deliveries 2: %v, want a stale report", err)
	}

	if err := wc.Complete(task.Delivery, []byte("pong"), nil); err != nil {
		t.Fatal(err)
	}
	if err := wc.Complete(task.Delivery, []byte("pong"), nil); err != nil {
		t.Fatalf("resent complete: %v, want ok", err)
	}
	err = wc.Complete(task.Delivery, []byte("other"), nil)
	if !IsStaleReport(err) || err.(*StaleReportError).Message != "stale report: the run was completed with another result" {
		t.Fatalf("complete with another result: %v", err)
	}

	st, err := c.Action.Status(run.RunID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != RunStatusCompleted || !bytes.Equal(st.Output, []byte("pong")) || st.Outcome != "" || st.OutputTruncated || st.ErrorTruncated {
		t.Fatalf("status %+v, want completed with pong, no outcome, nothing cut", st)
	}
	hist, err := c.Action.History(run.RunID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(hist.Events); n < 3 || hist.HasMore || hist.Cursor != nil ||
		hist.Events[0].Type != "action_invoked" || string(hist.Events[0].Detail) != "ping" ||
		hist.Events[n-2].Type != "action_settled" || string(hist.Events[n-2].Detail) != "pong" || hist.Events[n-2].Extra != "" ||
		hist.Events[n-1].Type != "action_ended" {
		t.Fatalf("history %+v, want invoked with ping, settled with pong, then ended", hist)
	}

	// The fail path, on a second run.
	second, err := c.Action.Invoke("echo", []byte("ping"), nil)
	if err != nil {
		t.Fatal(err)
	}
	task = await("rk-2")
	if task.RunID != second.RunID || task.Deliveries != 1 || task.Attempt != 1 {
		t.Fatalf("second run's task %+v", task)
	}
	if err := wc.Fail(task.Delivery, "boom", &WorkerFailOptions{Retry: true}); err != nil {
		t.Fatal(err)
	}
	task = await("rk-3")
	if task.RunID != second.RunID || task.Deliveries != 2 || task.Attempt != 2 {
		t.Fatalf("after a fail: %+v, want deliveries 2, attempt 2", task)
	}
	if err := wc.Fail(task.Delivery, "", &WorkerFailOptions{Retry: true, Abandoned: true}); err != nil {
		t.Fatal(err)
	}
	task = await("rk-4")
	if task.RunID != second.RunID || task.Deliveries != 3 || task.Attempt != 2 {
		t.Fatalf("after an abandon: %+v, want deliveries 3, attempt still 2", task)
	}
}

// A result past 256 bytes shows as its preview in Status, OutputTruncated
// set, and whole in the run's history.
func TestLiveActionLongOutputIsWholeInHistory(t *testing.T) {
	c := liveClient(t)
	if err := c.Action.Register("long", ActionTypeUser, nil); err != nil {
		t.Fatal(err)
	}
	run, err := c.Action.Invoke("long", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	block := uint32(5000)
	wc := c.workerClient("w-long")
	task, err := wc.Await([]string{"long"}, &WorkerAwaitOptions{BlockMS: &block})
	if err != nil || task == nil || task.RunID != run.RunID {
		t.Fatalf("await: %+v, %v", task, err)
	}
	out := bytes.Repeat([]byte("0123456789"), 30)
	if err := wc.Complete(task.Delivery, out, nil); err != nil {
		t.Fatal(err)
	}
	st, err := c.Action.Status(run.RunID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != RunStatusCompleted || !bytes.Equal(st.Output, out[:256]) || !st.OutputTruncated || st.ErrorTruncated {
		t.Fatalf("status %+v, want the first 256 bytes and OutputTruncated", st)
	}
	hist, err := c.Action.History(run.RunID, nil)
	if err != nil {
		t.Fatal(err)
	}
	var settled []RunHistoryEvent
	for _, e := range hist.Events {
		if e.Type == "action_settled" {
			settled = append(settled, e)
		}
	}
	if len(settled) != 1 || !bytes.Equal(settled[0].Detail, out) || hist.HasMore {
		t.Fatalf("history %+v, want one action_settled with the whole output", hist)
	}
}

// Action.Info shows the registration and counts the runs.
func TestLiveActionInfoCountsRuns(t *testing.T) {
	c := liveClient(t)
	lease := uint32(5000)
	if err := c.Action.Register("count", ActionTypeUser, &ActionRegisterOptions{TimeoutMS: &lease, Owner: "billing"}); err != nil {
		t.Fatal(err)
	}
	for range [2]struct{}{} {
		if _, err := c.Action.Invoke("count", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	info, err := c.Action.Info("count", nil)
	if err != nil {
		t.Fatal(err)
	}
	if info.Owner != "billing" || info.Version != 1 || info.TimeoutMS != 5000 || info.MaxAttempts != 3 || info.Pending != 2 || info.Running != 0 ||
		info.Completed != 0 || info.LatencyCount != 0 || info.LatencyAvgMS != nil {
		t.Fatalf("info %+v", info)
	}
	if _, err := c.Action.Info("nope", nil); !IsNotFound(err) {
		t.Fatalf("info of an unknown action: %v, want not found", err)
	}
}

// ListRuns pages an action's runs newest first, each once; RunDelete
// refuses a live run and deletes an ended one, after which it is gone.
func TestLiveActionListRunsAndRunDelete(t *testing.T) {
	c := liveClient(t)
	if err := c.Action.Register("lrd", ActionTypeUser, nil); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for range [5]struct{}{} {
		run, err := c.Action.Invoke("lrd", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, run.RunID)
	}
	block := uint32(5000)
	wc := c.workerClient("w-lrd")
	task, err := wc.Await([]string{"lrd"}, &WorkerAwaitOptions{BlockMS: &block})
	if err != nil || task == nil {
		t.Fatalf("await: %+v, %v", task, err)
	}
	if err := wc.Complete(task.Delivery, []byte("ok"), nil); err != nil {
		t.Fatal(err)
	}
	done := task.RunID

	var got []ActionRunEntry
	opts := &ActionListRunsOptions{Limit: 2}
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatal("ListRuns never ended")
		}
		page, err := c.Action.ListRuns("lrd", opts)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, page.Runs...)
		if page.Cursor == nil {
			break
		}
		opts.After = page.Cursor
	}
	if len(got) != len(ids) {
		t.Fatalf("listed %d runs, want %d: %+v", len(got), len(ids), got)
	}
	seen := map[string]bool{}
	for i, e := range got {
		if seen[e.RunID] {
			t.Fatalf("run %s listed twice", e.RunID)
		}
		seen[e.RunID] = true
		if i > 0 && e.CreatedAtMS > got[i-1].CreatedAtMS {
			t.Fatalf("not newest first: %+v", got)
		}
		want := RunStatusPending
		if e.RunID == done {
			want = RunStatusCompleted
		}
		if e.Status != want || (e.RunID == done) != (e.CompletedAtMS != nil) {
			t.Fatalf("run %s: %+v, want status %d", e.RunID, e, want)
		}
	}

	live := ids[0]
	if live == done {
		live = ids[1]
	}
	if err := c.Action.RunDelete(live, nil); !IsRunLive(err) || !IsBadRequest(err) {
		t.Fatalf("delete of a pending run: %v, want run_live", err)
	}
	if err := c.Action.RunDelete(done, nil); err != nil {
		t.Fatalf("delete of an ended run: %v", err)
	}
	if _, err := c.Action.Status(done, nil); !IsNotFound(err) {
		t.Fatalf("status after delete: %v, want not found", err)
	}
	if err := c.Action.RunDelete(done, nil); !IsNotFound(err) {
		t.Fatalf("a second delete: %v, want not found", err)
	}
	info, err := c.Action.Info("lrd", nil)
	if err != nil {
		t.Fatal(err)
	}
	if info.Completed != 0 || info.Pending != uint64(len(ids)-1) {
		t.Fatalf("info after delete %+v, want %d pending and none completed", info, len(ids)-1)
	}
}

// Peek shows ready messages without taking them; the DLQ of a queue that
// lost none is an empty last page.
func TestLiveQueuePeekAndAnEmptyDLQ(t *testing.T) {
	c := liveClient(t)
	for _, p := range []string{"a", "b", "c"} {
		if _, err := c.Queue.Enqueue("peeked", []byte(p), nil); err != nil {
			t.Fatal(err)
		}
	}
	got, err := c.Queue.Peek("peeked", 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Messages) != 2 || string(got.Messages[0].Payload) != "a" || got.Messages[0].Size != 1 || !got.More {
		t.Fatalf("peek %+v, want a and b with more", got)
	}
	res, err := c.Queue.Dequeue("peeked", 3, &DequeueOptions{Ack: true})
	if err != nil || len(res.Messages) != 3 {
		t.Fatalf("dequeue after peek: %+v, %v; want all three still there", res, err)
	}
	page, err := c.Queue.DLQList("peeked", &DLQListOptions{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Messages) != 0 || page.Cursor != nil {
		t.Fatalf("DLQ page %+v, want empty", page)
	}
}

// GroupList and GroupMembers show a group whose consumer holds a record.
func TestLiveStreamGroupListAndMembers(t *testing.T) {
	c := liveClient(t)
	if _, err := c.Stream.Append("events", []byte("x"), nil); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Stream.GroupRead("events", "workers", "c1", nil); err != nil || len(got.Records) != 1 {
		t.Fatalf("group read: %+v, %v; want the one record", got, err)
	}
	groups, err := c.Stream.GroupList("events", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups.Groups) != 1 || groups.Groups[0].Name != "workers" || groups.Groups[0].Members != 1 || groups.More {
		t.Fatalf("groups %+v", groups)
	}
	members, err := c.Stream.GroupMembers("events", "workers", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(members.Members) != 1 || members.Members[0].ID != "c1" || members.Members[0].Leaving || members.More {
		t.Fatalf("members %+v", members)
	}
	if _, err := c.Stream.GroupMembers("events", "nope", nil); !IsNotFound(err) {
		t.Fatalf("members of an unknown group: %v, want not found", err)
	}
}
