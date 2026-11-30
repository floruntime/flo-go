package flo

import (
	"encoding/binary"
	"fmt"
	"math"
)

// ActionClient provides action operations.
type ActionClient struct {
	client *Client
}

// =============================================================================
// Action Operations
// =============================================================================

// Register registers an action. A name over 256 bytes is refused
// (ErrBadRequest).
func (a *ActionClient) Register(name string, actionType ActionType, opts *ActionRegisterOptions) error {
	if opts == nil {
		opts = &ActionRegisterOptions{}
	}

	namespace := a.client.getNamespace(opts.Namespace)

	// Value: [action_type:u8][timeout_ms:u32][max_retries:u32][owner_len:u16][owner]
	maxRetries := uint32(3)
	if opts.MaxRetries != nil {
		maxRetries = *opts.MaxRetries
	}
	if len(opts.Owner) > math.MaxUint16 {
		return fmt.Errorf("flo: action owner is longer than %d bytes", math.MaxUint16)
	}
	var timeoutMS uint32
	if opts.TimeoutMS != nil {
		timeoutMS = *opts.TimeoutMS
	}
	value := make([]byte, 11, 11+len(opts.Owner))
	value[0] = byte(actionType)
	binary.LittleEndian.PutUint32(value[1:], timeoutMS)
	binary.LittleEndian.PutUint32(value[5:], maxRetries)
	binary.LittleEndian.PutUint16(value[9:], uint16(len(opts.Owner)))
	value = append(value, opts.Owner...)

	_, err := a.client.sendAndCheck(OpActionRegister, namespace, []byte(name), value, nil, true)
	return err
}

// Invoke invokes an action and returns the result.
// Use Status to poll for results.
func (a *ActionClient) Invoke(name string, input []byte, opts *ActionInvokeOptions) (*ActionInvokeResult, error) {
	if opts == nil {
		opts = &ActionInvokeOptions{}
	}

	namespace := a.client.getNamespace(opts.Namespace)

	value, err := encodeInvokeValue(opts.Labels, input)
	if err != nil {
		return nil, err
	}

	resp, err := a.client.sendAndCheck(OpActionInvoke, namespace, []byte(name), value, nil, false)
	if err != nil {
		return nil, err
	}

	return parseActionInvokeResult(resp.Data)
}

// encodeInvokeValue builds [has_labels:u8]([labels_len:u16 LE][labels])?[input...].
func encodeInvokeValue(labels string, input []byte) ([]byte, error) {
	if labels == "" {
		return append([]byte{0}, input...), nil
	}
	if len(labels) > math.MaxUint16 {
		return nil, fmt.Errorf("invoke labels are %d bytes; the limit is %d", len(labels), math.MaxUint16)
	}
	value := make([]byte, 3, 3+len(labels)+len(input))
	value[0] = 1
	binary.LittleEndian.PutUint16(value[1:], uint16(len(labels)))
	value = append(value, labels...)
	return append(value, input...), nil
}

// Status gets the status of an action run. Its Output and ErrorMessage are
// previews, their first 256 bytes; History holds them whole.
func (a *ActionClient) Status(runID string, opts *ActionStatusOptions) (*ActionRunStatus, error) {
	if opts == nil {
		opts = &ActionStatusOptions{}
	}

	namespace := a.client.getNamespace(opts.Namespace)

	// A table op: the run id is the key, and the body is empty.
	resp, err := a.client.sendAndCheck(OpActionStatus, namespace, []byte(runID), nil, nil, false)
	if err != nil {
		return nil, err
	}

	st, err := decodeActionStatusAnswer(resp.Data)
	if err != nil {
		return nil, err
	}
	st.RunID = runID
	return st, nil
}

// History returns one page of an action run's history: its invoke,
// deliveries, failures and result, oldest first unless NewestFirst. Pass
// the page's Cursor in the next call's options to read on. The server may
// hold the read up to 5 s while the run's history catches up. A run the
// server doesn't hold is an error that IsNotFound reports.
func (a *ActionClient) History(runID string, opts *RunHistoryOptions) (*RunHistoryPage, error) {
	return a.client.runHistory(OpActionHistory, runID, opts)
}

// Info returns an action's settings and its runs' counts. An action the
// server doesn't hold is an error that IsNotFound reports.
func (a *ActionClient) Info(name string, opts *ActionInfoOptions) (*ActionInfo, error) {
	if opts == nil {
		opts = &ActionInfoOptions{}
	}
	resp, err := a.client.sendAndCheck(OpActionInfo, a.client.getNamespace(opts.Namespace), []byte(name), nil, nil, false)
	if err != nil {
		return nil, err
	}
	return decodeActionInfoAnswer(resp.Data)
}

// ListRuns returns one page of an action's runs, newest first. Pass the
// page's Cursor as the next call's After to read on; a page can hold fewer
// than Limit, even none, while more follow.
func (a *ActionClient) ListRuns(name string, opts *ActionListRunsOptions) (*ActionRunListResult, error) {
	if opts == nil {
		opts = &ActionListRunsOptions{}
	}
	if opts.Limit > MaxActionListRunsLimit {
		return nil, fmt.Errorf("flo: list runs limit %d, at most %d", opts.Limit, MaxActionListRunsLimit)
	}
	if opts.After != nil && (opts.After.RunID == "" || len(opts.After.RunID) > maxActionRunID) {
		return nil, fmt.Errorf("flo: list runs cursor's run id is %d bytes, 1 to %d", len(opts.After.RunID), maxActionRunID)
	}
	resp, err := a.client.sendAndCheck(OpActionListRuns, a.client.getNamespace(opts.Namespace), []byte(name), encodeActionListRunsBody(opts), nil, false)
	if err != nil {
		return nil, err
	}
	return decodeActionListRunsAnswer(resp.Data)
}

// RunDelete deletes an ended action run and its history; its id may then
// name a new run. A run that hasn't ended is refused (IsRunLive). A
// run the server doesn't hold, a delete resent after it applied included,
// is an error that IsNotFound reports.
func (a *ActionClient) RunDelete(runID string, opts *ActionStatusOptions) error {
	if opts == nil {
		opts = &ActionStatusOptions{}
	}
	resp, err := a.client.sendAndCheck(OpActionRunDelete, a.client.getNamespace(opts.Namespace), []byte(runID), nil, nil, false)
	if err != nil {
		return err
	}
	return decodeEmptyAnswer(resp.Data)
}

// List returns one page of the namespace's actions. Pass the result's
// Cursor in the next call's options to read the next page.
func (a *ActionClient) List(opts *ActionListOptions) (*ActionListResult, error) {
	if opts == nil {
		opts = &ActionListOptions{}
	}
	namespace := a.client.getNamespace(opts.Namespace)

	// Value: [limit:u32][cursor...]
	value := binary.LittleEndian.AppendUint32(make([]byte, 0, 4+len(opts.Cursor)), opts.Limit)
	value = append(value, opts.Cursor...)

	resp, err := a.client.sendAndCheck(OpActionList, namespace, []byte(opts.Prefix), value, nil, false)
	if err != nil {
		return nil, err
	}
	return decodeActionListAnswer(resp.Data)
}

// Delete deletes an action.
func (a *ActionClient) Delete(name string, opts *ActionStatusOptions) error {
	if opts == nil {
		opts = &ActionStatusOptions{}
	}

	namespace := a.client.getNamespace(opts.Namespace)

	_, err := a.client.sendAndCheck(OpActionDelete, namespace, []byte(name), nil, nil, true)
	return err
}

// =============================================================================
// Response Parsers
// =============================================================================

// parseActionInvokeResult parses the invoke response.
// Wire format: [run_id_len:u16][run_id][has_output:u8]; the server never sets output, so it is not read.
func parseActionInvokeResult(data []byte) (*ActionInvokeResult, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("incomplete action invoke response")
	}
	runIDLen := int(binary.LittleEndian.Uint16(data))
	if runIDLen == 0 || 2+runIDLen > len(data) {
		return nil, fmt.Errorf("malformed action invoke response: run_id length %d in %d bytes", runIDLen, len(data))
	}
	return &ActionInvokeResult{RunID: string(data[2 : 2+runIDLen])}, nil
}

// decodeActionListAnswer reads action.list's answer:
// [count:u32]([name_len:u16][name][value_len:u32][value])*[has_more:u8][cursor_len:u16][cursor],
// each value [version:u32][owner_len:u16][owner][timeout_ms:u64]
// [max_attempts:u32][created_at_ms:i64].
func decodeActionListAnswer(data []byte) (*ActionListResult, error) {
	r := bodyReader{buf: data}
	n := r.u32()
	// Each entry takes at least 32 bytes, so a count past that is a lie.
	if uint64(n)*32 > uint64(len(data)) {
		return nil, ErrIncompleteResponse
	}
	got := &ActionListResult{Actions: make([]ActionListEntry, 0, n)}
	for i := uint32(0); i < n && !r.bad; i++ {
		e := ActionListEntry{Name: string(r.bytes16())}
		v := bodyReader{buf: r.bytes32()}
		e.Version = v.u32()
		e.Owner = string(v.bytes16())
		e.TimeoutMS = v.u64()
		e.MaxAttempts = v.u32()
		e.CreatedAtMS = int64(v.u64())
		if v.done() != nil {
			r.bad = true
		}
		got.Actions = append(got.Actions, e)
	}
	got.HasMore, got.Cursor = r.pageTrailer()
	if err := r.done(); err != nil {
		return nil, err
	}
	return got, nil
}

// decodeActionStatusAnswer reads action.status's answer:
// [status:u8][created_at_ms:i64][started_at_ms?][completed_at_ms?][attempt:u32]
// [output?: u16 length][error_message?: u16 length][worker_id?: u16 length]
// [outcome?: u16 length][held?: u8 length], each ? a present byte first,
// then [output_truncated:u8][error_truncated:u8].
func decodeActionStatusAnswer(data []byte) (*ActionRunStatus, error) {
	r := bodyReader{buf: data}
	st := &ActionRunStatus{Status: RunStatus(r.u8()), CreatedAt: int64(r.u64())}
	if r.present() {
		v := int64(r.u64())
		st.StartedAt = &v
	}
	if r.present() {
		v := int64(r.u64())
		st.CompletedAt = &v
	}
	st.Attempt = r.u32()
	if r.present() {
		st.Output = append([]byte{}, r.bytes16()...)
	}
	if r.present() {
		st.ErrorMessage = string(r.bytes16())
	}
	if r.present() {
		st.WorkerID = string(r.bytes16())
	}
	if r.present() {
		st.Outcome = string(r.bytes16())
	}
	if r.present() {
		st.Held = string(r.bytes8())
	}
	st.OutputTruncated = r.bool()
	st.ErrorTruncated = r.bool()
	if err := r.done(); err != nil {
		return nil, err
	}
	if st.Status > RunStatusTimedOut {
		return nil, fmt.Errorf("%w: action status %d is not one this client knows", ErrIncompleteResponse, st.Status)
	}
	return st, nil
}

// decodeActionInfoAnswer reads action.info's answer: owner, version,
// timeout_ms, max_attempts, created_at_ms, five u64 counts,
// latency_sampled, latency_count, then four optional u64 latencies.
func decodeActionInfoAnswer(data []byte) (*ActionInfo, error) {
	r := bodyReader{buf: data}
	info := &ActionInfo{
		Owner:       string(r.bytes16()),
		Version:     r.u32(),
		TimeoutMS:   r.u64(),
		MaxAttempts: r.u32(),
		CreatedAtMS: int64(r.u64()),
	}
	info.Pending = r.u64()
	info.Running = r.u64()
	info.Completed = r.u64()
	info.Failed = r.u64()
	info.TimedOut = r.u64()
	info.LatencySampled = r.bool()
	info.LatencyCount = r.u64()
	for _, f := range []**uint64{&info.LatencyAvgMS, &info.LatencyP50MS, &info.LatencyP95MS, &info.LatencyMaxMS} {
		if r.present() {
			v := r.u64()
			*f = &v
		}
	}
	if err := r.done(); err != nil {
		return nil, err
	}
	return info, nil
}

// maxActionRunID is the longest action run id a list page or cursor holds.
const maxActionRunID = 42

// encodeActionListRunsBody codes an action.list_runs request: limit
// (Defaulted u32, sent absent for 0 so the server's default applies), then
// after (Optional [created_at_ms: i64][run: u8 length]).
func encodeActionListRunsBody(opts *ActionListRunsOptions) []byte {
	var w bodyWriter
	if opts.Limit == 0 {
		w.u8(0)
	} else {
		w.u8(1)
		w.u32(opts.Limit)
	}
	writeActionRunCursor(&w, opts.After)
	return w.buf
}

func writeActionRunCursor(w *bodyWriter, c *ActionRunCursor) {
	if c == nil {
		w.u8(0)
		return
	}
	w.u8(1)
	w.u64(uint64(c.CreatedAtMS))
	w.bytes8([]byte(c.RunID))
}

func readActionRunCursor(r *bodyReader) *ActionRunCursor {
	if !r.present() {
		return nil
	}
	c := &ActionRunCursor{CreatedAtMS: int64(r.u64())}
	c.RunID = string(r.bytes8())
	if c.RunID == "" || len(c.RunID) > maxActionRunID {
		r.bad = true
	}
	return c
}

// decodeActionListRunsAnswer reads action.list_runs' answer: runs (a u16
// count, each [run: u8 length][status: u8][created_at_ms: i64]
// [started_at_ms: optional i64][completed_at_ms: optional i64]), then the
// cursor, present while more follow.
func decodeActionListRunsAnswer(data []byte) (*ActionRunListResult, error) {
	r := bodyReader{buf: data}
	n := int(r.u16())
	if n > MaxActionListRunsLimit {
		r.bad = true
		n = 0
	}
	page := &ActionRunListResult{Runs: make([]ActionRunEntry, 0, n)}
	for i := 0; i < n && !r.bad; i++ {
		e := ActionRunEntry{RunID: string(r.bytes8()), Status: RunStatus(r.u8()), CreatedAtMS: int64(r.u64())}
		for _, f := range []**int64{&e.StartedAtMS, &e.CompletedAtMS} {
			if r.present() {
				v := int64(r.u64())
				*f = &v
			}
		}
		if e.Status > RunStatusTimedOut || len(e.RunID) > maxActionRunID {
			r.bad = true
		}
		page.Runs = append(page.Runs, e)
	}
	page.Cursor = readActionRunCursor(&r)
	if err := r.done(); err != nil {
		return nil, err
	}
	return page, nil
}
