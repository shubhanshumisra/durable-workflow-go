package wf

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"
)

// Workflow is a deterministic function: given the same history it must issue
// the same commands. It must not read wall-clock time, random numbers, globals
// or do I/O; use Context for everything that varies between runs.
type Workflow func(ctx *Context, input json.RawMessage) (json.RawMessage, error)

// ErrNonDeterministic is returned by Replay when the function issues a command
// that differs from what the history recorded at the same position.
var ErrNonDeterministic = errors.New("non-deterministic workflow")

// errBlocked is the panic value used to unwind the workflow function when it
// waits on a result that is not in the history yet (the function is restarted
// from scratch on the next decision; see README "replay by restart").
type errBlocked struct{}

type nonDeterminism struct{ msg string }

// Context is the handle a workflow function uses to issue commands and read
// results. It is rebuilt from history on every replay.
type Context struct {
	workflowID string
	events     []Event
	input      json.RawMessage

	recorded []Command // commands reconstructed from history, in order
	cmdIdx   int       // next command index for this replay
	newCmds  []Command // commands issued beyond the recorded history

	activityDone map[string]*Event   // activityId -> Completed/Failed event
	timerFired   map[string]*Event   // timerId -> Fired event
	signals      map[string][]*Event // name -> received events, in order
	signalCursor map[string]int      // name -> how many consumed in this replay

	consumedSeq int64 // seq of the latest event whose result was consumed (for Now)
}

func newContext(workflowID string, events []Event) (*Context, error) {
	c := &Context{
		workflowID:   workflowID,
		events:       events,
		activityDone: map[string]*Event{},
		timerFired:   map[string]*Event{},
		signals:      map[string][]*Event{},
		signalCursor: map[string]int{},
	}
	for i := range events {
		ev := &events[i]
		switch ev.Type {
		case EvWorkflowStarted:
			var p WorkflowStartedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.input = p.Input
			c.consumedSeq = ev.Seq
		case EvActivityScheduled:
			var p ActivityScheduledPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.recorded = append(c.recorded, Command{Kind: CmdScheduleActivity, ID: p.ActivityID, Name: p.Name, Input: p.Input, IdemKey: p.IdemKey, Retry: p.Retry})
		case EvTimerStarted:
			var p TimerStartedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.recorded = append(c.recorded, Command{Kind: CmdStartTimer, ID: p.TimerID, Duration: time.Duration(p.DurationMs) * time.Millisecond})
		case EvActivityCompleted, EvActivityFailed:
			var p struct {
				ActivityID string `json:"activityId"`
			}
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.activityDone[p.ActivityID] = ev
		case EvTimerFired:
			var p TimerFiredPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.timerFired[p.TimerID] = ev
		case EvSignalReceived:
			var p SignalReceivedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				return nil, err
			}
			c.signals[p.Name] = append(c.signals[p.Name], ev)
		}
	}
	return c, nil
}

// WorkflowID is the id of the running workflow (stable across replays).
func (c *Context) WorkflowID() string { return c.workflowID }

// Now returns a deterministic time: the database timestamp of the latest
// history event whose result this replay has consumed so far. It never reads
// the worker's clock, so skewed workers replay identically.
func (c *Context) Now() time.Time {
	for i := range c.events {
		if c.events[i].Seq == c.consumedSeq {
			return c.events[i].CreatedAt
		}
	}
	return time.Time{}
}

func (c *Context) issue(cmd Command) {
	idx := c.cmdIdx
	c.cmdIdx++
	if idx < len(c.recorded) {
		rec := c.recorded[idx]
		if !commandsEqual(rec, cmd) {
			panic(nonDeterminism{fmt.Sprintf("command %d: history has %s %q (%s), replay issued %s %q (%s)",
				idx, rec.Kind, rec.ID, string(rec.Input), cmd.Kind, cmd.ID, string(cmd.Input))})
		}
		return
	}
	c.newCmds = append(c.newCmds, cmd)
}

func commandsEqual(a, b Command) bool {
	if a.Kind != b.Kind || a.ID != b.ID || a.Name != b.Name || a.IdemKey != b.IdemKey {
		return false
	}
	if a.Kind == CmdStartTimer {
		return a.Duration == b.Duration
	}
	// jsonb normalises key order/whitespace, so compare semantically.
	var x, y any
	if err := json.Unmarshal(nz(a.Input), &x); err != nil {
		return false
	}
	if err := json.Unmarshal(nz(b.Input), &y); err != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

func nz(b json.RawMessage) []byte {
	if len(b) == 0 {
		return []byte("null")
	}
	return b
}

// ActivityOption configures ExecuteActivity.
type ActivityOption func(*Command)

// WithRetry overrides the retry policy.
func WithRetry(p RetryPolicy) ActivityOption { return func(c *Command) { c.Retry = p } }

// WithIdempotencyKey sets the attempt-independent key the engine uses to
// guarantee the activity's effect executes at most once. Default: the
// activity id (already unique per workflow and deterministic).
func WithIdempotencyKey(k string) ActivityOption { return func(c *Command) { c.IdemKey = k } }

// ExecuteActivity schedules an activity (at-least-once delivery, at-most-once
// effect) and returns a Future for its result.
func (c *Context) ExecuteActivity(name string, input any, opts ...ActivityOption) Future {
	raw, err := marshalInput(input)
	if err != nil {
		panic(fmt.Sprintf("wf: marshal input for %s: %v", name, err))
	}
	cmd := Command{Kind: CmdScheduleActivity, ID: fmt.Sprintf("%s-%d", name, c.cmdIdx), Name: name, Input: raw, Retry: DefaultRetry}
	for _, o := range opts {
		o(&cmd)
	}
	if cmd.IdemKey == "" {
		cmd.IdemKey = cmd.ID
	}
	c.issue(cmd)
	return &activityFuture{c: c, id: cmd.ID}
}

// NewTimer starts a durable timer that fires after d (database clock).
func (c *Context) NewTimer(d time.Duration) Future {
	cmd := Command{Kind: CmdStartTimer, ID: fmt.Sprintf("timer-%d", c.cmdIdx), Duration: d.Truncate(time.Millisecond)}
	c.issue(cmd)
	return &timerFuture{c: c, id: cmd.ID}
}

// WaitSignal returns a Future resolved by the next unconsumed signal of that
// name. Signals that arrive before the workflow waits are buffered in history.
func (c *Context) WaitSignal(name string) Future {
	idx := c.signalCursor[name]
	c.signalCursor[name] = idx + 1
	return &signalFuture{c: c, name: name, idx: idx}
}

// AwaitAny blocks until at least one future is ready and returns the index of
// the one whose completion appears first in history (deterministic).
func (c *Context) AwaitAny(fs ...Future) int {
	best, bestSeq := -1, int64(-1)
	for i, f := range fs {
		if seq, ok := f.readySeq(); ok && (best == -1 || seq < bestSeq) {
			best, bestSeq = i, seq
		}
	}
	if best == -1 {
		panic(errBlocked{})
	}
	return best
}

func marshalInput(v any) (json.RawMessage, error) {
	switch t := v.(type) {
	case nil:
		return json.RawMessage("null"), nil
	case json.RawMessage:
		return t, nil
	case []byte:
		return json.RawMessage(t), nil
	}
	return json.Marshal(v)
}

// Decision is the outcome of one replay.
type Decision struct {
	NewCommands []Command
	Completed   bool
	Result      json.RawMessage
	Failed      bool
	Error       string
}

// Replay runs fn over the history and returns what should happen next. It is
// a pure function of (fn, events): the worker persists NewCommands or the
// terminal outcome. A non-deterministic function yields ErrNonDeterministic.
func Replay(fn Workflow, workflowID string, events []Event) (d Decision, err error) {
	c, err := newContext(workflowID, events)
	if err != nil {
		return d, err
	}
	defer func() {
		if r := recover(); r != nil {
			switch v := r.(type) {
			case errBlocked:
				d = Decision{NewCommands: c.newCmds}
				err = nil
			case nonDeterminism:
				d = Decision{}
				err = fmt.Errorf("%w: %s", ErrNonDeterministic, v.msg)
			default:
				panic(r)
			}
		}
	}()
	res, ferr := fn(c, c.input)
	if ferr != nil {
		return Decision{NewCommands: c.newCmds, Failed: true, Error: ferr.Error()}, nil
	}
	if res == nil {
		res = json.RawMessage("null")
	}
	return Decision{NewCommands: c.newCmds, Completed: true, Result: res}, nil
}
