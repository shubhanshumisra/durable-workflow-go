package wf

import (
	"encoding/json"
	"errors"
)

// Future is the result of a command. Get blocks (by unwinding the replay) until
// the result is in history.
type Future interface {
	// Get decodes the result into out (may be nil). Returns the activity's
	// terminal error, if any.
	Get(out any) error
	// IsReady reports whether the result is already in history.
	IsReady() bool
	readySeq() (int64, bool)
}

// ActivityError is the terminal failure of an activity (retries exhausted or
// non-retryable).
type ActivityError struct {
	ActivityID string
	Msg        string
	Attempt    int
}

func (e *ActivityError) Error() string { return "activity " + e.ActivityID + ": " + e.Msg }

type activityFuture struct {
	c  *Context
	id string
}

func (f *activityFuture) readySeq() (int64, bool) {
	if ev, ok := f.c.activityDone[f.id]; ok {
		return ev.Seq, true
	}
	return 0, false
}

func (f *activityFuture) IsReady() bool { _, ok := f.readySeq(); return ok }

func (f *activityFuture) Get(out any) error {
	ev, ok := f.c.activityDone[f.id]
	if !ok {
		panic(errBlocked{})
	}
	f.c.consumedSeq = ev.Seq
	if ev.Type == EvActivityFailed {
		var p ActivityFailedPayload
		_ = json.Unmarshal(ev.Payload, &p)
		return &ActivityError{ActivityID: f.id, Msg: p.Error, Attempt: p.Attempt}
	}
	var p ActivityCompletedPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return err
	}
	if out == nil || len(p.Result) == 0 {
		return nil
	}
	return json.Unmarshal(p.Result, out)
}

type timerFuture struct {
	c  *Context
	id string
}

func (f *timerFuture) readySeq() (int64, bool) {
	if ev, ok := f.c.timerFired[f.id]; ok {
		return ev.Seq, true
	}
	return 0, false
}

func (f *timerFuture) IsReady() bool { _, ok := f.readySeq(); return ok }

func (f *timerFuture) Get(out any) error {
	ev, ok := f.c.timerFired[f.id]
	if !ok {
		panic(errBlocked{})
	}
	f.c.consumedSeq = ev.Seq
	return nil
}

type signalFuture struct {
	c    *Context
	name string
	idx  int
}

func (f *signalFuture) readySeq() (int64, bool) {
	evs := f.c.signals[f.name]
	if f.idx < len(evs) {
		return evs[f.idx].Seq, true
	}
	return 0, false
}

func (f *signalFuture) IsReady() bool { _, ok := f.readySeq(); return ok }

func (f *signalFuture) Get(out any) error {
	evs := f.c.signals[f.name]
	if f.idx >= len(evs) {
		panic(errBlocked{})
	}
	ev := evs[f.idx]
	f.c.consumedSeq = ev.Seq
	if out == nil {
		return nil
	}
	var p SignalReceivedPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		return err
	}
	if len(p.Payload) == 0 {
		return nil
	}
	return json.Unmarshal(p.Payload, out)
}

// NonRetryable marks an activity error as terminal: the engine will not retry
// and the workflow sees the failure immediately.
func NonRetryable(err error) error { return &nonRetryableError{err} }

type nonRetryableError struct{ err error }

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// IsNonRetryable reports whether err was wrapped with NonRetryable.
func IsNonRetryable(err error) bool {
	var nr *nonRetryableError
	return errors.As(err, &nr)
}
