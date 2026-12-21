package wf

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func ev(seq int64, typ string, payload any) Event {
	b, _ := json.Marshal(payload)
	return Event{Seq: seq, Type: typ, Payload: b, CreatedAt: time.Unix(1000+seq, 0)}
}

func started(input string) Event {
	return ev(1, EvWorkflowStarted, WorkflowStartedPayload{Type: "t", Input: json.RawMessage(input)})
}

// twoStep schedules a then b sequentially.
func twoStep(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
	if err := ctx.ExecuteActivity("a", map[string]int{"x": 1}).Get(nil); err != nil {
		return nil, err
	}
	if err := ctx.ExecuteActivity("b", map[string]int{"x": 2}).Get(nil); err != nil {
		return nil, err
	}
	return json.RawMessage(`"done"`), nil
}

func TestReplayIssuesCommandsIncrementally(t *testing.T) {
	h := []Event{started("null")}
	d, err := Replay(twoStep, "w", h)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.NewCommands) != 1 || d.NewCommands[0].Name != "a" || d.Completed {
		t.Fatalf("first replay should schedule only a: %+v", d)
	}
	// Record a as scheduled + completed; replay must now schedule b (and not a again).
	h = append(h,
		ev(2, EvActivityScheduled, ActivityScheduledPayload{ActivityID: d.NewCommands[0].ID, Name: "a", Input: d.NewCommands[0].Input, IdemKey: d.NewCommands[0].IdemKey, Retry: DefaultRetry}),
		ev(3, EvActivityCompleted, ActivityCompletedPayload{ActivityID: d.NewCommands[0].ID, Result: json.RawMessage(`{}`)}))
	d, err = Replay(twoStep, "w", h)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.NewCommands) != 1 || d.NewCommands[0].Name != "b" {
		t.Fatalf("second replay should schedule only b: %+v", d)
	}
	// Same history, same commands: replay is deterministic.
	d2, _ := Replay(twoStep, "w", h)
	if d2.NewCommands[0].ID != d.NewCommands[0].ID {
		t.Fatalf("ids differ between replays: %s vs %s", d2.NewCommands[0].ID, d.NewCommands[0].ID)
	}
	h = append(h,
		ev(4, EvActivityScheduled, ActivityScheduledPayload{ActivityID: d.NewCommands[0].ID, Name: "b", Input: d.NewCommands[0].Input, IdemKey: d.NewCommands[0].IdemKey, Retry: DefaultRetry}),
		ev(5, EvActivityCompleted, ActivityCompletedPayload{ActivityID: d.NewCommands[0].ID, Result: json.RawMessage(`{}`)}))
	d, err = Replay(twoStep, "w", h)
	if err != nil {
		t.Fatal(err)
	}
	if !d.Completed || string(d.Result) != `"done"` || len(d.NewCommands) != 0 {
		t.Fatalf("should complete: %+v", d)
	}
}

func TestReplayDetectsNonDeterminism(t *testing.T) {
	h := []Event{started("null")}
	d, _ := Replay(twoStep, "w", h)
	h = append(h, ev(2, EvActivityScheduled, ActivityScheduledPayload{ActivityID: d.NewCommands[0].ID, Name: "a", Input: d.NewCommands[0].Input, IdemKey: d.NewCommands[0].IdemKey, Retry: DefaultRetry}))

	// "Deployed" code that now schedules a different activity first.
	changed := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		_ = ctx.ExecuteActivity("z", map[string]int{"x": 1}).Get(nil)
		return nil, nil
	}
	_, err := Replay(changed, "w", h)
	if !errors.Is(err, ErrNonDeterministic) {
		t.Fatalf("expected ErrNonDeterministic, got %v", err)
	}
	// Same name but different input is also non-deterministic.
	changedInput := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		_ = ctx.ExecuteActivity("a", map[string]int{"x": 99}).Get(nil)
		return nil, nil
	}
	if _, err := Replay(changedInput, "w", h); !errors.Is(err, ErrNonDeterministic) {
		t.Fatalf("expected ErrNonDeterministic for changed input, got %v", err)
	}
	// Reordered jsonb keys are NOT non-determinism (semantic compare).
	h[1] = ev(2, EvActivityScheduled, ActivityScheduledPayload{ActivityID: d.NewCommands[0].ID, Name: "a", Input: json.RawMessage(`{ "x" : 1 }`), IdemKey: d.NewCommands[0].IdemKey, Retry: DefaultRetry})
	if _, err := Replay(twoStep, "w", h); err != nil {
		t.Fatalf("semantic-equal input should replay: %v", err)
	}
}

func TestAwaitAnyPicksEarliestInHistory(t *testing.T) {
	flow := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		timer := ctx.NewTimer(time.Second)
		sig := ctx.WaitSignal("go")
		switch ctx.AwaitAny(timer, sig) {
		case 0:
			return json.RawMessage(`"timeout"`), nil
		default:
			var v string
			_ = sig.Get(&v)
			return json.Marshal("signal:" + v)
		}
	}
	h := []Event{started("null")}
	d, _ := Replay(flow, "w", h)
	if len(d.NewCommands) != 1 || d.NewCommands[0].Kind != CmdStartTimer {
		t.Fatalf("expected timer command: %+v", d)
	}
	timerID := d.NewCommands[0].ID
	h = append(h, ev(2, EvTimerStarted, TimerStartedPayload{TimerID: timerID, DurationMs: 1000}))
	// Signal arrives first, then the timer fires: signal wins.
	both := append(append([]Event{}, h...),
		ev(3, EvSignalReceived, SignalReceivedPayload{Name: "go", Payload: json.RawMessage(`"hi"`)}),
		ev(4, EvTimerFired, TimerFiredPayload{TimerID: timerID}))
	d, err := Replay(flow, "w", both)
	if err != nil || !d.Completed || string(d.Result) != `"signal:hi"` {
		t.Fatalf("signal should win: %+v %v", d, err)
	}
	// Timer first: timeout wins even though a signal is also present.
	rev := append(append([]Event{}, h...),
		ev(3, EvTimerFired, TimerFiredPayload{TimerID: timerID}),
		ev(4, EvSignalReceived, SignalReceivedPayload{Name: "go", Payload: json.RawMessage(`"hi"`)}))
	d, err = Replay(flow, "w", rev)
	if err != nil || !d.Completed || string(d.Result) != `"timeout"` {
		t.Fatalf("timer should win: %+v %v", d, err)
	}
}

func TestSignalsBufferedBeforeWait(t *testing.T) {
	flow := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		var a, b string
		_ = ctx.WaitSignal("s").Get(&a)
		_ = ctx.WaitSignal("s").Get(&b)
		return json.Marshal(a + b)
	}
	h := []Event{started("null"),
		ev(2, EvSignalReceived, SignalReceivedPayload{Name: "s", Payload: json.RawMessage(`"x"`)}),
		ev(3, EvSignalReceived, SignalReceivedPayload{Name: "s", Payload: json.RawMessage(`"y"`)}),
	}
	d, err := Replay(flow, "w", h)
	if err != nil || !d.Completed || string(d.Result) != `"xy"` {
		t.Fatalf("expected xy: %+v %v", d, err)
	}
}

func TestSagaCompensatesInReverseOrder(t *testing.T) {
	flow := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		s := NewSaga(ctx)
		_ = ctx.ExecuteActivity("step1", nil).Get(nil)
		s.AddCompensation("undo1", nil)
		_ = ctx.ExecuteActivity("step2", nil).Get(nil)
		s.AddCompensation("undo2", nil)
		if err := ctx.ExecuteActivity("step3", nil).Get(nil); err != nil {
			return nil, s.Compensate(err)
		}
		return nil, nil
	}
	h := []Event{started("null")}
	var order []string
	for i := 0; i < 6; i++ {
		d, err := Replay(flow, "w", h)
		if err != nil {
			t.Fatal(err)
		}
		if d.Failed {
			if len(order) != 5 || order[3] != "undo2" || order[4] != "undo1" {
				t.Fatalf("wrong order %v", order)
			}
			if d.Error != "saga rolled back: activity step3-2: boom" {
				t.Fatalf("unexpected error %q", d.Error)
			}
			return
		}
		if len(d.NewCommands) != 1 {
			t.Fatalf("expected one command, got %+v", d)
		}
		c := d.NewCommands[0]
		order = append(order, c.Name)
		h = append(h, ev(int64(len(h)+1), EvActivityScheduled, ActivityScheduledPayload{ActivityID: c.ID, Name: c.Name, Input: c.Input, IdemKey: c.IdemKey, Retry: c.Retry}))
		if c.Name == "step3" {
			h = append(h, ev(int64(len(h)+1), EvActivityFailed, ActivityFailedPayload{ActivityID: c.ID, Error: "boom"}))
		} else {
			h = append(h, ev(int64(len(h)+1), EvActivityCompleted, ActivityCompletedPayload{ActivityID: c.ID, Result: json.RawMessage(`null`)}))
		}
	}
	t.Fatal("saga never failed")
}

func TestNowIsDeterministic(t *testing.T) {
	flow := func(ctx *Context, _ json.RawMessage) (json.RawMessage, error) {
		t0 := ctx.Now()
		_ = ctx.ExecuteActivity("a", nil).Get(nil)
		t1 := ctx.Now()
		return json.Marshal([]int64{t0.Unix(), t1.Unix()})
	}
	h := []Event{started("null")}
	d, _ := Replay(flow, "w", h)
	h = append(h,
		ev(2, EvActivityScheduled, ActivityScheduledPayload{ActivityID: d.NewCommands[0].ID, Name: "a", Input: d.NewCommands[0].Input, IdemKey: d.NewCommands[0].IdemKey, Retry: DefaultRetry}),
		ev(3, EvActivityCompleted, ActivityCompletedPayload{ActivityID: d.NewCommands[0].ID, Result: json.RawMessage(`null`)}))
	d1, _ := Replay(flow, "w", h)
	time.Sleep(5 * time.Millisecond)
	d2, _ := Replay(flow, "w", h)
	if string(d1.Result) != string(d2.Result) || string(d1.Result) != "[1001,1003]" {
		t.Fatalf("Now must come from history: %s vs %s", d1.Result, d2.Result)
	}
}

func TestBackoff(t *testing.T) {
	p := RetryPolicy{InitialInterval: 100 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: 500 * time.Millisecond, MaxAttempts: 10}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond}
	for i, w := range want {
		if got := p.Backoff(i + 1); got != w {
			t.Fatalf("attempt %d: got %v want %v", i+1, got, w)
		}
	}
}
