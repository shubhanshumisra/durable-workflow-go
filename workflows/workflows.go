// Package workflows holds the example workflows and activities: an order saga
// (reserve -> charge -> ship with compensations) and a timer/signal approval
// flow. Activities record their side effects through ActivityContext.Record,
// so the chaos suite can count them.
package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/shubhanshumishra/durable-workflow-go/wf"
	"github.com/shubhanshumishra/durable-workflow-go/worker"
)

// Workflow type names.
const (
	TypeOrder    = "order"
	TypeApproval = "approval"
	TypePing     = "ping"
)

// ActivityLatency is an artificial per-activity sleep (chaos widens the window
// in which a worker can be killed mid-activity). Zero in the benchmark.
var ActivityLatency atomic.Int64 // nanoseconds

func simulateWork(ctx context.Context) error {
	d := time.Duration(ActivityLatency.Load())
	if d <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// OrderInput drives the saga. FailAt names the step that fails permanently
// ("charge" or "ship"); FlakyOnce makes every step fail on its first attempt
// (exercises retries with backoff).
type OrderInput struct {
	OrderID   string `json:"orderId"`
	Amount    int    `json:"amount"`
	FailAt    string `json:"failAt,omitempty"`
	FlakyOnce bool   `json:"flakyOnce,omitempty"`
}

// OrderResult is the saga's output.
type OrderResult struct {
	Status      string `json:"status"`
	Reservation string `json:"reservation,omitempty"`
}

// OrderSaga: reserve inventory -> charge payment -> ship. On failure the
// registered compensations run in reverse order (refund, then release).
func OrderSaga(ctx *wf.Context, raw json.RawMessage) (json.RawMessage, error) {
	var in OrderInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	retry := wf.RetryPolicy{InitialInterval: 50 * time.Millisecond, BackoffCoefficient: 2, MaxInterval: time.Second, MaxAttempts: 4}
	saga := wf.NewSaga(ctx)

	var res struct {
		Reservation string `json:"reservation"`
	}
	if err := ctx.ExecuteActivity("reserve_inventory", in, wf.WithRetry(retry), wf.WithIdempotencyKey("reserve:"+in.OrderID)).Get(&res); err != nil {
		return nil, err // nothing to compensate yet
	}
	saga.AddCompensation("release_inventory", in, wf.WithRetry(retry), wf.WithIdempotencyKey("release:"+in.OrderID))

	if err := ctx.ExecuteActivity("charge_payment", in, wf.WithRetry(retry), wf.WithIdempotencyKey("charge:"+in.OrderID)).Get(nil); err != nil {
		return nil, saga.Compensate(err)
	}
	saga.AddCompensation("refund_payment", in, wf.WithRetry(retry), wf.WithIdempotencyKey("refund:"+in.OrderID))

	if err := ctx.ExecuteActivity("ship_order", in, wf.WithRetry(retry), wf.WithIdempotencyKey("ship:"+in.OrderID)).Get(nil); err != nil {
		return nil, saga.Compensate(err)
	}
	return json.Marshal(OrderResult{Status: "shipped", Reservation: res.Reservation})
}

// ExpectedOrderEffects lists the effect keys a saga with this input must
// produce exactly once (used by tests and the chaos suite).
func ExpectedOrderEffects(in OrderInput) []string {
	id := in.OrderID
	switch in.FailAt {
	case "charge":
		return []string{id + ":reserve", id + ":release"}
	case "ship":
		return []string{id + ":reserve", id + ":charge", id + ":refund", id + ":release"}
	default:
		return []string{id + ":reserve", id + ":charge", id + ":ship"}
	}
}

// step is the shared body of every saga activity: optional artificial
// latency, injected transient failure on attempt 1, permanent failure at
// FailAt, and exactly one recorded effect.
func step(name string) worker.ActivityFunc {
	return func(ctx context.Context, act *worker.ActivityContext, raw json.RawMessage) (json.RawMessage, error) {
		var in OrderInput
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, wf.NonRetryable(err)
		}
		if err := simulateWork(ctx); err != nil {
			return nil, err
		}
		if in.FailAt == name {
			return nil, wf.NonRetryable(fmt.Errorf("%s declined for order %s", name, in.OrderID))
		}
		if in.FlakyOnce && act.Attempt == 1 {
			return nil, errors.New("transient: " + name + " attempt 1")
		}
		if err := act.Record(ctx, in.OrderID+":"+name, map[string]any{"amount": in.Amount, "worker": act.WorkerID, "at": act.Clock.Now()}); err != nil {
			return nil, err
		}
		out := map[string]string{"step": name}
		if name == "reserve" {
			out["reservation"] = "rsv-" + in.OrderID
		}
		return json.Marshal(out)
	}
}

// ApprovalInput drives the timer/signal flow.
type ApprovalInput struct {
	RequestID string        `json:"requestId"`
	Timeout   time.Duration `json:"timeout"`
}

// ApprovalResult is the flow's output.
type ApprovalResult struct {
	Outcome  string `json:"outcome"` // approved | rejected | timeout
	Approver string `json:"approver,omitempty"`
}

// ApprovalSignal is the payload of the "decision" signal.
type ApprovalSignal struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// Approval: request approval, then wait for either a "decision" signal or a
// durable timer; escalate on timeout, finalize on decision.
func Approval(ctx *wf.Context, raw json.RawMessage) (json.RawMessage, error) {
	var in ApprovalInput
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	if err := ctx.ExecuteActivity("request_approval", in, wf.WithIdempotencyKey("request:"+in.RequestID)).Get(nil); err != nil {
		return nil, err
	}
	timer := ctx.NewTimer(in.Timeout)
	sig := ctx.WaitSignal("decision")
	switch ctx.AwaitAny(timer, sig) {
	case 0:
		if err := ctx.ExecuteActivity("escalate", in, wf.WithIdempotencyKey("escalate:"+in.RequestID)).Get(nil); err != nil {
			return nil, err
		}
		return json.Marshal(ApprovalResult{Outcome: "timeout"})
	default:
		var s ApprovalSignal
		if err := sig.Get(&s); err != nil {
			return nil, err
		}
		if err := ctx.ExecuteActivity("finalize", map[string]any{"requestId": in.RequestID, "approved": s.Approved}, wf.WithIdempotencyKey("finalize:"+in.RequestID)).Get(nil); err != nil {
			return nil, err
		}
		if s.Approved {
			return json.Marshal(ApprovalResult{Outcome: "approved", Approver: s.By})
		}
		return json.Marshal(ApprovalResult{Outcome: "rejected", Approver: s.By})
	}
}

func approvalStep(name string) worker.ActivityFunc {
	return func(ctx context.Context, act *worker.ActivityContext, raw json.RawMessage) (json.RawMessage, error) {
		var in struct {
			RequestID string `json:"requestId"`
		}
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, wf.NonRetryable(err)
		}
		if err := simulateWork(ctx); err != nil {
			return nil, err
		}
		if err := act.Record(ctx, in.RequestID+":"+name, map[string]any{"worker": act.WorkerID}); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"ok":true}`), nil
	}
}

// Ping is the minimal workflow (one activity) used for the benchmark baseline.
func Ping(ctx *wf.Context, raw json.RawMessage) (json.RawMessage, error) {
	if err := ctx.ExecuteActivity("ping", raw).Get(nil); err != nil {
		return nil, err
	}
	return json.RawMessage(`{"pong":true}`), nil
}

// Register adds every example workflow and activity to the registry.
func Register(r *worker.Registry) {
	r.RegisterWorkflow(TypeOrder, OrderSaga)
	r.RegisterWorkflow(TypeApproval, Approval)
	r.RegisterWorkflow(TypePing, Ping)
	r.RegisterActivity("reserve_inventory", step("reserve"))
	r.RegisterActivity("charge_payment", step("charge"))
	r.RegisterActivity("ship_order", step("ship"))
	r.RegisterActivity("refund_payment", step("refund"))
	r.RegisterActivity("release_inventory", step("release"))
	r.RegisterActivity("request_approval", approvalStep("request"))
	r.RegisterActivity("escalate", approvalStep("escalate"))
	r.RegisterActivity("finalize", approvalStep("finalize"))
	r.RegisterActivity("ping", func(ctx context.Context, act *worker.ActivityContext, raw json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	})
}
