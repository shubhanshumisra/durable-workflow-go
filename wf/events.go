// Package wf is the workflow programming model: workflow functions are
// deterministic Go functions driven by a replayer over an append-only event
// history. The package has no database dependency; store/ persists the events
// and worker/ drives the replayer.
package wf

import (
	"encoding/json"
	"time"
)

// Event types persisted in workflow_events. The history of a workflow is the
// ordered list of these; replaying a workflow function over the history must
// yield the same commands (ActivityScheduled / TimerStarted) in the same order.
const (
	EvWorkflowStarted   = "WorkflowStarted"
	EvActivityScheduled = "ActivityScheduled"
	EvActivityCompleted = "ActivityCompleted"
	EvActivityFailed    = "ActivityFailed"
	EvTimerStarted      = "TimerStarted"
	EvTimerFired        = "TimerFired"
	EvSignalReceived    = "SignalReceived"
	EvWorkflowCompleted = "WorkflowCompleted"
	EvWorkflowFailed    = "WorkflowFailed"
)

// Event is one row of the history.
type Event struct {
	Seq       int64           `json:"seq"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"createdAt"`
}

// Payload shapes. Field names are the on-disk (jsonb) contract.
type WorkflowStartedPayload struct {
	Type  string          `json:"type"`
	Input json.RawMessage `json:"input"`
}

type ActivityScheduledPayload struct {
	ActivityID string          `json:"activityId"`
	Name       string          `json:"name"`
	Input      json.RawMessage `json:"input"`
	IdemKey    string          `json:"idemKey"`
	Retry      RetryPolicy     `json:"retry"`
}

type ActivityCompletedPayload struct {
	ActivityID string          `json:"activityId"`
	Result     json.RawMessage `json:"result"`
	Attempt    int             `json:"attempt"`
}

type ActivityFailedPayload struct {
	ActivityID string `json:"activityId"`
	Error      string `json:"error"`
	Attempt    int    `json:"attempt"`
}

type TimerStartedPayload struct {
	TimerID string `json:"timerId"`
	// Duration in milliseconds; fire_at is computed on the database clock.
	DurationMs int64 `json:"durationMs"`
}

type TimerFiredPayload struct {
	TimerID string `json:"timerId"`
}

type SignalReceivedPayload struct {
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload"`
}

type WorkflowCompletedPayload struct {
	Result json.RawMessage `json:"result"`
}

type WorkflowFailedPayload struct {
	Error string `json:"error"`
}

// RetryPolicy is the per-activity retry configuration (exponential backoff).
type RetryPolicy struct {
	InitialInterval    time.Duration `json:"initialInterval"`
	BackoffCoefficient float64       `json:"backoffCoefficient"`
	MaxInterval        time.Duration `json:"maxInterval"`
	MaxAttempts        int           `json:"maxAttempts"`
}

// DefaultRetry is used when an activity does not specify a policy.
var DefaultRetry = RetryPolicy{
	InitialInterval:    100 * time.Millisecond,
	BackoffCoefficient: 2.0,
	MaxInterval:        10 * time.Second,
	MaxAttempts:        5,
}

// Backoff returns the delay before the given (1-based) failed attempt is retried.
func (p RetryPolicy) Backoff(attempt int) time.Duration {
	d := float64(p.InitialInterval)
	for i := 1; i < attempt; i++ {
		d *= p.BackoffCoefficient
		if time.Duration(d) >= p.MaxInterval {
			return p.MaxInterval
		}
	}
	if time.Duration(d) > p.MaxInterval {
		return p.MaxInterval
	}
	return time.Duration(d)
}

// CommandKind is what a replay asks the engine to do next.
type CommandKind string

const (
	CmdScheduleActivity CommandKind = "schedule_activity"
	CmdStartTimer       CommandKind = "start_timer"
)

// Command is produced by the workflow function during replay. Commands beyond
// the recorded history are "new" and get persisted by the worker; commands
// inside the recorded history are checked for determinism.
type Command struct {
	Kind     CommandKind
	ID       string // activity id or timer id, deterministic per command index
	Name     string
	Input    json.RawMessage
	IdemKey  string
	Retry    RetryPolicy
	Duration time.Duration
}
