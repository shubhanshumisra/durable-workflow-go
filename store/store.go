// Package store persists workflow state in Postgres: the append-only event
// log, the SKIP LOCKED task queues, timers and the idempotency table.
package store

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shubhanshumishra/durable-workflow-go/wf"
)

//go:embed schema.sql
var schemaSQL string

// Store wraps a pgx pool.
type Store struct {
	Pool *pgxpool.Pool
	// UnsafeNoIdempotency disables the idempotency claim and the task-row
	// guard. Only for the chaos "control" experiment: it demonstrates that
	// duplicates DO appear without the mechanism.
	UnsafeNoIdempotency bool
}

// Open connects using a pgx DSN (e.g. postgres:///spo26_n12).
func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.Pool.Close() }

// LockTestDatabase takes a session-level advisory lock so test packages that
// truncate the shared database run one at a time even under `go test -p N`.
// The returned func releases it.
func LockTestDatabase(ctx context.Context, dsn string) (func(), error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(5026012)`); err != nil {
		conn.Close(ctx)
		return nil, err
	}
	return func() {
		_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock(5026012)`)
		conn.Close(ctx)
	}, nil
}

// Migrate creates the schema (idempotent).
func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, schemaSQL)
	return err
}

// Reset truncates every table (tests and benchmarks).
func (s *Store) Reset(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, `TRUNCATE effects, idempotency, timers, activity_tasks, decision_tasks, workflow_events, workflows`)
	return err
}

func newToken() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ErrNotFound is returned for unknown workflow ids.
var ErrNotFound = errors.New("workflow not found")

// ErrNotRunning is returned when signalling a finished workflow.
var ErrNotRunning = errors.New("workflow is not running")

// ErrStaleHistory is returned by CommitDecision when the history grew while
// the decision was being computed; the caller simply replays again.
var ErrStaleHistory = errors.New("history changed during decision")

// Workflow is the workflows row.
type Workflow struct {
	ID        string
	Type      string
	Status    string
	Input     json.RawMessage
	Result    json.RawMessage
	Error     *string
	LastError *string
	Sticky    *string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// StartWorkflow creates the workflow, its WorkflowStarted event and the first
// decision task atomically.
func (s *Store) StartWorkflow(ctx context.Context, id, typ string, input json.RawMessage) error {
	if len(input) == 0 {
		input = json.RawMessage("null")
	}
	payload, _ := json.Marshal(wf.WorkflowStartedPayload{Type: typ, Input: input})
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO workflows (id, type, input, next_seq) VALUES ($1, $2, $3, 2)`, id, typ, input); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO workflow_events (workflow_id, seq, type, payload) VALUES ($1, 1, $2, $3)`, id, wf.EvWorkflowStarted, json.RawMessage(payload)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO decision_tasks (workflow_id) VALUES ($1)`, id)
		return err
	})
}

// Signal appends a SignalReceived event and wakes the workflow.
func (s *Store) Signal(ctx context.Context, id, name string, payload json.RawMessage) error {
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	p, _ := json.Marshal(wf.SignalReceivedPayload{Name: name, Payload: payload})
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		status, seq, err := lockWorkflow(ctx, tx, id, 1)
		if err != nil {
			return err
		}
		if status != "running" {
			return ErrNotRunning
		}
		if _, err := tx.Exec(ctx, `INSERT INTO workflow_events (workflow_id, seq, type, payload) VALUES ($1, $2, $3, $4)`, id, seq, wf.EvSignalReceived, json.RawMessage(p)); err != nil {
			return err
		}
		return enqueueDecision(ctx, tx, id)
	})
}

// lockWorkflow takes the workflow row lock and reserves n history seqs.
// Returns the status and the first reserved seq.
func lockWorkflow(ctx context.Context, tx pgx.Tx, id string, n int) (status string, firstSeq int64, err error) {
	var next int64
	err = tx.QueryRow(ctx, `UPDATE workflows SET next_seq = next_seq + $2, updated_at = now() WHERE id = $1 RETURNING status, next_seq - $2`, id, n).Scan(&status, &next)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, ErrNotFound
	}
	return status, next, err
}

// enqueueDecision makes sure a decision task exists; the sticky worker of the
// workflow (if any) gets a head start of 500ms before anyone can take it.
func enqueueDecision(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO decision_tasks (workflow_id, sticky_worker, sticky_until)
		SELECT id, sticky_worker, CASE WHEN sticky_worker IS NULL THEN NULL ELSE now() + interval '500 milliseconds' END
		FROM workflows WHERE id = $1
		ON CONFLICT (workflow_id) DO UPDATE SET available_at = least(decision_tasks.available_at, now())`, id)
	return err
}

// GetWorkflow loads the workflows row.
func (s *Store) GetWorkflow(ctx context.Context, id string) (*Workflow, error) {
	w := &Workflow{}
	err := s.Pool.QueryRow(ctx, `SELECT id, type, status, input, result, error, last_error, sticky_worker, created_at, updated_at FROM workflows WHERE id = $1`, id).
		Scan(&w.ID, &w.Type, &w.Status, &w.Input, &w.Result, &w.Error, &w.LastError, &w.Sticky, &w.CreatedAt, &w.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return w, err
}

// LoadEvents returns history events with seq > afterSeq, in order.
func (s *Store) LoadEvents(ctx context.Context, id string, afterSeq int64) ([]wf.Event, error) {
	rows, err := s.Pool.Query(ctx, `SELECT seq, type, payload, created_at FROM workflow_events WHERE workflow_id = $1 AND seq > $2 ORDER BY seq`, id, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []wf.Event
	for rows.Next() {
		var e wf.Event
		if err := rows.Scan(&e.Seq, &e.Type, &e.Payload, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// CountByStatus returns status -> count (tests, CLI).
func (s *Store) CountByStatus(ctx context.Context) (map[string]int, error) {
	rows, err := s.Pool.Query(ctx, `SELECT status, count(*) FROM workflows GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := map[string]int{}
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		m[st] = n
	}
	return m, rows.Err()
}

// ---------------------------------------------------------------- decisions

// DecisionTask is a leased "replay this workflow" task.
type DecisionTask struct {
	WorkflowID string
	LeaseToken string
	Attempt    int
	// SchedulingLatency = now() - available_at measured on the DB clock.
	SchedulingLatency time.Duration
}

// LeaseDecision leases one decision task for workerID. Sticky tasks are only
// handed to their sticky worker until sticky_until passes.
func (s *Store) LeaseDecision(ctx context.Context, workerID string, lease time.Duration) (*DecisionTask, error) {
	token := newToken()
	t := &DecisionTask{LeaseToken: token}
	var lat float64
	err := s.Pool.QueryRow(ctx, `
		WITH c AS (
			SELECT workflow_id FROM decision_tasks
			WHERE available_at <= now()
			  AND (lease_until IS NULL OR lease_until < now())
			  AND (sticky_worker IS NULL OR sticky_worker = $1 OR sticky_until < now())
			ORDER BY (sticky_worker = $1) DESC NULLS LAST, available_at
			LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE decision_tasks d SET lease_until = now() + ($2::bigint * interval '1 millisecond'), lease_token = $3, attempt = d.attempt + 1
		FROM c WHERE d.workflow_id = c.workflow_id
		RETURNING d.workflow_id, d.attempt, extract(epoch from (now() - d.available_at))::float8`,
		workerID, lease.Milliseconds(), token).Scan(&t.WorkflowID, &t.Attempt, &lat)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t.SchedulingLatency = time.Duration(lat * float64(time.Second))
	return t, nil
}

// CommitDecision persists the outcome of a replay that saw history up to
// expectedMaxSeq. Everything (new events, queue rows, workflow status, task
// deletion) commits atomically under the workflow row lock. If the history
// grew in the meantime the decision is discarded (ErrStaleHistory) and the
// task stays queued, so the worker replays with the longer history.
func (s *Store) CommitDecision(ctx context.Context, task *DecisionTask, workerID string, expectedMaxSeq int64, d wf.Decision) ([]wf.Event, error) {
	var appended []wf.Event
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		nEvents := len(d.NewCommands)
		if d.Completed || d.Failed {
			nEvents++
		}
		status, seq, err := lockWorkflow(ctx, tx, task.WorkflowID, nEvents)
		if err != nil {
			return err
		}
		if status != "running" {
			// Terminal already (duplicate decision); just drop the task.
			_, err := tx.Exec(ctx, `DELETE FROM decision_tasks WHERE workflow_id = $1`, task.WorkflowID)
			return err
		}
		var maxSeq int64
		if err := tx.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM workflow_events WHERE workflow_id = $1`, task.WorkflowID).Scan(&maxSeq); err != nil {
			return err
		}
		if maxSeq != expectedMaxSeq {
			return ErrStaleHistory
		}
		for _, cmd := range d.NewCommands {
			switch cmd.Kind {
			case wf.CmdScheduleActivity:
				p, _ := json.Marshal(wf.ActivityScheduledPayload{ActivityID: cmd.ID, Name: cmd.Name, Input: cmd.Input, IdemKey: cmd.IdemKey, Retry: cmd.Retry})
				ev, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvActivityScheduled, p)
				if err != nil {
					return err
				}
				appended = append(appended, ev)
				if _, err := tx.Exec(ctx, `
					INSERT INTO activity_tasks (workflow_id, activity_id, name, input, idem_key, max_attempts, initial_ms, backoff_coeff, max_ms)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (workflow_id, activity_id) DO NOTHING`,
					task.WorkflowID, cmd.ID, cmd.Name, nz(cmd.Input), cmd.IdemKey, cmd.Retry.MaxAttempts,
					cmd.Retry.InitialInterval.Milliseconds(), cmd.Retry.BackoffCoefficient, cmd.Retry.MaxInterval.Milliseconds()); err != nil {
					return err
				}
			case wf.CmdStartTimer:
				p, _ := json.Marshal(wf.TimerStartedPayload{TimerID: cmd.ID, DurationMs: cmd.Duration.Milliseconds()})
				ev, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvTimerStarted, p)
				if err != nil {
					return err
				}
				appended = append(appended, ev)
				if _, err := tx.Exec(ctx, `
					INSERT INTO timers (workflow_id, timer_id, fire_at) VALUES ($1, $2, now() + ($3::bigint * interval '1 millisecond'))
					ON CONFLICT (workflow_id, timer_id) DO NOTHING`, task.WorkflowID, cmd.ID, cmd.Duration.Milliseconds()); err != nil {
					return err
				}
			}
			seq++
		}
		switch {
		case d.Completed:
			p, _ := json.Marshal(wf.WorkflowCompletedPayload{Result: d.Result})
			ev, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvWorkflowCompleted, p)
			if err != nil {
				return err
			}
			appended = append(appended, ev)
			if _, err := tx.Exec(ctx, `UPDATE workflows SET status = 'completed', result = $2, sticky_worker = NULL, updated_at = now() WHERE id = $1`, task.WorkflowID, nz(d.Result)); err != nil {
				return err
			}
			if err := cancelPending(ctx, tx, task.WorkflowID); err != nil {
				return err
			}
		case d.Failed:
			p, _ := json.Marshal(wf.WorkflowFailedPayload{Error: d.Error})
			ev, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvWorkflowFailed, p)
			if err != nil {
				return err
			}
			appended = append(appended, ev)
			if _, err := tx.Exec(ctx, `UPDATE workflows SET status = 'failed', error = $2, sticky_worker = NULL, updated_at = now() WHERE id = $1`, task.WorkflowID, d.Error); err != nil {
				return err
			}
			if err := cancelPending(ctx, tx, task.WorkflowID); err != nil {
				return err
			}
		default:
			if _, err := tx.Exec(ctx, `UPDATE workflows SET sticky_worker = $2, last_error = NULL WHERE id = $1`, task.WorkflowID, workerID); err != nil {
				return err
			}
		}
		// Delete the task only if we still hold the lease; a stale worker whose
		// lease expired must not delete a task someone else is working on.
		// (Correctness never depends on this: the max(seq) check above makes
		// a stale decision harmless.)
		_, err = tx.Exec(ctx, `DELETE FROM decision_tasks WHERE workflow_id = $1 AND lease_token = $2`, task.WorkflowID, task.LeaseToken)
		return err
	})
	return appended, err
}

func cancelPending(ctx context.Context, tx pgx.Tx, id string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM timers WHERE workflow_id = $1`, id); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM activity_tasks WHERE workflow_id = $1`, id)
	return err
}

func appendEvent(ctx context.Context, tx pgx.Tx, id string, seq int64, typ string, payload []byte) (wf.Event, error) {
	ev := wf.Event{Seq: seq, Type: typ, Payload: json.RawMessage(payload)}
	err := tx.QueryRow(ctx, `INSERT INTO workflow_events (workflow_id, seq, type, payload) VALUES ($1, $2, $3, $4) RETURNING created_at`, id, seq, typ, json.RawMessage(payload)).Scan(&ev.CreatedAt)
	return ev, err
}

// ParkDecision records a decision error (e.g. non-determinism) on the
// workflow and retries the task later instead of failing the workflow, so a
// code fix can resume it.
func (s *Store) ParkDecision(ctx context.Context, task *DecisionTask, msg string, retryAfter time.Duration) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE workflows SET last_error = $2, updated_at = now() WHERE id = $1`, task.WorkflowID, msg); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE decision_tasks SET lease_until = NULL, lease_token = NULL, available_at = now() + ($3::bigint * interval '1 millisecond') WHERE workflow_id = $1 AND lease_token = $2`, task.WorkflowID, task.LeaseToken, retryAfter.Milliseconds())
		return err
	})
}

// ReleaseDecision gives the task back immediately (stale history).
func (s *Store) ReleaseDecision(ctx context.Context, task *DecisionTask) error {
	_, err := s.Pool.Exec(ctx, `UPDATE decision_tasks SET lease_until = NULL, lease_token = NULL WHERE workflow_id = $1 AND lease_token = $2`, task.WorkflowID, task.LeaseToken)
	return err
}

func nz(b json.RawMessage) json.RawMessage {
	if len(b) == 0 {
		return json.RawMessage("null")
	}
	return b
}

// --------------------------------------------------------------- activities

// ActivityTask is a leased activity execution.
type ActivityTask struct {
	ID                int64
	WorkflowID        string
	ActivityID        string
	Name              string
	Input             json.RawMessage
	IdemKey           string
	Attempt           int // 1-based attempt number of this delivery
	MaxAttempts       int
	Retry             wf.RetryPolicy
	LeaseToken        string
	SchedulingLatency time.Duration
}

// LeaseActivities leases up to n ready activity tasks.
func (s *Store) LeaseActivities(ctx context.Context, workerID string, n int, lease time.Duration) ([]*ActivityTask, error) {
	token := newToken()
	rows, err := s.Pool.Query(ctx, `
		WITH c AS (
			SELECT id FROM activity_tasks
			WHERE available_at <= now() AND (lease_until IS NULL OR lease_until < now())
			ORDER BY available_at LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		UPDATE activity_tasks a SET lease_until = now() + ($2::bigint * interval '1 millisecond'), lease_token = $3, attempt = a.attempt + 1
		FROM c WHERE a.id = c.id
		RETURNING a.id, a.workflow_id, a.activity_id, a.name, a.input, a.idem_key, a.attempt, a.max_attempts,
		          a.initial_ms, a.backoff_coeff, a.max_ms, extract(epoch from (now() - a.available_at))::float8`, n, lease.Milliseconds(), token)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*ActivityTask
	for rows.Next() {
		t := &ActivityTask{LeaseToken: token}
		var initMs, maxMs int64
		var lat float64
		if err := rows.Scan(&t.ID, &t.WorkflowID, &t.ActivityID, &t.Name, &t.Input, &t.IdemKey, &t.Attempt, &t.MaxAttempts, &initMs, &t.Retry.BackoffCoefficient, &maxMs, &lat); err != nil {
			return nil, err
		}
		t.Retry.InitialInterval = time.Duration(initMs) * time.Millisecond
		t.Retry.MaxInterval = time.Duration(maxMs) * time.Millisecond
		t.Retry.MaxAttempts = t.MaxAttempts
		t.SchedulingLatency = time.Duration(lat * float64(time.Second))
		out = append(out, t)
	}
	return out, rows.Err()
}

// ActivityOutcome tells the worker what happened to a delivery.
type ActivityOutcome int

const (
	OutcomeExecuted     ActivityOutcome = iota // handler ran and its effects committed
	OutcomeAlreadyDone                         // another delivery had already claimed it; nothing ran
	OutcomeRetryLater                          // handler failed; retry scheduled
	OutcomeFailed                              // retries exhausted / non-retryable; workflow informed
)

// Handler is the activity body. It runs inside the transaction and must use
// tx for every side effect it wants exactly-once semantics for.
type Handler func(ctx context.Context, tx pgx.Tx, task *ActivityTask) (json.RawMessage, error)

// ExecuteActivity runs one delivery of a leased task with exactly-once effect
// semantics:
//
//	BEGIN
//	  lock workflow row (serialises history appends)
//	  INSERT idempotency claim  -- conflict => a previous delivery already finished: ROLLBACK, done
//	  run handler(tx)           -- effects go through tx
//	  append ActivityCompleted, enqueue decision, delete task row
//	COMMIT
//
// A worker killed anywhere before COMMIT leaves no trace; the lease expires
// and the task is re-delivered. A duplicate delivery racing this one blocks on
// the claim's primary key until this commits, then sees the conflict.
func (s *Store) ExecuteActivity(ctx context.Context, workerID string, task *ActivityTask, h Handler) (ActivityOutcome, error) {
	outcome := OutcomeExecuted
	var handlerErr error
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// 1. Claim. Lock order everywhere is claim -> workflow row.
		if !s.UnsafeNoIdempotency {
			ct, err := tx.Exec(ctx, `INSERT INTO idempotency (workflow_id, activity_id, idem_key, outcome, attempt, worker) VALUES ($1, $2, $3, 'completed', $4, $5) ON CONFLICT DO NOTHING`,
				task.WorkflowID, task.ActivityID, task.IdemKey, task.Attempt, workerID)
			if err != nil {
				return err
			}
			if ct.RowsAffected() == 0 {
				outcome = OutcomeAlreadyDone
				return errRollback
			}
		}
		// 2. Run the effect inside the transaction.
		result, err := h(ctx, tx, task)
		if err != nil {
			handlerErr = err
			return errRollback
		}
		if result == nil {
			result = json.RawMessage("null")
		}
		if !s.UnsafeNoIdempotency {
			if _, err := tx.Exec(ctx, `UPDATE idempotency SET result = $4 WHERE workflow_id = $1 AND activity_id = $2 AND idem_key = $3`, task.WorkflowID, task.ActivityID, task.IdemKey, result); err != nil {
				return err
			}
		}
		// 3. Record the outcome in history and wake the workflow.
		status, seq, err := lockWorkflow(ctx, tx, task.WorkflowID, 1)
		if err != nil {
			return err
		}
		if status != "running" {
			outcome = OutcomeAlreadyDone
			return errRollback
		}
		p, _ := json.Marshal(wf.ActivityCompletedPayload{ActivityID: task.ActivityID, Result: result, Attempt: task.Attempt})
		if _, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvActivityCompleted, p); err != nil {
			return err
		}
		if err := enqueueDecision(ctx, tx, task.WorkflowID); err != nil {
			return err
		}
		ct, err := tx.Exec(ctx, `DELETE FROM activity_tasks WHERE id = $1`, task.ID)
		if err != nil {
			return err
		}
		if ct.RowsAffected() == 0 && !s.UnsafeNoIdempotency { // belt and braces: row already consumed
			outcome = OutcomeAlreadyDone
			return errRollback
		}
		return nil
	})
	if errors.Is(err, errRollback) {
		if handlerErr != nil {
			return s.failAttempt(ctx, workerID, task, handlerErr)
		}
		return outcome, nil
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation: concurrent duplicate
			return OutcomeAlreadyDone, nil
		}
		return outcome, err
	}
	return OutcomeExecuted, nil
}

var errRollback = errors.New("rollback")

// failAttempt schedules a retry with exponential backoff, or records the
// terminal failure (claiming the idempotency row with outcome=failed so a
// duplicate delivery cannot report a second terminal outcome).
func (s *Store) failAttempt(ctx context.Context, workerID string, task *ActivityTask, herr error) (ActivityOutcome, error) {
	if !wf.IsNonRetryable(herr) && task.Attempt < task.MaxAttempts {
		backoff := task.Retry.Backoff(task.Attempt)
		_, err := s.Pool.Exec(ctx, `UPDATE activity_tasks SET available_at = now() + ($3::bigint * interval '1 millisecond'), lease_until = NULL, lease_token = NULL WHERE id = $1 AND lease_token = $2`, task.ID, task.LeaseToken, backoff.Milliseconds())
		return OutcomeRetryLater, err
	}
	outcome := OutcomeFailed
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		ct, err := tx.Exec(ctx, `INSERT INTO idempotency (workflow_id, activity_id, idem_key, outcome, error, attempt, worker) VALUES ($1, $2, $3, 'failed', $4, $5, $6) ON CONFLICT DO NOTHING`,
			task.WorkflowID, task.ActivityID, task.IdemKey, herr.Error(), task.Attempt, workerID)
		if err != nil {
			return err
		}
		if ct.RowsAffected() == 0 {
			outcome = OutcomeAlreadyDone
			return errRollback
		}
		status, seq, err := lockWorkflow(ctx, tx, task.WorkflowID, 1)
		if err != nil {
			return err
		}
		if status != "running" {
			outcome = OutcomeAlreadyDone
			return errRollback
		}
		p, _ := json.Marshal(wf.ActivityFailedPayload{ActivityID: task.ActivityID, Error: herr.Error(), Attempt: task.Attempt})
		if _, err := appendEvent(ctx, tx, task.WorkflowID, seq, wf.EvActivityFailed, p); err != nil {
			return err
		}
		if err := enqueueDecision(ctx, tx, task.WorkflowID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM activity_tasks WHERE id = $1`, task.ID)
		return err
	})
	if errors.Is(err, errRollback) {
		return outcome, nil
	}
	return outcome, err
}

// RecordEffect is the side-effect recorder: it inserts a row keyed by
// effectKey inside the activity transaction. The chaos suite asserts that
// every key appears exactly once.
func RecordEffect(ctx context.Context, tx pgx.Tx, task *ActivityTask, workerID, effectKey string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO effects (effect_key, workflow_id, activity_id, attempt, worker, payload) VALUES ($1, $2, $3, $4, $5, $6)`,
		effectKey, task.WorkflowID, task.ActivityID, task.Attempt, workerID, json.RawMessage(raw))
	return err
}

// EffectCounts returns effect_key -> row count.
func (s *Store) EffectCounts(ctx context.Context) (map[string]int, error) {
	rows, err := s.Pool.Query(ctx, `SELECT effect_key, count(*) FROM effects GROUP BY effect_key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		m[k] = n
	}
	return m, rows.Err()
}

// ------------------------------------------------------------------- timers

// Timer is a leased due timer.
type Timer struct {
	ID         int64
	WorkflowID string
	TimerID    string
	FireAt     time.Time
}

// LeaseDueTimers leases up to n timers whose fire_at has passed on the DB clock.
func (s *Store) LeaseDueTimers(ctx context.Context, n int, lease time.Duration) ([]*Timer, error) {
	rows, err := s.Pool.Query(ctx, `
		WITH c AS (
			SELECT id FROM timers WHERE fire_at <= now() AND (lease_until IS NULL OR lease_until < now())
			ORDER BY fire_at LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		UPDATE timers t SET lease_until = now() + ($2::bigint * interval '1 millisecond') FROM c WHERE t.id = c.id
		RETURNING t.id, t.workflow_id, t.timer_id, t.fire_at`, n, lease.Milliseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Timer
	for rows.Next() {
		t := &Timer{}
		if err := rows.Scan(&t.ID, &t.WorkflowID, &t.TimerID, &t.FireAt); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// FireTimer appends TimerFired and wakes the workflow; firing is idempotent
// because the timer row is deleted in the same transaction (a duplicate
// delivery finds no row and rolls back).
func (s *Store) FireTimer(ctx context.Context, t *Timer) (fired bool, err error) {
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		status, seq, err := lockWorkflow(ctx, tx, t.WorkflowID, 1)
		if err != nil {
			return err
		}
		ct, err := tx.Exec(ctx, `DELETE FROM timers WHERE id = $1`, t.ID)
		if err != nil {
			return err
		}
		if ct.RowsAffected() == 0 || status != "running" {
			return errRollback
		}
		p, _ := json.Marshal(wf.TimerFiredPayload{TimerID: t.TimerID})
		if _, err := appendEvent(ctx, tx, t.WorkflowID, seq, wf.EvTimerFired, p); err != nil {
			return err
		}
		fired = true
		return enqueueDecision(ctx, tx, t.WorkflowID)
	})
	if errors.Is(err, errRollback) {
		return false, nil
	}
	return fired, err
}

// String implements fmt.Stringer for logs.
func (t *ActivityTask) String() string {
	return fmt.Sprintf("%s/%s#%d", t.WorkflowID, t.ActivityID, t.Attempt)
}
