// Package worker runs workflow decisions, activities and timers against the
// store. One Worker = one sticky cache + a small pool of goroutines; a process
// may run several Workers (the benchmark runs 8).
package worker

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shubhanshumishra/durable-workflow-go/store"
	"github.com/shubhanshumishra/durable-workflow-go/wf"
)

// Clock is the worker's notion of local time. It is used ONLY for local
// pacing (poll backoff) and for data an activity chooses to stamp; every
// scheduling comparison (leases, timers, backoff) happens on the Postgres
// clock, which is why skewed workers are harmless (see chaos suite).
type Clock interface{ Now() time.Time }

// SystemClock reads the real clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

// SkewedClock is the system clock shifted by Offset (chaos suite).
type SkewedClock struct{ Offset time.Duration }

func (c SkewedClock) Now() time.Time { return time.Now().Add(c.Offset) }

// ActivityFunc is the user-facing activity signature. Effects go through
// ActivityContext.Record (transactional) or ActivityContext.Tx.
type ActivityFunc func(ctx context.Context, act *ActivityContext, input json.RawMessage) (json.RawMessage, error)

// ActivityContext is what an activity handler gets.
type ActivityContext struct {
	Tx         pgx.Tx
	Task       *store.ActivityTask
	WorkerID   string
	Clock      Clock
	Attempt    int
	WorkflowID string
}

// Record writes a side effect keyed by effectKey inside the activity's
// transaction: it commits iff the activity commits, exactly once per key.
func (a *ActivityContext) Record(ctx context.Context, effectKey string, payload any) error {
	return store.RecordEffect(ctx, a.Tx, a.Task, a.WorkerID, effectKey, payload)
}

// Registry maps names to workflow and activity functions.
type Registry struct {
	workflows  map[string]wf.Workflow
	activities map[string]ActivityFunc
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{workflows: map[string]wf.Workflow{}, activities: map[string]ActivityFunc{}}
}

// RegisterWorkflow registers a workflow type.
func (r *Registry) RegisterWorkflow(name string, fn wf.Workflow) { r.workflows[name] = fn }

// RegisterActivity registers an activity.
func (r *Registry) RegisterActivity(name string, fn ActivityFunc) { r.activities[name] = fn }

// ChaosConfig injects delivery faults between the queue and the executor.
type ChaosConfig struct {
	DuplicateProb float64       // deliver the same task to two goroutines concurrently
	RedeliverProb float64       // deliver the task again after it finished (stale redelivery)
	DelayProb     float64       // hold a task before executing it (may outlive its lease)
	MaxDelay      time.Duration // upper bound for the hold
	Reorder       bool          // shuffle leased batches
}

// Options configures a Worker.
type Options struct {
	ID                  string
	DecisionConcurrency int
	ActivityConcurrency int
	LeaseDuration       time.Duration
	PollInterval        time.Duration // min poll interval when idle
	MaxPollInterval     time.Duration
	CacheSize           int
	Clock               Clock
	Chaos               *ChaosConfig
	Logf                func(format string, args ...any)
}

// Metrics are per-worker counters (atomic) and latency samples.
type Metrics struct {
	Decisions       atomic.Int64
	CacheHits       atomic.Int64
	CacheMisses     atomic.Int64
	StaleDecisions  atomic.Int64
	Activities      atomic.Int64 // handler executed and committed
	DupSuppressed   atomic.Int64 // deliveries that found the work already done
	Retries         atomic.Int64
	ActivityFails   atomic.Int64
	TimersFired     atomic.Int64
	ChaosDuplicates atomic.Int64
	ChaosRedeliver  atomic.Int64
	ChaosDelays     atomic.Int64
	Errors          atomic.Int64

	mu      sync.Mutex
	latency []float64 // scheduling latency samples in ms (decisions + activities)
}

func (m *Metrics) addLatency(d time.Duration) {
	m.mu.Lock()
	if len(m.latency) < 2_000_000 {
		m.latency = append(m.latency, float64(d)/float64(time.Millisecond))
	}
	m.mu.Unlock()
}

// Latencies returns a copy of the scheduling-latency samples (ms).
func (m *Metrics) Latencies() []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]float64, len(m.latency))
	copy(out, m.latency)
	return out
}

// Worker drives one sticky cache and a goroutine pool.
type Worker struct {
	opts    Options
	st      *store.Store
	reg     *Registry
	cache   *stickyCache
	Metrics Metrics
	rng     *rand.Rand
	rngMu   sync.Mutex
}

// New creates a worker. Zero options get sane defaults.
func New(st *store.Store, reg *Registry, opts Options) *Worker {
	if opts.ID == "" {
		opts.ID = fmt.Sprintf("w-%d", rand.IntN(1_000_000))
	}
	if opts.DecisionConcurrency <= 0 {
		opts.DecisionConcurrency = 2
	}
	if opts.ActivityConcurrency <= 0 {
		opts.ActivityConcurrency = 4
	}
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 5 * time.Second
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 2 * time.Millisecond
	}
	if opts.MaxPollInterval <= 0 {
		opts.MaxPollInterval = 50 * time.Millisecond
	}
	if opts.CacheSize <= 0 {
		opts.CacheSize = 10_000
	}
	if opts.Clock == nil {
		opts.Clock = SystemClock{}
	}
	if opts.Logf == nil {
		opts.Logf = log.Printf
	}
	return &Worker{opts: opts, st: st, reg: reg, cache: newStickyCache(opts.CacheSize), rng: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))}
}

// ID returns the worker id.
func (w *Worker) ID() string { return w.opts.ID }

func (w *Worker) chance(p float64) bool {
	if p <= 0 {
		return false
	}
	w.rngMu.Lock()
	defer w.rngMu.Unlock()
	return w.rng.Float64() < p
}

func (w *Worker) randDur(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	w.rngMu.Lock()
	defer w.rngMu.Unlock()
	return time.Duration(w.rng.Int64N(int64(max)))
}

// Run blocks until ctx is cancelled. Cancelling mid-activity is the "worker
// killed" case: the open transaction is rolled back by the pool.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < w.opts.DecisionConcurrency; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.pollLoop(ctx, w.decisionOnce) }()
	}
	for i := 0; i < w.opts.ActivityConcurrency; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.pollLoop(ctx, w.activityOnce) }()
	}
	wg.Add(1)
	go func() { defer wg.Done(); w.pollLoop(ctx, w.timersOnce) }()
	wg.Wait()
}

// pollLoop calls step until ctx is done; idle polls back off exponentially.
func (w *Worker) pollLoop(ctx context.Context, step func(ctx context.Context) (bool, error)) {
	delay := w.opts.PollInterval
	for ctx.Err() == nil {
		did, err := step(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			w.Metrics.Errors.Add(1)
			w.opts.Logf("worker %s: %v", w.opts.ID, err)
			did = false
		}
		if did {
			delay = w.opts.PollInterval
			continue
		}
		// jittered backoff, paced by the local clock (harmless if skewed)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay + w.randDur(delay/2)):
		}
		delay *= 2
		if delay > w.opts.MaxPollInterval {
			delay = w.opts.MaxPollInterval
		}
	}
}

// ------------------------------------------------------------- decisions

func (w *Worker) decisionOnce(ctx context.Context) (bool, error) {
	task, err := w.st.LeaseDecision(ctx, w.opts.ID, w.opts.LeaseDuration)
	if err != nil || task == nil {
		return false, err
	}
	w.Metrics.addLatency(task.SchedulingLatency)
	if w.opts.Chaos != nil && w.chance(w.opts.Chaos.DuplicateProb) {
		w.Metrics.ChaosDuplicates.Add(1)
		go func() { _ = w.runDecision(ctx, task) }()
	}
	if w.opts.Chaos != nil && w.chance(w.opts.Chaos.DelayProb) {
		w.Metrics.ChaosDelays.Add(1)
		w.sleep(ctx, w.randDur(w.opts.Chaos.MaxDelay))
	}
	return true, w.runDecision(ctx, task)
}

func (w *Worker) runDecision(ctx context.Context, task *store.DecisionTask) error {
	w.Metrics.Decisions.Add(1)
	// Sticky cache: reuse the in-memory history, fetch only the delta.
	entry, hit := w.cache.get(task.WorkflowID)
	var events []wf.Event
	var after int64
	if hit {
		w.Metrics.CacheHits.Add(1)
		events, after = entry.events, entry.maxSeq()
	} else {
		w.Metrics.CacheMisses.Add(1)
	}
	delta, err := w.st.LoadEvents(ctx, task.WorkflowID, after)
	if err != nil {
		return err
	}
	events = append(events[:len(events):len(events)], delta...)
	if len(events) == 0 {
		return fmt.Errorf("workflow %s has no history", task.WorkflowID)
	}
	var started wf.WorkflowStartedPayload
	if err := json.Unmarshal(events[0].Payload, &started); err != nil {
		return err
	}
	fn, ok := w.reg.workflows[started.Type]
	if !ok {
		return w.st.ParkDecision(ctx, task, "unknown workflow type "+started.Type, 5*time.Second)
	}
	d, err := wf.Replay(fn, task.WorkflowID, events)
	if err != nil {
		if errors.Is(err, wf.ErrNonDeterministic) {
			w.opts.Logf("worker %s: parking %s: %v", w.opts.ID, task.WorkflowID, err)
			w.cache.drop(task.WorkflowID)
			return w.st.ParkDecision(ctx, task, err.Error(), 5*time.Second)
		}
		return err
	}
	appended, err := w.st.CommitDecision(ctx, task, w.opts.ID, events[len(events)-1].Seq, d)
	if errors.Is(err, store.ErrStaleHistory) {
		w.Metrics.StaleDecisions.Add(1)
		w.cache.put(task.WorkflowID, events) // still valid: histories are append-only
		return w.st.ReleaseDecision(ctx, task)
	}
	if err != nil {
		w.cache.drop(task.WorkflowID)
		return err
	}
	if d.Completed || d.Failed {
		w.cache.drop(task.WorkflowID)
	} else {
		w.cache.put(task.WorkflowID, append(events, appended...))
	}
	return nil
}

// ------------------------------------------------------------ activities

func (w *Worker) activityOnce(ctx context.Context) (bool, error) {
	tasks, err := w.st.LeaseActivities(ctx, w.opts.ID, 4, w.opts.LeaseDuration)
	if err != nil || len(tasks) == 0 {
		return false, err
	}
	if w.opts.Chaos != nil && w.opts.Chaos.Reorder {
		w.rngMu.Lock()
		w.rng.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
		w.rngMu.Unlock()
	}
	for _, t := range tasks {
		w.Metrics.addLatency(t.SchedulingLatency)
		w.deliverActivity(ctx, t)
	}
	return true, nil
}

// deliverActivity is the (chaos-injectable) delivery layer between the queue
// and the executor.
func (w *Worker) deliverActivity(ctx context.Context, t *store.ActivityTask) {
	c := w.opts.Chaos
	if c != nil && w.chance(c.DuplicateProb) {
		w.Metrics.ChaosDuplicates.Add(1)
		go w.executeActivity(ctx, t)
	}
	if c != nil && w.chance(c.DelayProb) {
		w.Metrics.ChaosDelays.Add(1)
		w.sleep(ctx, w.randDur(c.MaxDelay))
	}
	w.executeActivity(ctx, t)
	if c != nil && w.chance(c.RedeliverProb) {
		w.Metrics.ChaosRedeliver.Add(1)
		go func() {
			w.sleep(ctx, w.randDur(c.MaxDelay))
			w.executeActivity(ctx, t)
		}()
	}
}

func (w *Worker) executeActivity(ctx context.Context, t *store.ActivityTask) {
	if ctx.Err() != nil {
		return
	}
	fn, ok := w.reg.activities[t.Name]
	if !ok {
		w.opts.Logf("worker %s: unknown activity %s", w.opts.ID, t.Name)
		return
	}
	outcome, err := w.st.ExecuteActivity(ctx, w.opts.ID, t, func(ctx context.Context, tx pgx.Tx, task *store.ActivityTask) (json.RawMessage, error) {
		return fn(ctx, &ActivityContext{Tx: tx, Task: task, WorkerID: w.opts.ID, Clock: w.opts.Clock, Attempt: task.Attempt, WorkflowID: task.WorkflowID}, task.Input)
	})
	if err != nil {
		if ctx.Err() == nil {
			w.Metrics.Errors.Add(1)
			w.opts.Logf("worker %s: activity %s: %v", w.opts.ID, t, err)
		}
		return
	}
	switch outcome {
	case store.OutcomeExecuted:
		w.Metrics.Activities.Add(1)
	case store.OutcomeAlreadyDone:
		w.Metrics.DupSuppressed.Add(1)
	case store.OutcomeRetryLater:
		w.Metrics.Retries.Add(1)
	case store.OutcomeFailed:
		w.Metrics.ActivityFails.Add(1)
	}
}

// ---------------------------------------------------------------- timers

func (w *Worker) timersOnce(ctx context.Context) (bool, error) {
	timers, err := w.st.LeaseDueTimers(ctx, 16, w.opts.LeaseDuration)
	if err != nil || len(timers) == 0 {
		return false, err
	}
	for _, t := range timers {
		if w.opts.Chaos != nil && w.chance(w.opts.Chaos.DuplicateProb) {
			w.Metrics.ChaosDuplicates.Add(1)
			go func() { _, _ = w.st.FireTimer(ctx, t) }()
		}
		fired, err := w.st.FireTimer(ctx, t)
		if err != nil {
			return true, err
		}
		if fired {
			w.Metrics.TimersFired.Add(1)
		} else {
			w.Metrics.DupSuppressed.Add(1)
		}
	}
	return true, nil
}

func (w *Worker) sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// ---------------------------------------------------------- sticky cache

type cacheEntry struct {
	events []wf.Event
	el     *list.Element
}

func (e *cacheEntry) maxSeq() int64 {
	if len(e.events) == 0 {
		return 0
	}
	return e.events[len(e.events)-1].Seq
}

// stickyCache is a bounded LRU of workflow id -> in-memory history. A hit
// means the worker only fetches events newer than what it holds; a miss
// falls back to a full replay from Postgres.
type stickyCache struct {
	mu   sync.Mutex
	cap  int
	m    map[string]*cacheEntry
	lru  *list.List // front = most recent
	Hits int64
}

func newStickyCache(capacity int) *stickyCache {
	return &stickyCache{cap: capacity, m: map[string]*cacheEntry{}, lru: list.New()}
}

func (c *stickyCache) get(id string) (*cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[id]
	if ok {
		c.lru.MoveToFront(e.el)
	}
	return e, ok
}

func (c *stickyCache) put(id string, events []wf.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.m[id]; ok {
		e.events = events
		c.lru.MoveToFront(e.el)
		return
	}
	e := &cacheEntry{events: events}
	e.el = c.lru.PushFront(id)
	c.m[id] = e
	for c.lru.Len() > c.cap {
		old := c.lru.Back()
		c.lru.Remove(old)
		delete(c.m, old.Value.(string))
	}
}

func (c *stickyCache) drop(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.m[id]; ok {
		c.lru.Remove(e.el)
		delete(c.m, id)
	}
}

// Len returns the number of cached histories.
func (c *stickyCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}

// CacheLen exposes the sticky cache size (tests, CLI).
func (w *Worker) CacheLen() int { return w.cache.Len() }
