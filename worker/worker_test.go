package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shubhanshumishra/durable-workflow-go/store"
	"github.com/shubhanshumishra/durable-workflow-go/wf"
	"github.com/shubhanshumishra/durable-workflow-go/worker"
	"github.com/shubhanshumishra/durable-workflow-go/workflows"
)

func dsn() string {
	if v := os.Getenv("WF_DSN"); v != "" {
		return v
	}
	return "postgres:///spo26_n12"
}

func TestMain(m *testing.M) {
	unlock, err := store.LockTestDatabase(context.Background(), dsn())
	if err != nil {
		fmt.Fprintln(os.Stderr, "postgres not available, skipping worker tests:", err)
		os.Exit(0)
	}
	code := m.Run()
	unlock()
	os.Exit(code)
}

func openStore(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, dsn(), 16)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return st
}

func waitTerminal(t *testing.T, st *store.Store, id string, timeout time.Duration) *store.Workflow {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		w, err := st.GetWorkflow(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if w.Status != "running" {
			return w
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("workflow %s did not finish in %v", id, timeout)
	return nil
}

func runWorker(t *testing.T, st *store.Store, reg *worker.Registry, opts worker.Options) (*worker.Worker, context.CancelFunc) {
	t.Helper()
	opts.Logf = t.Logf
	w := worker.New(st, reg, opts)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return w, func() { cancel(); <-done }
}

func TestOrderSagaEndToEnd(t *testing.T) {
	st := openStore(t)
	reg := worker.NewRegistry()
	workflows.Register(reg)
	w, _ := runWorker(t, st, reg, worker.Options{ID: "t1"})
	ctx := context.Background()

	cases := []workflows.OrderInput{
		{OrderID: "ok", Amount: 10},
		{OrderID: "shipfail", Amount: 10, FailAt: "ship"},
		{OrderID: "chargefail", Amount: 10, FailAt: "charge"},
		{OrderID: "flaky", Amount: 10, FlakyOnce: true},
	}
	for _, c := range cases {
		raw, _ := json.Marshal(c)
		if err := st.StartWorkflow(ctx, "wf-"+c.OrderID, workflows.TypeOrder, raw); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range cases {
		res := waitTerminal(t, st, "wf-"+c.OrderID, 10*time.Second)
		if c.FailAt == "" && res.Status != "completed" {
			t.Fatalf("%s: expected completed, got %s (%v)", c.OrderID, res.Status, res.Error)
		}
		if c.FailAt != "" && res.Status != "failed" {
			t.Fatalf("%s: expected failed, got %s", c.OrderID, res.Status)
		}
	}
	effects, err := st.EffectCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		for _, k := range workflows.ExpectedOrderEffects(c) {
			if effects[k] != 1 {
				t.Errorf("effect %s: count %d, want 1", k, effects[k])
			}
			delete(effects, k)
		}
	}
	if len(effects) != 0 {
		t.Errorf("unexpected effects: %v", effects)
	}
	if w.Metrics.Retries.Load() < 3 {
		t.Errorf("flaky order should have retried 3 times, got %d", w.Metrics.Retries.Load())
	}
	if w.Metrics.CacheHits.Load() == 0 {
		t.Errorf("sticky cache never hit")
	}
}

func TestApprovalSignalAndTimer(t *testing.T) {
	st := openStore(t)
	reg := worker.NewRegistry()
	workflows.Register(reg)
	runWorker(t, st, reg, worker.Options{ID: "t2"})
	ctx := context.Background()

	in, _ := json.Marshal(workflows.ApprovalInput{RequestID: "sig", Timeout: 5 * time.Second})
	if err := st.StartWorkflow(ctx, "ap-sig", workflows.TypeApproval, in); err != nil {
		t.Fatal(err)
	}
	in2, _ := json.Marshal(workflows.ApprovalInput{RequestID: "tmo", Timeout: 300 * time.Millisecond})
	if err := st.StartWorkflow(ctx, "ap-tmo", workflows.TypeApproval, in2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := st.Signal(ctx, "ap-sig", "decision", json.RawMessage(`{"approved":false,"by":"bob"}`)); err != nil {
		t.Fatal(err)
	}
	res := waitTerminal(t, st, "ap-sig", 5*time.Second)
	var out workflows.ApprovalResult
	_ = json.Unmarshal(res.Result, &out)
	if out.Outcome != "rejected" || out.Approver != "bob" {
		t.Fatalf("unexpected result %s", res.Result)
	}
	res = waitTerminal(t, st, "ap-tmo", 5*time.Second)
	_ = json.Unmarshal(res.Result, &out)
	if out.Outcome != "timeout" {
		t.Fatalf("unexpected result %s", res.Result)
	}
	// Signalling a finished workflow is refused.
	if err := st.Signal(ctx, "ap-tmo", "decision", nil); err != store.ErrNotRunning {
		t.Fatalf("expected ErrNotRunning, got %v", err)
	}
}

// TestDuplicateDeliveryRunsEffectOnce delivers the same leased task to two
// executors concurrently and once more after completion; the handler must
// commit exactly once.
func TestDuplicateDeliveryRunsEffectOnce(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	reg := worker.NewRegistry()
	var runs atomic.Int32
	reg.RegisterWorkflow("one", func(c *wf.Context, in json.RawMessage) (json.RawMessage, error) {
		return nil, c.ExecuteActivity("slow", nil).Get(nil)
	})
	reg.RegisterActivity("slow", func(ctx context.Context, act *worker.ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
		runs.Add(1)
		time.Sleep(50 * time.Millisecond)
		return nil, act.Record(ctx, "slow-effect", nil)
	})
	if err := st.StartWorkflow(ctx, "dup", "one", nil); err != nil {
		t.Fatal(err)
	}
	// Chaos: every delivery is duplicated and redelivered.
	w, _ := runWorker(t, st, reg, worker.Options{ID: "t3", ActivityConcurrency: 1, Chaos: &worker.ChaosConfig{DuplicateProb: 1, RedeliverProb: 1, MaxDelay: 10 * time.Millisecond}})
	res := waitTerminal(t, st, "dup", 5*time.Second)
	if res.Status != "completed" {
		t.Fatalf("status %s", res.Status)
	}
	time.Sleep(100 * time.Millisecond) // let redeliveries land
	effects, _ := st.EffectCounts(ctx)
	if effects["slow-effect"] != 1 {
		t.Fatalf("effect recorded %d times", effects["slow-effect"])
	}
	if w.Metrics.DupSuppressed.Load() == 0 {
		t.Fatalf("expected duplicate deliveries to be suppressed; handler ran %d times", runs.Load())
	}
	t.Logf("handler invoked %d times, committed once, %d duplicates suppressed", runs.Load(), w.Metrics.DupSuppressed.Load())
}

// TestWorkerKilledMidActivityIsRedelivered cancels the worker while the
// handler is running; a second worker must pick the task up after the lease
// expires and the effect must exist exactly once.
func TestWorkerKilledMidActivityIsRedelivered(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	reg := worker.NewRegistry()
	started := make(chan struct{}, 10)
	reg.RegisterWorkflow("one", func(c *wf.Context, in json.RawMessage) (json.RawMessage, error) {
		return nil, c.ExecuteActivity("slow", nil).Get(nil)
	})
	reg.RegisterActivity("slow", func(ctx context.Context, act *worker.ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
		return nil, act.Record(ctx, "killed-effect", map[string]string{"worker": act.WorkerID})
	})
	if err := st.StartWorkflow(ctx, "kill", "one", nil); err != nil {
		t.Fatal(err)
	}
	_, kill := runWorker(t, st, reg, worker.Options{ID: "victim", LeaseDuration: 500 * time.Millisecond})
	<-started
	kill() // mid-activity: the open transaction is rolled back
	w2, _ := runWorker(t, st, reg, worker.Options{ID: "survivor", LeaseDuration: 500 * time.Millisecond})
	res := waitTerminal(t, st, "kill", 10*time.Second)
	if res.Status != "completed" {
		t.Fatalf("status %s", res.Status)
	}
	effects, _ := st.EffectCounts(ctx)
	if effects["killed-effect"] != 1 {
		t.Fatalf("effect count %d", effects["killed-effect"])
	}
	if w2.Metrics.Activities.Load() != 1 {
		t.Fatalf("survivor should have executed the activity once, got %d", w2.Metrics.Activities.Load())
	}
}

// TestSkewedWorkerDoesNotFireTimerEarly: a worker whose local clock is an
// hour ahead must not fire a 400ms timer before the database clock says so.
func TestSkewedWorkerDoesNotFireTimerEarly(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	reg := worker.NewRegistry()
	workflows.Register(reg)
	runWorker(t, st, reg, worker.Options{ID: "skewed", Clock: worker.SkewedClock{Offset: time.Hour}})
	in, _ := json.Marshal(workflows.ApprovalInput{RequestID: "skew", Timeout: 400 * time.Millisecond})
	start := time.Now()
	if err := st.StartWorkflow(ctx, "ap-skew", workflows.TypeApproval, in); err != nil {
		t.Fatal(err)
	}
	res := waitTerminal(t, st, "ap-skew", 5*time.Second)
	if took := time.Since(start); took < 400*time.Millisecond {
		t.Fatalf("timer fired early: %v", took)
	}
	var out workflows.ApprovalResult
	_ = json.Unmarshal(res.Result, &out)
	if out.Outcome != "timeout" {
		t.Fatalf("unexpected %s", res.Result)
	}
}

// TestNonDeterministicWorkflowIsParked: a workflow whose code changed between
// decisions is parked with the reason, not silently continued.
func TestNonDeterministicWorkflowIsParked(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	var version atomic.Int32
	reg := worker.NewRegistry()
	reg.RegisterWorkflow("nd", func(c *wf.Context, in json.RawMessage) (json.RawMessage, error) {
		first := "a"
		if version.Load() == 1 {
			first = "b" // "new deploy" reorders the steps
		}
		if err := c.ExecuteActivity(first, nil).Get(nil); err != nil {
			return nil, err
		}
		return nil, c.ExecuteActivity("c", nil).Get(nil)
	})
	block := make(chan struct{})
	reg.RegisterActivity("a", func(ctx context.Context, act *worker.ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
		<-block
		return nil, nil
	})
	reg.RegisterActivity("b", func(ctx context.Context, act *worker.ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
		return nil, nil
	})
	reg.RegisterActivity("c", func(ctx context.Context, act *worker.ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
		return nil, nil
	})
	if err := st.StartWorkflow(ctx, "nd1", "nd", nil); err != nil {
		t.Fatal(err)
	}
	runWorker(t, st, reg, worker.Options{ID: "nd", CacheSize: 1})
	time.Sleep(150 * time.Millisecond) // "a" scheduled and running
	version.Store(1)                   // deploy the changed code
	close(block)                       // "a" completes -> next decision replays with new code
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		w, err := st.GetWorkflow(ctx, "nd1")
		if err != nil {
			t.Fatal(err)
		}
		if w.LastError != nil {
			t.Logf("parked: %s", *w.LastError)
			if w.Status != "running" {
				t.Fatalf("workflow should stay running (parked), got %s", w.Status)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("workflow was not parked as non-deterministic")
}

func TestStickyCacheFallsBackToFullReplay(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	reg := worker.NewRegistry()
	workflows.Register(reg)
	// Two workers: whichever did not decide last must replay from Postgres.
	w1, _ := runWorker(t, st, reg, worker.Options{ID: "c1", CacheSize: 2})
	w2, _ := runWorker(t, st, reg, worker.Options{ID: "c2", CacheSize: 2})
	for i := 0; i < 20; i++ {
		raw, _ := json.Marshal(workflows.OrderInput{OrderID: fmt.Sprint(i), Amount: 1})
		if err := st.StartWorkflow(ctx, fmt.Sprintf("sc-%d", i), workflows.TypeOrder, raw); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		if r := waitTerminal(t, st, fmt.Sprintf("sc-%d", i), 10*time.Second); r.Status != "completed" {
			t.Fatalf("sc-%d: %s", i, r.Status)
		}
	}
	hits := w1.Metrics.CacheHits.Load() + w2.Metrics.CacheHits.Load()
	misses := w1.Metrics.CacheMisses.Load() + w2.Metrics.CacheMisses.Load()
	t.Logf("sticky cache: %d hits, %d misses", hits, misses)
	if misses < 20 {
		t.Fatalf("every workflow's first decision is a miss; got %d misses", misses)
	}
	if hits == 0 {
		t.Fatal("expected some sticky hits")
	}
}
