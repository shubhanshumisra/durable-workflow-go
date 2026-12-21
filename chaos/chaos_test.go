// Package chaos is the chaos suite: N workflows per round under killed
// workers (in-process context cancel AND SIGKILLed subprocesses), a delivery
// layer that duplicates / reorders / delays task deliveries, and skewed
// worker clocks. The side-effect recorder proves zero duplicate effects.
//
//	go test ./chaos                 # 3 quick rounds
//	CHAOS_ROUNDS=100 go test ./chaos -run TestChaos -v   # the full suite (make chaos)
package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/shubhanshumishra/durable-workflow-go/store"
	"github.com/shubhanshumishra/durable-workflow-go/worker"
	"github.com/shubhanshumishra/durable-workflow-go/workflows"
)

const (
	ordersPerRound    = 24
	approvalsPerRound = 12
	leaseDuration     = 800 * time.Millisecond
	activityLatency   = 15 * time.Millisecond
)

var chaosCfg = worker.ChaosConfig{DuplicateProb: 0.25, RedeliverProb: 0.25, DelayProb: 0.15, MaxDelay: 2 * leaseDuration, Reorder: true}

func dsn() string {
	if v := os.Getenv("WF_DSN"); v != "" {
		return v
	}
	return "postgres:///spo26_n12"
}

var wfBinary string

func TestMain(m *testing.M) {
	// Build the CLI once so rounds can SIGKILL real worker processes.
	dir, err := os.MkdirTemp("", "wfchaos")
	if err != nil {
		panic(err)
	}
	wfBinary = filepath.Join(dir, "wf")
	build := exec.Command("go", "build", "-o", wfBinary, "../cmd/wf")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "build wf:", err)
		os.Exit(1)
	}
	unlock, err := store.LockTestDatabase(context.Background(), dsn())
	if err != nil {
		fmt.Fprintln(os.Stderr, "postgres not available, skipping chaos tests:", err)
		os.Exit(0)
	}
	code := m.Run()
	unlock()
	_ = os.Remove(wfBinary)
	_ = os.Remove(dir)
	os.Exit(code)
}

// RoundStats is what one round measured.
type RoundStats struct {
	Round            int   `json:"round"`
	Workflows        int   `json:"workflows"`
	Effects          int   `json:"effects"`
	DuplicateEffects int   `json:"duplicateEffects"`
	MissingEffects   int   `json:"missingEffects"`
	InProcKills      int   `json:"inProcessKills"`
	ProcessKills     int   `json:"processKills"`
	DupSuppressed    int64 `json:"dupDeliveriesSuppressed"`
	ChaosDuplicates  int64 `json:"chaosDuplicatesInjected"`
	ChaosRedeliver   int64 `json:"chaosRedeliveriesInjected"`
	ChaosDelays      int64 `json:"chaosDelaysInjected"`
	Retries          int64 `json:"activityRetries"`
	StaleDecisions   int64 `json:"staleDecisions"`
	Millis           int64 `json:"millis"`
}

// Report is results/chaos.json.
type Report struct {
	Date             string       `json:"date"`
	GoVersion        string       `json:"goVersion"`
	Rounds           int          `json:"rounds"`
	Workflows        int          `json:"workflowsTotal"`
	Effects          int          `json:"effectsTotal"`
	DuplicateEffects int          `json:"duplicateEffectsTotal"`
	MissingEffects   int          `json:"missingEffectsTotal"`
	InProcKills      int          `json:"inProcessKillsTotal"`
	ProcessKills     int          `json:"processKillsTotal"`
	DupSuppressed    int64        `json:"dupDeliveriesSuppressedTotal"`
	Config           any          `json:"config"`
	PerRound         []RoundStats `json:"perRound"`
}

func TestChaos(t *testing.T) {
	rounds := 3
	if v := os.Getenv("CHAOS_ROUNDS"); v != "" {
		rounds, _ = strconv.Atoi(v)
	}
	ctx := context.Background()
	st, err := store.Open(ctx, dsn(), 64)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	workflows.ActivityLatency.Store(int64(activityLatency))

	rep := Report{Date: time.Now().Format(time.RFC3339), GoVersion: runtime.Version(), Rounds: rounds,
		Config: map[string]any{"ordersPerRound": ordersPerRound, "approvalsPerRound": approvalsPerRound, "lease": leaseDuration.String(),
			"activityLatency": activityLatency.String(), "chaos": chaosCfg, "inProcessWorkers": 3, "subprocessWorkers": 2, "clockSkews": []string{"+1h", "-1h", "+30s", "0"}}}
	for r := 1; r <= rounds; r++ {
		rs := runRound(t, ctx, st, r, false)
		rep.PerRound = append(rep.PerRound, rs)
		rep.Workflows += rs.Workflows
		rep.Effects += rs.Effects
		rep.DuplicateEffects += rs.DuplicateEffects
		rep.MissingEffects += rs.MissingEffects
		rep.InProcKills += rs.InProcKills
		rep.ProcessKills += rs.ProcessKills
		rep.DupSuppressed += rs.DupSuppressed
		if rs.DuplicateEffects > 0 || rs.MissingEffects > 0 {
			t.Errorf("round %d: %d duplicate, %d missing effects", r, rs.DuplicateEffects, rs.MissingEffects)
		}
		t.Logf("round %3d: %d workflows, %d effects, dup=%d missing=%d, kills proc=%d inproc=%d, dup-deliveries suppressed=%d, %dms",
			r, rs.Workflows, rs.Effects, rs.DuplicateEffects, rs.MissingEffects, rs.ProcessKills, rs.InProcKills, rs.DupSuppressed, rs.Millis)
	}
	t.Logf("TOTAL: %d rounds, %d workflows, %d effects, %d duplicate effects, %d missing, %d process kills, %d in-process kills, %d duplicate deliveries suppressed",
		rep.Rounds, rep.Workflows, rep.Effects, rep.DuplicateEffects, rep.MissingEffects, rep.ProcessKills, rep.InProcKills, rep.DupSuppressed)
	if os.Getenv("CHAOS_ROUNDS") != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile("../results/chaos.json", b, 0o644); err != nil {
			t.Logf("write report: %v", err)
		}
	}
}

// TestChaosControlWithoutIdempotency shows the proof is not vacuous: with the
// idempotency claim disabled, the same chaos produces duplicate effects.
func TestChaosControlWithoutIdempotency(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, dsn(), 64)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	defer st.Close()
	st.UnsafeNoIdempotency = true
	workflows.ActivityLatency.Store(int64(activityLatency))
	dups := 0
	for r := 1; r <= 3; r++ {
		rs := runRound(t, ctx, st, 1000+r, true)
		dups += rs.DuplicateEffects
		t.Logf("control round %d: %d duplicate effects out of %d", r, rs.DuplicateEffects, rs.Effects)
	}
	if dups == 0 {
		t.Errorf("control experiment produced no duplicates; the chaos layer is not exercising the engine hard enough")
	}
	b, _ := json.Marshal(map[string]any{"date": time.Now().Format(time.RFC3339), "rounds": 3, "duplicateEffects": dups})
	_ = os.WriteFile("../results/chaos_control.json", b, 0o644)
}

type expected struct {
	ids      []string
	must     map[string]bool // effect keys that must appear exactly once
	oneOf    [][]string      // exactly one of each group must appear exactly once
	statuses map[string]string
}

func runRound(t *testing.T, ctx context.Context, st *store.Store, round int, control bool) RoundStats {
	t.Helper()
	if err := st.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	reg := worker.NewRegistry()
	workflows.Register(reg)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// --- in-process workers (killed via context cancel) ---
	skews := []time.Duration{time.Hour, -time.Hour, 30 * time.Second, 0}
	var mu sync.Mutex
	var workers []*worker.Worker
	var cancels []context.CancelFunc
	var wg sync.WaitGroup
	spawn := func(i int) {
		wctx, wcancel := context.WithCancel(rctx)
		w := worker.New(st, reg, worker.Options{ID: fmt.Sprintf("r%d-in%d-%d", round, i, time.Now().UnixNano()%1000), Chaos: &chaosCfg,
			Clock: worker.SkewedClock{Offset: skews[i%len(skews)]}, LeaseDuration: leaseDuration, DecisionConcurrency: 2, ActivityConcurrency: 3, Logf: func(string, ...any) {}})
		mu.Lock()
		for len(workers) <= i {
			workers = append(workers, nil)
			cancels = append(cancels, nil)
		}
		workers[i], cancels[i] = w, wcancel
		mu.Unlock()
		wg.Add(1)
		go func() { defer wg.Done(); w.Run(wctx) }()
	}
	var retired []*worker.Worker
	for i := 0; i < 3; i++ {
		spawn(i)
	}
	// --- subprocess workers (killed with SIGKILL) ---
	procs := make([]*exec.Cmd, 2)
	startProc := func(i int) {
		skew := []string{"1h", "-45m"}[i]
		c := exec.Command(wfBinary, "worker", "--workers", "1", "--chaos", "--skew", skew, "--lease", leaseDuration.String(),
			"--activity-latency", activityLatency.String(), "--id", fmt.Sprintf("r%d-proc%d", round, i))
		c.Env = append(os.Environ(), "WF_DSN="+dsn())
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		procs[i] = c
	}
	for i := range procs {
		startProc(i)
	}

	// --- workloads ---
	exp := expected{must: map[string]bool{}, statuses: map[string]string{}}
	prefix := fmt.Sprintf("r%d-", round)
	for i := 0; i < ordersPerRound; i++ {
		in := workflows.OrderInput{OrderID: fmt.Sprintf("%so%d", prefix, i), Amount: i}
		switch i % 4 {
		case 1:
			in.FailAt = "ship"
		case 2:
			in.FlakyOnce = true
		case 3:
			in.FailAt = "charge"
		}
		id := "wf-" + in.OrderID
		raw, _ := json.Marshal(in)
		if err := st.StartWorkflow(ctx, id, workflows.TypeOrder, raw); err != nil {
			t.Fatal(err)
		}
		exp.ids = append(exp.ids, id)
		for _, k := range workflows.ExpectedOrderEffects(in) {
			exp.must[k] = true
		}
		if in.FailAt == "" {
			exp.statuses[id] = "completed"
		} else {
			exp.statuses[id] = "failed"
		}
	}
	for i := 0; i < approvalsPerRound; i++ {
		rid := fmt.Sprintf("%sa%d", prefix, i)
		in := workflows.ApprovalInput{RequestID: rid, Timeout: time.Duration(200+rand.IntN(600)) * time.Millisecond}
		id := "wf-" + rid
		raw, _ := json.Marshal(in)
		if err := st.StartWorkflow(ctx, id, workflows.TypeApproval, raw); err != nil {
			t.Fatal(err)
		}
		exp.ids = append(exp.ids, id)
		exp.must[rid+":request"] = true
		exp.oneOf = append(exp.oneOf, []string{rid + ":finalize", rid + ":escalate"})
		exp.statuses[id] = "completed"
		// Signal at a random time: races the timer on purpose.
		go func(id string, delay time.Duration) {
			time.Sleep(delay)
			_ = st.Signal(ctx, id, "decision", json.RawMessage(`{"approved":true,"by":"chaos"}`))
		}(id, time.Duration(rand.IntN(900))*time.Millisecond)
	}

	// --- the killer ---
	var inProcKills, procKills int
	killerDone := make(chan struct{})
	go func() {
		defer close(killerDone)
		for rctx.Err() == nil {
			select {
			case <-rctx.Done():
				return
			case <-time.After(time.Duration(150+rand.IntN(250)) * time.Millisecond):
			}
			if rand.IntN(3) == 0 {
				i := rand.IntN(len(procs))
				_ = procs[i].Process.Kill()
				_ = procs[i].Wait()
				procKills++
				startProc(i)
			} else {
				i := rand.IntN(3)
				mu.Lock()
				cancels[i]()
				retired = append(retired, workers[i])
				mu.Unlock()
				inProcKills++
				spawn(i)
			}
		}
	}()

	// --- wait for every workflow to finish ---
	deadline := time.Now().Add(90 * time.Second)
	for {
		counts, err := st.CountByStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if counts["running"] == 0 && counts["completed"]+counts["failed"] == len(exp.ids) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("round %d: workflows did not finish: %v", round, counts)
		}
		time.Sleep(25 * time.Millisecond)
	}
	// Let stale/duplicate redeliveries land before we count.
	time.Sleep(2*leaseDuration + 200*time.Millisecond)
	cancel()
	<-killerDone
	wg.Wait()
	for _, p := range procs {
		_ = p.Process.Kill()
		_ = p.Wait()
	}

	// --- verify ---
	rs := RoundStats{Round: round, Workflows: len(exp.ids), InProcKills: inProcKills, ProcessKills: procKills, Millis: time.Since(start).Milliseconds()}
	effects, err := st.EffectCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for k, n := range effects {
		rs.Effects += n
		if n > 1 {
			rs.DuplicateEffects += n - 1
			if !control {
				t.Errorf("round %d: effect %s recorded %d times", round, k, n)
			}
		}
	}
	for k := range exp.must {
		if effects[k] == 0 {
			rs.MissingEffects++
			t.Errorf("round %d: effect %s missing", round, k)
		}
	}
	for _, grp := range exp.oneOf {
		n := 0
		for _, k := range grp {
			if effects[k] > 0 {
				n++
			}
		}
		if n != 1 {
			rs.MissingEffects++
			t.Errorf("round %d: expected exactly one of %v, got %v/%v", round, grp, effects[grp[0]], effects[grp[1]])
		}
	}
	for id, want := range exp.statuses {
		w, err := st.GetWorkflow(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if w.Status != want {
			t.Errorf("round %d: %s status %s want %s", round, id, w.Status, want)
		}
	}
	mu.Lock()
	all := append(append([]*worker.Worker{}, workers...), retired...)
	mu.Unlock()
	for _, w := range all {
		if w == nil {
			continue
		}
		rs.DupSuppressed += w.Metrics.DupSuppressed.Load()
		rs.ChaosDuplicates += w.Metrics.ChaosDuplicates.Load()
		rs.ChaosRedeliver += w.Metrics.ChaosRedeliver.Load()
		rs.ChaosDelays += w.Metrics.ChaosDelays.Load()
		rs.Retries += w.Metrics.Retries.Load()
		rs.StaleDecisions += w.Metrics.StaleDecisions.Load()
	}
	return rs
}
