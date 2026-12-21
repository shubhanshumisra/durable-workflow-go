package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"

	"github.com/shubhanshumishra/durable-workflow-go/store"
	"github.com/shubhanshumishra/durable-workflow-go/worker"
	"github.com/shubhanshumishra/durable-workflow-go/workflows"
)

// BenchRun is one measured run.
type BenchRun struct {
	Workflow       string  `json:"workflow"`
	N              int     `json:"n"`
	Workers        int     `json:"workers"`
	Rate           int     `json:"startRatePerSec"` // 0 = all at once (saturation)
	Seconds        float64 `json:"seconds"`
	WorkflowsPerS  float64 `json:"workflowsPerSec"`
	ActivitiesPerS float64 `json:"activitiesPerSec"`
	SchedP50Ms     float64 `json:"schedulingP50Ms"`
	SchedP99Ms     float64 `json:"schedulingP99Ms"`
	CacheHitRate   float64 `json:"stickyCacheHitRate"`
	Decisions      int64   `json:"decisions"`
	Activities     int64   `json:"activities"`
}

// BenchReport is what results/bench.json holds.
type BenchReport struct {
	Date      string     `json:"date"`
	GoVersion string     `json:"goVersion"`
	CPU       int        `json:"cpus"`
	Runs      []BenchRun `json:"runs"`
	Median    BenchRun   `json:"median"`
}

func cmdBench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	nWorkers := fs.Int("workers", 8, "worker instances")
	n := fs.Int("n", 3000, "workflows per run")
	runs := fs.Int("runs", 3, "runs (median reported)")
	typ := fs.String("workflow", workflows.TypeOrder, "order | ping")
	rate := fs.Int("rate", 0, "open-loop start rate (workflows/s); 0 = start all at once")
	out := fs.String("out", "results/bench.json", "report path")
	_ = fs.Parse(args)

	st, err := open(ctx, int32(*nWorkers*8+4))
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	workflows.ActivityLatency.Store(0)

	var all []BenchRun
	for r := 0; r < *runs; r++ {
		run, err := benchOnce(ctx, st, *typ, *n, *nWorkers, *rate)
		if err != nil {
			return err
		}
		fmt.Printf("run %d: %.1f workflows/s, %.1f activities/s, sched p50 %.2f ms p99 %.2f ms, cache hit %.1f%%\n",
			r+1, run.WorkflowsPerS, run.ActivitiesPerS, run.SchedP50Ms, run.SchedP99Ms, 100*run.CacheHitRate)
		all = append(all, run)
	}
	sorted := append([]BenchRun(nil), all...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].WorkflowsPerS < sorted[j].WorkflowsPerS })
	rep := BenchReport{Date: time.Now().Format(time.RFC3339), GoVersion: runtime.Version(), CPU: runtime.NumCPU(), Runs: all, Median: sorted[len(sorted)/2]}
	fmt.Printf("median: %.1f workflows/s (p50 %.2f ms, p99 %.2f ms)\n", rep.Median.WorkflowsPerS, rep.Median.SchedP50Ms, rep.Median.SchedP99Ms)
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func benchOnce(ctx context.Context, st *store.Store, typ string, n, nWorkers, rate int) (BenchRun, error) {
	if err := st.Reset(ctx); err != nil {
		return BenchRun{}, err
	}
	reg := worker.NewRegistry()
	workflows.Register(reg)
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ws := make([]*worker.Worker, nWorkers)
	done := make(chan struct{})
	for i := range ws {
		ws[i] = worker.New(st, reg, worker.Options{ID: fmt.Sprintf("bench-%d", i), DecisionConcurrency: 1, ActivityConcurrency: 2})
		go func(w *worker.Worker) { w.Run(wctx); done <- struct{}{} }(ws[i])
	}
	prefix := fmt.Sprintf("b%d-", time.Now().UnixNano())
	start := time.Now()
	// Start workflows from a few goroutines so the starter is not the bottleneck.
	// With rate > 0 each starter paces itself so the aggregate is ~rate/s.
	errCh := make(chan error, 8)
	per := (n + 7) / 8
	var gap time.Duration
	if rate > 0 {
		gap = time.Duration(float64(time.Second) * 8 / float64(rate))
	}
	for g := 0; g < 8; g++ {
		go func(g int) {
			next := time.Now()
			for i := g * per; i < (g+1)*per && i < n; i++ {
				if gap > 0 {
					time.Sleep(time.Until(next))
					next = next.Add(gap)
				}
				id := fmt.Sprintf("%s%d", prefix, i)
				var input any
				if typ == workflows.TypeOrder {
					input = workflows.OrderInput{OrderID: id, Amount: 100}
				} else {
					input = map[string]int{"i": i}
				}
				raw, _ := json.Marshal(input)
				if err := st.StartWorkflow(ctx, id, typ, raw); err != nil {
					errCh <- err
					return
				}
			}
			errCh <- nil
		}(g)
	}
	for g := 0; g < 8; g++ {
		if err := <-errCh; err != nil {
			return BenchRun{}, err
		}
	}
	// Wait for all to finish.
	for {
		counts, err := st.CountByStatus(ctx)
		if err != nil {
			return BenchRun{}, err
		}
		if counts["running"] == 0 && counts["completed"]+counts["failed"] >= n {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	elapsed := time.Since(start)
	cancel()
	for range ws {
		<-done
	}
	var lat []float64
	var dec, act, hits, miss int64
	for _, w := range ws {
		lat = append(lat, w.Metrics.Latencies()...)
		dec += w.Metrics.Decisions.Load()
		act += w.Metrics.Activities.Load()
		hits += w.Metrics.CacheHits.Load()
		miss += w.Metrics.CacheMisses.Load()
	}
	sort.Float64s(lat)
	p := func(q float64) float64 {
		if len(lat) == 0 {
			return 0
		}
		i := int(q * float64(len(lat)-1))
		return lat[i]
	}
	return BenchRun{
		Workflow: typ, N: n, Workers: nWorkers, Rate: rate, Seconds: elapsed.Seconds(),
		WorkflowsPerS: float64(n) / elapsed.Seconds(), ActivitiesPerS: float64(act) / elapsed.Seconds(),
		SchedP50Ms: p(0.50), SchedP99Ms: p(0.99), CacheHitRate: float64(hits) / float64(max(hits+miss, 1)),
		Decisions: dec, Activities: act,
	}, nil
}
