// Command wf is the CLI: migrate, start/signal/inspect workflows, run a
// worker, and run the throughput benchmark.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shubhanshumishra/durable-workflow-go/store"
	"github.com/shubhanshumishra/durable-workflow-go/worker"
	"github.com/shubhanshumishra/durable-workflow-go/workflows"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: wf <command> [flags]

  migrate                                 create the schema
  start   --type order|approval|ping --id ID --input JSON
  signal  --id ID --name NAME --payload JSON
  inspect --id ID                         status + full history
  worker  [--workers N] [--chaos] [--skew DURATION] [--lease DURATION] [--activity-latency DURATION]
  bench   [--workers 8] [--n 3000] [--runs 3] [--workflow order|ping]

DSN from WF_DSN (default postgres:///spo26_n12).`)
}

func dsn() string {
	if v := os.Getenv("WF_DSN"); v != "" {
		return v
	}
	return "postgres:///spo26_n12"
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var err error
	switch os.Args[1] {
	case "migrate":
		err = cmdMigrate(ctx)
	case "start":
		err = cmdStart(ctx, os.Args[2:])
	case "signal":
		err = cmdSignal(ctx, os.Args[2:])
	case "inspect":
		err = cmdInspect(ctx, os.Args[2:])
	case "worker":
		err = cmdWorker(ctx, os.Args[2:])
	case "bench":
		err = cmdBench(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func open(ctx context.Context, maxConns int32) (*store.Store, error) {
	return store.Open(ctx, dsn(), maxConns)
}

func cmdMigrate(ctx context.Context) error {
	st, err := open(ctx, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	fmt.Println("schema ready")
	return nil
}

func cmdStart(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	typ := fs.String("type", workflows.TypeOrder, "workflow type")
	id := fs.String("id", "", "workflow id (default: random)")
	input := fs.String("input", "{}", "JSON input")
	_ = fs.Parse(args)
	if *id == "" {
		*id = fmt.Sprintf("%s-%d", *typ, time.Now().UnixNano())
	}
	st, err := open(ctx, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.StartWorkflow(ctx, *id, *typ, json.RawMessage(*input)); err != nil {
		return err
	}
	fmt.Println(*id)
	return nil
}

func cmdSignal(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("signal", flag.ExitOnError)
	id := fs.String("id", "", "workflow id")
	name := fs.String("name", "decision", "signal name")
	payload := fs.String("payload", "null", "JSON payload")
	_ = fs.Parse(args)
	st, err := open(ctx, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Signal(ctx, *id, *name, json.RawMessage(*payload)); err != nil {
		return err
	}
	fmt.Println("signalled", *id)
	return nil
}

func cmdInspect(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	id := fs.String("id", "", "workflow id")
	_ = fs.Parse(args)
	st, err := open(ctx, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	w, err := st.GetWorkflow(ctx, *id)
	if err != nil {
		return err
	}
	fmt.Printf("workflow %s  type=%s  status=%s\n", w.ID, w.Type, w.Status)
	if w.Result != nil {
		fmt.Printf("result: %s\n", w.Result)
	}
	if w.Error != nil {
		fmt.Printf("error: %s\n", *w.Error)
	}
	if w.LastError != nil {
		fmt.Printf("last decision error (parked): %s\n", *w.LastError)
	}
	if w.Sticky != nil {
		fmt.Printf("sticky worker: %s\n", *w.Sticky)
	}
	evs, err := st.LoadEvents(ctx, *id, 0)
	if err != nil {
		return err
	}
	fmt.Println("history:")
	for _, e := range evs {
		fmt.Printf("  %3d  %-18s %s  %s\n", e.Seq, e.Type, e.CreatedAt.Format("15:04:05.000"), e.Payload)
	}
	return nil
}

func cmdWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	n := fs.Int("workers", 1, "worker instances in this process")
	id := fs.String("id", "", "worker id prefix")
	chaos := fs.Bool("chaos", false, "enable the chaos delivery layer")
	skew := fs.Duration("skew", 0, "local clock skew")
	lease := fs.Duration("lease", 5*time.Second, "lease duration")
	actLat := fs.Duration("activity-latency", 0, "artificial activity latency")
	_ = fs.Parse(args)
	workflows.ActivityLatency.Store(int64(*actLat))
	st, err := open(ctx, int32(*n*8))
	if err != nil {
		return err
	}
	defer st.Close()
	reg := worker.NewRegistry()
	workflows.Register(reg)
	if *id == "" {
		*id = fmt.Sprintf("pid%d", os.Getpid())
	}
	var chaosCfg *worker.ChaosConfig
	if *chaos {
		chaosCfg = &worker.ChaosConfig{DuplicateProb: 0.2, RedeliverProb: 0.2, DelayProb: 0.1, MaxDelay: 2 * *lease, Reorder: true}
	}
	done := make(chan struct{})
	for i := 0; i < *n; i++ {
		w := worker.New(st, reg, worker.Options{ID: fmt.Sprintf("%s-%d", *id, i), Chaos: chaosCfg, Clock: worker.SkewedClock{Offset: *skew}, LeaseDuration: *lease})
		go func() { w.Run(ctx); done <- struct{}{} }()
	}
	fmt.Fprintf(os.Stderr, "worker %s: %d instance(s) running (chaos=%v skew=%v)\n", *id, *n, *chaos, *skew)
	for i := 0; i < *n; i++ {
		<-done
	}
	return nil
}
