# RESULTS

Machine: Apple M5 Pro (15 cores, 24 GB), macOS 27.2.1, Go 1.26.2, PostgreSQL 16.13
(Homebrew, local socket, `synchronous_commit=on`, `fsync=on`, default config).
Date: 2026-12-21. The machine was shared with other builds while measuring.

All raw outputs are committed under `results/` (JSON written by the commands below).

## 1. Throughput and scheduling latency (`make bench`)

8 worker instances in one process (each: 1 decision goroutine + 2 activity
goroutines + 1 timer goroutine, own sticky cache), pgx pool of 68 connections,
activities with no artificial latency. Throughput = N / (time from first start
to last terminal status). Scheduling latency = `now() - available_at` measured
on the database clock when a decision or activity task is leased (both sides on
the same clock, so worker clock skew cannot distort it). 3 runs each, median
reported (`results/bench_order.json`, `results/bench_order_rate600.json`,
`results/bench_ping.json`).

| Workload | Mode | Runs (workflows/s) | **Median** | activities/s | sched p50 | sched p99 | sticky hit |
|---|---|---|---|---|---|---|---|
| order saga (reserve→charge→ship: 3 activities, 4 decisions) | all 3,000 started at once (saturation) | 1273 / 1294 / 1255 | **1,273 wf/s** | 3,820 | 1.12 ms | 1,893 ms | 75 % |
| order saga | open loop, 600 wf/s offered, 3,000 wf | 599 / 599 / 599 | 599 wf/s (= offered) | 1,797 | **1.0 ms** | **4.4 ms** | 75 % |
| ping (1 activity, 2 decisions) | all 5,000 started at once | 2607 / 2699 / 2593 | **2,607 wf/s** | 2,607 | 1.38 ms | 1,486 ms | 50 % |

Commands:

```sh
bin/wf bench --workers 8 --n 3000 --runs 3 --workflow order --out results/bench_order.json
bin/wf bench --workers 8 --n 3000 --runs 3 --workflow order --rate 600 --out results/bench_order_rate600.json
bin/wf bench --workers 8 --n 5000 --runs 3 --workflow ping --out results/bench_ping.json
```

Reading the numbers:

- **`<n>` in the bullet = ~1,270 order-saga workflows/s** (≈3,800 activity
  executions/s, ≈5,100 decision replays/s), or ~2,600 workflows/s for a
  one-activity workflow. Every activity is a Postgres transaction with an
  idempotency claim + effect row + history append; every decision is a
  transaction too, so this is roughly 9k–10k committed transactions/s on a
  laptop Postgres with fsync on. The bottleneck is Postgres commit throughput,
  not the Go side.
- The saturated p99 (1.5–1.9 s) is queueing: all N workflows are enqueued in
  ~0.3 s and drain at the max rate, so the oldest tasks wait. Below saturation
  (open loop at 600 sagas/s, ≈47 % of max) the scheduling latency is
  **p50 1.0 ms / p99 4.4 ms**, which is the number that describes the
  scheduler itself (poll interval 2 ms min, jittered backoff to 50 ms when idle).
- The sticky-cache hit rate is the theoretical maximum for each workload (the
  first decision of a workflow is always a miss: 3/4 = 75 % for the saga,
  1/2 = 50 % for ping), i.e. every follow-up decision landed on the worker
  that already held the history in memory.

## 2. Chaos suite (`make chaos`, `results/chaos.json`)

Per round: 36 workflows (24 order sagas: 6 happy, 6 fail at ship with
refund+release compensation, 6 fail at charge with release compensation, 6
"flaky" where every step fails its first attempt and is retried with backoff;
12 approval flows with a 200–800 ms timer racing a signal sent at a random
0–900 ms). Activities sleep 15 ms so kills land mid-activity. Lease 800 ms.

Faults, all at once, every round:

- **3 in-process workers** with clock skews +1h / −1h / +30s, a killer that
  cancels a random one every 150–400 ms (open transactions roll back) and
  starts a replacement.
- **2 worker subprocesses** (`bin/wf worker --chaos --skew 1h|-45m`) that the
  killer `SIGKILL`s and respawns.
- **Chaos delivery layer** on every worker: 25 % of leased tasks delivered to
  two goroutines concurrently, 25 % re-executed after completion (stale
  redelivery), 15 % held 0–1.6 s before execution (outlives the lease, so a
  second worker also leases it), leased batches shuffled (reorder).
- The suite waits for every workflow to reach a terminal status, then waits
  another 2×lease for stragglers before counting.

Assertions per round: every expected effect key appears **exactly once**
(saga steps, compensations, approval request + exactly one of
finalize/escalate), every workflow has the expected terminal status
(happy → completed, failAt → failed with the saga error).

**Result (m = 100 rounds, 500 s wall clock, 3.7–7.5 s per round):**

| metric | total over 100 rounds |
|---|---|
| workflows run to a terminal status | **3,600** (2,400 sagas, 1,200 approvals) |
| effects recorded | **9,600** |
| **duplicate effects** | **0** |
| missing effects / wrong terminal statuses | 0 / 0 |
| worker processes `SIGKILL`ed | 592 |
| in-process workers cancelled mid-flight | 1,165 |
| chaos faults injected (in-process workers only): duplicate deliveries / stale redeliveries / delayed deliveries | 4,704 / 1,793 / 2,705 |
| duplicate deliveries the engine rejected (idempotency claim or task-row guard hit) | 2,520 |
| activity retries with backoff (flaky sagas + kills) | 1,133 |
| stale decisions discarded (history grew during replay) | 1,809 |

Every one of the 100 rounds logged `dup=0 missing=0`
(`grep -c "dup=0 missing=0"` on the run log = 100).

Control experiment (`TestChaosControlWithoutIdempotency`,
`results/chaos_control.json`): same chaos with `Store.UnsafeNoIdempotency=true`
(no claim row, no task-row guard) → **51** duplicate effects in 3
rounds (14–22 per round, ~15 % of effects). The proof is therefore not an
artefact of the schema: the `effects` table has no unique constraint on
`effect_key`.

Command:

```sh
CHAOS_ROUNDS=100 go test ./chaos -run 'TestChaos$' -v -count=1 -timeout 60m   # = make chaos
go test ./chaos -run TestChaosControlWithoutIdempotency -v -count=1
```

## 3. Tests (`make test` = `go test ./...`)

- `wf`: replayer unit tests, no DB — incremental command issue, determinism
  check (changed activity / changed input / semantically-equal jsonb),
  `AwaitAny` picks the earlier history event, signal buffering, saga reverse
  order, deterministic `Now()`, backoff schedule.
- `worker` (Postgres): saga end-to-end incl. retries and compensations with
  exactly-once effects; approval via signal and via timer; duplicate delivery
  (every delivery duplicated + redelivered) runs the effect once; worker
  cancelled mid-activity → lease expiry → another worker completes it, one
  effect; a worker with a +1h clock does not fire a 400 ms timer early;
  non-deterministic code change parks the workflow with the reason; sticky
  cache hit/miss accounting.
- `chaos`: 3 rounds by default (+ the control experiment).

All pass: `go test ./...` → `ok` for wf, worker, chaos (DB packages serialise
on a Postgres advisory lock so `-p` parallelism cannot interleave truncates).

## 4. Caveats (what differs from the bullet / what was not measured)

- "On a laptop" = this Mac with a local Homebrew Postgres over a Unix socket;
  numbers on Linux with a networked Postgres will be lower per transaction and
  higher in aggregate with more cores.
- Throughput is measured with the starter in the same process; the client is
  not the bottleneck (8 starter goroutines, ~10k inserts/s headroom).
- Exactly-once holds for effects committed through the activity's
  transaction (the `effects` table here, or any SQL in the same DB). External
  calls remain at-least-once with the idempotency key available to pass on.
- "Zero duplicate effects" is asserted on the effect recorder; the suite also
  checks completeness (no missing effect) and terminal statuses, but it does
  not model Postgres itself failing.
- Worker clock skew is proven harmless because the engine never uses worker
  time for scheduling (all comparisons in SQL `now()`); the skewed workers in
  the suite exercise poll pacing and stamp skewed times into effect payloads.
- The "duplicate deliveries suppressed" counter in `chaos.json` only counts
  the in-process workers (subprocess metrics are not collected), so it
  understates how many duplicates the engine actually rejected.
- Not implemented: LISTEN/NOTIFY wake-ups, child workflows, cancellation,
  continue-as-new, heartbeats, history archival.
