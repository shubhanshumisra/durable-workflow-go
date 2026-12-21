# Durable Workflow Engine in Go (Temporal-lite) with Exactly-Once Effects

A small, real workflow engine: workflow code is a deterministic Go function
replayed over an append-only event history in Postgres; activities are
delivered at-least-once but their side effects execute at most once; timers,
signals, retries with exponential backoff, saga compensation, and a worker pool
with a sticky in-memory cache. A chaos suite kills workers mid-activity
(context cancel and `SIGKILL` of worker processes), duplicates / reorders /
delays task deliveries and skews worker clocks, and a side-effect recorder
proves zero duplicate effects.

Measured numbers live in [RESULTS.md](RESULTS.md).

## Resume bullets (measured values filled in)

- Event-sourced workflow state in Postgres, deterministic replay; activities
  with idempotency keys, at-least-once delivery.
- Timers, signals, retries with backoff, saga compensation; worker pools with
  sticky caching; **~1,270 order-saga workflows/s** (3 activities + 4 decisions
  each; ≈3,800 activities/s) and **~2,600 single-activity workflows/s** on a
  laptop with 8 workers; scheduling latency **p50 1.0 ms / p99 4.4 ms** at
  600 sagas/s.
- Chaos suite: workers killed mid-activity, duplicated/reordered deliveries,
  clock skew; **zero duplicate effects over 100 runs** (3,600 workflows,
  9,600 effects, 592 `SIGKILL`ed worker processes + 1,165 in-process kills,
  2,520 duplicate deliveries rejected; `results/chaos.json`).
- Design informed by shipping DLQ + retry policies for 175 RabbitMQ consumers
  at SpeakX.

## Build / run / test in 5 commands

```sh
psql postgres -c 'create database spo26_n12'     # once (Postgres 16, local)
make build && make migrate                       # bin/wf, schema in $WF_DSN (default postgres:///spo26_n12)
make test                                        # go test ./... (unit + integration + 3 chaos rounds)
make chaos                                       # 100-round chaos suite -> results/chaos.json (~10 min)
make bench                                       # 8 workers, 3 runs, median -> results/bench.json
```

CLI:

```sh
bin/wf worker --workers 2                                   # run a worker process
bin/wf start --type order --input '{"orderId":"o1","amount":100}'
bin/wf start --type order --input '{"orderId":"o2","amount":100,"failAt":"ship"}'   # saga rolls back
bin/wf start --type approval --id ap1 --input '{"requestId":"r1","timeout":5000000000}'
bin/wf signal --id ap1 --name decision --payload '{"approved":true,"by":"alice"}'
bin/wf inspect --id ap1                                     # status + full history
```

## Architecture

```
            start/signal (CLI, tests)
                     │
                     ▼
 ┌──────────────── Postgres (single source of truth, single clock) ────────────────┐
 │ workflows        append-only workflow_events (workflow_id, seq)                │
 │ decision_tasks   activity_tasks          timers          idempotency  effects │
 │  (1 per wf,       (SKIP LOCKED lease,     (fire_at on     (wf, act, key) ──┐   │
 │   sticky hint)     attempt, backoff)       DB clock)       PK = claim      │   │
 └────────▲────────────────▲───────────────────▲──────────────────────────────┼───┘
          │ lease          │ lease             │ lease                        │ same tx
   ┌──────┴────────────────┴───────────────────┴──────┐                       │
   │ Worker (N per process)                            │                       │
   │  decision loop ──► sticky cache ──► wf.Replay ────┤ commands/outcome      │
   │  activity loop ──► chaos delivery ──► handler(tx) ┼───────────────────────┘
   │  timer loop                                       │
   └───────────────────────────────────────────────────┘
```

Packages: `wf` (programming model + replayer, no DB), `store` (schema and the
transactions), `worker` (pollers, sticky cache, chaos delivery layer, clock),
`workflows` (order saga, approval flow, ping), `cmd/wf` (CLI + benchmark),
`chaos` (the suite).

## Design notes (why)

**Replay by restart.** A decision re-runs the workflow function from the
beginning over the full history. Each `ExecuteActivity` / `NewTimer` is a
command with a deterministic id (`name-<index>`); commands inside the recorded
history are checked (kind, id, name, semantic JSON input) and a mismatch is
`ErrNonDeterministic`. Commands past the history are new and get persisted.
When `Future.Get` has no result yet the function is unwound with a panic that
`Replay` recovers; nothing else is interrupted. This is the Azure Durable
Functions / Restate model; it avoids a coroutine scheduler (what Temporal's Go
SDK does) and keeps `Replay` a pure function you can unit-test with no DB.

**Non-determinism parks, it does not fail.** A non-deterministic replay
records the reason on the workflow (`last_error`) and backs the decision off;
after a code fix the workflow resumes. Failing it would turn a deploy bug into
lost business state.

**Deterministic time.** `ctx.Now()` is the DB timestamp of the latest history
event the replay has consumed; `AwaitAny(timer, signal)` picks whichever
completion has the lower history `seq`. No worker clock is ever read inside
workflow code.

**Exactly-once effects = one transaction.** An activity delivery runs

```
BEGIN
  INSERT idempotency(workflow_id, activity_id, idem_key) ON CONFLICT DO NOTHING
      -- 0 rows: a previous delivery already finished -> ROLLBACK, report "already done"
  run handler(tx)                 -- effects go through tx (effects table, or any SQL)
  lock workflow row, append ActivityCompleted, upsert decision_task, DELETE activity_task
COMMIT
```

A worker killed anywhere before COMMIT leaves no trace; its lease expires and
the task is re-delivered. Two concurrent deliveries of the same task both try
the claim; the second blocks on the primary key until the first commits and
then sees the conflict. The idempotency key is attempt-independent (default:
the deterministic activity id; the saga uses `charge:<orderId>` etc.), so it
also survives retries. The claim is taken *before* the workflow row lock
everywhere (consistent lock order, no deadlocks), and handlers never run under
the workflow lock.

**Honest limits of exactly-once.** The guarantee covers effects that commit
through the activity's transaction. For an external API the same table gives
you the key to pass as the provider's idempotency key; the call itself is
at-least-once.

**Retries with backoff.** Attempt counts live on the task row; a failed attempt
sets `available_at = now() + backoff(attempt)` (exponential, capped). Retries
exhausted or `wf.NonRetryable` → the terminal failure also goes through the
idempotency claim (outcome=failed), so there is exactly one terminal outcome
per activity, then `ActivityFailed` wakes the workflow (saga compensation).

**Saga.** `wf.NewSaga` collects compensations as steps succeed; `Compensate`
runs them in reverse order as ordinary durable activities, so a crash halfway
through rolling back resumes from history.

**Timers / leases / backoff on the database clock.** Every scheduling
comparison is `<= now()` in SQL and durations are sent as integer
milliseconds, never as timestamps. The worker's `Clock` is only used for
local poll pacing and for data an activity chooses to stamp; the chaos suite
runs workers at +1h / −1h / +30s skew and a test proves a +1h worker does not
fire a 400 ms timer early.

**Sticky cache.** Each worker keeps an LRU of workflow id → in-memory history.
On a hit it fetches only `seq > cached` (histories are append-only, so a cached
prefix is never wrong). The deciding worker is written to `workflows.sticky_worker`
and the next decision task for that workflow is reserved for it for 500 ms
(`sticky_until`) before anyone can take it, which is how the 8-worker benchmark
reaches the ideal 75 % hit rate for a 4-decision saga (the first decision is
always a miss). A dead sticky worker costs at most 500 ms; a miss is a full
replay from Postgres.

**Stale decisions are harmless.** `CommitDecision` locks the workflow row,
re-reads `max(seq)` and discards the decision if the history grew while it was
computed (`ErrStaleHistory` → replay again). Decision tasks are one row per
workflow (`UNIQUE`), so wake-ups coalesce; activity tasks are
`UNIQUE (workflow_id, activity_id)`, so a repeated decision never
double-schedules.

**Chaos delivery layer** (`worker.ChaosConfig`) sits between the SKIP LOCKED
lease and the executor: it hands the same leased task to two goroutines
(duplicate), re-executes it after it finished (stale redelivery), holds it
longer than its lease (so another worker takes it too), and shuffles leased
batches (reorder). The `effects` table deliberately has **no** unique
constraint on `effect_key`; the suite counts rows per key. A control run with
`Store.UnsafeNoIdempotency = true` and the same chaos produces 14–22 duplicate
effects per round, which shows the engine, not the schema, is what prevents
them.

## Limits / not done

- Single Postgres, polling with jittered backoff (no LISTEN/NOTIFY), no
  partitioning or history archival; fine for thousands of workflows/s on one
  box, not a multi-region design.
- No child workflows, cancellation scopes, continue-as-new, versioning
  markers or activity heartbeats.
- Workflow code must be single-goroutine (fan-out is scheduling several
  activities before calling `Get`).
- Parallel activities of one workflow serialise briefly on the workflow row
  lock when they append their completion events (the handler itself does not
  hold the lock).
