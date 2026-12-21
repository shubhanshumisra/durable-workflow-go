export GOTOOLCHAIN ?= local
export WF_DSN ?= postgres:///spo26_n12

.PHONY: build test chaos bench migrate

build:
	go build -o bin/wf ./cmd/wf

migrate: build
	./bin/wf migrate

test: migrate
	go test ./...

# Full chaos suite: CHAOS_ROUNDS rounds (default 100), writes results/chaos.json
chaos: migrate
	CHAOS_ROUNDS=$${CHAOS_ROUNDS:-100} go test ./chaos -run 'TestChaos$$' -v -count=1 -timeout 60m

# Throughput + scheduling-latency benchmarks, 3 runs each, median reported; writes results/bench_*.json
bench: migrate
	./bin/wf bench --workers 8 --n 3000 --runs 3 --workflow order --out results/bench_order.json
	./bin/wf bench --workers 8 --n 3000 --runs 3 --workflow order --rate 600 --out results/bench_order_rate600.json
	./bin/wf bench --workers 8 --n 5000 --runs 3 --workflow ping --out results/bench_ping.json
