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

# Throughput + scheduling-latency benchmark, 3 runs, writes results/bench.json
bench: migrate
	./bin/wf bench --workers 8 --n $${BENCH_N:-3000} --runs 3
