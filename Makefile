GO ?= go
PKGS ?= ./...
BENCH_PKG ?= ./report_analyser
BENCHTIME ?= 1s
BENCH_CPUS ?= 1,2,4,8,10

.PHONY: test unit race bench bench-cpu

test: unit race bench

unit:
	$(GO) test $(PKGS)

race:
	$(GO) test -race $(PKGS)

bench:
	$(GO) test -bench=. -benchmem -benchtime=$(BENCHTIME) $(BENCH_PKG)

bench-cpu:
	$(GO) test -bench=BenchmarkAnalyse -benchmem -benchtime=$(BENCHTIME) -cpu=$(BENCH_CPUS) $(BENCH_PKG)
