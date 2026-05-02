GO ?= go
PKGS ?= ./...
BENCH_PKG ?= ./report_analyser
BENCHTIME ?= 1s

.PHONY: test unit race bench

test: unit race bench

unit:
	$(GO) test $(PKGS)

race:
	$(GO) test -race $(PKGS)

bench:
	$(GO) test -bench=. -benchmem -benchtime=$(BENCHTIME) $(BENCH_PKG)
