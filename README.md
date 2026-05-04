# Concurrent Counter

Thread-safe response analyser for counting newline-separated unique codes from a hotpath `[]byte` payload.

The package is designed around this constraint: `Analyse(content []byte)` is the hotpath entrypoint, so it must stay fast, concurrency-safe, and allocation-free for already-known codes.

## Architecture Disclaimer

The challenge architecture guide suggests producer-consumer channels between the hotpath and reporting components. This implementation intentionally does not enqueue `[]byte` blobs from `Analyse` because the caller owns the buffer. Sending that buffer to another goroutine safely would require copying the blob, adding allocations to the hotpath.

Instead, `Analyse` parses and updates counters synchronously, while reporting runs asynchronously from snapshots. Channels are used for goroutine lifecycle and ticker cancellation, but not for hotpath ingestion.

## Requirements

- Go `1.25.5` as declared in `go.mod`
- `make` is optional, but provided for convenience
- No third-party runtime dependencies

## Package API

```go
type DataExporter interface {
	Analyse(content []byte)
	GetCurrentCounts() map[string]uint64
	Subscribe(writer io.WriteCloser, interval time.Duration) error
	Shutdown(ctx context.Context) error
}
```

Create an analyser:

```go
exporter := report_analyser.New()
```

## Usage Example

```go
package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/EduardoGrangeiro2002/ConcurrentCounter/report_analyser"
)

type stdoutWriteCloser struct{}

func (stdoutWriteCloser) Write(p []byte) (int, error) {
	return fmt.Print(string(p))
}

func (stdoutWriteCloser) Close() error {
	return nil
}

func main() {
	exporter := report_analyser.New()

	exporter.Analyse([]byte("AU_ieu13\n103956\nghgqb\n10002\na012ne"))
	exporter.Analyse([]byte("AU_ieu13\n103956"))

	counts := exporter.GetCurrentCounts()
	fmt.Println(counts["AU_ieu13"]) // 2

	var writer io.WriteCloser = stdoutWriteCloser{}
	_ = exporter.Subscribe(writer, time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_ = exporter.Shutdown(ctx)
}
```

## Analyse Behavior

`Analyse` accepts one blob of bytes where codes are separated by `'\n'`.

Example input:

```text
AU_ieu13\n103956\nghgqb\n10002\na012ne
```

The analyser counts each code independently:

```text
AU_ieu13 = 1
103956   = 1
ghgqb    = 1
10002    = 1
a012ne   = 1
```

Current validation policy:

- empty input is ignored;
- empty lines are ignored;
- codes longer than `256` bytes are ignored;
- valid codes are treated as opaque bytes;
- codes are not trimmed, normalized, or UTF-8 validated;
- malformed lines are skipped individually, not by rejecting the full blob.

`Analyse` does not return errors because it is intended for hotpath usage.

## Internal Data Structure

The internal counter does not use `map[string]uint64` in the hotpath. Converting `[]byte` to `string` on every code would allocate.

Instead, the package stores counters as:

```go
map[uint64][]entry
```

where the `uint64` key is an FNV-1a hash and each `entry` stores:

```go
type entry struct {
	code  []byte
	count uint64
}
```

The original code bytes are copied only when a new code is first seen. This is required because the caller owns the input `[]byte` and may reuse or mutate it after `Analyse` returns.

Known codes are updated without allocation.

Hash collisions are handled by storing a slice of entries per hash and comparing the original bytes with `bytes.Equal`.

## Concurrency Model

The counter is sharded into `256` shards. Each shard has its own mutex and map.

Shard selection uses a bitmask:

```go
hash & uint64(defaultShardCount-1)
```

This works because `256` is a power of two. It avoids a modulo operation and routes each code to a stable shard.

This reduces lock contention compared with a single global mutex, especially under parallel `Analyse` calls.

## GetCurrentCounts

`GetCurrentCounts` returns a snapshot:

```go
map[string]uint64
```

It does not reset counters.

The returned map is a copy. Mutating it does not change internal state.

This method allocates by design because it creates a public `map[string]uint64` and converts stored byte codes into strings. That cost is kept outside the `Analyse` hotpath.

## Subscribers and Reporting

Subscribers are registered with:

```go
Subscribe(writer io.WriteCloser, interval time.Duration) error
```

Each subscriber gets its own reporting goroutine and ticker. On every tick, the subscriber receives a JSON report followed by a newline:

```json
{"AU_ieu13":2,"103956":2}
```

This is effectively JSON Lines output, which keeps consecutive reports separable.

`Subscribe` returns an error when:

- writer is `nil`;
- interval is `<= 0`;
- the exporter is already shut down.

`Shutdown(ctx)` stops subscriber jobs and closes their writers. It is safe to call more than once.

Shutdown order is deliberate:

```text
cancel subscriber jobs -> wait for jobs to finish -> close writers
```

This prevents closing a writer while its subscriber goroutine may still be using it.

## Backpressure Policy

Backpressure behavior is explicit and intentionally simple:

- `Analyse` never waits on subscribers;
- each subscriber has an isolated goroutine;
- a slow writer blocks only its own subscriber;
- other subscribers continue reporting;
- reports are not queued;
- there is no bounded queue by design, keeping the implementation simple and memory usage predictable;
- writes for the same subscriber are never concurrent;
- if a write takes longer than the configured interval, intermediate ticker signals are not accumulated into a backlog;
- if a writer takes longer than its interval, the next report for that subscriber waits;
- if `Write` returns an error, that subscriber job stops;
- a writer error affects only that subscriber and does not stop other subscribers or `Analyse`;
- failed subscribers remain in the registry until `Shutdown`, where their writers are closed;
- shutdown cancels subscriber jobs before waiting, so idle jobs do not wait for the next tick to stop;
- shutdown waits for subscriber jobs to finish before closing writers;
- a generic `io.Writer` cannot be force-canceled while blocked inside `Write`, so shutdown waits until `Write` returns or until the shutdown context expires.

This keeps memory bounded and avoids unbounded report backlogs.

Different production systems may choose a different policy. Systems that prioritize durability may use retries or bounded queues. Systems that prioritize freshness may drop stale reports. Systems that require guaranteed delivery need stronger persistence and acknowledgement semantics.

If subscribers were highly dynamic or expected to fail frequently, removing failed subscribers from the registry immediately would be a better memory cleanup policy. This implementation keeps that path simple because subscriber registration is expected to be low churn.

A bounded queue was intentionally not implemented for this version. The current package reports snapshots of accumulated counts, so delivering every intermediate report is less important than keeping the hotpath isolated, avoiding unbounded memory growth, and keeping subscriber behavior simple.

## Tests

Run all unit tests:

```bash
go test ./...
```

Run with the race detector:

```bash
go test -race ./...
```

Using `make`:

```bash
make unit
make race
make test
```

The current tests cover:

- basic counting;
- empty input;
- input without trailing newline;
- empty lines;
- oversized codes;
- concurrent `Analyse` from 100 goroutines;
- concurrent `GetCurrentCounts` and `Analyse`;
- snapshot isolation;
- multiple subscriber intervals;
- writer errors;
- slow subscriber isolation;
- invalid subscribe intervals;
- shutdown behavior;
- subscribe after shutdown;
- concurrent subscribe and shutdown.

## Benchmarks

Run benchmarks:

```bash
go test -bench=. -benchmem ./report_analyser
```

Using `make`:

```bash
make bench
```

Run Analyse benchmarks across CPU settings:

```bash
make bench-cpu
```

Or manually:

```bash
go test -bench=BenchmarkAnalyse -benchmem -cpu=1,2,4,8,10 ./report_analyser
```

### Reading Benchmark Output

Example:

```text
BenchmarkAnalyseMultipleCodes-10    20543972    57.99 ns/op    0 B/op    0 allocs/op
```

- `20543972`: number of benchmark iterations selected by Go;
- `57.99 ns/op`: average nanoseconds per operation;
- `0 B/op`: bytes allocated per operation;
- `0 allocs/op`: heap allocations per operation;
- `-10`: benchmark ran with `GOMAXPROCS=10`.

For hotpath code, the most important fields are `ns/op`, `B/op`, and `allocs/op`.

## Example Benchmark Results

Example short run on Apple M4 with `BENCHTIME=100ms`:

```text
BenchmarkAnalyseSingleCode-10             5129894     19.53 ns/op       0 B/op       0 allocs/op
BenchmarkAnalyseMultipleCodes-10          2018995     59.48 ns/op       0 B/op       0 allocs/op
BenchmarkAnalyseParallel-10                615187    211.6 ns/op        0 B/op       0 allocs/op
BenchmarkAnalyse100Goroutines-10           353564    368.4 ns/op        0 B/op       0 allocs/op
BenchmarkAnalyseKnownCodes-10             1927804     62.38 ns/op       0 B/op       0 allocs/op
BenchmarkAnalyseNewCodes-10               1000000    212.5 ns/op      214 B/op       2 allocs/op
BenchmarkGetCurrentCounts-10                84763   1450 ns/op        272 B/op       7 allocs/op
BenchmarkGetCurrentCountsLargeMap-10          156    753183 ns/op  1025121 B/op   10081 allocs/op
BenchmarkReportToSubscriber-10              6264     19397 ns/op    15543 B/op     313 allocs/op
```

Interpretation:

- known-code `Analyse` is zero-allocation;
- new codes allocate because the package must copy the code bytes once to own them safely;
- parallel `Analyse` benefits from sharded counters;
- `GetCurrentCounts` and reporting allocate because they create public snapshots and JSON output;
- reporting costs are outside the hotpath.

## Current Tradeoffs

This implementation prioritizes the hotpath:

- `Analyse` processes the caller's bytes immediately instead of sending them to a worker queue. This avoids retaining caller-owned buffers or copying every blob.
- Counters are sharded to reduce lock contention.
- Known codes avoid allocations.
- New codes allocate once to safely store their bytes.
- Snapshots and JSON reporting allocate outside the hotpath.
- Subscriber backpressure is isolated per subscriber and does not block `Analyse`.

Map pre-sizing is intentionally not exposed in the current constructor. The challenge does not define expected unique-code cardinality, and pre-sizing would be a product-specific decision: useful when the application knows it will ingest a large stable set of unique codes, wasteful when cardinality is small or unknown.

The `map[uint64][]entry` structure can also be reviewed further if production data shows very high unique-code cardinality or unexpected hash-bucket growth. With 64-bit FNV-1a hashes, collisions are expected to be rare, but the slice-per-hash design keeps correctness even when collisions happen.

Reporting buffer pooling is not implemented. Reporting is outside the hotpath, and adding pooling would increase complexity without a clear requirement from the challenge. If reporting volume or JSON allocation becomes a measured bottleneck, it can be revisited independently from `Analyse`.
