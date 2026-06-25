# mpmc-ringbuffer

`ringbuffer` provides bounded atomic Multi-Producer Multi-Consumer queues for
high-throughput Go workloads.

- `Uint64Ring` passes IDs, indexes, offsets, and externally managed handles
  without storing payload pointers in the queue.
- `Ring[T]` stores ordinary Go values and clears dequeued slots to avoid
  retaining references.
- `Monitor` optionally samples advisory queue pressure without adding telemetry
  work to enqueue and dequeue operations.

## Requirements

- Go 1.22 or newer.

## Install

```sh
go get github.com/KoJaco/mpmc-ringbuffer@v0.1.0
```

```go
import "github.com/KoJaco/mpmc-ringbuffer"
```

## Capacity

Constructors require a capacity of at least 2. Requested capacities are rounded up to the nearest power of two, and the normalized value is available through `Cap`.  

Constructors return `ErrCapacityTooLarge` when the requested capacity exceeds
the queue protocol limit or the normalized slot count cannot fit in a Go slice for that ring type. They do not attempt to predict whether the machine has enough physical memory for a large but otherwise valid allocation.

## Progress guarantee

The queues use per-slot sequence numbers and atomic cursor advancement. Queue
operations do not use mutexes or condition variables.

They are **not wait-free or formally lock-free**. Operations may retry
indefinitely under contention. A goroutine preempted after reserving a cursor
position but before publishing its slot can cause head-of-line blocking until
that goroutine resumes.

Applications must treat `TryEnqueue` failure as an overload signal and choose an appropriate retry, backoff, blocking, or rejection policy.

## Usage

```go
queue, err := ringbuffer.NewUint64Ring(1024)
if err != nil {
	return err
}

if !queue.TryEnqueue(handle) {
	return ErrOverloaded
}

handle, ok := queue.TryDequeue()
```

`Monitor` has an explicit lifecycle:

```go
monitor, err := ringbuffer.NewMonitor(queue, 100*time.Millisecond)
if err != nil {
	return err
}
if err := monitor.Start(); err != nil {
	return err
}
defer monitor.Close()
```

`ApproxLen` and `Monitor.State` are advisory signals, not correctness
conditions.

## Testing and benchmarks

```sh
go test ./...
go test -race ./...
go test -coverprofile=/tmp/mpmc-ringbuffer.cover ./...
go test -run TestQueueConcurrentPatterns -count=100
go test -bench=. -benchmem
```

Benchmarks are useful for comparing workload-specific costs, but they are not
evidence of concurrency correctness or progress guarantees.

### Reference benchmark

Recorded on Linux/amd64 using an AMD Ryzen 9 5950X 16-Core Processor and
Go 1.22.2. A transfer is one successful enqueue followed by one successful
dequeue.

#### Single run

```sh
go test -bench=. -benchmem
```

| Benchmark | Time | Approximate throughput | Allocations |
| --- | ---: | ---: | ---: |
| `Ring[uint64]` SPSC | 5.611 ns/transfer | 178.2M transfers/sec | 0 |
| `Uint64Ring` SPSC | 5.718 ns/transfer | 174.9M transfers/sec | 0 |
| Buffered channel SPSC | 22.03 ns/transfer | 45.4M transfers/sec | 0 |
| `Ring[uint64]` MPMC | 147.5 ns/transfer | 6.8M transfers/sec | 0 |
| `Uint64Ring` MPMC | 125.6 ns/transfer | 8.0M transfers/sec | 0 |
| Buffered channel MPMC | 73.18 ns/transfer | 13.7M transfers/sec | 0 |

#### 10-run median (`benchstat`)

```sh
go install golang.org/x/perf/cmd/benchstat@latest
go test -run='^$' -bench=. -benchmem -count=10 > benchmark.txt
benchstat benchmark.txt
```

| Benchmark | Time (median) | Spread | Approximate throughput | Allocations |
| --- | ---: | ---: | ---: | ---: |
| `Ring[uint64]` SPSC | 5.770 ns/transfer | ± 1% | 173.3M transfers/sec | 0 |
| `Uint64Ring` SPSC | 5.687 ns/transfer | ± 1% | 175.8M transfers/sec | 0 |
| Buffered channel SPSC | 22.16 ns/transfer | ± 1% | 45.1M transfers/sec | 0 |
| `Ring[uint64]` MPMC | 151.9 ns/transfer | ± 12% | 6.6M transfers/sec | 0 |
| `Uint64Ring` MPMC | 144.4 ns/transfer | ± 5% | 6.9M transfers/sec | 0 |
| Buffered channel MPMC | 73.77 ns/transfer | ± 4% | 13.6M transfers/sec | 0 |

SPSC results are stable across both samples: both ring variants reach several
times the throughput of the buffered-channel baseline on this machine.

The MPMC benchmarks measure aggregate queue throughput with four producers and
four consumers. The ring benchmarks include contention on benchmark
coordination atomics and calls to `runtime.Gosched` while waiting for progress;
the buffered-channel MPMC benchmark blocks producers and consumers in the
runtime instead. MPMC numbers vary more between runs — compare the single-run
`Uint64Ring` result (125.6 ns) with the 10-run median (144.4 ns ± 5%) — and in
both samples the buffered-channel MPMC baseline outpaced the ring MPMC
benchmarks. These benchmarks do not isolate queue-operation latency or measure
tail latency, fairness, or behavior under goroutine preemption.

Results vary with hardware, Go version, scheduler behavior, queue capacity, and
workload. Prefer `benchstat` over a single run when comparing changes locally.
