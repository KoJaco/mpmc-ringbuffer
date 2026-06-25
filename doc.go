package ringbuffer

// Package ringbuffer provides bounded, atomic Multi-Producer Multi-Consumer
// (MPMC) ring buffers for high-throughput Go workloads.
//
// The package is designed for systems that need explicit overload behavior,
// predictable bounded capacity, low allocation pressure, and clear ownership
// transfer between producers and consumers.
//
// The primary design story is handle-first:
//
//	Use Uint64Ring to pass IDs, indexes, offsets, or externally managed handles.
//	Keep large or pointer-heavy payloads outside the queue in fixed pools,
//	slabs, arenas, object stores, or application-managed memory.
//
// For ergonomic general-purpose use, Ring[T] provides the same bounded queue
// protocol for ordinary Go values.
//
// Core Design Principle:
//
//	The ring buffer transfers ownership. Payload allocation, pooling,
//	pressure policy, and downstream scaling are application-level concerns.
//
// Core Technical Characteristics:
//
//   - Atomic MPMC Bounded Queue:
//     The queue uses per-slot sequence numbers and atomic cursor advancement.
//     Operations do not use mutexes or condition variables, but may retry
//     indefinitely under contention. A goroutine preempted after reserving a
//     position but before publishing its slot can cause head-of-line blocking.
//     The queues are therefore neither wait-free nor formally lock-free.
//     Applications should pair operations with explicit backoff,
//     admission-control, or blocking strategies when appropriate.
//
//   - Handle-First Low-GC Mode:
//     Uint64Ring stores scalar handles instead of payload objects. This keeps
//     per-slot payload pointers out of the queue and minimizes GC scan work for
//     the backing array. It is intended for allocation-conscious systems such as
//     audio/video pipelines, telemetry ingestion, packet staging, and worker
//     handoff.
//
//   - Ergonomic Generic Mode:
//     Ring[T] stores Go values directly. It is simpler to use and suitable for
//     general-purpose workloads. If T contains pointers, the backing array
//     participates in GC scanning. Dequeued items are cleared to avoid retaining
//     references longer than necessary.
//
//   - Optimization vs. Guarantee:
//     Hot counters are padded to reduce false sharing on common 64-byte
//     cache-line architectures. Correctness does not depend on cache-line size.
//
//   - Advisory Monitoring:
//     Optional telemetry utilities can sample queue depth and pressure without
//     adding work to enqueue/dequeue operations. The monitor is advisory and is
//     not a replacement for handling TryEnqueue failures.
//
// This package is not intended to replace channels generally. Channels remain
// the idiomatic choice for most goroutine coordination. ringbuffer is intended
// for bounded high-throughput paths where explicit full/empty behavior,
// low-GC ownership transfer, and operational clarity matter.
//
// Benchmark results are workload-specific and do not establish concurrency
// correctness or progress guarantees. The package README documents the
// included benchmark methodology, reference results, and limitations.
