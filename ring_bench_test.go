package ringbuffer

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkRingSPSC measures single-producer/single-consumer throughput for Ring[uint64].
// One transfer is a successful enqueue followed by a successful dequeue.
func BenchmarkRingSPSC(b *testing.B) {
	q, err := New[uint64](1024)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			for !q.TryEnqueue(uint64(i)) {
				runtime.Gosched()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			for {
				if _, ok := q.TryDequeue(); ok {
					break
				}
				runtime.Gosched()
			}
		}
	}()
	wg.Wait()
}

func BenchmarkUint64RingSPSC(b *testing.B) {
	// Same workload as BenchmarkRingSPSC for the handle-first ring implementation.
	q, err := NewUint64Ring(1024)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			for !q.TryEnqueue(uint64(i)) {
				runtime.Gosched()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			for {
				if _, ok := q.TryDequeue(); ok {
					break
				}
				runtime.Gosched()
			}
		}
	}()
	wg.Wait()
}

func BenchmarkChannelSPSC(b *testing.B) {
	// Buffered-channel baseline with the same capacity as the ring benchmarks.
	ch := make(chan uint64, 1024)

	b.ReportAllocs()
	b.ResetTimer()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			ch <- uint64(i)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < b.N; i++ {
			<-ch
		}
	}()
	wg.Wait()
}

func BenchmarkRingMPMC(b *testing.B) {
	// Four producers and four consumers; producers spin on TryEnqueue when full.
	q, err := New[uint64](1024)
	if err != nil {
		b.Fatal(err)
	}
	benchmarkRingMPMC(b, q)
}

func BenchmarkUint64RingMPMC(b *testing.B) {
	// Same MPMC workload as BenchmarkRingMPMC for Uint64Ring.
	q, err := NewUint64Ring(1024)
	if err != nil {
		b.Fatal(err)
	}
	benchmarkUint64RingMPMC(b, q)
}

func BenchmarkChannelMPMC(b *testing.B) {
	// Buffered-channel MPMC baseline. Producers block in the runtime instead of spinning.
	ch := make(chan uint64, 1024)

	b.ReportAllocs()
	b.ResetTimer()

	const workers = 4
	var next atomic.Uint64
	var consumed atomic.Uint64
	var producerWG sync.WaitGroup
	var consumerWG sync.WaitGroup
	producerWG.Add(workers)
	consumerWG.Add(workers)

	for range workers {
		go func() {
			defer consumerWG.Done()
			for range ch {
				consumed.Add(1)
			}
		}()
	}

	for range workers {
		go func() {
			defer producerWG.Done()
			for {
				value := next.Add(1)
				if value > uint64(b.N) {
					return
				}
				ch <- value
			}
		}()
	}

	producerWG.Wait()
	close(ch)
	consumerWG.Wait()
}

func benchmarkRingMPMC(b *testing.B, q *Ring[uint64]) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()

	const workers = 4
	var next atomic.Uint64
	var consumed atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers * 2)

	// Each producer claims unique work via next; consumers count successful dequeues.
	for range workers {
		go func() {
			defer wg.Done()
			for {
				value := next.Add(1)
				if value > uint64(b.N) {
					return
				}
				for !q.TryEnqueue(value) {
					runtime.Gosched()
				}
			}
		}()
	}

	for range workers {
		go func() {
			defer wg.Done()
			for consumed.Load() < uint64(b.N) {
				if _, ok := q.TryDequeue(); ok {
					consumed.Add(1)
					continue
				}
				runtime.Gosched()
			}
		}()
	}

	wg.Wait()
}

func benchmarkUint64RingMPMC(b *testing.B, q *Uint64Ring) {
	b.Helper()
	// Shared MPMC harness; differs only in queue type.
	b.ReportAllocs()
	b.ResetTimer()

	const workers = 4
	var next atomic.Uint64
	var consumed atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers * 2)

	for range workers {
		go func() {
			defer wg.Done()
			for {
				value := next.Add(1)
				if value > uint64(b.N) {
					return
				}
				for !q.TryEnqueue(value) {
					runtime.Gosched()
				}
			}
		}()
	}

	for range workers {
		go func() {
			defer wg.Done()
			for consumed.Load() < uint64(b.N) {
				if _, ok := q.TryDequeue(); ok {
					consumed.Add(1)
					continue
				}
				runtime.Gosched()
			}
		}()
	}

	wg.Wait()
}
