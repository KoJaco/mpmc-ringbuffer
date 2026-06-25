package ringbuffer

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueConcurrentPatterns(t *testing.T) {
	// Stress test under MPMC contention. Each producer emits a disjoint ID range so
	// duplicates, drops, and out-of-range values are detectable after the run.
	patterns := []struct {
		name      string
		producers int
		consumers int
		capacity  uint64
		itemsEach int
	}{
		{name: "one_producer_many_consumers", producers: 1, consumers: 4, capacity: 64, itemsEach: 20_000},
		{name: "many_producers_one_consumer", producers: 4, consumers: 1, capacity: 64, itemsEach: 20_000},
		{name: "many_producers_many_consumers", producers: 4, consumers: 4, capacity: 64, itemsEach: 20_000},
		// Capacity 2 maximizes slot reuse and CAS contention per transfer.
		{name: "minimum_capacity_contention", producers: 4, consumers: 4, capacity: 2, itemsEach: 5_000},
	}

	procs := []int{1, 2, runtime.NumCPU()}
	for _, factory := range queueFactories {
		for _, pattern := range patterns {
			for _, p := range procs {
				// Vary scheduler parallelism to surface preemption-related stalls.
				name := fmt.Sprintf("%s/%s/GOMAXPROCS_%d", factory.name, pattern.name, p)
				t.Run(name, func(t *testing.T) {
					defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(p))
					runConcurrentQueueTest(t, factory.new(t, pattern.capacity), pattern.producers, pattern.consumers, pattern.itemsEach)
				})
			}
		}
	}
}

func runConcurrentQueueTest(t *testing.T, q testQueue, producerCount, consumerCount, itemsEach int) {
	t.Helper()

	// End-to-end MPMC delivery check: every ID is produced once, consumed once, and
	// ApproxLen never reports an impossible depth.
	expected := uint64(producerCount * itemsEach)
	// seen[value] flips from 0 to 1 on first delivery; a failed CAS means duplicate.
	seen := make([]atomic.Uint32, expected+1)
	var produced atomic.Uint64
	var consumed atomic.Uint64
	var duplicates atomic.Uint64
	var unexpected atomic.Uint64
	var invalidLen atomic.Bool

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var producers sync.WaitGroup
	producers.Add(producerCount)
	for producerID := 0; producerID < producerCount; producerID++ {
		go func(id int) {
			defer producers.Done()
			// Disjoint ranges keep producer IDs unique across the whole run.
			start := uint64(id*itemsEach + 1)
			for offset := 0; offset < itemsEach; offset++ {
				value := start + uint64(offset)
				for !q.TryEnqueue(value) {
					select {
					case <-ctx.Done():
						return
					default:
						// Spin with Gosched; producers must eventually succeed in this test.
						runtime.Gosched()
					}
				}
				produced.Add(1)
			}
		}(producerID)
	}

	var consumers sync.WaitGroup
	consumers.Add(consumerCount)
	for range consumerCount {
		go func() {
			defer consumers.Done()
			// Multiple consumers share one consumed counter; each item is counted once.
			for consumed.Load() < expected {
				value, ok := q.TryDequeue()
				if !ok {
					select {
					case <-ctx.Done():
						return
					default:
						runtime.Gosched()
						continue
					}
				}

				if value == 0 || value > expected {
					// IDs start at 1; zero means a spurious empty dequeue or corruption.
					unexpected.Add(1)
				} else if !seen[value].CompareAndSwap(0, 1) {
					duplicates.Add(1)
				}
				consumed.Add(1)
			}
		}()
	}

	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		// ApproxLen is advisory, but it must never exceed capacity.
		for {
			if q.ApproxLen() > q.Cap() {
				invalidLen.Store(true)
			}
			select {
			case <-ctx.Done():
				return
			default:
				runtime.Gosched()
			}
		}
	}()

	producersDone := make(chan struct{})
	go func() {
		producers.Wait()
		close(producersDone)
	}()
	consumersDone := make(chan struct{})
	go func() {
		consumers.Wait()
		close(consumersDone)
	}()

	select {
	case <-consumersDone:
		// All items delivered; stop producers and the ApproxLen sampler.
		cancel()
	case <-ctx.Done():
		// Timed out before consumers finished.
	}
	// Wait for every goroutine to exit before checking final counters.
	<-producersDone
	<-consumersDone
	<-samplerDone

	var unique uint64
	for i := uint64(1); i <= expected; i++ {
		if seen[i].Load() == 1 {
			unique++
		}
	}

	// Fail on timeout, count mismatch, duplicate delivery, or invalid ApproxLen.
	if err := ctx.Err(); err == context.DeadlineExceeded || produced.Load() != expected || consumed.Load() != expected ||
		unique != expected || duplicates.Load() != 0 || unexpected.Load() != 0 || invalidLen.Load() {
		t.Fatalf(
			"concurrent queue failure: deadline=%v produced=%d consumed=%d unique=%d duplicates=%d unexpected=%d invalid_len=%v expected=%d",
			err == context.DeadlineExceeded,
			produced.Load(),
			consumed.Load(),
			unique,
			duplicates.Load(),
			unexpected.Load(),
			invalidLen.Load(),
			expected,
		)
	}
}

// TestQueueHeadOfLineBlocking verifies that a stalled slot publication surfaces as a
// prompt false dequeue, not a hang. This models a producer preempted after advancing
// the write cursor but before publishing the reserved slot.
func TestQueueHeadOfLineBlocking(t *testing.T) {
	t.Run("generic", func(t *testing.T) {
		q, err := New[uint64](4)
		if err != nil {
			t.Fatal(err)
		}
		assertHeadOfLineBlocking(
			t,
			q,
			func() { q.write.value.Store(2) },
			func() {
				q.slots[1].item = 200
				q.slots[1].sequence.Store(2)
			},
		)
	})

	t.Run("uint64", func(t *testing.T) {
		q, err := NewUint64Ring(4)
		if err != nil {
			t.Fatal(err)
		}
		assertHeadOfLineBlocking(
			t,
			q,
			func() { q.write.value.Store(2) },
			func() {
				q.slots[1].value = 200
				q.slots[1].sequence.Store(2)
			},
		)
	})
}

func assertHeadOfLineBlocking(
	t *testing.T,
	q testQueue,
	stall func(),
	resume func(),
) {
	t.Helper()

	if !q.TryEnqueue(100) {
		t.Fatal("setup enqueue failed")
	}

	// Advance write as if CAS succeeded but the producer was preempted before
	// publishing slot 1. Slot 1 still holds its initial sequence.
	stall()

	got, ok := q.TryDequeue()
	if !ok || got != 100 {
		t.Fatalf("expected first dequeue 100, got %d ok=%v", got, ok)
	}

	// read is now 1 and slot 1 is unpublished, so the queue appears empty/blocked.
	result := make(chan struct {
		value uint64
		ok    bool
	}, 1)
	go func() {
		value, ok := q.TryDequeue()
		result <- struct {
			value uint64
			ok    bool
		}{value, ok}
	}()

	select {
	case got := <-result:
		if got.ok {
			t.Fatalf("expected blocked dequeue to return false, got %d", got.value)
		}
	case <-time.After(50 * time.Millisecond):
		t.Fatal("TryDequeue hung while slot publication was stalled")
	}

	// Complete the stalled publication and verify the consumer can proceed.
	resume()

	got, ok = q.TryDequeue()
	if !ok || got != 200 {
		t.Fatalf("expected resumed dequeue 200, got %d ok=%v", got, ok)
	}
}
