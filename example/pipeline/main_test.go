package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/KoJaco/mpmc-ringbuffer"
)

func TestFixedFramePoolExhaustionAndRelease(t *testing.T) {
	pool, err := NewFixedFramePool(2, 16)
	if err != nil {
		t.Fatal(err)
	}

	first, ok := pool.Acquire()
	if !ok {
		t.Fatal("first acquire failed")
	}
	second, ok := pool.Acquire()
	if !ok {
		t.Fatal("second acquire failed")
	}
	if first == second {
		t.Fatalf("expected unique frame IDs, got %d twice", first)
	}
	if _, ok := pool.Acquire(); ok {
		t.Fatal("expected exhausted pool acquisition to fail")
	}

	if err := pool.Release(first); err != nil {
		t.Fatal(err)
	}
	if got, ok := pool.Acquire(); !ok || got != first {
		t.Fatalf("expected released frame %d, got %d ok=%v", first, got, ok)
	}
}

func TestIngestOversizedFrameReturnsLease(t *testing.T) {
	pool := newTestPool(t, 2, 4)
	work := newTestRing(t, 2)
	orchestrator := NewPipelineOrchestrator(pool, work, nil)

	if err := orchestrator.IngestAudioChunk([]byte("too large"), 1); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}

	assertAvailableFrames(t, pool, 2)
}

func TestIngestFullWorkQueueReturnsLease(t *testing.T) {
	pool := newTestPool(t, 4, 16)
	work := newTestRing(t, 2)
	orchestrator := NewPipelineOrchestrator(pool, work, nil)

	if err := orchestrator.IngestAudioChunk([]byte("one"), 1); err != nil {
		t.Fatal(err)
	}
	if err := orchestrator.IngestAudioChunk([]byte("two"), 2); err != nil {
		t.Fatal(err)
	}
	if err := orchestrator.IngestAudioChunk([]byte("three"), 3); !errors.Is(err, ErrWorkQueueFull) {
		t.Fatalf("expected ErrWorkQueueFull, got %v", err)
	}

	// Two frames remain queued for workers and the rejected frame returns to the pool.
	assertAvailableFrames(t, pool, 2)
}

func TestWorkerProcessesSynchronouslyAndReleasesFrame(t *testing.T) {
	pool := newTestPool(t, 2, 16)
	work := newTestRing(t, 2)
	orchestrator := NewPipelineOrchestrator(pool, work, nil)
	want := []byte("audio")

	if err := orchestrator.IngestAudioChunk(want, 42); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	processed := make(chan []byte, 1)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		orchestrator.WorkerExecutionLoop(ctx, func(frame []byte) {
			// Copy inside the callback because the frame lease ends when it returns.
			processed <- append([]byte(nil), frame...)
			cancel()
		})
	}()

	select {
	case got := <-processed:
		if string(got) != string(want) {
			t.Fatalf("expected %q, got %q", want, got)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not process frame")
	}

	select {
	case <-workerDone:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after cancellation")
	}

	assertAvailableFrames(t, pool, 2)
}

func TestWorkerCancellationWithoutWork(t *testing.T) {
	pool := newTestPool(t, 2, 16)
	work := newTestRing(t, 2)
	orchestrator := NewPipelineOrchestrator(pool, work, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		orchestrator.WorkerExecutionLoop(ctx, func([]byte) {
			t.Error("process callback should not run")
		})
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after cancellation")
	}
}

func newTestPool(t *testing.T, count uint32, maxFrameSize int) *FixedFramePool {
	t.Helper()
	pool, err := NewFixedFramePool(count, maxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func newTestRing(t *testing.T, capacity uint64) *ringbuffer.Uint64Ring {
	t.Helper()
	ring, err := ringbuffer.NewUint64Ring(capacity)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

func assertAvailableFrames(t *testing.T, pool *FixedFramePool, want int) {
	t.Helper()
	ids := make(map[FrameID]struct{}, want)
	for range want {
		id, ok := pool.Acquire()
		if !ok {
			t.Fatalf("expected %d available frames, acquired %d", want, len(ids))
		}
		if _, duplicate := ids[id]; duplicate {
			t.Fatalf("frame %d acquired more than once", id)
		}
		ids[id] = struct{}{}
	}
	if _, ok := pool.Acquire(); ok {
		t.Fatalf("expected exactly %d available frames", want)
	}
}
