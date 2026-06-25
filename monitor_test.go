package ringbuffer

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeQueueStats struct {
	capacity uint64
	length   atomic.Uint64
}

// fakeQueueStats drives Monitor tests without a real queue. Length is set
// directly so pressure transitions can be exercised deterministically.
func (f *fakeQueueStats) Cap() uint64       { return f.capacity }
func (f *fakeQueueStats) ApproxLen() uint64 { return f.length.Load() }

func TestMonitorRejectsInvalidConfig(t *testing.T) {
	// Constructor must reject nil queues, undersized capacities, and invalid intervals.
	if _, err := NewMonitor(nil, time.Millisecond); err != ErrNilQueue {
		t.Fatalf("expected ErrNilQueue, got %v", err)
	}
	if _, err := NewMonitor(&fakeQueueStats{capacity: 1}, time.Millisecond); err != ErrCapacityTooSmall {
		t.Fatalf("expected ErrCapacityTooSmall, got %v", err)
	}
	if _, err := NewMonitor(&fakeQueueStats{capacity: 4}, 0); err != ErrInvalidSampleInterval {
		t.Fatalf("expected ErrInvalidSampleInterval, got %v", err)
	}
}

func TestMonitorLifecycle(t *testing.T) {
	// Start/Close are single-shot; Close must be safe to call concurrently and
	// before Start.
	t.Run("explicit_start_and_double_start", func(t *testing.T) {
		m := newTestMonitor(t)
		if err := m.Start(); err != nil {
			t.Fatal(err)
		}
		if err := m.Start(); err != ErrMonitorAlreadyStarted {
			t.Fatalf("expected ErrMonitorAlreadyStarted, got %v", err)
		}
		m.Close()
		m.Close()
	})

	t.Run("close_before_start", func(t *testing.T) {
		m := newTestMonitor(t)
		m.Close()
		m.Close()
		if err := m.Start(); err != ErrMonitorClosed {
			t.Fatalf("expected ErrMonitorClosed, got %v", err)
		}
	})

	t.Run("start_after_close", func(t *testing.T) {
		m := newTestMonitor(t)
		if err := m.Start(); err != nil {
			t.Fatal(err)
		}
		m.Close()
		if err := m.Start(); err != ErrMonitorClosed {
			t.Fatalf("expected ErrMonitorClosed, got %v", err)
		}
	})

	t.Run("concurrent_close", func(t *testing.T) {
		m := newTestMonitor(t)
		if err := m.Start(); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		wg.Add(8)
		for range 8 {
			go func() {
				defer wg.Done()
				m.Close()
			}()
		}
		wg.Wait()
	})
}

func TestMonitorPressureTransitions(t *testing.T) {
	// Depth thresholds are 60%/90% for warning/throttle; velocity projection can
	// escalate state on the sample after a depth jump.
	queue := &fakeQueueStats{capacity: 16}
	m, err := NewMonitor(queue, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	awaitPressureState(t, m, PressureNormal)
	// Ten is above the warning depth threshold but below throttle, independent
	// of the velocity projection used on the first observed transition.
	queue.length.Store(10)
	awaitPressureState(t, m, PressureWarning)
	queue.length.Store(15)
	awaitPressureState(t, m, PressureThrottle)
	queue.length.Store(0)
	awaitPressureState(t, m, PressureNormal)
}

func newTestMonitor(t *testing.T) *Monitor {
	t.Helper()
	// Small capacity and a fast interval keep lifecycle tests responsive.
	m, err := NewMonitor(&fakeQueueStats{capacity: 4}, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func awaitPressureState(t *testing.T, m *Monitor, want PressureState) {
	t.Helper()
	// Sampling is asynchronous; poll until the monitor observes the fake depth change.
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if m.State() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("expected pressure state %v, got %v", want, m.State())
}
