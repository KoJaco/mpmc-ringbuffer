package ringbuffer

import (
	"sync"
	"sync/atomic"
	"time"
)

// PressureState describes advisory queue pressure.
type PressureState int32

const (
	PressureNormal PressureState = iota
	PressureWarning
	PressureThrottle
)

// QueueStats is the minimal interface required by Monitor.
// ApproxLen must be treated as advisory; Monitor does not require a linearizable length.
type QueueStats interface {
	Cap() uint64
	ApproxLen() uint64
}

type paddedAtomicInt32 struct {
	_     [cacheLineSize]byte
	value atomic.Int32
	_     [cacheLineSize]byte
}

// Monitor samples a QueueStats provider and computes advisory pressure state.
// Monitor is intentionally separate from Ring and Uint64Ring, so the core queue ops do not do any telemetry work.
type Monitor struct {
	queue    QueueStats
	interval time.Duration
	state    paddedAtomicInt32
	stop     chan struct{}
	done     chan struct{}

	lifecycleMu sync.Mutex
	started     bool
	closed      bool
}

// NewMonitor constructs an unstarted advisory pressure monitor.
// The caller must call Start to begin sampling and Close when the monitor is no longer needed.
func NewMonitor(queue QueueStats, interval time.Duration) (*Monitor, error) {
	if queue == nil {
		return nil, ErrNilQueue
	}

	if queue.Cap() < 2 {
		return nil, ErrCapacityTooSmall
	}

	if interval <= 0 {
		return nil, ErrInvalidSampleInterval
	}

	m := &Monitor{
		queue:    queue,
		interval: interval,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}

	return m, nil
}

// Start begins sampling the queue.
// A Monitor can be started once and cannot be restarted after Close.
func (m *Monitor) Start() error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	if m.closed {
		return ErrMonitorClosed
	}
	if m.started {
		return ErrMonitorAlreadyStarted
	}

	m.started = true
	go m.run()
	return nil
}

// State returns the latest advisory pressure state.
func (m *Monitor) State() PressureState {
	return PressureState(m.state.value.Load())
}

// Close stops the monitor and waits for its goroutine to exit.
// Close is idempotent and is safe to call before Start.
func (m *Monitor) Close() {
	m.lifecycleMu.Lock()
	if !m.closed {
		m.closed = true
		if m.started {
			close(m.stop)
		}
	}
	started := m.started
	done := m.done
	m.lifecycleMu.Unlock()

	if started {
		<-done
	}
}

func (m *Monitor) run() {
	defer close(m.done)

	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()

	// Establish a baseline so the first sample does not treat existing depth as
	// one interval of growth.
	lastCalculated := int64(m.queue.ApproxLen())
	for {
		select {
		case <-ticker.C:
			currentLen := int64(m.queue.ApproxLen())
			capacity := int64(m.queue.Cap())

			// Depth change over the sample interval.
			velocity := currentLen - lastCalculated
			lastCalculated = currentLen

			projectedDepth := currentLen + velocity

			switch {
			case currentLen > capacity*9/10 || projectedDepth >= capacity:
				m.state.value.Store(int32(PressureThrottle))
			case currentLen > capacity*6/10 || projectedDepth > capacity*8/10:
				m.state.value.Store(int32(PressureWarning))
			default:
				m.state.value.Store(int32(PressureNormal))
			}
		case <-m.stop:
			return

		}
	}
}
