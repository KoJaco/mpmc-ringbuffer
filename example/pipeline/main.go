package pipeline

import (
	"context"
	"errors"
	"runtime"

	"github.com/KoJaco/mpmc-ringbuffer"
)

type FrameID uint32

var (
	ErrPoolFull      = errors.New("frame pool free queue is full; possible double release")
	ErrFrameTooLarge = errors.New("audio frame exceeds fixed frame capacity")
	ErrWorkQueueFull = errors.New("work queue is full")
	ErrPoolExhausted = errors.New("frame pool exhausted")
)

// AudioFrame is a fixed-capacity audio frame.
// Data owns the max frame storage. Len tracks how many bytes are populated for the current chunk.
type AudioFrame struct {
	Data      []byte
	Len       int
	Timestamp int64
	Flags     uint32
}

// FixedFramePool is a bounded slab-style pool for AudioFrame values.
// The freeQueue contains frame IDs available for acquisition.
type FixedFramePool struct {
	frames    []AudioFrame
	freeQueue *ringbuffer.Uint64Ring
}

func NewFixedFramePool(count uint32, maxFrameSize int) (*FixedFramePool, error) {
	fq, err := ringbuffer.NewUint64Ring(uint64(count))

	if err != nil {
		return nil, err
	}

	frames := make([]AudioFrame, count)

	for i := uint32(0); i < count; i++ {
		frames[i].Data = make([]byte, maxFrameSize)

		if !fq.TryEnqueue(uint64(i)) {
			return nil, ErrPoolFull
		}
	}

	return &FixedFramePool{
		frames:    frames,
		freeQueue: fq,
	}, nil
}

// Acquire attempts to claim a frame ID from the free list.
func (p *FixedFramePool) Acquire() (FrameID, bool) {
	id, ok := p.freeQueue.TryDequeue()
	return FrameID(id), ok
}

// Release returns a frame ID to the free list.
func (p *FixedFramePool) Release(id FrameID) error {
	if !p.freeQueue.TryEnqueue(uint64(id)) {
		return ErrPoolFull
	}

	return nil
}

// Get returns a frame reference.
// Invalid IDs trigger a standard slice bounds panic. In this architecture, invalid IDs indicate a broken ownership invariant.
func (p *FixedFramePool) Get(id FrameID) *AudioFrame {
	return &p.frames[id]
}

// PipelineOrchestrator demonstrates handle-based ownership transfer.
// The pool controls bounded memory, the work ring controls backpressure, and
// Monitor is advisory only.
type PipelineOrchestrator struct {
	pool     *FixedFramePool
	workRing *ringbuffer.Uint64Ring
	monitor  *ringbuffer.Monitor
}

func NewPipelineOrchestrator(pool *FixedFramePool, workRing *ringbuffer.Uint64Ring, monitor *ringbuffer.Monitor) *PipelineOrchestrator {
	return &PipelineOrchestrator{
		pool:     pool,
		workRing: workRing,
		monitor:  monitor,
	}
}

// IngestAudioChunk copies rawAudio into a fixed frame and transfers ownership to the worker queue.
// Rejects oversized chunks rather than silently truncating them. Production systems may choose to split, resample, or reject according to policy.
func (po *PipelineOrchestrator) IngestAudioChunk(rawAudio []byte, timestamp int64) error {

	if po.monitor != nil && po.monitor.State() == ringbuffer.PressureThrottle {
		// Applications may slow capture, batch work, reject optional input, or notify an upstream transport.
	}

	id, ok := po.pool.Acquire()
	if !ok {
		return ErrPoolExhausted
	}

	frame := po.pool.Get(id)

	if len(rawAudio) > len(frame.Data) {
		if err := po.pool.Release(id); err != nil {
			panic(err)
		}
		return ErrFrameTooLarge
	}

	frame.Timestamp = timestamp
	frame.Flags = 0

	n := copy(frame.Data, rawAudio)
	frame.Len = n

	if !po.workRing.TryEnqueue(uint64(id)) {
		if err := po.pool.Release(id); err != nil {
			panic(err)
		}
		return ErrWorkQueueFull
	}
	return nil
}

// WorkerExecutionLoop drains frame IDs, processes populated bytes, and releases frames back into the pool.
func (po *PipelineOrchestrator) WorkerExecutionLoop(ctx context.Context, processFunc func([]byte)) {

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		rawId, ok := po.workRing.TryDequeue()
		if !ok {
			// Backoff is application-specific: Gosched, short sleep, exponential
			// backoff, or external wake-up signalling.
			runtime.Gosched()
			continue
		}

		id := FrameID(rawId)
		frame := po.pool.Get(id)

		// processFunc must not retain the frame slice after returning. The frame
		// lease ends when this synchronous callback returns.
		processFunc(frame.Data[:frame.Len])

		// Clear logical length before release. Byte backing store remains allocated and will be overwritten by next acquisition.
		frame.Len = 0
		frame.Timestamp = 0
		frame.Flags = 0

		if err := po.pool.Release(id); err != nil {
			panic(err)
		}
	}
}
