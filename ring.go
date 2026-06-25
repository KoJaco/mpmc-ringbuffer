package ringbuffer

import (
	"sync/atomic"
	"unsafe"
)

const (
	cacheLineSize = 64

	// maxCapacity is intentionally conservative so signed sequence differences stay well inside int64 range.
	maxCapacity = uint64(1 << 62)
)

// paddedAtomicUint64 isolates hot counters from adjacent fields to reduce false sharing on common cache-line architectures. Correctness does not depend on the configured cache-line size.
type paddedAtomicUint64 struct {
	_     [cacheLineSize]byte
	value atomic.Uint64
	_     [cacheLineSize]byte
}

// slot stores a payload and its sequence number. sequence is the synchronization variable. item may only be read or written by the goroutine that successfully claimed the corresponding cursor position.
type slot[T any] struct {
	sequence atomic.Uint64
	item     T
}

// Ring is a bounded Multi-Producer Multi-Consumer (MPMC) atomic ring buffer for generic payloads.
// Operations do not use mutexes or condition variables, but they may retry indefinitely under contention. A goroutine preempted after reserving a position but before publishing its slot can cause head-of-line blocking. Ring is therefore neither wait-free nor formally lock-free.
type Ring[T any] struct {
	capacity uint64
	mask     uint64
	slots    []slot[T]

	write paddedAtomicUint64
	read  paddedAtomicUint64
}

// New creates a bounded MPMC ring buffer.
// Capacity is rounded up to the nearest power of two and can be inspected with Cap.
func New[T any](capacity uint64) (*Ring[T], error) {
	capacity, err := normalizeCapacity(capacity)
	if err != nil {
		return nil, err
	}

	if err := validateSlotCapacity(capacity, unsafe.Sizeof(slot[T]{})); err != nil {
		return nil, err
	}

	slots := make([]slot[T], capacity)
	for i := uint64(0); i < capacity; i++ {
		slots[i].sequence.Store(i)
	}

	return &Ring[T]{
		capacity: capacity,
		mask:     capacity - 1,
		slots:    slots,
	}, nil
}

// TryEnqueue attempts to enqueue an item and returns false when the ring appears full.
// It does not use a mutex or condition variable, but may retry indefinitely under contention.
func (r *Ring[T]) TryEnqueue(item T) bool {
	for {
		currentWrite := r.write.value.Load()
		index := currentWrite & r.mask
		currentSlot := &r.slots[index]
		currentSequence := currentSlot.sequence.Load()

		diff := int64(currentSequence - currentWrite)

		if diff == 0 {
			if r.write.value.CompareAndSwap(currentWrite, currentWrite+1) {
				currentSlot.item = item
				currentSlot.sequence.Store(currentWrite + 1)
				return true
			}
		} else if diff < 0 {
			return false
		}

		// diff > 0: another producer advanced the slot or publication is still in
		// progress. Retry.
	}
}

// TryDequeue attempts to dequeue an item and returns false when the ring appears empty.
// It does not use a mutex or condition variable, but may retry indefinitely under contention.
// Dequeued slots are cleared immediately so Ring[T] does not retain references longer than necessary.
func (r *Ring[T]) TryDequeue() (T, bool) {

	var zero T

	for {
		currentRead := r.read.value.Load()
		index := currentRead & r.mask
		currentSlot := &r.slots[index]
		currentSequence := currentSlot.sequence.Load()

		target := currentRead + 1
		diff := int64(currentSequence - target)

		if diff == 0 {
			if r.read.value.CompareAndSwap(currentRead, currentRead+1) {
				item := currentSlot.item
				currentSlot.item = zero // explicitly clear the slot
				currentSlot.sequence.Store(currentRead + r.capacity)

				return item, true
			}
		} else if diff < 0 {
			return zero, false
		}

		// diff > 0: another consumer advanced the slot or consumption is still in
		// progress. Retry.
	}
}

// Cap returns the normalized ring capacity.
func (r *Ring[T]) Cap() uint64 {
	return r.capacity
}

// ApproxLen returns an approximate queue length.
//
// In concurrent use, this value is advisory only. It is not a linearizable
// snapshot and should not be used as a correctness condition.
func (r *Ring[T]) ApproxLen() uint64 {
	w := r.write.value.Load()
	rd := r.read.value.Load()

	n := w - rd
	if n > r.capacity {
		return r.capacity
	}
	return n
}
