package ringbuffer

import (
	"sync/atomic"
	"unsafe"
)

// slot64 stores a scalar handle and its sequence number.
// sequence is the synchronization variable. value may only be read or written by
// the goroutine that successfully claimed the corresponding cursor position.
type slot64 struct {
	sequence atomic.Uint64
	value    uint64
}

// Uint64Ring is a bounded MPMC atomic ring buffer for uint64 handles.
// Intended for allocation-conscious systems that pass IDs, indexes, offsets, or externally managed handles instead of pointer-heavy payloads.
//
// Operations do not use mutexes or condition variables, but they may retry
// indefinitely under contention. A goroutine preempted after reserving a
// position but before publishing its slot can cause head-of-line blocking.
// Uint64Ring is therefore neither wait-free nor formally lock-free.
type Uint64Ring struct {
	capacity uint64
	mask     uint64
	slots    []slot64

	write paddedAtomicUint64
	read  paddedAtomicUint64
}

// NewUint64Ring creates a bounded MPMC ring buffer for uint64 handles.
// Capacity is rounded up to the nearest power of two and can be inspected with Cap.
func NewUint64Ring(capacity uint64) (*Uint64Ring, error) {
	capacity, err := normalizeCapacity(capacity)
	if err != nil {
		return nil, err
	}

	if err := validateSlotCapacity(capacity, unsafe.Sizeof(slot64{})); err != nil {
		return nil, err
	}

	slots := make([]slot64, capacity)
	for i := uint64(0); i < capacity; i++ {
		slots[i].sequence.Store(i)
	}

	return &Uint64Ring{
		capacity: capacity,
		mask:     capacity - 1,
		slots:    slots,
	}, nil
}

// TryEnqueue attempts to enqueue a value and returns false when the ring appears full.
// It does not use a mutex or condition variable, but may retry indefinitely under contention.
func (r *Uint64Ring) TryEnqueue(value uint64) bool {
	for {
		currentWrite := r.write.value.Load()
		index := currentWrite & r.mask
		currentSlot := &r.slots[index]
		currentSequence := currentSlot.sequence.Load()

		diff := int64(currentSequence - currentWrite)

		if diff == 0 {
			if r.write.value.CompareAndSwap(currentWrite, currentWrite+1) {
				currentSlot.value = value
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

// TryDequeue attempts to dequeue a value and returns false when the ring appears empty.
// It does not use a mutex or condition variable, but may retry indefinitely under contention.
func (r *Uint64Ring) TryDequeue() (uint64, bool) {
	for {
		currentRead := r.read.value.Load()
		index := currentRead & r.mask
		currentSlot := &r.slots[index]
		currentSequence := currentSlot.sequence.Load()

		target := currentRead + 1
		diff := int64(currentSequence - target)
		if diff == 0 {
			if r.read.value.CompareAndSwap(currentRead, currentRead+1) {
				value := currentSlot.value
				currentSlot.value = 0
				currentSlot.sequence.Store(currentRead + r.capacity)
				return value, true
			}
		} else if diff < 0 {
			return 0, false
		}

		// diff > 0: another consumer advanced the slot or consumption is still in
		// progress. Retry.
	}
}

// Cap returns the normalized ring capacity.
func (r *Uint64Ring) Cap() uint64 {
	return r.capacity
}

// ApproxLen returns an approximate queue length.
//
// In concurrent use, this value is advisory only. It is not a linearizable
// snapshot and should not be used as a correctness condition.
func (r *Uint64Ring) ApproxLen() uint64 {
	w := r.write.value.Load()
	rd := r.read.value.Load()

	n := w - rd
	if n > r.capacity {
		return r.capacity
	}
	return n
}
