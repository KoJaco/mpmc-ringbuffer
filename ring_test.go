package ringbuffer

import (
	"math"
	"math/rand"
	"testing"
	"unsafe"
)

// testQueue is the minimal surface exercised by shared queue tests. Both
// Ring[uint64] and Uint64Ring implement it so correctness checks run against
// each implementation without duplicating test bodies.
type testQueue interface {
	TryEnqueue(uint64) bool
	TryDequeue() (uint64, bool)
	Cap() uint64
	ApproxLen() uint64
}

type queueFactory struct {
	name string
	new  func(*testing.T, uint64) testQueue
}

var queueFactories = []queueFactory{
	// Run every behavioral test against both the generic and handle-first rings.
	{
		name: "generic",
		new: func(t *testing.T, capacity uint64) testQueue {
			t.Helper()
			q, err := New[uint64](capacity)
			if err != nil {
				t.Fatal(err)
			}
			return q
		},
	},
	{
		name: "uint64",
		new: func(t *testing.T, capacity uint64) testQueue {
			t.Helper()
			q, err := NewUint64Ring(capacity)
			if err != nil {
				t.Fatal(err)
			}
			return q
		},
	},
}

func TestPaddedAtomicUint64Size(t *testing.T) {
	// Padding is an optimization; this test only guards against accidental field
	// reordering or padding removal that would defeat false-sharing isolation.
	if got := unsafe.Sizeof(paddedAtomicUint64{}); got < 2*cacheLineSize {
		t.Fatalf("paddedAtomicUint64 too small: %d bytes; expected at least %d", got, 2*cacheLineSize)
	}
}

func TestCapacityConstraints(t *testing.T) {
	// Constructors must reject invalid requests and normalize non-power-of-two
	// capacities before any slots are allocated.
	tests := []struct {
		name     string
		capacity uint64
		wantCap  uint64
		wantErr  error
	}{
		{name: "zero", capacity: 0, wantErr: ErrCapacityTooSmall},
		{name: "one", capacity: 1, wantErr: ErrCapacityTooSmall},
		{name: "too_large", capacity: maxCapacity + 1, wantErr: ErrCapacityTooLarge},
		{name: "rounded", capacity: 7, wantCap: 8},
		{name: "power_of_two", capacity: 1024, wantCap: 1024},
	}

	constructors := []struct {
		name string
		new  func(uint64) (uint64, error)
	}{
		{
			name: "generic",
			new: func(capacity uint64) (uint64, error) {
				q, err := New[uint64](capacity)
				if err != nil {
					return 0, err
				}
				return q.Cap(), nil
			},
		},
		{
			name: "uint64",
			new: func(capacity uint64) (uint64, error) {
				q, err := NewUint64Ring(capacity)
				if err != nil {
					return 0, err
				}
				return q.Cap(), nil
			},
		},
	}

	for _, constructor := range constructors {
		for _, tt := range tests {
			t.Run(constructor.name+"/"+tt.name, func(t *testing.T) {
				gotCap, err := constructor.new(tt.capacity)
				if err != tt.wantErr {
					t.Fatalf("expected error %v, got %v", tt.wantErr, err)
				}
				if gotCap != tt.wantCap {
					t.Fatalf("expected capacity %d, got %d", tt.wantCap, gotCap)
				}
			})
		}
	}
}

func TestCapacityRejectsOversizedAllocations(t *testing.T) {
	// maxCapacity is a protocol limit; this test covers the separate constraint
	// that capacity*slotSize must fit in a Go slice (maxInt elements).
	tests := []struct {
		name     string
		capacity uint64
		new      func(uint64) error
	}{
		{
			name:     "generic",
			capacity: uint64(maxInt)/uint64(unsafe.Sizeof(slot[uint64]{})) + 1,
			new: func(capacity uint64) error {
				_, err := New[uint64](capacity)
				return err
			},
		},
		{
			name:     "uint64",
			capacity: uint64(maxInt)/uint64(unsafe.Sizeof(slot64{})) + 1,
			new: func(capacity uint64) error {
				_, err := NewUint64Ring(capacity)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Stay within the protocol limit so the test isolates slice sizing.
			if tt.capacity > maxCapacity {
				t.Fatalf("test capacity %d exceeds protocol max capacity %d", tt.capacity, maxCapacity)
			}

			if err := tt.new(tt.capacity); err != ErrCapacityTooLarge {
				t.Fatalf("expected ErrCapacityTooLarge, got %v", err)
			}
		})
	}
}

func TestQueueBasicBehavior(t *testing.T) {
	// Single-threaded smoke test for empty, full, and drained edge cases.
	for _, factory := range queueFactories {
		t.Run(factory.name, func(t *testing.T) {
			q := factory.new(t, 4)

			if _, ok := q.TryDequeue(); ok {
				t.Fatal("expected dequeue from empty queue to fail")
			}

			// Zero is a valid payload even though it is also the failed-dequeue value.
			for _, value := range []uint64{0, 1, 2, 3} {
				if !q.TryEnqueue(value) {
					t.Fatalf("enqueue %d failed", value)
				}
			}
			if q.TryEnqueue(4) {
				t.Fatal("expected enqueue to fail when queue is full")
			}

			for _, want := range []uint64{0, 1, 2, 3} {
				got, ok := q.TryDequeue()
				if !ok || got != want {
					t.Fatalf("expected %d, got %d ok=%v", want, got, ok)
				}
			}
			if _, ok := q.TryDequeue(); ok {
				t.Fatal("expected dequeue from drained queue to fail")
			}
		})
	}
}

func TestQueueFIFOAcrossRepeatedWraparound(t *testing.T) {
	// Each lap around the ring reuses every slot index. Many cycles catch bugs in
	// per-slot sequence advancement that a single pass would miss.
	for _, factory := range queueFactories {
		t.Run(factory.name, func(t *testing.T) {
			q := factory.new(t, 4)

			for cycle := uint64(0); cycle < 1_000; cycle++ {
				for offset := uint64(0); offset < q.Cap(); offset++ {
					if !q.TryEnqueue(cycle*q.Cap() + offset) {
						t.Fatalf("cycle %d enqueue %d failed", cycle, offset)
					}
				}
				for offset := uint64(0); offset < q.Cap(); offset++ {
					want := cycle*q.Cap() + offset
					got, ok := q.TryDequeue()
					if !ok || got != want {
						t.Fatalf("cycle %d expected %d, got %d ok=%v", cycle, want, got, ok)
					}
				}
			}
		})
	}
}

func TestQueueRandomizedAgainstSliceModel(t *testing.T) {
	// Single-threaded oracle: a FIFO slice model predicts every enqueue/dequeue
	// result and ApproxLen. ApproxLen is exact here because there is no concurrency.
	for _, factory := range queueFactories {
		t.Run(factory.name, func(t *testing.T) {
			q := factory.new(t, 8)
			rng := rand.New(rand.NewSource(42))
			model := make([]uint64, 0, q.Cap())

			for step := 0; step < 100_000; step++ {
				if rng.Intn(2) == 0 {
					value := rng.Uint64()
					got := q.TryEnqueue(value)
					want := uint64(len(model)) < q.Cap()
					if got != want {
						t.Fatalf("step %d enqueue result: want %v, got %v", step, want, got)
					}
					if got {
						model = append(model, value)
					}
				} else {
					got, ok := q.TryDequeue()
					wantOK := len(model) > 0
					if ok != wantOK {
						t.Fatalf("step %d dequeue result: want %v, got %v", step, wantOK, ok)
					}
					if ok {
						if got != model[0] {
							t.Fatalf("step %d expected %d, got %d", step, model[0], got)
						}
						model = model[1:]
					}
				}

				if got := q.ApproxLen(); got != uint64(len(model)) {
					t.Fatalf("step %d expected length %d, got %d", step, len(model), got)
				}
			}
		})
	}
}

func TestQueueCursorOverflow(t *testing.T) {
	// Cursors and slot sequences are uint64 and wrap at overflow. Seed state near
	// MaxUint64 so the next enqueue/dequeue cycle crosses the boundary.
	t.Run("generic", func(t *testing.T) {
		q, err := New[uint64](4)
		if err != nil {
			t.Fatal(err)
		}
		base := uint64(math.MaxUint64 - 3)
		q.write.value.Store(base)
		q.read.value.Store(base)
		// Initial sequences must match the seeded cursor positions.
		for i := range q.slots {
			q.slots[i].sequence.Store(base + uint64(i))
		}
		assertOverflowCycle(t, q)
	})

	t.Run("uint64", func(t *testing.T) {
		q, err := NewUint64Ring(4)
		if err != nil {
			t.Fatal(err)
		}
		base := uint64(math.MaxUint64 - 3)
		q.write.value.Store(base)
		q.read.value.Store(base)
		// Initial sequences must match the seeded cursor positions.
		for i := range q.slots {
			q.slots[i].sequence.Store(base + uint64(i))
		}
		assertOverflowCycle(t, q)
	})
}

func assertOverflowCycle(t *testing.T, q testQueue) {
	t.Helper()

	// One full lap with cursors near MaxUint64 exercises uint64 wraparound in diff
	// arithmetic and slot sequence updates.
	for _, value := range []uint64{10, 11, 12, 13} {
		if !q.TryEnqueue(value) {
			t.Fatalf("enqueue %d failed around cursor overflow", value)
		}
	}
	for _, want := range []uint64{10, 11, 12, 13} {
		got, ok := q.TryDequeue()
		if !ok || got != want {
			t.Fatalf("expected %d around cursor overflow, got %d ok=%v", want, got, ok)
		}
	}
}

func TestReferenceClearingCorrectness(t *testing.T) {
	// Ring[T] must nil out dequeued slots so pointer payloads do not linger in the
	// backing array and extend GC retention. Uint64Ring has no comparable concern.
	type dummy struct{ data string }

	q, err := New[*dummy](4)
	if err != nil {
		t.Fatal(err)
	}
	value := &dummy{data: "payload"}
	if !q.TryEnqueue(value) {
		t.Fatal("enqueue failed")
	}
	if got, ok := q.TryDequeue(); !ok || got != value {
		t.Fatalf("unexpected dequeue: got=%v ok=%v", got, ok)
	}

	for i := range q.slots {
		if q.slots[i].item != nil {
			t.Fatalf("slot %d retained a pointer after dequeue", i)
		}
	}
}
