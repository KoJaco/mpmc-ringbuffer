package ringbuffer

import "math/bits"

const maxInt = int(^uint(0) >> 1)

// normalizeCapacity validates and rounds capacity up to the nearest power of two.
// The ring uses a power-of-two capacity so slot indexes can be computed with a bitmask.
func normalizeCapacity(cap uint64) (uint64, error) {
	if cap < 2 {
		return 0, ErrCapacityTooSmall
	}

	if cap > maxCapacity {
		return 0, ErrCapacityTooLarge
	}

	if cap&(cap-1) == 0 {
		return cap, nil
	}

	rounded := uint64(1) << (64 - bits.LeadingZeros64(cap-1))

	if rounded > maxCapacity {
		return 0, ErrCapacityTooLarge
	}

	return rounded, nil
}

// validateSlotCapacity rejects capacities whose backing slice would exceed maxInt.
func validateSlotCapacity(capacity uint64, slotSize uintptr) error {
	if slotSize == 0 {
		return nil
	}

	if capacity > uint64(maxInt)/uint64(slotSize) {
		return ErrCapacityTooLarge
	}

	return nil
}
