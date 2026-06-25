# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-06-24

### Added

- `Ring[T]`, a bounded atomic MPMC queue for generic Go values with slot
  clearing on dequeue.
- `Uint64Ring`, a handle-first bounded atomic MPMC queue for `uint64` IDs,
  indexes, offsets, and externally managed handles.
- `Monitor`, an optional advisory queue pressure sampler with explicit
  `Start` / `Close` lifecycle.
- Capacity normalization to the nearest power of two, with `ErrCapacityTooSmall`
  and `ErrCapacityTooLarge` validation.
- Advisory `ApproxLen` for both ring types.
- `example/pipeline`, a handle-based audio frame ownership transfer example.
- Test suite with race-detector coverage, concurrency stress patterns, cursor
  overflow checks, head-of-line blocking checks, and benchmark comparisons
  against buffered channels.

[0.1.0]: https://github.com/KoJaco/mpmc-ringbuffer/releases/tag/v0.1.0
