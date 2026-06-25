package ringbuffer

import "errors"

var (
	ErrCapacityTooLarge      = errors.New("requested capacity exceeds the maximum supported limit")
	ErrCapacityTooSmall      = errors.New("requested capacity must be at least 2")
	ErrInvalidSampleInterval = errors.New("monitor sample interval must be greater than zero")
	ErrMonitorAlreadyStarted = errors.New("monitor has already been started")
	ErrMonitorClosed         = errors.New("monitor has been closed")
	ErrNilQueue              = errors.New("queue stats provider cannot be nil")
)
