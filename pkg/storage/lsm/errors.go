package lsm

import "errors"

var (
	// ErrNotFound indicates the requested key was not found
	ErrNotFound = errors.New("key not found")
	
	// ErrClosed indicates the storage engine is closed
	ErrClosed = errors.New("storage engine is closed")
	
	// ErrInvalidKey indicates an invalid key format
	ErrInvalidKey = errors.New("invalid key format")
	
	// ErrInvalidValue indicates an invalid value
	ErrInvalidValue = errors.New("invalid value")
	
	// ErrCompactionInProgress indicates compaction is already running
	ErrCompactionInProgress = errors.New("compaction already in progress")
	
	// ErrCorruptedData indicates corrupted data was detected
	ErrCorruptedData = errors.New("corrupted data detected")
)