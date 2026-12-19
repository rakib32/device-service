// Package domain holds the device aggregate, its business rules and value
// objects. It has no dependencies on transport or storage.
package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors that callers match with errors.Is to map to transport codes.
var (
	// ErrNotFound means the requested device does not exist.
	ErrNotFound = errors.New("device not found")
	// ErrValidation means the input violates a field-level rule.
	ErrValidation = errors.New("validation failed")
	// ErrDeviceInUse means the operation is forbidden while the device is in use.
	ErrDeviceInUse = errors.New("device is in use")
)

// ValidationError describes a single invalid field. It matches ErrValidation.
type ValidationError struct {
	Field  string
	Reason string
}

// Error implements error.
func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Reason
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Reason)
}

// Is makes errors.Is(err, ErrValidation) true for any *ValidationError.
func (e *ValidationError) Is(target error) bool {
	return target == ErrValidation
}

func invalid(field, reason string) error {
	return &ValidationError{Field: field, Reason: reason}
}
