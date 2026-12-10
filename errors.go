// Package msgbus is a strongly-typed, non-durable, in-process message bus
// for modular monoliths. Subjects and payload types are bound once by
// declaring a Topic or Endpoint; every call site is then checked by the compiler.
package msgbus

import "errors"

var (
	ErrClosed         = errors.New("msgbus: closed")
	ErrNoResponders   = errors.New("msgbus: no responders")
	ErrOverloaded     = errors.New("msgbus: resource limit reached")
	ErrInvalidSubject = errors.New("msgbus: invalid subject (zero-value Topic/Endpoint?)")
	ErrInvalidQueue   = errors.New("msgbus: invalid queue")
	ErrInvalidHandler = errors.New("msgbus: invalid handler")
	ErrHandlerPanic   = errors.New("msgbus: handler panicked")
)
