// Package messagebus is a strongly-typed, non-durable, in-process message bus
// for modular monoliths. Subjects and payload types are bound once by
// declaring a Topic or Endpoint; every call site is then checked by the compiler.
package messagebus

import "errors"

var (
	ErrClosed         = errors.New("messagebus: closed")
	ErrNoResponders   = errors.New("messagebus: no responders")
	ErrOverloaded     = errors.New("messagebus: resource limit reached")
	ErrInvalidSubject = errors.New("messagebus: invalid subject (zero-value Topic/Endpoint?)")
	ErrInvalidQueue   = errors.New("messagebus: invalid queue")
	ErrInvalidHandler = errors.New("messagebus: invalid handler")
	ErrHandlerPanic   = errors.New("messagebus: handler panicked")
)
