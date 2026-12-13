// Package msgbus is a strongly-typed, non-durable, in-process, fully
// asynchronous message bus for modular monoliths. It is a process-wide
// singleton: declare a broadcast Topic, a work Queue or an RPC Endpoint once,
// then call Publish / Subscribe (Call / Serve) and Subscription.Unsubscribe
// directly on it. A subject has exactly one of these modes.
package msgbus

import "errors"

var (
	ErrInvalidSubject = errors.New("msgbus: invalid subject (zero-value Topic/Queue/Endpoint?)")
	ErrInvalidHandler = errors.New("msgbus: invalid handler")

	// Endpoint call failures.
	ErrNoResponders = errors.New("msgbus: no responders")
	ErrOverloaded   = errors.New("msgbus: endpoint overloaded")
	ErrHandlerPanic = errors.New("msgbus: handler panicked")
)
