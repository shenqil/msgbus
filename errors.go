// Package msgbus is a strongly-typed, non-durable, in-process, fully
// asynchronous message bus for modular monoliths. It is a process-wide
// singleton: declare a broadcast Topic or a work Queue once, then call
// Publish, Subscribe and Subscription.Unsubscribe directly on it. A subject is
// either a Topic or a Queue, never both.
package msgbus

import "errors"

var (
	ErrInvalidSubject = errors.New("msgbus: invalid subject (zero-value Topic/Queue?)")
	ErrInvalidHandler = errors.New("msgbus: invalid handler")
)
