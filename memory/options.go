package memory

import (
	"fmt"
	"time"
)

type Options struct {
	MaxMessageBytes      int64
	MaxPendingMessages   int
	MaxPendingBytes      int64
	MaxTotalPendingBytes int64
	MaxSubscriptions     int
	MaxPendingRequests   int
	RequestTimeout       time.Duration
	OnPanic              func(subject, queue string, recovered any, stack []byte)
}

func DefaultOptions() Options {
	return Options{
		MaxMessageBytes: 1 << 20, MaxPendingMessages: 256, MaxPendingBytes: 8 << 20,
		MaxTotalPendingBytes: 128 << 20, MaxSubscriptions: 1024, MaxPendingRequests: 4096,
		RequestTimeout: 5 * time.Second,
	}
}
func normalize(o Options) (Options, error) {
	d := DefaultOptions()
	if o.MaxMessageBytes == 0 {
		o.MaxMessageBytes = d.MaxMessageBytes
	}
	if o.MaxPendingMessages == 0 {
		o.MaxPendingMessages = d.MaxPendingMessages
	}
	if o.MaxPendingBytes == 0 {
		o.MaxPendingBytes = d.MaxPendingBytes
	}
	if o.MaxTotalPendingBytes == 0 {
		o.MaxTotalPendingBytes = d.MaxTotalPendingBytes
	}
	if o.MaxSubscriptions == 0 {
		o.MaxSubscriptions = d.MaxSubscriptions
	}
	if o.MaxPendingRequests == 0 {
		o.MaxPendingRequests = d.MaxPendingRequests
	}
	if o.RequestTimeout == 0 {
		o.RequestTimeout = d.RequestTimeout
	}
	if o.MaxMessageBytes < 1 || o.MaxPendingMessages < 1 || o.MaxPendingBytes < 1 || o.MaxTotalPendingBytes < 1 || o.MaxSubscriptions < 1 || o.MaxPendingRequests < 1 || o.RequestTimeout < 1 {
		return o, fmt.Errorf("memory: options must be positive")
	}
	return o, nil
}
