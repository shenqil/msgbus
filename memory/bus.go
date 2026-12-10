// Package memory implements an isolated, non-durable in-process message bus.
package memory

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"

	mb "example.com/messagebus"
)

type State string

const (
	Running State = "running"
	Closing State = "closing"
	Closed  State = "closed"
)

type Stats struct {
	State                                                                       State
	Subjects, Subscriptions, QueueGroups, Workers, PendingRequests              int
	PendingMessages                                                             int
	PendingBytes                                                                int64
	Published, Enqueued, Dropped, Discarded, Handled, HandlerPanics             uint64
	Requests, RequestTimeouts, RequestCanceled, NoResponders, RequestOverloaded uint64
	Replies, LateReplies, DroppedReplies                                        uint64
}

type Bus struct {
	mu       sync.Mutex // all mutable routing, request and accounting state
	opts     Options
	state    State
	topics   map[string]*topic
	subs     map[*subscription]struct{}
	pending  map[string]*pendingRequest
	instance string
	seq      uint64
	closing  chan struct{}
	done     chan struct{}
	wg       sync.WaitGroup
	stats    Stats
}

var _ mb.Bus = (*Bus)(nil)

func New(o Options) (*Bus, error) {
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		return nil, err
	}
	return &Bus{opts: o, state: Running, topics: make(map[string]*topic), subs: make(map[*subscription]struct{}), pending: make(map[string]*pendingRequest), instance: hex.EncodeToString(id[:]), closing: make(chan struct{}), done: make(chan struct{})}, nil
}
func (b *Bus) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.stats
	s.State = b.state
	s.Subjects = len(b.topics)
	s.Subscriptions = len(b.subs)
	s.PendingRequests = len(b.pending)
	for _, t := range b.topics {
		s.QueueGroups += len(t.groups)
	}
	return s
}
func (b *Bus) Done() <-chan struct{} { return b.done }

// Close starts shutdown even when ctx is already canceled. It never waits under mu.
func (b *Bus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.state == Running {
		b.state = Closing
		close(b.closing)
		for s := range b.subs {
			b.unsubscribeLocked(s)
		}
		for id, p := range b.pending {
			b.removePendingLocked(id, p)
		}
		go func() { b.wg.Wait(); b.mu.Lock(); b.state = Closed; close(b.done); b.mu.Unlock() }()
	}
	b.mu.Unlock()
	select {
	case <-b.done:
		return nil
	default:
	}
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
