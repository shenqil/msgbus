package memory

import (
	"context"
	"fmt"
	"math"

	mb "example.com/messagebus"
)

type pendingRequest struct {
	ctx   context.Context
	ready chan struct{}
	reply *mb.Message
	bytes int64
}

func (b *Bus) Request(ctx context.Context, m *mb.Message) (*mb.Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.Reply != "" {
		return nil, mb.ErrInvalidMessage
	}
	if mb.IsInbox(m.Subject) {
		return nil, mb.ErrInvalidSubject
	}
	req := *m
	req.Reply = "_INBOX." + b.instance + ".0000000000000000"
	size, err := b.validate(&req)
	if err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.opts.RequestTimeout)
		defer cancel()
	}
	b.mu.Lock()
	if b.state != Running {
		b.mu.Unlock()
		return nil, mb.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	b.stats.Requests++
	if len(b.pending) >= b.opts.MaxPendingRequests {
		b.stats.RequestOverloaded++
		b.mu.Unlock()
		return nil, mb.ErrOverloaded
	}
	// No sequence reuse, including in the practically unreachable overflow case.
	if b.seq == math.MaxUint64 {
		b.stats.RequestOverloaded++
		b.mu.Unlock()
		return nil, mb.ErrOverloaded
	}
	b.seq++
	id := fmt.Sprintf("_INBOX.%s.%016x", b.instance, b.seq)
	req.Reply = id
	p := &pendingRequest{ctx: ctx, ready: make(chan struct{})}
	b.pending[id] = p
	result := b.dispatchLocked(&req, size)
	if result.matched == 0 {
		b.stats.NoResponders++
		b.removePendingLocked(id, p)
		b.mu.Unlock()
		return nil, mb.ErrNoResponders
	}
	if result.accepted == 0 {
		b.stats.RequestOverloaded++
		b.removePendingLocked(id, p)
		b.mu.Unlock()
		return nil, mb.ErrOverloaded
	}
	b.stats.Published++
	b.mu.Unlock()
	select {
	case <-p.ready:
	case <-ctx.Done():
	case <-b.closing:
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	// Close clears all pending replies. A reply already committed wins over a racing deadline,
	// unless Close has removed it before the request collects it.
	if b.pending[id] != p {
		return nil, mb.ErrClosed
	}
	reply := p.reply
	b.removePendingLocked(id, p)
	if reply != nil {
		return reply, nil
	}
	if err = ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			b.stats.RequestTimeouts++
		} else {
			b.stats.RequestCanceled++
		}
		return nil, err
	}
	return nil, mb.ErrClosed
}
func (b *Bus) replyLocked(m *mb.Message, size int64) {
	p := b.pending[m.Subject]
	if p == nil || p.reply != nil || p.ctx.Err() != nil {
		b.stats.LateReplies++
		return
	}
	if size > b.opts.MaxTotalPendingBytes-b.stats.PendingBytes {
		b.stats.DroppedReplies++
		return
	}
	p.reply = m.Clone()
	p.bytes = size
	b.stats.PendingBytes += size
	b.stats.Replies++
	close(p.ready)
}
func (b *Bus) removePendingLocked(id string, p *pendingRequest) {
	if b.pending[id] != p {
		return
	}
	delete(b.pending, id)
	b.stats.PendingBytes -= p.bytes
	p.bytes = 0
	p.reply = nil
}
