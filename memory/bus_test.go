package memory

import (
	"context"
	"errors"
	mb "example.com/messagebus"
	"example.com/messagebus/bustest"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var bg = context.Background()

func newTest(t *testing.T, o Options) *Bus {
	t.Helper()
	b, e := New(o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(bg, 3*time.Second)
		defer cancel()
		if e := b.Close(ctx); e != nil {
			t.Error(e)
		}
	})
	return b
}
func take[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
		var z T
		return z
	}
}
func sub(t *testing.T, b *Bus, s string, h mb.Handler) mb.Subscription {
	t.Helper()
	v, e := b.Subscribe(bg, s, h)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func pub(t *testing.T, b *Bus, s string) {
	t.Helper()
	if e := b.Publish(bg, &mb.Message{Subject: s}); e != nil {
		t.Fatal(e)
	}
}
func TestContract(t *testing.T) {
	bustest.Run(t, func(t *testing.T) mb.Bus { return newTest(t, Options{}) })
}
func TestRoundRobin(t *testing.T) {
	b := newTest(t, Options{})
	var counts [3]atomic.Int32
	done := make(chan struct{}, 60)
	for i := range counts {
		i := i
		if _, e := b.QueueSubscribe(bg, "task.work", "g", func(context.Context, *mb.Message) { counts[i].Add(1); done <- struct{}{} }); e != nil {
			t.Fatal(e)
		}
	}
	for i := 0; i < 60; i++ {
		pub(t, b, "task.work")
	}
	for i := 0; i < 60; i++ {
		take(t, done)
	}
	for i := range counts {
		if counts[i].Load() != 20 {
			t.Fatal("not balanced")
		}
	}
}
func TestBackpressureAndRelease(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 2, MaxPendingBytes: 512, MaxTotalPendingBytes: 512})
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	s := sub(t, b, "work", func(context.Context, *mb.Message) { close(entered); <-release })
	pub(t, b, "work")
	take(t, entered)
	pub(t, b, "work")
	pub(t, b, "work")
	st := b.Stats()
	if st.PendingMessages != 2 || st.Dropped != 1 || st.PendingBytes <= 0 {
		t.Fatal(st)
	}
	if e := s.Unsubscribe(); e != nil {
		t.Fatal(e)
	}
	if st = b.Stats(); st.PendingMessages != 1 || st.Discarded != 1 {
		t.Fatal(st)
	}
	once.Do(func() { close(release) })
	take(t, s.Done())
	if st = b.Stats(); st.PendingMessages != 0 || st.PendingBytes != 0 || st.Workers != 0 {
		t.Fatal(st)
	}
}
func TestSkipBusyQueue(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 1})
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	done := make(chan struct{}, 2)
	if _, e := b.QueueSubscribe(bg, "work", "g", func(context.Context, *mb.Message) { close(entered); <-release }); e != nil {
		t.Fatal(e)
	}
	if _, e := b.QueueSubscribe(bg, "work", "g", func(context.Context, *mb.Message) { done <- struct{}{} }); e != nil {
		t.Fatal(e)
	}
	pub(t, b, "work")
	take(t, entered)
	pub(t, b, "work")
	take(t, done)
	// Wait for the second worker to release its accounting before another publication.
	limit := time.Now().Add(time.Second)
	for b.Stats().PendingMessages != 1 {
		if time.Now().After(limit) {
			t.Fatal("worker did not release")
		}
		time.Sleep(time.Microsecond)
	}
	pub(t, b, "work")
	take(t, done)
}
func TestRequests(t *testing.T) {
	b := newTest(t, Options{MaxPendingRequests: 1, MaxPendingMessages: 2})
	if _, e := b.Request(bg, &mb.Message{Subject: "missing"}); !errors.Is(e, mb.ErrNoResponders) {
		t.Fatal(e)
	}
	reqs := make(chan *mb.Message, 1)
	sub(t, b, "rpc.wait", func(_ context.Context, m *mb.Message) { reqs <- m })
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	errch := make(chan error, 1)
	go func() { _, e := b.Request(ctx, &mb.Message{Subject: "rpc.wait"}); errch <- e }()
	r := take(t, reqs)
	if _, e := b.Request(bg, &mb.Message{Subject: "rpc.wait"}); !errors.Is(e, mb.ErrOverloaded) {
		t.Fatal(e)
	}
	cancel()
	if e := take(t, errch); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if e := mb.Respond(bg, b, r, []byte("late")); e != nil {
		t.Fatal(e)
	}
	if st := b.Stats(); st.PendingRequests != 0 || st.LateReplies != 1 {
		t.Fatal(st)
	}
}
func TestCloseTimeoutAndPending(t *testing.T) {
	b := newTest(t, Options{})
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	sub(t, b, "rpc.block", func(context.Context, *mb.Message) { close(entered); <-release })
	errch := make(chan error, 1)
	go func() { _, e := b.Request(bg, &mb.Message{Subject: "rpc.block"}); errch <- e }()
	take(t, entered)
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if e := b.Close(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if e := take(t, errch); !errors.Is(e, mb.ErrClosed) {
		t.Fatal(e)
	}
	if st := b.Stats(); st.State != Closing || st.PendingRequests != 0 {
		t.Fatal(st)
	}
	once.Do(func() { close(release) })
	if e := b.Close(bg); e != nil {
		t.Fatal(e)
	}
	if st := b.Stats(); st.State != Closed || st.PendingBytes != 0 || st.Workers != 0 {
		t.Fatal(st)
	}
}
func TestPanicAndSelfUnsubscribe(t *testing.T) {
	b := newTest(t, Options{})
	done := make(chan struct{})
	var n atomic.Int32
	s := sub(t, b, "event.panic", func(context.Context, *mb.Message) {
		if n.Add(1) == 1 {
			panic("test")
		}
		close(done)
	})
	pub(t, b, "event.panic")
	pub(t, b, "event.panic")
	take(t, done)
	_ = s.Unsubscribe()
	take(t, s.Done())
	if b.Stats().HandlerPanics != 1 {
		t.Fatal(b.Stats())
	}
	var self mb.Subscription
	self = sub(t, b, "event.self", func(context.Context, *mb.Message) { _ = self.Unsubscribe() })
	pub(t, b, "event.self")
	take(t, self.Done())
}
func TestConcurrentLifecycle(t *testing.T) {
	b := newTest(t, Options{MaxSubscriptions: 64})
	var wg sync.WaitGroup
	start := make(chan struct{})
	progress := make(chan struct{}, 12)
	var errorsSeen atomic.Int32
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			for j := 0; j < 80; j++ {
				if j == 1 {
					progress <- struct{}{}
				}
				s, e := b.QueueSubscribe(bg, "topic", fmt.Sprintf("g%d", i%3), func(context.Context, *mb.Message) {})
				if e != nil {
					if !errors.Is(e, mb.ErrClosed) && !errors.Is(e, mb.ErrOverloaded) {
						errorsSeen.Add(1)
					}
					continue
				}
				if e = b.Publish(bg, &mb.Message{Subject: "topic", Data: []byte("x")}); e != nil && !errors.Is(e, mb.ErrClosed) {
					errorsSeen.Add(1)
				}
				_ = s.Unsubscribe()
			}
		}(i)
	}
	close(start)
	for i := 0; i < 12; i++ {
		take(t, progress)
	}
	if e := b.Close(bg); e != nil {
		t.Fatal(e)
	}
	wg.Wait()
	if st := b.Stats(); st.PendingBytes != 0 || st.PendingMessages != 0 || st.Workers != 0 || st.Subscriptions != 0 || errorsSeen.Load() != 0 {
		t.Fatal(st, errorsSeen.Load())
	}
}
func TestValidationAndGlobalLimit(t *testing.T) {
	b := newTest(t, Options{MaxMessageBytes: 256, MaxTotalPendingBytes: 200, MaxSubscriptions: 1})
	s := sub(t, b, "ok", func(context.Context, *mb.Message) {})
	if _, e := b.Subscribe(bg, "other", func(context.Context, *mb.Message) {}); !errors.Is(e, mb.ErrOverloaded) {
		t.Fatal(e)
	}
	for _, name := range []string{"", "a..b", "a.*", "_INBOX.x", "a b"} {
		if _, e := b.Subscribe(bg, name, func(context.Context, *mb.Message) {}); !errors.Is(e, mb.ErrInvalidSubject) {
			t.Fatal(name, e)
		}
	}
	if e := b.Publish(bg, &mb.Message{Subject: "ok", Data: make([]byte, 256)}); !errors.Is(e, mb.ErrMessageTooLarge) {
		t.Fatal(e)
	}
	if e := b.Publish(bg, &mb.Message{Subject: "ok", Data: make([]byte, 80)}); e != nil {
		t.Fatal(e)
	}
	if b.Stats().Dropped != 1 {
		t.Fatal(b.Stats())
	}
	_ = s.Unsubscribe()
	take(t, s.Done())
}
func BenchmarkPublish(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	done := make(chan struct{}, 1)
	_, e = bus.Subscribe(bg, "bench", func(context.Context, *mb.Message) { done <- struct{}{} })
	if e != nil {
		b.Fatal(e)
	}
	m := &mb.Message{Subject: "bench", Data: make([]byte, 128)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if e = bus.Publish(bg, m); e != nil {
			b.Fatal(e)
		}
		<-done
	}
	b.StopTimer()
}

func TestConcurrentRequests(t *testing.T) {
	b := newTest(t, Options{})
	for i := 0; i < 4; i++ {
		if _, e := b.QueueSubscribe(bg, "rpc.concurrent", "workers", func(ctx context.Context, m *mb.Message) { _ = mb.Respond(ctx, b, m, m.Data) }); e != nil {
			t.Fatal(e)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload := fmt.Sprint(i)
			r, e := b.Request(bg, &mb.Message{Subject: "rpc.concurrent", Data: []byte(payload)})
			if e != nil || string(r.Data) != payload {
				t.Errorf("request %d: %v %v", i, r, e)
			}
		}(i)
	}
	wg.Wait()
	if st := b.Stats(); st.PendingRequests != 0 || st.Replies != 100 {
		t.Fatal(st)
	}
}
func TestRequestAllConsumersBusy(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 1})
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	sub(t, b, "rpc.busy", func(context.Context, *mb.Message) { close(entered); <-release })
	pub(t, b, "rpc.busy")
	take(t, entered)
	if _, e := b.Request(bg, &mb.Message{Subject: "rpc.busy"}); !errors.Is(e, mb.ErrOverloaded) {
		t.Fatal(e)
	}
	if b.Stats().PendingRequests != 0 {
		t.Fatal(b.Stats())
	}
}
func TestReplyBudget(t *testing.T) {
	b := newTest(t, Options{MaxTotalPendingBytes: 300})
	sent := make(chan struct{})
	sub(t, b, "rpc.budget", func(ctx context.Context, m *mb.Message) { _ = mb.Respond(ctx, b, m, make([]byte, 128)); close(sent) })
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	errch := make(chan error, 1)
	go func() { _, e := b.Request(ctx, &mb.Message{Subject: "rpc.budget"}); errch <- e }()
	take(t, sent)
	cancel()
	if e := take(t, errch); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if st := b.Stats(); st.DroppedReplies != 1 || st.PendingRequests != 0 {
		t.Fatal(st)
	}
}

func TestOnPanicHook(t *testing.T) {
	type panicInfo struct {
		subject, queue string
		recovered      any
		stack          []byte
		panicsCount    uint64
		ctxCanceled    bool
	}
	got := make(chan panicInfo, 1)
	next := make(chan struct{}, 1)
	var handlerCtx atomic.Pointer[context.Context]
	var b *Bus
	b = newTest(t, Options{
		OnPanic: func(subject, queue string, recovered any, stack []byte) {
			// Calling b.Stats() here verifies OnPanic is invoked outside b.mu.
			st := b.Stats()
			hctx := *handlerCtx.Load()
			got <- panicInfo{
				subject:     subject,
				queue:       queue,
				recovered:   recovered,
				stack:       stack,
				panicsCount: st.HandlerPanics,
				ctxCanceled: hctx.Err() != nil,
			}
			// Panic inside OnPanic must not crash the worker or process.
			panic("hook panic")
		},
	})
	var calls atomic.Int32
	if _, e := b.QueueSubscribe(bg, "event.boom", "workers", func(ctx context.Context, _ *mb.Message) {
		if calls.Add(1) == 1 {
			handlerCtx.Store(&ctx)
			panic("kaboom")
		}
		next <- struct{}{}
	}); e != nil {
		t.Fatal(e)
	}
	pub(t, b, "event.boom")
	pub(t, b, "event.boom")
	info := take(t, got)
	if info.subject != "event.boom" || info.queue != "workers" || info.recovered != "kaboom" || len(info.stack) == 0 || info.panicsCount != 1 || !info.ctxCanceled {
		t.Fatalf("unexpected panic info: %+v", info)
	}
	// Verify the worker survived the panic inside OnPanic and handled the next message.
	take(t, next)
}

func TestRequestTimeoutDefaultVsCallerDeadline(t *testing.T) {
	b := newTest(t, Options{RequestTimeout: 30 * time.Millisecond})
	sub(t, b, "rpc.slow", func(ctx context.Context, m *mb.Message) {
		select {
		case <-time.After(80 * time.Millisecond):
			_ = mb.Respond(ctx, b, m, []byte("done"))
		case <-ctx.Done():
		}
	})
	// No caller deadline: falls back to RequestTimeout (30ms) and times out.
	if _, e := b.Request(bg, &mb.Message{Subject: "rpc.slow"}); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", e)
	}
	// Explicit longer caller deadline: overrides default RequestTimeout and succeeds.
	ctx, cancel := context.WithTimeout(bg, 500*time.Millisecond)
	defer cancel()
	reply, e := b.Request(ctx, &mb.Message{Subject: "rpc.slow"})
	if e != nil || string(reply.Data) != "done" {
		t.Fatalf("expected reply with longer caller deadline, got reply=%v err=%v", reply, e)
	}
}

func TestRequestRejectedDoesNotCountAsPublished(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 1})
	if _, e := b.Request(bg, &mb.Message{Subject: "rpc.missing"}); !errors.Is(e, mb.ErrNoResponders) {
		t.Fatalf("expected ErrNoResponders, got %v", e)
	}
	if _, e := b.Request(bg, &mb.Message{Subject: "bad..subject"}); !errors.Is(e, mb.ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", e)
	}
	if st := b.Stats(); st.Published != 0 || st.NoResponders != 1 {
		t.Fatalf("unexpected stats after rejected requests: %+v", st)
	}
}
