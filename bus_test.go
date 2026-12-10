package messagebus

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}

func TestDeclareValidationAndConflicts(t *testing.T) {
	for _, bad := range []string{"", ".", ".a", "a.", "a..b", "a.*", "a b", strings.Repeat("a", MaxSubjectLength+1)} {
		assertPanics(t, func() { NewTopic[int](bad) })
	}

	// Identical re-declaration is allowed.
	t1 := NewTopic[int]("test.declare.ok")
	t2 := NewTopic[int]("test.declare.ok")
	if t1.Subject() != "test.declare.ok" || t2.Subject() != "test.declare.ok" {
		t.Fatal("unexpected subject")
	}

	// Conflicting payload type or kind panics.
	assertPanics(t, func() { NewTopic[string]("test.declare.ok") })
	assertPanics(t, func() { NewEndpoint[int, int]("test.declare.ok") })

	e1 := NewEndpoint[int, string]("test.declare.ep")
	_ = NewEndpoint[int, string]("test.declare.ep")
	if e1.Subject() != "test.declare.ep" {
		t.Fatal("unexpected endpoint subject")
	}
	assertPanics(t, func() { NewEndpoint[int, int]("test.declare.ep") })
	assertPanics(t, func() { NewTopic[int]("test.declare.ep") })
}

func TestZeroValueDescriptorsAndValidation(t *testing.T) {
	b := newTest(t, Options{MaxSubscriptions: 1})
	var zeroTopic Topic[int]
	var zeroEP Endpoint[int, int]

	if err := zeroTopic.Publish(bg, b, 1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", err)
	}
	if _, err := zeroTopic.Subscribe(bg, b, func(context.Context, int) {}); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", err)
	}
	if _, err := zeroEP.Call(bg, b, 1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", err)
	}
	if _, err := zeroEP.Serve(bg, b, func(context.Context, int) (int, error) { return 0, nil }); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", err)
	}

	tp := NewTopic[int]("test.valid.sub")
	if _, err := tp.Subscribe(bg, b, nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("expected ErrInvalidHandler, got %v", err)
	}
	if _, err := tp.QueueSubscribe(bg, b, "bad queue", func(context.Context, int) {}); !errors.Is(err, ErrInvalidQueue) {
		t.Fatalf("expected ErrInvalidQueue, got %v", err)
	}
	s, err := tp.Subscribe(bg, b, func(context.Context, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tp.Subscribe(bg, b, func(context.Context, int) {}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
	s.Unsubscribe()
	take(t, s.Done())
}

func TestBroadcastAndQueueGroups(t *testing.T) {
	b := newTest(t, Options{})
	tp := NewTopic[string]("test.broadcast.queue")
	a := make(chan string, 8)
	c := make(chan string, 8)
	q := make(chan string, 8)
	audit := make(chan string, 8)

	for _, ch := range []chan string{a, c} {
		ch := ch
		if _, e := tp.Subscribe(bg, b, func(_ context.Context, v string) { ch <- v }); e != nil {
			t.Fatal(e)
		}
	}
	for i := 0; i < 3; i++ {
		if _, e := tp.QueueSubscribe(bg, b, "workers", func(_ context.Context, v string) { q <- v }); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := tp.QueueSubscribe(bg, b, "audit", func(_ context.Context, v string) { audit <- v }); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 5; i++ {
		if e := tp.Publish(bg, b, "x"); e != nil {
			t.Fatal(e)
		}
	}
	for _, ch := range []chan string{a, c, q, audit} {
		for i := 0; i < 5; i++ {
			if take(t, ch) != "x" {
				t.Fatal("bad payload")
			}
		}
	}
	select {
	case <-a:
		t.Fatal("duplicate broadcast")
	case <-c:
		t.Fatal("duplicate broadcast")
	case <-q:
		t.Fatal("duplicate queue delivery")
	case <-audit:
		t.Fatal("duplicate audit delivery")
	case <-time.After(15 * time.Millisecond):
	}
}

func TestRoundRobin(t *testing.T) {
	b := newTest(t, Options{})
	tp := NewTopic[int]("test.roundrobin")
	var counts [3]atomic.Int32
	done := make(chan struct{}, 60)
	for i := range counts {
		i := i
		if _, e := tp.QueueSubscribe(bg, b, "g", func(context.Context, int) {
			counts[i].Add(1)
			done <- struct{}{}
		}); e != nil {
			t.Fatal(e)
		}
	}
	for i := 0; i < 60; i++ {
		if e := tp.Publish(bg, b, i); e != nil {
			t.Fatal(e)
		}
	}
	for i := 0; i < 60; i++ {
		take(t, done)
	}
	for i := range counts {
		if counts[i].Load() != 20 {
			t.Fatalf("not balanced: %v", counts[i].Load())
		}
	}
}

func TestBackpressureAndSkipBusyQueue(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 2})
	tp := NewTopic[int]("test.backpressure")
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })

	s, err := tp.Subscribe(bg, b, func(context.Context, int) { close(entered); <-release })
	if err != nil {
		t.Fatal(err)
	}
	_ = tp.Publish(bg, b, 1)
	take(t, entered)
	_ = tp.Publish(bg, b, 2)
	_ = tp.Publish(bg, b, 3)

	st := b.Stats()
	if st.PendingMessages != 2 || st.Dropped != 1 {
		t.Fatal(st)
	}
	s.Unsubscribe()
	if st = b.Stats(); st.PendingMessages != 1 || st.Discarded != 1 {
		t.Fatal(st)
	}
	once.Do(func() { close(release) })
	take(t, s.Done())
	if st = b.Stats(); st.PendingMessages != 0 || st.Workers != 0 {
		t.Fatal(st)
	}

	// Skip busy queue member
	b2 := newTest(t, Options{MaxPendingMessages: 1})
	qtp := NewTopic[int]("test.skipbusy")
	entered2 := make(chan struct{})
	release2 := make(chan struct{})
	defer close(release2)
	done := make(chan struct{}, 2)
	_, _ = qtp.QueueSubscribe(bg, b2, "g", func(context.Context, int) { close(entered2); <-release2 })
	_, _ = qtp.QueueSubscribe(bg, b2, "g", func(context.Context, int) { done <- struct{}{} })

	_ = qtp.Publish(bg, b2, 1)
	take(t, entered2)
	_ = qtp.Publish(bg, b2, 2)
	take(t, done)
	limit := time.Now().Add(time.Second)
	for b2.Stats().PendingMessages != 1 {
		if time.Now().After(limit) {
			t.Fatal("worker did not release")
		}
		time.Sleep(time.Microsecond)
	}
	_ = qtp.Publish(bg, b2, 3)
	take(t, done)
}

func TestEndpointCallErrorsNilAndContext(t *testing.T) {
	type userReq struct{ ID int64 }
	type userResp struct{ Name string }
	type policy interface{ Allow() bool }
	type ctxKey string
	const traceKey ctxKey = "trace_id"

	errNotFound := errors.New("not found")
	b := newTest(t, Options{})

	epUser := NewEndpoint[userReq, userResp]("test.rpc.user")
	if _, err := epUser.Call(bg, b, userReq{ID: 1}); !errors.Is(err, ErrNoResponders) {
		t.Fatalf("expected ErrNoResponders, got %v", err)
	}

	if _, err := epUser.Serve(bg, b, func(ctx context.Context, req userReq) (userResp, error) {
		if req.ID <= 0 {
			return userResp{}, errNotFound
		}
		trace, _ := ctx.Value(traceKey).(string)
		return userResp{Name: fmt.Sprintf("u-%d:%s", req.ID, trace)}, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Success + context value propagation
	reqCtx := context.WithValue(bg, traceKey, "t-123")
	resp, err := epUser.Call(reqCtx, b, userReq{ID: 42})
	if err != nil || resp.Name != "u-42:t-123" {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}

	// Business error propagation
	if _, err = epUser.Call(bg, b, userReq{ID: 0}); !errors.Is(err, errNotFound) {
		t.Fatalf("expected errNotFound, got %v", err)
	}

	// Nil interface reply
	epPolicy := NewEndpoint[string, policy]("test.rpc.policy")
	if _, err := epPolicy.Serve(bg, b, func(context.Context, string) (policy, error) {
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	gotPolicy, err := epPolicy.Call(bg, b, "guest")
	if err != nil || gotPolicy != nil {
		t.Fatalf("expected (nil, nil), got (%v, %v)", gotPolicy, err)
	}

	// Caller cancellation propagates to server handler
	epWait := NewEndpoint[int, int]("test.rpc.waitcancel")
	canceledCh := make(chan struct{}, 1)
	if _, err := epWait.Serve(bg, b, func(ctx context.Context, _ int) (int, error) {
		<-ctx.Done()
		canceledCh <- struct{}{}
		return 0, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(bg)
	errCh := make(chan error, 1)
	go func() {
		_, e := epWait.Call(cctx, b, 1)
		errCh <- e
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()
	if err := take(t, errCh); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	take(t, canceledCh)
}

func TestEndpointTimeoutAndOverload(t *testing.T) {
	b := newTest(t, Options{RequestTimeout: 30 * time.Millisecond, MaxPendingRequests: 1, MaxPendingMessages: 2})
	epSlow := NewEndpoint[int, string]("test.rpc.slow")
	if _, err := epSlow.Serve(bg, b, func(ctx context.Context, _ int) (string, error) {
		select {
		case <-time.After(80 * time.Millisecond):
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	// No caller deadline -> RequestTimeout applies (30ms).
	if _, err := epSlow.Call(bg, b, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	// Explicit longer deadline overrides RequestTimeout.
	lctx, cancel := context.WithTimeout(bg, 500*time.Millisecond)
	defer cancel()
	got, err := epSlow.Call(lctx, b, 1)
	if err != nil || got != "done" {
		t.Fatalf("expected done, got (%q, %v)", got, err)
	}

	// MaxPendingRequests overload
	epHold := NewEndpoint[int, int]("test.rpc.hold")
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	_, _ = epHold.Serve(bg, b, func(context.Context, int) (int, error) { close(entered); <-release; return 1, nil })
	go func() { _, _ = epHold.Call(bg, b, 1) }()
	take(t, entered)
	if _, err := epHold.Call(bg, b, 2); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
}

func TestPanicIsolationAndOnPanic(t *testing.T) {
	got := make(chan PanicInfo, 2)
	next := make(chan struct{}, 1)
	var b *Bus
	b = newTest(t, Options{
		RequestTimeout: 5 * time.Second,
		OnPanic: func(p PanicInfo) {
			_ = b.Stats() // verify OnPanic runs outside lock
			got <- p
			panic("hook panic must be isolated")
		},
	})

	// Topic handler panic
	tp := NewTopic[int]("test.panic.topic")
	var calls atomic.Int32
	if _, err := tp.QueueSubscribe(bg, b, "workers", func(context.Context, int) {
		if calls.Add(1) == 1 {
			panic("topic boom")
		}
		next <- struct{}{}
	}); err != nil {
		t.Fatal(err)
	}
	_ = tp.Publish(bg, b, 1)
	_ = tp.Publish(bg, b, 2)
	info := take(t, got)
	if info.Subject != "test.panic.topic" || info.Queue != "workers" || info.Value != "topic boom" || len(info.Stack) == 0 {
		t.Fatalf("unexpected panic info: %+v", info)
	}
	take(t, next)

	// Endpoint handler panic fails fast with ErrHandlerPanic
	ep := NewEndpoint[int, int]("test.panic.rpc")
	_, _ = ep.Serve(bg, b, func(context.Context, int) (int, error) { panic("rpc boom") })
	start := time.Now()
	_, err := ep.Call(bg, b, 1)
	if !errors.Is(err, ErrHandlerPanic) {
		t.Fatalf("expected ErrHandlerPanic, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("expected fast fail, took %v", time.Since(start))
	}
	rpcInfo := take(t, got)
	if rpcInfo.Subject != "test.panic.rpc" || rpcInfo.Value != "rpc boom" {
		t.Fatalf("unexpected rpc panic info: %+v", rpcInfo)
	}
	if b.Stats().HandlerPanics != 2 {
		t.Fatalf("expected HandlerPanics=2, got %+v", b.Stats())
	}
}

func TestCloseAndConcurrentLifecycle(t *testing.T) {
	// Close timeout keeps Closing state and wakes pending calls with ErrClosed.
	b := newTest(t, Options{})
	ep := NewEndpoint[int, int]("test.close.block")
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	_, _ = ep.Serve(bg, b, func(context.Context, int) (int, error) { close(entered); <-release; return 1, nil })
	errCh := make(chan error, 1)
	go func() { _, e := ep.Call(bg, b, 1); errCh <- e }()
	take(t, entered)

	canceled, cancel := context.WithCancel(bg)
	cancel()
	if err := b.Close(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := take(t, errCh); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
	if st := b.Stats(); st.State != Closing {
		t.Fatal(st)
	}
	once.Do(func() { close(release) })
	if err := b.Close(bg); err != nil {
		t.Fatal(err)
	}
	if st := b.Stats(); st.State != Closed || st.Workers != 0 || st.PendingRequests != 0 {
		t.Fatal(st)
	}

	// Concurrent lifecycle stress
	b2 := newTest(t, Options{MaxSubscriptions: 64})
	tp := NewTopic[string]("test.concurrent.lifecycle")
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
				s, e := tp.QueueSubscribe(bg, b2, fmt.Sprintf("g%d", i%3), func(context.Context, string) {})
				if e != nil {
					if !errors.Is(e, ErrClosed) && !errors.Is(e, ErrOverloaded) {
						errorsSeen.Add(1)
					}
					continue
				}
				if e = tp.Publish(bg, b2, "x"); e != nil && !errors.Is(e, ErrClosed) {
					errorsSeen.Add(1)
				}
				s.Unsubscribe()
			}
		}(i)
	}
	close(start)
	for i := 0; i < 12; i++ {
		take(t, progress)
	}
	if err := b2.Close(bg); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if st := b2.Stats(); st.PendingMessages != 0 || st.Workers != 0 || st.Subscriptions != 0 || errorsSeen.Load() != 0 {
		t.Fatal(st, errorsSeen.Load())
	}
}

func TestNegativeOptionsAndPostClose(t *testing.T) {
	badOpts := []Options{
		{MaxPendingMessages: -1},
		{MaxSubscriptions: -1},
		{MaxPendingRequests: -1},
		{RequestTimeout: -time.Second},
	}
	for _, o := range badOpts {
		if _, err := New(o); err == nil {
			t.Fatalf("expected error for invalid options %+v", o)
		}
	}

	b, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-b.Done():
		t.Fatal("Done closed before Close")
	default:
	}
	if err := b.Close(bg); err != nil {
		t.Fatal(err)
	}
	take(t, b.Done())

	tp := NewTopic[int]("test.closed.topic")
	ep := NewEndpoint[int, int]("test.closed.ep")
	if err := tp.Publish(bg, b, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after Close: got %v", err)
	}
	if _, err := tp.Subscribe(bg, b, func(context.Context, int) {}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe after Close: got %v", err)
	}
	if _, err := ep.Call(bg, b, 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Call after Close: got %v", err)
	}
	if _, err := ep.Serve(bg, b, func(context.Context, int) (int, error) { return 0, nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Serve after Close: got %v", err)
	}
}

func TestSubscriptionAccessorsAndContextCancel(t *testing.T) {
	b := newTest(t, Options{})
	tp := NewTopic[int]("test.sub.accessors")
	ep := NewEndpoint[int, int]("test.ep.accessors")

	entered := make(chan struct{})
	canceled := make(chan struct{})
	s1, err := tp.Subscribe(bg, b, func(ctx context.Context, _ int) {
		close(entered)
		<-ctx.Done()
		close(canceled)
	})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := tp.QueueSubscribe(bg, b, "q1", func(context.Context, int) {})
	if err != nil {
		t.Fatal(err)
	}
	s3, err := ep.Serve(bg, b, func(context.Context, int) (int, error) { return 0, nil })
	if err != nil {
		t.Fatal(err)
	}

	if s1.Subject() != "test.sub.accessors" || s1.Queue() != "" {
		t.Fatalf("unexpected s1: %q %q", s1.Subject(), s1.Queue())
	}
	if s2.Subject() != "test.sub.accessors" || s2.Queue() != "q1" {
		t.Fatalf("unexpected s2: %q %q", s2.Subject(), s2.Queue())
	}
	if s3.Subject() != "test.ep.accessors" || s3.Queue() != "" {
		t.Fatalf("unexpected s3: %q %q", s3.Subject(), s3.Queue())
	}

	if err := tp.Publish(bg, b, 1); err != nil {
		t.Fatal(err)
	}
	take(t, entered)
	s1.Unsubscribe()
	take(t, canceled)
	take(t, s1.Done())
}

func TestRPCStatsAccounting(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 1, MaxPendingRequests: 2})
	epMissing := NewEndpoint[int, int]("test.stats.missing")
	if _, err := epMissing.Call(bg, b, 1); !errors.Is(err, ErrNoResponders) {
		t.Fatalf("expected ErrNoResponders, got %v", err)
	}

	// Normal reply -> Replies=1
	epOK := NewEndpoint[int, int]("test.stats.ok")
	_, _ = epOK.Serve(bg, b, func(_ context.Context, v int) (int, error) { return v + 1, nil })
	if v, err := epOK.Call(bg, b, 1); err != nil || v != 2 {
		t.Fatalf("got (%d, %v)", v, err)
	}

	// Timeout + late reply -> RequestTimeouts=1, LateReplies=1
	epLate := NewEndpoint[int, int]("test.stats.late")
	lateEntered := make(chan struct{})
	lateRelease := make(chan struct{})
	lateDone := make(chan struct{})
	_, _ = epLate.Serve(bg, b, func(context.Context, int) (int, error) {
		close(lateEntered)
		<-lateRelease
		defer close(lateDone)
		return 1, nil
	})
	tctx, tcancel := context.WithTimeout(bg, 15*time.Millisecond)
	defer tcancel()
	if _, err := epLate.Call(tctx, b, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	take(t, lateEntered)
	// Server is busy (MaxPendingMessages=1) -> RequestOverloaded=1
	if _, err := epLate.Call(bg, b, 2); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
	close(lateRelease)
	take(t, lateDone)

	// Caller cancel while server is still blocked -> RequestCanceled=1
	epCancel := NewEndpoint[int, int]("test.stats.cancel")
	cancelEntered := make(chan struct{})
	cancelRelease := make(chan struct{})
	cancelDone := make(chan struct{})
	_, _ = epCancel.Serve(bg, b, func(context.Context, int) (int, error) {
		close(cancelEntered)
		<-cancelRelease
		defer close(cancelDone)
		return 0, nil
	})
	cctx, ccancel := context.WithCancel(bg)
	errCh := make(chan error, 1)
	go func() { _, e := epCancel.Call(cctx, b, 1); errCh <- e }()
	take(t, cancelEntered)
	ccancel()
	if err := take(t, errCh); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	close(cancelRelease)
	take(t, cancelDone)

	// Wait briefly for worker post-return stats update.
	deadline := time.Now().Add(time.Second)
	for b.Stats().PendingMessages != 0 || b.Stats().LateReplies < 2 {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	st := b.Stats()
	if st.NoResponders != 1 || st.Replies != 1 || st.RequestTimeouts != 1 || st.RequestCanceled != 1 || st.RequestOverloaded != 1 || st.LateReplies != 2 {
		t.Fatalf("unexpected RPC stats: %+v", st)
	}
}

type benchEvent struct {
	OrderID int64
	UserID  int64
	Amount  int64
	Payload []byte
}

var (
	benchTopic       = NewTopic[*benchEvent]("bench.publish")
	benchFanoutTopic = NewTopic[*benchEvent]("bench.fanout")
	benchQueueTopic  = NewTopic[*benchEvent]("bench.queue")
	benchEP          = NewEndpoint[*benchEvent, *benchEvent]("bench.rpc")
	benchEPParallel  = NewEndpoint[*benchEvent, *benchEvent]("bench.rpc.par")
)

func BenchmarkPublish(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	done := make(chan struct{}, 1)
	if _, e = benchTopic.Subscribe(bg, bus, func(context.Context, *benchEvent) { done <- struct{}{} }); e != nil {
		b.Fatal(e)
	}
	evt := &benchEvent{OrderID: 1, UserID: 2, Amount: 100, Payload: make([]byte, 128)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if e = benchTopic.Publish(bg, bus, evt); e != nil {
			b.Fatal(e)
		}
		<-done
	}
	b.StopTimer()
}

func BenchmarkPublishFanout4KB(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	const subs = 8
	done := make(chan struct{}, subs)
	for i := 0; i < subs; i++ {
		if _, e = benchFanoutTopic.Subscribe(bg, bus, func(context.Context, *benchEvent) { done <- struct{}{} }); e != nil {
			b.Fatal(e)
		}
	}
	evt := &benchEvent{OrderID: 1, UserID: 2, Amount: 100, Payload: make([]byte, 4096)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if e = benchFanoutTopic.Publish(bg, bus, evt); e != nil {
			b.Fatal(e)
		}
		for j := 0; j < subs; j++ {
			<-done
		}
	}
	b.StopTimer()
}

func BenchmarkQueuePublish(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	done := make(chan struct{}, 64)
	for i := 0; i < 4; i++ {
		if _, e = benchQueueTopic.QueueSubscribe(bg, bus, "workers", func(context.Context, *benchEvent) { done <- struct{}{} }); e != nil {
			b.Fatal(e)
		}
	}
	evt := &benchEvent{OrderID: 1, UserID: 2, Amount: 100, Payload: make([]byte, 128)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if e = benchQueueTopic.Publish(bg, bus, evt); e != nil {
			b.Fatal(e)
		}
		<-done
	}
	b.StopTimer()
}

func BenchmarkCall(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	resp := &benchEvent{OrderID: 1, UserID: 2, Amount: 100}
	if _, e = benchEP.Serve(bg, bus, func(context.Context, *benchEvent) (*benchEvent, error) {
		return resp, nil
	}); e != nil {
		b.Fatal(e)
	}
	req := &benchEvent{OrderID: 1, UserID: 2}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, e = benchEP.Call(bg, bus, req); e != nil {
			b.Fatal(e)
		}
	}
	b.StopTimer()
}

func BenchmarkCallParallel(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	resp := &benchEvent{OrderID: 1, UserID: 2, Amount: 100}
	for i := 0; i < 4; i++ {
		if _, e = benchEPParallel.Serve(bg, bus, func(context.Context, *benchEvent) (*benchEvent, error) {
			return resp, nil
		}); e != nil {
			b.Fatal(e)
		}
	}
	req := &benchEvent{OrderID: 1, UserID: 2}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, e := benchEPParallel.Call(bg, bus, req); e != nil {
				b.Error(e)
				return
			}
		}
	})
	b.StopTimer()
}
