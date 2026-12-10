package msgbus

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

	// Identical re-declaration is allowed (including non-comparable payload types).
	t1 := NewTopic[int]("test.declare.ok")
	t2 := NewTopic[int]("test.declare.ok")
	if t1.Subject() != "test.declare.ok" || t2.Subject() != "test.declare.ok" {
		t.Fatal("unexpected subject")
	}
	_ = NewTopic[[]byte]("test.declare.slice")
	_ = NewTopic[[]byte]("test.declare.slice")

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
	if _, err := zeroTopic.Subscribe(bg, b, nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject even with nil handler, got %v", err)
	}
	if _, err := zeroTopic.QueueSubscribe(bg, b, "", nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject even with bad queue/nil handler, got %v", err)
	}
	if _, err := zeroEP.Call(bg, b, 1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject, got %v", err)
	}
	if _, err := zeroEP.Serve(bg, b, nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("expected ErrInvalidSubject even with nil handler, got %v", err)
	}

	tp := NewTopic[int]("test.valid.sub")
	ep := NewEndpoint[int, int]("test.valid.ep")
	if _, err := tp.Subscribe(bg, b, nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("expected ErrInvalidHandler, got %v", err)
	}
	if _, err := tp.QueueSubscribe(bg, b, "q", nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("expected ErrInvalidHandler, got %v", err)
	}
	if _, err := ep.Serve(bg, b, nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("expected ErrInvalidHandler, got %v", err)
	}
	for _, badQueue := range []string{"", "bad queue", strings.Repeat("q", MaxQueueLength+1)} {
		if _, err := tp.QueueSubscribe(bg, b, badQueue, func(context.Context, int) {}); !errors.Is(err, ErrInvalidQueue) {
			t.Fatalf("queue %q: expected ErrInvalidQueue, got %v", badQueue, err)
		}
	}

	canceled, cancel := context.WithCancel(bg)
	cancel()
	if err := tp.Publish(canceled, b, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := tp.Subscribe(canceled, b, func(context.Context, int) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := ep.Serve(canceled, b, func(context.Context, int) (int, error) { return 0, nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := ep.Call(canceled, b, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	s, err := tp.Subscribe(bg, b, func(context.Context, int) {})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tp.Subscribe(bg, b, func(context.Context, int) {}); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
	if _, err := ep.Serve(bg, b, func(context.Context, int) (int, error) { return 0, nil }); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
	s.Unsubscribe()
	s.Unsubscribe() // idempotent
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

func TestBackpressureAndSkipFullQueue(t *testing.T) {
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

	// Skip full queue member
	b2 := newTest(t, Options{MaxPendingMessages: 1})
	qtp := NewTopic[int]("test.skipfull")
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
			return userResp{Name: "ignored-on-err"}, errNotFound
		}
		trace, _ := ctx.Value(traceKey).(string)
		return userResp{Name: fmt.Sprintf("u-%d:%s", req.ID, trace)}, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Endpoint servers must not inflate Topic QueueGroups stats.
	if st := b.Stats(); st.QueueGroups != 0 || st.Subjects != 1 {
		t.Fatalf("unexpected stats with 1 endpoint server: %+v", st)
	}

	// Success + context value propagation
	reqCtx := context.WithValue(bg, traceKey, "t-123")
	resp, err := epUser.Call(reqCtx, b, userReq{ID: 42})
	if err != nil || resp.Name != "u-42:t-123" {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}

	// Business error propagation zeroes response
	if got, err := epUser.Call(bg, b, userReq{ID: 0}); !errors.Is(err, errNotFound) || got.Name != "" {
		t.Fatalf("expected zero resp and errNotFound, got (%+v, %v)", got, err)
	}

	// Nil interface request and reply
	epPolicy := NewEndpoint[policy, policy]("test.rpc.policy")
	if _, err := epPolicy.Serve(bg, b, func(_ context.Context, p policy) (policy, error) {
		return p, nil
	}); err != nil {
		t.Fatal(err)
	}
	gotPolicy, err := epPolicy.Call(bg, b, nil)
	if err != nil || gotPolicy != nil {
		t.Fatalf("expected (nil, nil), got (%v, %v)", gotPolicy, err)
	}

	// Caller cancellation propagates deterministically to server handler
	epWait := NewEndpoint[int, int]("test.rpc.waitcancel")
	enteredCh := make(chan struct{})
	canceledCh := make(chan struct{}, 1)
	if _, err := epWait.Serve(bg, b, func(ctx context.Context, _ int) (int, error) {
		close(enteredCh)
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
	take(t, enteredCh)
	cancel()
	if err := take(t, errCh); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	take(t, canceledCh)
}

func TestEndpointIdlePreferenceAvoidsHOLBlocking(t *testing.T) {
	b := newTest(t, Options{MaxPendingMessages: 256})
	ep := NewEndpoint[int, int]("test.rpc.idlepref")

	slowEntered := make(chan struct{})
	slowRelease := make(chan struct{})
	defer close(slowRelease)

	// Server 1 blocks on its first request (busy, count == 1, far below MaxPendingMessages).
	if _, err := ep.Serve(bg, b, func(_ context.Context, v int) (int, error) {
		close(slowEntered)
		<-slowRelease
		return v, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Server 2 is fast and idle.
	if _, err := ep.Serve(bg, b, func(_ context.Context, v int) (int, error) {
		return v * 10, nil
	}); err != nil {
		t.Fatal(err)
	}

	go func() { _, _ = ep.Call(bg, b, 1) }()
	take(t, slowEntered)

	// All subsequent sequential calls should skip busy Server 1 and run immediately on idle Server 2.
	for i := 2; i <= 10; i++ {
		ctx, cancel := context.WithTimeout(bg, 200*time.Millisecond)
		got, err := ep.Call(ctx, b, i)
		cancel()
		if err != nil || got != i*10 {
			t.Fatalf("call %d: expected %d, got (%d, %v)", i, i*10, got, err)
		}
	}
}

func TestEndpointUnsubscribeQueuedCalls(t *testing.T) {
	// 1. Last server unsubscribes with a queued call -> fails fast with ErrNoResponders (does not hang until timeout).
	b := newTest(t, Options{RequestTimeout: 5 * time.Second, MaxPendingMessages: 4})
	ep := NewEndpoint[int, int]("test.rpc.unsub.failfast")

	entered1 := make(chan struct{})
	release1 := make(chan struct{})
	var once1 sync.Once
	defer once1.Do(func() { close(release1) })

	s1, err := ep.Serve(bg, b, func(_ context.Context, v int) (int, error) {
		close(entered1)
		<-release1
		return v, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	call1Err := make(chan error, 1)
	go func() {
		_, e := ep.Call(bg, b, 1)
		call1Err <- e
	}()
	take(t, entered1)

	call2Err := make(chan error, 1)
	go func() {
		_, e := ep.Call(bg, b, 2)
		call2Err <- e
	}()
	// Wait until Call #2 is queued in s1's mailbox.
	deadline := time.Now().Add(time.Second)
	for b.Stats().PendingMessages < 2 {
		if time.Now().After(deadline) {
			t.Fatal("call 2 did not enqueue")
		}
		time.Sleep(time.Microsecond)
	}

	start := time.Now()
	s1.Unsubscribe()
	if err := take(t, call2Err); !errors.Is(err, ErrNoResponders) {
		t.Fatalf("expected queued call to fail fast with ErrNoResponders, got %v", err)
	}
	// Stats must already reflect abort before Call returned.
	if st := b.Stats(); st.NoResponders != 1 || st.Discarded != 1 {
		t.Fatalf("expected immediate NoResponders=1 Discarded=1, got %+v", st)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("unsubscribe fail-fast took too long: %v", time.Since(start))
	}
	once1.Do(func() { close(release1) })
	if err := take(t, call1Err); err != nil {
		t.Fatalf("call 1 unexpected err: %v", err)
	}
	take(t, s1.Done())
	if st := b.Stats(); st.PendingMessages != 0 || st.PendingRequests != 0 || st.Workers != 0 {
		t.Fatalf("unexpected post-unsubscribe stats: %+v", st)
	}

	// 2. Multi-server: sA unsubscribes with a queued call while sB is still serving -> fails over to sB and succeeds!
	b2 := newTest(t, Options{MaxPendingMessages: 4})
	epFailover := NewEndpoint[int, int]("test.rpc.unsub.failover")

	enteredA := make(chan struct{})
	releaseA := make(chan struct{})
	var onceA sync.Once
	defer onceA.Do(func() { close(releaseA) })
	call1ADone := make(chan error, 1)
	call2BDone := make(chan error, 1)
	enteredB := make(chan struct{})
	releaseB := make(chan struct{})
	var onceB sync.Once
	defer onceB.Do(func() { close(releaseB) })

	sA, err := epFailover.Serve(bg, b2, func(_ context.Context, v int) (int, error) {
		close(enteredA)
		<-releaseA
		return v + 100, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var bCalls atomic.Int32
	_, err = epFailover.Serve(bg, b2, func(_ context.Context, v int) (int, error) {
		if bCalls.Add(1) == 1 {
			close(enteredB)
			<-releaseB
		}
		return v + 200, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	go func() { _, e := epFailover.Call(bg, b2, 1); call1ADone <- e }()
	take(t, enteredA)
	go func() { _, e := epFailover.Call(bg, b2, 2); call2BDone <- e }()
	take(t, enteredB)

	// Both servers are busy; Call #3 queues onto sA (round-robin index 0).
	type callRes struct {
		v   int
		err error
	}
	call3Ch := make(chan callRes, 1)
	go func() {
		v, e := epFailover.Call(bg, b2, 3)
		call3Ch <- callRes{v: v, err: e}
	}()
	deadline = time.Now().Add(time.Second)
	for b2.Stats().PendingMessages < 3 {
		if time.Now().After(deadline) {
			t.Fatal("call 3 did not enqueue")
		}
		time.Sleep(time.Microsecond)
	}

	// Unsubscribe sA -> Call #3 fails over to sB; release sB and sA so all 3 calls complete.
	sA.Unsubscribe()
	onceB.Do(func() { close(releaseB) })
	got3 := take(t, call3Ch)
	if got3.err != nil || got3.v != 203 {
		t.Fatalf("expected failover response 203 from sB, got %+v", got3)
	}
	onceA.Do(func() { close(releaseA) })
	if err := take(t, call1ADone); err != nil {
		t.Fatal(err)
	}
	if err := take(t, call2BDone); err != nil {
		t.Fatal(err)
	}
	if st := b2.Stats(); st.Discarded != 0 || st.Enqueued != 3 || st.Handled != 3 || st.Replies != 3 || st.PendingMessages != 0 {
		t.Fatalf("expected failover without Discarded or duplicate Enqueued, got %+v", st)
	}

	// 3. Multi-server failover when remaining server is full -> fails fast with ErrOverloaded.
	epFull := NewEndpoint[int, int]("test.rpc.unsub.overloaded")
	b3 := newTest(t, Options{MaxPendingMessages: 2})
	holdX := make(chan struct{})
	defer close(holdX)
	holdY := make(chan struct{})
	defer close(holdY)
	inX := make(chan struct{})
	inY := make(chan struct{})

	sX, _ := epFull.Serve(bg, b3, func(context.Context, int) (int, error) { close(inX); <-holdX; return 1, nil })
	_, _ = epFull.Serve(bg, b3, func(context.Context, int) (int, error) { close(inY); <-holdY; return 2, nil })

	go func() { _, _ = epFull.Call(bg, b3, 1) }()
	take(t, inX)
	go func() { _, _ = epFull.Call(bg, b3, 2) }()
	take(t, inY)

	errQ1 := make(chan error, 1)
	errQ2 := make(chan error, 1)
	go func() { _, e := epFull.Call(bg, b3, 3); errQ1 <- e }()
	go func() { _, e := epFull.Call(bg, b3, 4); errQ2 <- e }()
	deadline = time.Now().Add(time.Second)
	for b3.Stats().PendingMessages < 4 {
		if time.Now().After(deadline) {
			t.Fatal("queued calls did not reach 4")
		}
		time.Sleep(time.Microsecond)
	}
	// sX has 1 queued call and sY is at capacity (2/2); unsubscribing sX must fail its queued call with ErrOverloaded.
	sX.Unsubscribe()
	select {
	case e := <-errQ1:
		if !errors.Is(e, ErrOverloaded) {
			t.Fatalf("expected ErrOverloaded, got %v", e)
		}
	case e := <-errQ2:
		if !errors.Is(e, ErrOverloaded) {
			t.Fatalf("expected ErrOverloaded, got %v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ErrOverloaded")
	}
}

func TestSelfUnsubscribeInHandler(t *testing.T) {
	b := newTest(t, Options{})
	tp := NewTopic[int]("test.self.unsub.topic")
	var sub *Subscription
	var count atomic.Int32
	ready := make(chan struct{})

	var err error
	sub, err = tp.Subscribe(bg, b, func(context.Context, int) {
		<-ready
		count.Add(1)
		sub.Unsubscribe()
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = tp.Publish(bg, b, 1)
	_ = tp.Publish(bg, b, 2)
	close(ready)
	take(t, sub.Done())

	if count.Load() != 1 {
		t.Fatalf("expected exactly 1 execution before self-unsubscribe, got %d", count.Load())
	}
	if st := b.Stats(); st.PendingMessages != 0 || st.Workers != 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// Endpoint server self-unsubscribe during Call
	ep := NewEndpoint[int, int]("test.self.unsub.ep")
	var epSub *Subscription
	epReady := make(chan struct{})
	epSub, err = ep.Serve(bg, b, func(_ context.Context, v int) (int, error) {
		<-epReady
		epSub.Unsubscribe()
		return v + 1, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	close(epReady)
	got, err := ep.Call(bg, b, 10)
	if err != nil || got != 11 {
		t.Fatalf("expected (11, nil), got (%d, %v)", got, err)
	}
	take(t, epSub.Done())
	if _, err := ep.Call(bg, b, 10); !errors.Is(err, ErrNoResponders) {
		t.Fatalf("expected ErrNoResponders after self-unsubscribe, got %v", err)
	}
}

func TestEndpointTimeoutAndOverload(t *testing.T) {
	b := newTest(t, Options{RequestTimeout: 30 * time.Millisecond, MaxPendingRequests: 1, MaxPendingMessages: 2})
	epSlow := NewEndpoint[int, string]("test.rpc.slow")
	if _, err := epSlow.Serve(bg, b, func(ctx context.Context, _ int) (string, error) {
		select {
		case <-time.After(120 * time.Millisecond):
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
	lctx, cancel := context.WithTimeout(bg, time.Second)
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
	// Idle bus closes synchronously even with an already-canceled ctx.
	idleBus, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(bg)
	cancel()
	if err := idleBus.Close(canceled); err != nil {
		t.Fatalf("expected nil closing idle bus, got %v", err)
	}
	if st := idleBus.Stats(); st.State != Closed {
		t.Fatalf("expected Closed, got %+v", st)
	}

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

func TestEndpointSequentialSingleSlotAndStatsVisibility(t *testing.T) {
	// MaxPendingMessages=1 + OnPanic=nil: sequential Calls on one goroutine must
	// never hit spurious ErrOverloaded, and Stats() must be up-to-date immediately
	// upon every Call return (happens-before via c.reply).
	b := newTest(t, Options{MaxPendingMessages: 1})
	ep := NewEndpoint[int, int]("test.rpc.seq.singleslot")
	if _, err := ep.Serve(bg, b, func(_ context.Context, v int) (int, error) {
		if v < 0 {
			panic("single-slot boom")
		}
		return v + 1, nil
	}); err != nil {
		t.Fatal(err)
	}

	const rounds = 2000
	for i := 1; i <= rounds; i++ {
		got, err := ep.Call(bg, b, i)
		if err != nil || got != i+1 {
			t.Fatalf("round %d: expected (%d, nil), got (%d, %v)", i, i+1, got, err)
		}
		st := b.Stats()
		if st.PendingMessages != 0 || st.PendingRequests != 0 || st.Handled != uint64(i) || st.Replies != uint64(i) {
			t.Fatalf("round %d: stale stats immediately after Call: %+v", i, st)
		}
	}

	if _, err := ep.Call(bg, b, -1); !errors.Is(err, ErrHandlerPanic) {
		t.Fatalf("expected ErrHandlerPanic, got %v", err)
	}
	st := b.Stats()
	if st.HandlerPanics != 1 || st.PendingMessages != 0 || st.PendingRequests != 0 || st.Handled != rounds+1 || st.Replies != rounds+1 {
		t.Fatalf("stale panic stats immediately after Call: %+v", st)
	}
}

func TestEndpointConcurrentLifecycle(t *testing.T) {
	b := newTest(t, Options{
		MaxSubscriptions:   32,
		MaxPendingMessages: 2,
		MaxPendingRequests: 64,
		RequestTimeout:     30 * time.Millisecond,
	})
	ep := NewEndpoint[int, int]("test.rpc.concurrent.lifecycle")

	var wg sync.WaitGroup
	start := make(chan struct{})
	progress := make(chan struct{}, 16)
	var badErrors atomic.Int32

	// Churn servers: Serve + brief work + Unsubscribe (exercising failover & abort races).
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 60; j++ {
				if j == 1 {
					progress <- struct{}{}
				}
				sub, err := ep.Serve(bg, b, func(ctx context.Context, v int) (int, error) {
					if v%7 == 0 {
						select {
						case <-time.After(200 * time.Microsecond):
						case <-ctx.Done():
							return 0, ctx.Err()
						}
					}
					return v * 2, nil
				})
				if err != nil {
					if !errors.Is(err, ErrClosed) && !errors.Is(err, ErrOverloaded) {
						badErrors.Add(1)
					}
					continue
				}
				time.Sleep(100 * time.Microsecond)
				sub.Unsubscribe()
			}
		}()
	}

	// Concurrent callers: Call + occasional caller cancellation.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for j := 0; j < 80; j++ {
				if j == 1 {
					progress <- struct{}{}
				}
				ctx := bg
				var cancel context.CancelFunc
				if j%5 == 0 {
					ctx, cancel = context.WithTimeout(bg, 2*time.Millisecond)
				}
				got, err := ep.Call(ctx, b, id+j)
				if cancel != nil {
					cancel()
				}
				if err == nil {
					if got != (id+j)*2 {
						badErrors.Add(1)
					}
					continue
				}
				if !errors.Is(err, ErrClosed) &&
					!errors.Is(err, ErrNoResponders) &&
					!errors.Is(err, ErrOverloaded) &&
					!errors.Is(err, context.DeadlineExceeded) &&
					!errors.Is(err, context.Canceled) {
					badErrors.Add(1)
				}
			}
		}(i)
	}

	close(start)
	for i := 0; i < 16; i++ {
		take(t, progress)
	}
	time.Sleep(5 * time.Millisecond)
	if err := b.Close(bg); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	st := b.Stats()
	if badErrors.Load() != 0 ||
		st.State != Closed ||
		st.Workers != 0 ||
		st.Subscriptions != 0 ||
		st.Subjects != 0 ||
		st.PendingMessages != 0 ||
		st.PendingRequests != 0 ||
		st.Enqueued != st.Handled+st.Discarded {
		t.Fatalf("badErrors=%d stats=%+v", badErrors.Load(), st)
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

	// Timeout + late reply -> RequestTimeouts=1, LateReplies=1 (deterministic handshake)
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
	tctx, tcancel := context.WithTimeout(bg, 25*time.Millisecond)
	defer tcancel()
	lateErrCh := make(chan error, 1)
	go func() {
		_, e := epLate.Call(tctx, b, 1)
		lateErrCh <- e
	}()
	take(t, lateEntered)
	if err := take(t, lateErrCh); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	// Server is busy (MaxPendingMessages=1) -> RequestOverloaded=1 (and Dropped must remain 0)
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

	// Queued call canceled before worker dequeues it -> Discarded=1
	b2 := newTest(t, Options{MaxPendingMessages: 2})
	epSkip := NewEndpoint[int, int]("test.stats.skipabandoned")
	skipEntered := make(chan struct{})
	skipRelease := make(chan struct{})
	_, _ = epSkip.Serve(bg, b2, func(context.Context, int) (int, error) {
		close(skipEntered)
		<-skipRelease
		return 1, nil
	})
	call1Done := make(chan error, 1)
	go func() { _, e := epSkip.Call(bg, b2, 1); call1Done <- e }()
	take(t, skipEntered)

	qCtx, qCancel := context.WithCancel(bg)
	call2Done := make(chan error, 1)
	go func() { _, e := epSkip.Call(qCtx, b2, 2); call2Done <- e }()
	deadline := time.Now().Add(time.Second)
	for b2.Stats().PendingMessages < 2 {
		if time.Now().After(deadline) {
			t.Fatal("queued call did not enqueue")
		}
		time.Sleep(time.Microsecond)
	}
	qCancel()
	if err := take(t, call2Done); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	close(skipRelease)
	if err := take(t, call1Done); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(time.Second)
	for b2.Stats().Discarded < 1 || b2.Stats().PendingMessages != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("expected skipped call to be discarded: %+v", b2.Stats())
		}
		time.Sleep(time.Millisecond)
	}

	// Wait briefly for worker post-return stats update on b.
	deadline = time.Now().Add(time.Second)
	for b.Stats().PendingMessages != 0 || b.Stats().LateReplies < 2 {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	st := b.Stats()
	if st.NoResponders != 1 || st.Replies != 1 || st.RequestTimeouts != 1 || st.RequestCanceled != 1 || st.RequestOverloaded != 1 || st.LateReplies != 2 || st.Dropped != 0 {
		t.Fatalf("unexpected RPC stats: %+v", st)
	}
}

type benchEvent struct {
	OrderID int64
	UserID  int64
	Amount  int64
	Payload []byte
}

type benchValueEvent struct {
	OrderID int64
	UserID  int64
	Amount  int64
}

var (
	benchTopic       = NewTopic[*benchEvent]("bench.publish")
	benchValueTopic  = NewTopic[benchValueEvent]("bench.publish.val")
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

func BenchmarkPublishValue(b *testing.B) {
	bus, e := New(Options{})
	if e != nil {
		b.Fatal(e)
	}
	defer bus.Close(bg)
	done := make(chan struct{}, 1)
	if _, e = benchValueTopic.Subscribe(bg, bus, func(context.Context, benchValueEvent) { done <- struct{}{} }); e != nil {
		b.Fatal(e)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		evt := benchValueEvent{OrderID: int64(i), UserID: 2, Amount: 100}
		if e = benchValueTopic.Publish(bg, bus, evt); e != nil {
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
