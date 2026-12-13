package msgbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEndpointCallAndAsync(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpc"), 0)
	must(t)(ep.Serve(func(_ context.Context, v int) (int, error) { return v + 1, nil }))

	got, err := ep.Call(bg, 41)
	if err != nil || got != 42 {
		t.Fatalf("got (%d, %v)", got, err)
	}

	rep := ep.CallAsync(bg, 1)
	select {
	case <-rep.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("reply never completed")
	}
	for i := 0; i < 2; i++ { // Result can be read repeatedly
		if got, err := rep.Result(); err != nil || got != 2 {
			t.Fatalf("got (%d, %v)", got, err)
		}
	}
	// Handled is counted just after the handler returns, so it can trail the reply.
	waitFor(t, "stats", func() bool { return ep.Stats().Handled == 2 })
	if st := ep.Stats(); st.Kind != "Endpoint" || st.Members != 1 || st.Published != 2 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

var bg = context.Background()

var errBusiness = errors.New("business failure")

func TestEndpointBusinessErrorPassesThrough(t *testing.T) {
	ep := NewEndpoint[int, string](subj("rpcerr"), 0)
	must(t)(ep.Serve(func(context.Context, int) (string, error) {
		return "partial", errors.Join(errBusiness, errors.New("detail"))
	}))
	got, err := ep.Call(bg, 1)
	if !errors.Is(err, errBusiness) {
		t.Fatalf("errors.Is lost the business error: %v", err)
	}
	if got != "" {
		t.Fatalf("Resp must be the zero value on error, got %q", got)
	}
}

func TestEndpointNoResponders(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcnone"), 0)
	if _, err := ep.Call(bg, 1); !errors.Is(err, ErrNoResponders) {
		t.Fatalf("got %v", err)
	}
	if st := ep.Stats(); st.Published != 1 || st.Discarded != 1 {
		t.Fatalf("unexpected stats %+v", st)
	}

	// Requests queued behind a busy server fail fast when the last server leaves.
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	s := must(t)(ep.Serve(func(context.Context, int) (int, error) {
		entered <- struct{}{}
		<-g
		return 0, nil
	}))
	first := ep.CallAsync(bg, 1)
	take(t, entered)
	queued := []*Reply[int]{ep.CallAsync(bg, 2), ep.CallAsync(bg, 3)}
	s.Unsubscribe()
	for i, r := range queued {
		if _, err := r.Result(); !errors.Is(err, ErrNoResponders) {
			t.Fatalf("queued call %d: got %v", i, err)
		}
	}
	release()
	if _, err := first.Result(); err != nil { // the one already running finishes normally
		t.Fatalf("running call: %v", err)
	}
}

func TestEndpointOverloaded(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcover"), 1)
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	must(t)(ep.Serve(func(_ context.Context, v int) (int, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-g
		return v, nil
	}))
	r1 := ep.CallAsync(bg, 1)
	take(t, entered)
	r2 := ep.CallAsync(bg, 2) // waits: the queue holds one
	r3 := ep.CallAsync(bg, 3) // refused immediately
	select {
	case <-r3.Done():
	default:
		t.Fatal("an overloaded call must fail without waiting")
	}
	if _, err := r3.Result(); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("got %v", err)
	}
	if st := ep.Stats(); st.Dropped != 1 || st.Pending != 1 {
		t.Fatalf("unexpected stats %+v", st)
	}
	release()
	for i, r := range []*Reply[int]{r1, r2} {
		if got, err := r.Result(); err != nil || got != i+1 {
			t.Fatalf("call %d: got (%d, %v)", i+1, got, err)
		}
	}
}

func TestEndpointHandlerPanic(t *testing.T) {
	SetOnPanic(nil)
	ep := NewEndpoint[int, int](subj("rpcpanic"), 0)
	var calls atomic.Int32
	must(t)(ep.Serve(func(_ context.Context, v int) (int, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return v, nil
	}))
	start := time.Now()
	if _, err := ep.Call(bg, 1); !errors.Is(err, ErrHandlerPanic) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("a panic must fail fast, took %v", time.Since(start))
	}
	if got, err := ep.Call(bg, 2); err != nil || got != 2 {
		t.Fatalf("server must survive a panic, got (%d, %v)", got, err)
	}
	// The panic is counted after the failed reply is already visible.
	waitFor(t, "panic counted", func() bool { return ep.Stats().HandlerPanics == 1 })
}

// A short Wait gives up on waiting, not on the call.
func TestEndpointWaitDoesNotCancelTheCall(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcwait"), 0)
	g, release := gate(t)
	must(t)(ep.Serve(func(_ context.Context, v int) (int, error) { <-g; return v * 2, nil }))

	rep := ep.CallAsync(bg, 21)
	short, cancel := context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	for i := 0; i < 2; i++ {
		if _, err := rep.Wait(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
	}
	release()
	if got, err := rep.Result(); err != nil || got != 42 {
		t.Fatalf("the call must still complete: got (%d, %v)", got, err)
	}
	// A result that is ready wins over an ended ctx.
	if got, err := rep.Wait(short); err != nil || got != 42 {
		t.Fatalf("ready result must win: got (%d, %v)", got, err)
	}

	// Several waiters are independent.
	rep2 := ep.CallAsync(bg, 1)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got, err := rep2.Wait(bg); err != nil || got != 2 {
				t.Errorf("got (%d, %v)", got, err)
			}
		}()
	}
	wg.Wait()
}

func TestEndpointCallerContext(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcctx"), 0)
	type key struct{}
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	handlerCtxDone := make(chan struct{})
	var seen atomic.Value
	must(t)(ep.Serve(func(ctx context.Context, v int) (int, error) {
		seen.Store(ctx.Value(key{}))
		select {
		case entered <- struct{}{}:
		default:
		}
		<-g
		if ctx.Err() != nil {
			select {
			case <-handlerCtxDone:
			default:
				close(handlerCtxDone)
			}
		}
		return v, nil
	}))

	// Values reach the handler; the caller's deadline ends Call and cancels the handler's ctx.
	ctx, cancel := context.WithTimeout(context.WithValue(bg, key{}, "v"), 50*time.Millisecond)
	defer cancel()
	if _, err := ep.Call(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	take(t, entered)
	if seen.Load() != "v" {
		t.Fatalf("handler did not see the caller's context value: %v", seen.Load())
	}
	release()
	take(t, handlerCtxDone) // the handler's ctx was canceled with the caller's
}

// A request whose caller gave up while it was waiting is not executed.
func TestEndpointSkipsAbandonedRequests(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcskip"), 0)
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	var ran atomic.Int32
	must(t)(ep.Serve(func(_ context.Context, v int) (int, error) {
		ran.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-g
		return v, nil
	}))
	first := ep.CallAsync(bg, 1)
	take(t, entered)

	ctx, cancel := context.WithCancel(bg)
	abandoned := ep.CallAsync(ctx, 2) // waits behind the busy server
	cancel()
	if _, err := abandoned.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	release()
	if _, err := first.Result(); err != nil {
		t.Fatal(err)
	}
	if _, err := abandoned.Result(); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if ran.Load() != 1 {
		t.Fatalf("the abandoned request must not run, handler ran %d times", ran.Load())
	}

	// An already ended ctx fails before anything is queued.
	if _, err := ep.Call(ctx, 3); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if st := ep.Stats(); st.Published != 2 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

func TestEndpointUnsubscribeCancelsRunningHandler(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcunsub"), 0)
	entered := make(chan struct{})
	s, err := ep.Serve(func(ctx context.Context, v int) (int, error) {
		close(entered)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	rep := ep.CallAsync(bg, 1)
	take(t, entered)
	s.Unsubscribe()
	take(t, s.Done())
	if _, err := rep.Result(); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestEndpointConcurrent(t *testing.T) {
	ep := NewEndpoint[int, int](subj("rpcconc"), 0)
	for i := 0; i < 4; i++ {
		must(t)(ep.Serve(func(_ context.Context, v int) (int, error) { return v + 1, nil }))
	}
	var wg sync.WaitGroup
	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if got, err := ep.Call(bg, i); err != nil || got != i+1 {
					t.Errorf("call %d: got (%d, %v)", i, got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	waitFor(t, "all handled", func() bool { return ep.Stats().Handled == 8*2000 })
	if st := ep.Stats(); st.Dropped != 0 || st.Discarded != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

func TestEndpointDeclarationAndValidation(t *testing.T) {
	name := subj("rpcdecl")
	e1 := NewEndpoint[int, string](name, 3)
	if e2 := NewEndpoint[int, string](name, 3); e1.st != e2.st || e1.Subject() != name {
		t.Fatal("identical redeclaration must return the same endpoint")
	}
	assertPanics(t, func() { NewEndpoint[int, int](name, 3) })       // other Resp type
	assertPanics(t, func() { NewEndpoint[string, string](name, 3) }) // other Req type
	assertPanics(t, func() { NewEndpoint[int, string](name, 4) })    // other maxLen
	assertPanics(t, func() { NewTopic[int](name, 3) })
	assertPanics(t, func() { NewQueue[int](name, 3) })
	assertPanics(t, func() { NewEndpoint[int, int](subj("rpcneg"), -1) })
	assertPanics(t, func() { NewEndpoint[int, int]("bad subject", 0) })
	other := subj("rpcother")
	_ = NewTopic[int](other, 0)
	assertPanics(t, func() { NewEndpoint[int, int](other, 0) })
	if e1.Stats().MaxLen != 3 {
		t.Fatal("MaxLen not reported")
	}

	var zero Endpoint[int, int]
	if zero.Subject() != "" || zero.Stats().Subject != "" {
		t.Fatal("zero value has no subject")
	}
	if _, err := zero.Call(bg, 1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if _, err := zero.Serve(nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if _, err := NewEndpoint[int, int](subj("rpcnilh"), 0).Serve(nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("got %v", err)
	}
}

// The reject hook on the shared queue: what happens to waiting items when the
// last consumer leaves, and to an assigned-but-not-started item that no one can take.
func TestQueueRejectHook(t *testing.T) {
	type rejection struct {
		v   int
		err error
	}
	setup := func(maxLen, members int) (*queueState[int], []*member[int], *[]rejection) {
		s, ms := bareQueue(maxLen, members)
		var got []rejection
		s.reject = func(v int, err error) { got = append(got, rejection{v, err}) }
		return s, ms, &got
	}

	t.Run("last consumer leaves", func(t *testing.T) {
		s, ms, got := setup(0, 1)
		s.pending.push(1)
		s.pending.push(2)
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if len(*got) != 3 {
			t.Fatalf("rejections: %+v", *got)
		}
		for _, r := range *got {
			if !errors.Is(r.err, ErrNoResponders) {
				t.Fatalf("got %v", r.err)
			}
		}
	})
	t.Run("nobody left to take an assigned item and the queue is full", func(t *testing.T) {
		s, ms, got := setup(1, 2)
		s.pending.push(1)
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if len(*got) != 1 || (*got)[0].v != 7 || !errors.Is((*got)[0].err, ErrOverloaded) {
			t.Fatalf("rejections: %+v", *got)
		}
	})
	t.Run("publish with no consumers and with a full queue", func(t *testing.T) {
		s, _, got := setup(1, 0)
		s.publish(1)
		if len(*got) != 1 || !errors.Is((*got)[0].err, ErrNoResponders) {
			t.Fatalf("rejections: %+v", *got)
		}
		s2, _, got2 := setup(1, 1)
		s2.publish(1)
		s2.publish(2)
		if len(*got2) != 1 || (*got2)[0].v != 2 || !errors.Is((*got2)[0].err, ErrOverloaded) {
			t.Fatalf("rejections: %+v", *got2)
		}
	})
}

// finish is a safety net: the first completion wins, later ones are ignored.
func TestReplyFirstCompletionWins(t *testing.T) {
	r := &Reply[int]{done: make(chan struct{})}
	r.finish(1, nil)
	r.finish(2, nil)
	r.fail(errBusiness)
	if got, err := r.Result(); err != nil || got != 1 {
		t.Fatalf("got (%d, %v)", got, err)
	}
	r2 := &Reply[int]{done: make(chan struct{})}
	r2.finish(5, errBusiness) // a non-nil error zeroes the value
	if got, err := r2.Result(); !errors.Is(err, errBusiness) || got != 0 {
		t.Fatalf("got (%d, %v)", got, err)
	}
}

func BenchmarkCall(b *testing.B) {
	ep := NewEndpoint[int, int](subj("benchcall"), 0)
	s, _ := ep.Serve(func(_ context.Context, v int) (int, error) { return v, nil })
	defer s.Unsubscribe()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = ep.Call(bg, i)
	}
}

func BenchmarkCallParallel(b *testing.B) {
	ep := NewEndpoint[int, int](subj("benchcallp"), 0)
	for i := 0; i < 4; i++ {
		s, _ := ep.Serve(func(_ context.Context, v int) (int, error) { return v, nil })
		defer s.Unsubscribe()
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = ep.Call(bg, 1)
		}
	})
}

func BenchmarkCallCancelableCtx(b *testing.B) {
	ep := NewEndpoint[int, int](subj("benchcallc"), 0)
	s, _ := ep.Serve(func(_ context.Context, v int) (int, error) { return v, nil })
	defer s.Unsubscribe()
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = ep.Call(ctx, i)
	}
}
