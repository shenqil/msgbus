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

var subjectSeq atomic.Int64

// subj returns a process-unique subject; the bus is a singleton, so tests must not share topics.
func subj(prefix string) string { return fmt.Sprintf("test.%s.%d", prefix, subjectSeq.Add(1)) }

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func take[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		var z T
		return z
	}
}

// gate returns a channel handlers can block on and an idempotent release func
// that is also run at test end so no worker is left stuck.
func gate(t *testing.T) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return ch, release
}

func must(t *testing.T) func(*Subscription, error) *Subscription {
	return func(s *Subscription, err error) *Subscription {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Unsubscribe)
		return s
	}
}

func TestDeclareValidationAndConflicts(t *testing.T) {
	for _, bad := range []string{"", ".", ".a", "a.", "a..b", "a.*", "a b", strings.Repeat("a", MaxSubjectLength+1)} {
		assertPanics(t, func() { NewTopic[int](bad) })
	}
	name := subj("declare")
	t1 := NewTopic[int](name)
	t2 := NewTopic[int](name)
	if t1.Subject() != name || t1.st != t2.st {
		t.Fatal("identical redeclaration must return the same topic")
	}
	assertPanics(t, func() { NewTopic[string](name) }) // other payload type
	assertPanics(t, func() { NewQueue[int](name) })    // a subject is a Topic or a Queue, never both
	qname := subj("declare.queue")
	q1 := NewQueue[int](qname)
	if q2 := NewQueue[int](qname); q1.st != q2.st || q1.Subject() != qname {
		t.Fatal("identical queue redeclaration must return the same queue")
	}
	assertPanics(t, func() { NewTopic[int](qname) })
	assertPanics(t, func() { NewQueue[string](qname) })
	for _, bad := range []string{"", "a..b", "a b"} {
		assertPanics(t, func() { NewQueue[int](bad) })
	}
	slice := subj("declare.slice")
	_ = NewTopic[[]byte](slice)
	_ = NewTopic[[]byte](slice) // non-comparable payload types are fine
}

func TestZeroValueAndValidation(t *testing.T) {
	var zt Topic[int]
	var zq Queue[int]
	if zt.Subject() != "" || zq.Subject() != "" {
		t.Fatal("zero values have no subject")
	}
	if err := zt.Publish(1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if err := zq.Publish(1); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if _, err := zt.Subscribe(nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if _, err := zq.Subscribe(nil); !errors.Is(err, ErrInvalidSubject) {
		t.Fatalf("got %v", err)
	}
	if st := zt.Stats(); st.Subject != "" {
		t.Fatalf("got %+v", st)
	}
	if st := zq.Stats(); st.Subject != "" {
		t.Fatalf("got %+v", st)
	}
	if _, err := NewTopic[int](subj("valid")).Subscribe(nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("got %v", err)
	}
	if _, err := NewQueue[int](subj("validq")).Subscribe(nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("got %v", err)
	}
}

func TestRing(t *testing.T) {
	var r ring[int]
	next := 0
	want := 0
	for round := 0; round < 50; round++ {
		for i := 0; i < 100+round*7; i++ {
			r.push(next)
			next++
		}
		for i := 0; i < 80+round*7 && r.n > 0; i++ {
			if got := r.pop(); got != want {
				t.Fatalf("pop = %d, want %d", got, want)
			}
			want++
		}
		if r.n > 0 && r.at(r.base) != want {
			t.Fatalf("at(base) = %d, want %d", r.at(r.base), want)
		}
	}
	r.drop(r.n / 2)
	if r.n > 0 && r.at(r.base) != int(r.base) {
		t.Fatalf("base/value mismatch after drop")
	}
	r.drop(r.n)
	if r.n != 0 || r.end() != uint64(next) {
		t.Fatalf("n=%d end=%d next=%d", r.n, r.end(), next)
	}
	if len(r.buf) > 4*minRing {
		t.Fatalf("buffer did not shrink: %d", len(r.buf))
	}
}

// Every broadcast subscriber receives every message in order, each at its own pace.
func TestBroadcastIndependentPaces(t *testing.T) {
	tp := NewTopic[int](subj("paces"))
	const N = 50
	var a, b, c atomic.Int64
	entered := make(chan struct{}, 1)
	gateC, releaseC := gate(t)
	sub := must(t)
	sub(tp.Subscribe(func(_ context.Context, v int) {
		if int(a.Add(1)) != v+1 {
			t.Errorf("A out of order: %d", v)
		}
	}))
	sub(tp.Subscribe(func(_ context.Context, v int) { b.Add(1) }))
	sub(tp.Subscribe(func(_ context.Context, v int) {
		if c.Add(1) == 1 {
			entered <- struct{}{}
		}
		<-gateC
	}))
	for i := 0; i < N; i++ {
		if err := tp.Publish(i); err != nil {
			t.Fatal(err)
		}
	}
	take(t, entered)
	waitFor(t, "A and B to finish", func() bool { return a.Load() == N && b.Load() == N })

	// C holds message 0 in flight and has 49 unconsumed; the log keeps exactly those.
	st := tp.Stats()
	if st.Retained != N-1 || len(st.Lags) != 3 || st.Lags[0] != 0 || st.Lags[1] != 0 || st.Lags[2] != N-1 {
		t.Fatalf("unexpected stats %+v", st)
	}
	releaseC()
	waitFor(t, "C to finish", func() bool { return c.Load() == N })
	waitFor(t, "log to be released", func() bool { return tp.Stats().Retained == 0 })
	if st := tp.Stats(); st.Published != N || st.Discarded != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// Publish never blocks on, and never drops for, a stalled consumer.
func TestPublishNeverBlocksNorDrops(t *testing.T) {
	tp := NewTopic[int](subj("noblock"))
	const N = 200_000
	g, release := gate(t)
	var got atomic.Int64
	var order atomic.Bool
	last := -1
	must(t)(tp.Subscribe(func(_ context.Context, v int) {
		<-g
		if v != last+1 {
			order.Store(true)
		}
		last = v
		got.Add(1)
	}))
	start := time.Now()
	for i := 0; i < N; i++ {
		_ = tp.Publish(i)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Publish looked blocked: %v for %d messages", d, N)
	}
	release()
	waitFor(t, "all messages", func() bool { return got.Load() == N })
	if order.Load() {
		t.Fatal("messages delivered out of order")
	}
	if st := tp.Stats(); st.Discarded != 0 {
		t.Fatalf("messages were dropped: %+v", st)
	}
}

type pubMsg struct{ p, seq int }

func TestConcurrentPublishersKeepPerPublisherOrder(t *testing.T) {
	tp := NewTopic[pubMsg](subj("concurrent"))
	const P, N, S = 4, 5000, 3
	var total atomic.Int64
	var bad atomic.Bool
	for s := 0; s < S; s++ {
		var last [P]int
		for i := range last {
			last[i] = -1
		}
		must(t)(tp.Subscribe(func(_ context.Context, m pubMsg) {
			if m.seq != last[m.p]+1 {
				bad.Store(true)
			}
			last[m.p] = m.seq
			total.Add(1)
		}))
	}
	var wg sync.WaitGroup
	for p := 0; p < P; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < N; i++ {
				_ = tp.Publish(pubMsg{p, i})
			}
		}()
	}
	wg.Wait()
	waitFor(t, "delivery", func() bool { return total.Load() == P*N*S })
	if bad.Load() {
		t.Fatal("per-publisher order violated")
	}
	waitFor(t, "log release", func() bool { return tp.Stats().Retained == 0 })
}

// Every message is handled by exactly one consumer.
func TestQueueExactlyOnce(t *testing.T) {
	tq := NewQueue[int](subj("queue"))
	const N = 1000
	var seen [N]atomic.Int32
	sub := must(t)
	for i := 0; i < 4; i++ {
		sub(tq.Subscribe(func(_ context.Context, v int) { seen[v].Add(1) }))
	}
	for i := 0; i < N; i++ {
		_ = tq.Publish(i)
	}
	waitFor(t, "delivery", func() bool { return tq.Stats().Handled == N })
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Fatalf("message %d delivered %d times", i, n)
		}
	}
	if st := tq.Stats(); st.Kind != "Queue" || st.Members != 4 || st.Discarded != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// With every member busy, messages wait in the group; the first member to free up takes them.
func TestQueueKeepsMessagesWhileAllBusy(t *testing.T) {
	tp := NewQueue[int](subj("busy"))
	g, release := gate(t)
	var entered, done atomic.Int64
	sub := must(t)
	for i := 0; i < 2; i++ {
		sub(tp.Subscribe(func(context.Context, int) {
			entered.Add(1)
			<-g
			done.Add(1)
		}))
	}
	waitFor(t, "members idle", func() bool { return tp.Stats().Idle == 2 })
	for i := 0; i < 10; i++ {
		_ = tp.Publish(i)
	}
	waitFor(t, "both members busy", func() bool { return entered.Load() == 2 })
	if st := tp.Stats(); st.Pending != 8 || st.Idle != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
	release()
	waitFor(t, "all handled", func() bool { return done.Load() == 10 })
	if st := tp.Stats(); st.Discarded != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// A busy member does not receive messages while another member is idle.
func TestQueuePrefersIdleMember(t *testing.T) {
	tp := NewQueue[int](subj("idlepref"))
	g, release := gate(t)
	stuck := make(chan struct{}, 1)
	var other atomic.Int64
	sub := must(t)
	sub(tp.Subscribe(func(_ context.Context, v int) {
		if v == 0 {
			stuck <- struct{}{}
			<-g
			return
		}
		other.Add(1)
	}))
	// The first message goes to whichever member is idle; make sure the blocking one gets it.
	_ = tp.Publish(0)
	take(t, stuck)
	sub(tp.Subscribe(func(context.Context, int) { other.Add(1) }))
	waitFor(t, "second member idle", func() bool { return tp.Stats().Idle == 1 })
	for i := 1; i <= 100; i++ {
		_ = tp.Publish(i)
	}
	waitFor(t, "idle member handles all", func() bool { return other.Load() == 100 })
	release()
}

// Messages are spread randomly over idle members.
func TestQueueRandomIdle(t *testing.T) {
	tp := NewQueue[int](subj("random"))
	const M, N = 4, 400
	var counts [M]atomic.Int64
	var total atomic.Int64
	sub := must(t)
	for i := 0; i < M; i++ {
		sub(tp.Subscribe(func(context.Context, int) {
			counts[i].Add(1)
			total.Add(1)
		}))
	}
	for i := 0; i < N; i++ {
		_ = tp.Publish(i)
		waitFor(t, "member idle", func() bool { return total.Load() == int64(i+1) && tp.Stats().Idle == M })
	}
	for i := range counts {
		if counts[i].Load() == 0 {
			t.Fatalf("member %d never chosen", i)
		}
	}
}

func TestNoSubscribersDiscards(t *testing.T) {
	tp := NewTopic[int](subj("nosub"))
	_ = tp.Publish(1)
	if st := tp.Stats(); st.Published != 1 || st.Discarded != 1 || st.Retained != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
	// A late broadcast subscriber gets no history.
	got := make(chan int, 10)
	must(t)(tp.Subscribe(func(_ context.Context, v int) { got <- v }))
	_ = tp.Publish(2)
	if v := take(t, got); v != 2 {
		t.Fatalf("got %d, want only later messages", v)
	}
	// Same for a queue with no members.
	tq := NewQueue[int](subj("noqueue"))
	_ = tq.Publish(1)
	qgot := make(chan int, 10)
	must(t)(tq.Subscribe(func(_ context.Context, v int) { qgot <- v }))
	_ = tq.Publish(2)
	if v := take(t, qgot); v != 2 {
		t.Fatalf("got %d, want only later messages", v)
	}
}

func TestUnsubscribeDiscardsBacklogAndReleasesLog(t *testing.T) {
	tp := NewTopic[int](subj("unsub"))
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	var handled atomic.Int64
	s := must(t)(tp.Subscribe(func(ctx context.Context, v int) {
		entered <- struct{}{}
		<-g
		handled.Add(1)
	}))
	for i := 0; i < 10; i++ {
		_ = tp.Publish(i)
	}
	take(t, entered)
	s.Unsubscribe()
	s.Unsubscribe() // idempotent
	if st := tp.Stats(); st.Subscribers != 0 || st.Retained != 0 || st.Discarded != 9 {
		t.Fatalf("unexpected stats %+v", st)
	}
	release()
	take(t, s.Done())
	if handled.Load() != 1 {
		t.Fatalf("only the in-flight message may complete, got %d", handled.Load())
	}
}

// Queue backlog is shared: it survives a consumer leaving, and is dropped only when the last one leaves.
func TestQueueMemberLeaving(t *testing.T) {
	tp := NewQueue[int](subj("leave"))
	g, release := gate(t)
	var entered, handled atomic.Int64
	h := func(context.Context, int) {
		entered.Add(1)
		<-g
		handled.Add(1)
	}
	m1 := must(t)(tp.Subscribe(h))
	must(t)(tp.Subscribe(h))
	waitFor(t, "idle", func() bool { return tp.Stats().Idle == 2 })
	for i := 0; i < 5; i++ {
		_ = tp.Publish(i)
	}
	waitFor(t, "both busy", func() bool { return entered.Load() == 2 })
	m1.Unsubscribe()
	if st := tp.Stats(); st.Pending != 3 || st.Members != 1 {
		t.Fatalf("backlog must stay with the queue: %+v", st)
	}
	release()
	waitFor(t, "m2 drains the backlog", func() bool { return handled.Load() == 5 })

	// Last member leaving drops what is still pending.
	g2, release2 := gate(t)
	tq := NewQueue[int](subj("leavelast"))
	ent := make(chan struct{}, 1)
	last := must(t)(tq.Subscribe(func(context.Context, int) { ent <- struct{}{}; <-g2 }))
	for i := 0; i < 4; i++ {
		_ = tq.Publish(i)
	}
	take(t, ent)
	last.Unsubscribe()
	if st := tq.Stats(); st.Members != 0 || st.Pending != 0 || st.Discarded != 3 {
		t.Fatalf("unexpected stats %+v", st)
	}
	release2()
	take(t, last.Done())
}

// Members come and go while publishing; a stable member keeps the group alive, so nothing may be lost or duplicated.
func TestQueueChurnNoLossNoDuplicates(t *testing.T) {
	tp := NewQueue[int](subj("churn"))
	const N = 20000
	seen := make([]atomic.Int32, N)
	var total atomic.Int64
	h := func(_ context.Context, v int) {
		seen[v].Add(1)
		total.Add(1)
	}
	must(t)(tp.Subscribe(h))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for c := 0; c < 3; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s, err := tp.Subscribe(h)
				if err != nil {
					t.Error(err)
					return
				}
				time.Sleep(50 * time.Microsecond)
				s.Unsubscribe()
			}
		}()
	}
	for i := 0; i < N; i++ {
		_ = tp.Publish(i)
	}
	close(stop)
	wg.Wait()
	waitFor(t, "delivery", func() bool { return total.Load() >= N })
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Fatalf("message %d delivered %d times", i, n)
		}
	}
}

// A stalled topic does not delay another topic.
func TestTopicsAreIndependent(t *testing.T) {
	a := NewTopic[int](subj("isoA"))
	b := NewTopic[int](subj("isoB"))
	aq := NewQueue[int](subj("isoAQ"))
	g, release := gate(t)
	must(t)(a.Subscribe(func(context.Context, int) { <-g }))
	must(t)(aq.Subscribe(func(context.Context, int) { <-g }))
	got := make(chan int, 1)
	must(t)(b.Subscribe(func(_ context.Context, v int) { got <- v }))
	for i := 0; i < 10000; i++ {
		_ = a.Publish(i)
		_ = aq.Publish(i)
	}
	_ = b.Publish(42)
	if v := take(t, got); v != 42 {
		t.Fatalf("got %d", v)
	}
	// Subscribing to / leaving another topic is not blocked either.
	s := must(t)(a.Subscribe(func(context.Context, int) {}))
	s.Unsubscribe()
	release()
}

func TestSelfUnsubscribeInHandler(t *testing.T) {
	tp := NewTopic[int](subj("self"))
	ready := make(chan struct{})
	var count atomic.Int32
	var sub *Subscription
	var err error
	sub, err = tp.Subscribe(func(context.Context, int) {
		<-ready
		count.Add(1)
		sub.Unsubscribe()
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = tp.Publish(1)
	_ = tp.Publish(2)
	close(ready)
	take(t, sub.Done())
	if count.Load() != 1 {
		t.Fatalf("expected exactly 1 execution before self-unsubscribe, got %d", count.Load())
	}
	waitFor(t, "log release", func() bool { return tp.Stats().Retained == 0 })
}

func TestPanicIsolationAndHook(t *testing.T) {
	got := make(chan PanicInfo, 2)
	SetOnPanic(func(p PanicInfo) {
		got <- p
		panic("hook panic must be isolated")
	})
	t.Cleanup(func() { SetOnPanic(nil) })

	tp := NewQueue[int](subj("panic"))
	next := make(chan int, 1)
	var calls atomic.Int32
	must(t)(tp.Subscribe(func(_ context.Context, v int) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		next <- v
	}))
	_ = tp.Publish(1)
	_ = tp.Publish(2)
	info := take(t, got)
	if info.Subject != tp.Subject() || info.Value != "boom" || len(info.Stack) == 0 {
		t.Fatalf("unexpected panic info %+v", info)
	}
	if v := take(t, next); v != 2 {
		t.Fatalf("worker must survive a panic, got %d", v)
	}
	waitFor(t, "stats", func() bool { st := tp.Stats(); return st.HandlerPanics == 1 && st.Handled == 2 })
}

func TestSubscriptionAccessorsAndContextCancel(t *testing.T) {
	tp := NewTopic[int](subj("accessors"))
	entered := make(chan struct{})
	canceled := make(chan struct{})
	s1 := must(t)(tp.Subscribe(func(ctx context.Context, _ int) {
		close(entered)
		<-ctx.Done()
		close(canceled)
	}))
	tq := NewQueue[int](subj("accessorsq"))
	s2 := must(t)(tq.Subscribe(func(context.Context, int) {}))
	if s1.Subject() != tp.Subject() || s2.Subject() != tq.Subject() {
		t.Fatalf("unexpected accessors: %q %q", s1.Subject(), s2.Subject())
	}
	_ = tp.Publish(1)
	take(t, entered)
	s1.Unsubscribe()
	take(t, canceled)
	take(t, s1.Done())
	s2.Unsubscribe()
	take(t, s2.Done())
}

func TestStatsListsDeclaredTopics(t *testing.T) {
	tp := NewTopic[int](subj("stats"))
	found := false
	for _, st := range Stats() {
		if st.Subject == tp.Subject() {
			found = true
		}
	}
	if !found {
		t.Fatal("declared topic missing from Stats()")
	}
}

func BenchmarkPublish(b *testing.B) {
	tp := NewTopic[int](subj("bench"))
	var n atomic.Int64
	done := make(chan struct{})
	s, _ := tp.Subscribe(func(context.Context, int) {
		if n.Add(1) == int64(b.N) {
			close(done)
		}
	})
	defer s.Unsubscribe()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tp.Publish(i)
	}
	<-done
}

func BenchmarkPublishFanout8(b *testing.B) {
	tp := NewTopic[[]byte](subj("benchfan"))
	var n atomic.Int64
	done := make(chan struct{})
	payload := make([]byte, 4096)
	for i := 0; i < 8; i++ {
		s, _ := tp.Subscribe(func(context.Context, []byte) {
			if n.Add(1) == int64(b.N)*8 {
				close(done)
			}
		})
		defer s.Unsubscribe()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tp.Publish(payload)
	}
	<-done
}

func BenchmarkQueuePublish(b *testing.B) {
	tp := NewQueue[int](subj("benchq"))
	var n atomic.Int64
	done := make(chan struct{})
	for i := 0; i < 4; i++ {
		s, _ := tp.Subscribe(func(context.Context, int) {
			if n.Add(1) == int64(b.N) {
				close(done)
			}
		})
		defer s.Unsubscribe()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tp.Publish(i)
	}
	<-done
}
