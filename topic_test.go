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
		assertPanics(t, func() { NewTopic[int](bad, 0) })
	}
	name := subj("declare")
	t1 := NewTopic[int](name, 0)
	t2 := NewTopic[int](name, 0)
	if t1.Subject() != name || t1.st != t2.st {
		t.Fatal("identical redeclaration must return the same topic")
	}
	assertPanics(t, func() { NewTopic[string](name, 0) }) // other payload type
	assertPanics(t, func() { NewQueue[int](name, 0) })    // a subject is a Topic or a Queue, never both
	qname := subj("declare.queue")
	q1 := NewQueue[int](qname, 0)
	if q2 := NewQueue[int](qname, 0); q1.st != q2.st || q1.Subject() != qname {
		t.Fatal("identical queue redeclaration must return the same queue")
	}
	assertPanics(t, func() { NewTopic[int](qname, 0) })
	assertPanics(t, func() { NewQueue[string](qname, 0) })
	for _, bad := range []string{"", "a..b", "a b"} {
		assertPanics(t, func() { NewQueue[int](bad, 0) })
	}
	// maxLen is part of the declaration.
	lname := subj("declare.maxlen")
	_ = NewTopic[int](lname, 5)
	_ = NewTopic[int](lname, 5)
	assertPanics(t, func() { NewTopic[int](lname, 6) })
	assertPanics(t, func() { NewTopic[int](lname, 0) })
	qlname := subj("declare.qmaxlen")
	_ = NewQueue[int](qlname, 5)
	assertPanics(t, func() { NewQueue[int](qlname, 6) })
	assertPanics(t, func() { NewTopic[int](subj("declare.neg"), -1) })
	assertPanics(t, func() { NewQueue[int](subj("declare.qneg"), -1) })
	if NewTopic[int](lname, 5).Stats().MaxLen != 5 || NewQueue[int](qlname, 5).Stats().MaxLen != 5 {
		t.Fatal("MaxLen not reported")
	}
	slice := subj("declare.slice")
	_ = NewTopic[[]byte](slice, 0)
	_ = NewTopic[[]byte](slice, 0) // non-comparable payload types are fine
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
	if _, err := NewTopic[int](subj("valid"), 0).Subscribe(nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("got %v", err)
	}
	if _, err := NewQueue[int](subj("validq"), 0).Subscribe(nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("got %v", err)
	}
}

func TestRing(t *testing.T) {
	var r ring[int]
	next, want := 0, 0
	pop := func() {
		if got := r.pop(); got != want {
			t.Fatalf("pop = %d, want %d", got, want)
		}
		want++
	}
	for round := 0; round < 50; round++ {
		for i := 0; i < 100+round*7; i++ {
			r.push(next)
			next++
		}
		for i := 0; i < 80+round*7 && r.n > 0; i++ {
			pop()
		}
	}
	for r.n > 0 {
		pop()
	}
	if want != next {
		t.Fatalf("popped %d of %d", want, next)
	}
	if len(r.buf) > minRing {
		t.Fatalf("buffer did not shrink: %d", len(r.buf))
	}
}

// lagSum is the number of messages waiting across all broadcast subscribers.
func lagSum(st TopicStats) int {
	n := 0
	for _, l := range st.Lags {
		n += l
	}
	return n
}

// Every broadcast subscriber receives every message in order, each at its own pace.
func TestBroadcastIndependentPaces(t *testing.T) {
	tp := NewTopic[int](subj("paces"), 0)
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
	if len(st.Lags) != 3 || st.Lags[0] != 0 || st.Lags[1] != 0 || st.Lags[2] != N-1 {
		t.Fatalf("unexpected stats %+v", st)
	}
	releaseC()
	waitFor(t, "C to finish", func() bool { return c.Load() == N })
	waitFor(t, "queues to drain", func() bool { return lagSum(tp.Stats()) == 0 })
	if st := tp.Stats(); st.Published != N || st.Discarded != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// Publish never blocks on, and never drops for, a stalled consumer.
func TestPublishNeverBlocksNorDrops(t *testing.T) {
	tp := NewTopic[int](subj("noblock"), 0)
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
	if st := tp.Stats(); st.Discarded != 0 || st.Dropped != 0 {
		t.Fatalf("messages were dropped: %+v", st)
	}
}

type pubMsg struct{ p, seq int }

func TestConcurrentPublishersKeepPerPublisherOrder(t *testing.T) {
	tp := NewTopic[pubMsg](subj("concurrent"), 0)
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
	waitFor(t, "queues to drain", func() bool { return lagSum(tp.Stats()) == 0 })
}

// Every message is handled by exactly one consumer.
func TestQueueExactlyOnce(t *testing.T) {
	tq := NewQueue[int](subj("queue"), 0)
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
	tp := NewQueue[int](subj("busy"), 0)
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
	if st := tp.Stats(); st.Discarded != 0 || st.Dropped != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// A busy member does not receive messages while another member is idle.
func TestQueuePrefersIdleMember(t *testing.T) {
	tp := NewQueue[int](subj("idlepref"), 0)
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
	tp := NewQueue[int](subj("random"), 0)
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
	tp := NewTopic[int](subj("nosub"), 0)
	_ = tp.Publish(1)
	if st := tp.Stats(); st.Published != 1 || st.Discarded != 1 || lagSum(st) != 0 {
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
	tq := NewQueue[int](subj("noqueue"), 0)
	_ = tq.Publish(1)
	qgot := make(chan int, 10)
	must(t)(tq.Subscribe(func(_ context.Context, v int) { qgot <- v }))
	_ = tq.Publish(2)
	if v := take(t, qgot); v != 2 {
		t.Fatalf("got %d, want only later messages", v)
	}
}

func TestUnsubscribeDiscardsBacklogAndReleasesLog(t *testing.T) {
	tp := NewTopic[int](subj("unsub"), 0)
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
	if st := tp.Stats(); st.Subscribers != 0 || st.Discarded != 9 {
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
	tp := NewQueue[int](subj("leave"), 0)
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
	tq := NewQueue[int](subj("leavelast"), 0)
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
	tp := NewQueue[int](subj("churn"), 0)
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

// A full subscriber drops only its own new messages; the others still get everything.
func TestTopicMaxLenDropsPerSubscriber(t *testing.T) {
	const maxLen, N = 5, 20
	tp := NewTopic[int](subj("maxlen"), maxLen)
	g, release := gate(t)
	aGot := make(chan int, N)
	cEntered := make(chan struct{}, 1)
	var cGot atomic.Int64
	sub := must(t)
	sub(tp.Subscribe(func(_ context.Context, v int) { aGot <- v }))
	sub(tp.Subscribe(func(_ context.Context, v int) {
		if cGot.Add(1) == 1 {
			cEntered <- struct{}{}
		}
		<-g
	}))
	_ = tp.Publish(0)
	take(t, cEntered) // C now holds message 0 in flight; its queue is empty
	waitFor(t, "A to receive 0", func() bool { return len(aGot) == 1 })
	for i := 1; i < N; i++ {
		_ = tp.Publish(i)
		// Pace the publisher so A, which has the same limit, keeps up. C does not.
		waitFor(t, "A to keep up", func() bool { return len(aGot) == i+1 })
	}
	// C queued 1..5 and dropped 6..19.
	for i := 0; i < N; i++ {
		if v := <-aGot; v != i {
			t.Fatalf("A got %d, want %d", v, i)
		}
	}
	st := tp.Stats()
	if st.Dropped != N-1-maxLen || st.Discarded != 0 || st.Lags[1] != maxLen || st.MaxLen != maxLen {
		t.Fatalf("unexpected stats %+v", st)
	}
	release()
	waitFor(t, "C to finish what it kept", func() bool { return cGot.Load() == 1+maxLen })
}

// A stalled subscriber's memory stays bounded however much is published.
func TestTopicMaxLenBoundsMemory(t *testing.T) {
	const maxLen, N = 10, 1_000_000
	tp := NewTopic[int](subj("bounded"), maxLen)
	g, _ := gate(t)
	entered := make(chan struct{}, 1)
	must(t)(tp.Subscribe(func(context.Context, int) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-g
	}))
	_ = tp.Publish(0)
	take(t, entered)
	for i := 1; i < N; i++ {
		_ = tp.Publish(i)
	}
	st := tp.Stats()
	if st.Lags[0] != maxLen || st.Dropped != N-1-maxLen {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// With every consumer busy, at most maxLen messages wait; the rest are dropped.
func TestQueueMaxLen(t *testing.T) {
	const maxLen, N = 3, 10
	q := NewQueue[int](subj("qmaxlen"), maxLen)
	g, release := gate(t)
	entered := make(chan struct{}, 1)
	var handled atomic.Int64
	must(t)(q.Subscribe(func(context.Context, int) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-g
		handled.Add(1)
	}))
	_ = q.Publish(0)
	take(t, entered) // the consumer holds message 0; the queue is empty
	for i := 1; i < N; i++ {
		_ = q.Publish(i)
	}
	st := q.Stats()
	if st.Pending != maxLen || st.Dropped != N-1-maxLen || st.MaxLen != maxLen {
		t.Fatalf("unexpected stats %+v", st)
	}
	release()
	waitFor(t, "kept messages to be handled", func() bool { return handled.Load() == 1+maxLen })
	if st := q.Stats(); st.Handled != 1+maxLen || st.Pending != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// An idle consumer always accepts: maxLen only limits messages that have to wait.
func TestQueueMaxLenAllowsIdleHandoff(t *testing.T) {
	q := NewQueue[int](subj("qhandoff"), 1)
	var total atomic.Int64
	must(t)(q.Subscribe(func(context.Context, int) { total.Add(1) }))
	for i := 0; i < 200; i++ {
		_ = q.Publish(i)
		waitFor(t, "consumer idle", func() bool { return total.Load() == int64(i+1) && q.Stats().Idle == 1 })
	}
	if st := q.Stats(); st.Dropped != 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

// bareQueue builds a queueState with consumers that have no worker goroutine,
// so a test can put it into an exact state (e.g. "assigned but not started")
// and call unsubscribe without racing the scheduler.
func bareQueue(maxLen, members int) (*queueState[int], []*member[int]) {
	s := &queueState[int]{subject: "test.bare", maxLen: maxLen}
	var ms []*member[int]
	for i := 0; i < members; i++ {
		m := &member[int]{t: s, handler: func(context.Context, int) {}, wake: make(chan struct{}, 1)}
		m.init(s.subject, func() { s.unsubscribe(m) })
		s.members = append(s.members, m)
		ms = append(ms, m)
	}
	return s, ms
}

// A consumer leaves holding a message it was assigned but has not started.
func TestQueueUnsubscribeReassignsAssignedMessage(t *testing.T) {
	t.Run("full queue drops it", func(t *testing.T) {
		s, ms := bareQueue(1, 2)
		s.pending.push(1) // queue is at maxLen; ms[1] is busy
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if st := s.snapshot(); st.Dropped != 1 || st.Discarded != 0 || st.Pending != 1 || st.Members != 1 {
			t.Fatalf("unexpected stats %+v", st)
		}
		if ms[0].has {
			t.Fatal("slot must be cleared")
		}
	})
	t.Run("room in the queue keeps it", func(t *testing.T) {
		s, ms := bareQueue(0, 2)
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if st := s.snapshot(); st.Dropped != 0 || st.Pending != 1 {
			t.Fatalf("unexpected stats %+v", st)
		}
		if v := s.pending.pop(); v != 7 {
			t.Fatalf("got %d", v)
		}
	})
	t.Run("an idle consumer takes it", func(t *testing.T) {
		s, ms := bareQueue(1, 2)
		ms[1].idle = true
		s.idle = append(s.idle, ms[1])
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if !ms[1].has || ms[1].slot != 7 || ms[1].idle || len(s.idle) != 0 {
			t.Fatalf("message not handed to the idle consumer: %+v", ms[1])
		}
		select {
		case <-ms[1].wake:
		default:
			t.Fatal("idle consumer was not woken")
		}
		if st := s.snapshot(); st.Dropped != 0 || st.Discarded != 0 || st.Pending != 0 {
			t.Fatalf("unexpected stats %+v", st)
		}
	})
	t.Run("the last consumer discards it with the queue", func(t *testing.T) {
		s, ms := bareQueue(0, 1)
		s.pending.push(1)
		s.pending.push(2)
		ms[0].slot, ms[0].has = 7, true
		ms[0].Unsubscribe()
		if st := s.snapshot(); st.Discarded != 3 || st.Pending != 0 || st.Members != 0 {
			t.Fatalf("unexpected stats %+v", st)
		}
	})
}

// Without a hook (the default) a panicking handler must still be survivable.
func TestPanicWithoutHook(t *testing.T) {
	SetOnPanic(nil)
	tp := NewTopic[int](subj("nohook"), 0)
	got := make(chan int, 1)
	var calls atomic.Int32
	must(t)(tp.Subscribe(func(_ context.Context, v int) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		got <- v
	}))
	_ = tp.Publish(1)
	_ = tp.Publish(2)
	if v := take(t, got); v != 2 {
		t.Fatalf("worker must survive a panic, got %d", v)
	}
	waitFor(t, "stats", func() bool { st := tp.Stats(); return st.HandlerPanics == 1 && st.Handled == 2 })
}

// A stalled topic does not delay another topic.
func TestTopicsAreIndependent(t *testing.T) {
	a := NewTopic[int](subj("isoA"), 0)
	b := NewTopic[int](subj("isoB"), 0)
	aq := NewQueue[int](subj("isoAQ"), 0)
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
	tp := NewTopic[int](subj("self"), 0)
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
	waitFor(t, "queues to drain", func() bool { return lagSum(tp.Stats()) == 0 })
}

func TestPanicIsolationAndHook(t *testing.T) {
	got := make(chan PanicInfo, 2)
	SetOnPanic(func(p PanicInfo) {
		got <- p
		panic("hook panic must be isolated")
	})
	t.Cleanup(func() { SetOnPanic(nil) })

	tp := NewQueue[int](subj("panic"), 0)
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
	tp := NewTopic[int](subj("accessors"), 0)
	entered := make(chan struct{})
	canceled := make(chan struct{})
	s1 := must(t)(tp.Subscribe(func(ctx context.Context, _ int) {
		close(entered)
		<-ctx.Done()
		close(canceled)
	}))
	tq := NewQueue[int](subj("accessorsq"), 0)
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
	tp := NewTopic[int](subj("stats"), 0)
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
	tp := NewTopic[int](subj("bench"), 0)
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
	tp := NewTopic[[]byte](subj("benchfan"), 0)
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
	tp := NewQueue[int](subj("benchq"), 0)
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
