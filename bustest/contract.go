// Package bustest provides reusable behavior tests for future bus drivers.
package bustest

import (
	"context"
	"errors"
	mb "example.com/messagebus"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type Factory func(t *testing.T) mb.Bus

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for delivery")
		var z T
		return z
	}
}
func Run(t *testing.T, newBus Factory) {
	t.Helper()
	t.Run("broadcast_and_queue_groups", func(t *testing.T) {
		b := newBus(t)
		ctx := context.Background()
		a := make(chan string, 8)
		c := make(chan string, 8)
		q := make(chan string, 8)
		other := make(chan string, 8)
		h := func(ch chan string) mb.Handler {
			return func(_ context.Context, m *mb.Message) { ch <- string(m.Data) }
		}
		for _, ch := range []chan string{a, c} {
			if _, e := b.Subscribe(ctx, "event.test", h(ch)); e != nil {
				t.Fatal(e)
			}
		}
		for i := 0; i < 3; i++ {
			if _, e := b.QueueSubscribe(ctx, "event.test", "workers", h(q)); e != nil {
				t.Fatal(e)
			}
		}
		if _, e := b.QueueSubscribe(ctx, "event.test", "audit", h(other)); e != nil {
			t.Fatal(e)
		}
		for i := 0; i < 5; i++ {
			if e := b.Publish(ctx, &mb.Message{Subject: "event.test", Data: []byte("x")}); e != nil {
				t.Fatal(e)
			}
		}
		for _, ch := range []chan string{a, c, q, other} {
			for i := 0; i < 5; i++ {
				if wait(t, ch) != "x" {
					t.Fatal("bad payload")
				}
			}
		}
		// A barrier on the same subscription is not a portable delivery guarantee across drivers.
		// Check for duplicates with a short bounded observation window.
		select {
		case <-q:
			t.Fatal("duplicate queue delivery")
		case <-other:
			t.Fatal("duplicate audit delivery")
		case <-a:
			t.Fatal("duplicate broadcast")
		case <-c:
			t.Fatal("duplicate broadcast")
		case <-time.After(15 * time.Millisecond):
		}
	})
	t.Run("isolation_and_registration_context", func(t *testing.T) {
		b := newBus(t)
		ctx, cancel := context.WithCancel(context.Background())
		gate := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(gate) }) }
		defer release()
		a := make(chan *mb.Message, 1)
		c := make(chan *mb.Message, 1)
		if _, e := b.Subscribe(ctx, "event.copy", func(_ context.Context, m *mb.Message) {
			<-gate
			m.Data[0] = 'z'
			m.Header["Key"][0] = "changed"
			a <- m
		}); e != nil {
			t.Fatal(e)
		}
		if _, e := b.Subscribe(ctx, "event.copy", func(_ context.Context, m *mb.Message) { c <- m }); e != nil {
			t.Fatal(e)
		}
		cancel()
		m := &mb.Message{Subject: "event.copy", Data: []byte("a"), Header: mb.Header{"Key": {"original"}}}
		if e := b.Publish(context.Background(), m); e != nil {
			t.Fatal(e)
		}
		m.Data[0] = 'b'
		m.Header["Key"][0] = "caller"
		release()
		changed := wait(t, a)
		if string(changed.Data) != "z" || changed.Header["Key"][0] != "changed" {
			t.Fatal("mutation not applied")
		}
		got := wait(t, c)
		if string(got.Data) != "a" || got.Header["Key"][0] != "original" {
			t.Fatal("shared message")
		}
	})
	t.Run("request_first_reply_and_cancel", func(t *testing.T) {
		b := newBus(t)
		ctx := context.Background()
		if _, e := b.Subscribe(ctx, "rpc.echo", func(c context.Context, m *mb.Message) {
			_ = mb.Respond(c, b, m, []byte("first"))
			_ = mb.Respond(c, b, m, []byte("second"))
		}); e != nil {
			t.Fatal(e)
		}
		reply, e := b.Request(ctx, &mb.Message{Subject: "rpc.echo"})
		if e != nil || string(reply.Data) != "first" {
			t.Fatalf("reply=%v err=%v", reply, e)
		}
		if _, e = b.Subscribe(ctx, "rpc.silent", func(context.Context, *mb.Message) {}); e != nil {
			t.Fatal(e)
		}
		deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		if _, e = b.Request(deadline, &mb.Message{Subject: "rpc.silent"}); !errors.Is(e, context.DeadlineExceeded) {
			t.Fatal(e)
		}
		canceled, c := context.WithCancel(ctx)
		c()
		if _, e = b.Request(canceled, &mb.Message{Subject: "rpc.echo"}); !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	})
	t.Run("unsubscribe_close", func(t *testing.T) {
		b := newBus(t)
		ctx := context.Background()
		var calls atomic.Int32
		s, e := b.Subscribe(ctx, "event.off", func(context.Context, *mb.Message) { calls.Add(1) })
		if e != nil {
			t.Fatal(e)
		}
		if e = s.Unsubscribe(); e != nil {
			t.Fatal(e)
		}
		if e = s.Unsubscribe(); e != nil {
			t.Fatal(e)
		}
		wait(t, s.Done())
		if e = b.Publish(ctx, &mb.Message{Subject: "event.off"}); e != nil {
			t.Fatal(e)
		}
		if calls.Load() != 0 {
			t.Fatal("delivery after unsubscribe")
		}
		if e = b.Close(ctx); e != nil {
			t.Fatal(e)
		}
		if e = b.Close(ctx); e != nil {
			t.Fatal(e)
		}
		if e = b.Publish(ctx, &mb.Message{Subject: "event.off"}); !errors.Is(e, mb.ErrClosed) {
			t.Fatal(e)
		}
	})
}
