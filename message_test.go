package messagebus

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestValidSubject(t *testing.T) {
	valid := []string{
		"a",
		"event.order.created.v1",
		"A_B-0.9",
		"_INBOX.abc.01",
		strings.Repeat("a", MaxSubjectLength),
	}
	for _, s := range valid {
		if !ValidSubject(s) {
			t.Errorf("expected valid subject: %q", s)
		}
	}
	invalid := []string{
		"",
		".",
		".a",
		"a.",
		"a..b",
		"a.*",
		"a.>",
		"a b",
		"a/b",
		strings.Repeat("a", MaxSubjectLength+1),
	}
	for _, s := range invalid {
		if ValidSubject(s) {
			t.Errorf("expected invalid subject: %q", s)
		}
	}
}

func TestValidQueue(t *testing.T) {
	valid := []string{
		"workers",
		"user.service-v1_a",
		strings.Repeat("q", MaxQueueLength),
	}
	for _, q := range valid {
		if !ValidQueue(q) {
			t.Errorf("expected valid queue: %q", q)
		}
	}
	invalid := []string{
		"",
		"a b",
		"a*",
		"a/b",
		strings.Repeat("q", MaxQueueLength+1),
	}
	for _, q := range invalid {
		if ValidQueue(q) {
			t.Errorf("expected invalid queue: %q", q)
		}
	}
}

func TestIsInbox(t *testing.T) {
	if !IsInbox("_INBOX") || !IsInbox("_INBOX.123") {
		t.Fatal("expected inbox match")
	}
	if IsInbox("_INBOX2") || IsInbox("event._INBOX") {
		t.Fatal("unexpected inbox match")
	}
}

func TestMessageClone(t *testing.T) {
	var nilMsg *Message
	if nilMsg.Clone() != nil {
		t.Fatal("expected nil clone")
	}
	orig := &Message{
		Subject: "event.test",
		Reply:   "_INBOX.1",
		Header:  Header{"Trace-Id": {"t1", "t2"}, "Empty": {}},
		Data:    []byte("hello"),
	}
	cp := orig.Clone()
	orig.Data[0] = 'X'
	orig.Header["Trace-Id"][0] = "mutated"
	orig.Header["New"] = []string{"v"}
	if string(cp.Data) != "hello" {
		t.Fatalf("data mutated: %q", cp.Data)
	}
	if cp.Header["Trace-Id"][0] != "t1" || len(cp.Header["Trace-Id"]) != 2 {
		t.Fatalf("header mutated: %v", cp.Header)
	}
	if _, ok := cp.Header["New"]; ok {
		t.Fatalf("header map shared: %v", cp.Header)
	}
	if cp.Header["Empty"] == nil || len(cp.Header["Empty"]) != 0 {
		t.Fatalf("empty slice not preserved: %#v", cp.Header["Empty"])
	}

	empty := &Message{Subject: "a"}
	emptyCp := empty.Clone()
	if emptyCp.Data != nil || emptyCp.Header != nil {
		t.Fatalf("nil slices/maps should remain nil: %#v", emptyCp)
	}
}

type stubPublisher struct {
	got *Message
	err error
}

func (s *stubPublisher) Publish(_ context.Context, m *Message) error {
	s.got = m
	return s.err
}

func TestRespond(t *testing.T) {
	pub := &stubPublisher{}
	if err := Respond(context.Background(), pub, nil, []byte("x")); !errors.Is(err, ErrNoReply) {
		t.Fatalf("expected ErrNoReply, got %v", err)
	}
	if err := Respond(context.Background(), pub, &Message{Subject: "rpc.a"}, []byte("x")); !errors.Is(err, ErrNoReply) {
		t.Fatalf("expected ErrNoReply, got %v", err)
	}
	if err := Respond(context.Background(), pub, &Message{Subject: "rpc.a", Reply: "_INBOX.1"}, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if pub.got == nil || pub.got.Subject != "_INBOX.1" || string(pub.got.Data) != "ok" {
		t.Fatalf("unexpected published reply: %#v", pub.got)
	}
}
