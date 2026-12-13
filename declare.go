package msgbus

import (
	"fmt"
	"reflect"
	"sync"
)

const MaxSubjectLength = 255

// Delivery mode of a subject. It is fixed when the subject is declared.
type kind string

const (
	kindBroadcast kind = "Topic"
	kindQueue     kind = "Queue"
)

type snapshotter interface{ snapshot() TopicStats }

// entry is the process-wide record of a declared subject: its mode, payload
// type, and the single state shared by every declaration of that subject.
type entry struct {
	kind  kind
	typ   reflect.Type
	state snapshotter
}

// declare binds subject to one mode and one payload type for the whole
// process and returns the shared state. Re-declaring identically returns the
// existing state; a conflicting declaration panics, so mismatches surface at
// program start-up.
func declare[T any, S snapshotter](subject string, k kind, fresh S) S {
	if !validSubject(subject) {
		panic(fmt.Sprintf("msgbus: invalid subject %q", subject))
	}
	typ := reflect.TypeFor[T]()
	actual, loaded := registry.LoadOrStore(subject, entry{kind: k, typ: typ, state: fresh})
	if !loaded {
		return fresh
	}
	prev := actual.(entry)
	if prev.kind != k || prev.typ != typ {
		panic(fmt.Sprintf("msgbus: subject %q already declared as %s[%v], cannot redeclare as %s[%v]", subject, prev.kind, prev.typ, k, typ))
	}
	return prev.state.(S)
}

var registry sync.Map // subject -> entry

// validSubject accepts dot-separated ASCII tokens of [A-Za-z0-9_-]. No wildcards.
func validSubject(s string) bool {
	if len(s) == 0 || len(s) > MaxSubjectLength {
		return false
	}
	prevDot := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			if prevDot {
				return false
			}
			prevDot = true
			continue
		}
		if !tokenChar(c) {
			return false
		}
		prevDot = false
	}
	return !prevDot
}

func tokenChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}
