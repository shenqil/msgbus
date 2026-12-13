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
// type, queue limit, and the single state shared by every declaration of it.
type entry struct {
	kind   kind
	typ    reflect.Type
	maxLen int
	state  snapshotter
}

// checkDeclaration panics on an invalid subject or a negative maxLen.
func checkDeclaration(subject string, maxLen int) {
	if !validSubject(subject) {
		panic(fmt.Sprintf("msgbus: invalid subject %q", subject))
	}
	if maxLen < 0 {
		panic(fmt.Sprintf("msgbus: subject %q: maxLen must be >= 0, got %d", subject, maxLen))
	}
}

// declare binds subject to one mode, one payload type and one queue limit for
// the whole process and returns the shared state. Re-declaring identically
// returns the existing state; a conflicting declaration panics, so mismatches
// surface at program start-up.
func declare[T any, S snapshotter](subject string, k kind, maxLen int, fresh S) S {
	checkDeclaration(subject, maxLen)
	typ := reflect.TypeFor[T]()
	actual, loaded := registry.LoadOrStore(subject, entry{kind: k, typ: typ, maxLen: maxLen, state: fresh})
	if !loaded {
		return fresh
	}
	prev := actual.(entry)
	if prev.kind != k || prev.typ != typ || prev.maxLen != maxLen {
		panic(fmt.Sprintf("msgbus: subject %q already declared as %s[%v] maxLen=%d, cannot redeclare as %s[%v] maxLen=%d",
			subject, prev.kind, prev.typ, prev.maxLen, k, typ, maxLen))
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
