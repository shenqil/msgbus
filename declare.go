package messagebus

import (
	"fmt"
	"reflect"
	"sync"
)

const (
	MaxSubjectLength = 255
	MaxQueueLength   = 128
)

// declaration records what a subject was declared as. reflect.Type values are
// comparable, so two declarations are identical iff kind and types match.
type declaration struct {
	kind      string
	req, resp reflect.Type
}

func (d declaration) String() string {
	if d.kind == "Endpoint" {
		return fmt.Sprintf("Endpoint[%v, %v]", d.req, d.resp)
	}
	return fmt.Sprintf("Topic[%v]", d.req)
}

var declared sync.Map // subject -> declaration

// declare binds subject to a single kind and payload type for the whole process.
// Re-declaring the same subject identically is allowed; a conflicting
// declaration panics, so mismatches surface at program start-up.
func declare(subject string, d declaration) {
	if !validSubject(subject) {
		panic(fmt.Sprintf("messagebus: invalid subject %q", subject))
	}
	if prev, loaded := declared.LoadOrStore(subject, d); loaded && prev.(declaration) != d {
		panic(fmt.Sprintf("messagebus: subject %q already declared as %v, cannot redeclare as %v", subject, prev, d))
	}
}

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

// validQueue accepts 1..MaxQueueLength characters of [A-Za-z0-9_.-].
func validQueue(s string) bool {
	if len(s) == 0 || len(s) > MaxQueueLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !tokenChar(s[i]) && s[i] != '.' {
			return false
		}
	}
	return true
}

func tokenChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}
