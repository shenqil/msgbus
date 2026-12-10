package messagebus

import (
	"strings"
)

type Header map[string][]string

type Message struct {
	Subject string
	Reply   string
	Header  Header
	Data    []byte
}

func (m *Message) Clone() *Message {
	if m == nil {
		return nil
	}
	out := &Message{Subject: strings.Clone(m.Subject), Reply: strings.Clone(m.Reply), Data: cloneSlice(m.Data)}
	if m.Header != nil {
		out.Header = make(Header, len(m.Header))
		for k, v := range m.Header {
			values := cloneSlice(v)
			for i := range values {
				values[i] = strings.Clone(values[i])
			}
			out.Header[strings.Clone(k)] = values
		}
	}
	return out
}

const MaxSubjectLength = 255
const MaxQueueLength = 128

// ValidSubject accepts ASCII tokens separated by dots. No wildcard in V1.
func ValidSubject(s string) bool {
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
func ValidQueue(s string) bool {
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
func IsInbox(s string) bool { return s == "_INBOX" || strings.HasPrefix(s, "_INBOX.") }

func cloneSlice[T any](v []T) []T {
	if v == nil {
		return nil
	}
	out := make([]T, len(v))
	copy(out, v)
	return out
}
