package eventhubs

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SelectorKind identifies the EventPosition seek mode parsed from apache.org:selector-filter:string.
type SelectorKind string

const (
	SelectorDefault        SelectorKind = "default"
	SelectorEarliest       SelectorKind = "earliest"
	SelectorLatest         SelectorKind = "latest"
	SelectorOffset         SelectorKind = "offset"
	SelectorSequenceNumber SelectorKind = "sequence_number"
	SelectorEnqueuedTime   SelectorKind = "enqueued_time"
)

// Selector represents a parsed AMQP Event Hubs source selector filter.
type Selector struct {
	Raw       string
	Kind      SelectorKind
	Inclusive bool
	Offset    int64
	SeqNum    int64
	Enqueued  time.Time
}

// ParseSelector parses an AMQP apache.org:selector-filter:string expression.
func ParseSelector(raw string) (Selector, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return Selector{Kind: SelectorDefault}, nil
	}

	var op string
	var lhs, rhs string
	if idx := strings.Index(trimmed, ">="); idx >= 0 {
		op = ">="
		lhs = strings.TrimSpace(trimmed[:idx])
		rhs = strings.TrimSpace(trimmed[idx+2:])
	} else if idx := strings.Index(trimmed, ">"); idx >= 0 {
		op = ">"
		lhs = strings.TrimSpace(trimmed[:idx])
		rhs = strings.TrimSpace(trimmed[idx+1:])
	} else {
		return Selector{}, fmt.Errorf("unsupported selector expression %q", raw)
	}

	inclusive := op == ">="
	rhs = stripQuotes(rhs)
	lowLHS := strings.ToLower(lhs)

	switch lowLHS {
	case "amqp.annotation.x-opt-offset":
		if strings.EqualFold(rhs, "@latest") {
			return Selector{Raw: trimmed, Kind: SelectorLatest, Inclusive: inclusive}, nil
		}
		if rhs == "-1" {
			return Selector{Raw: trimmed, Kind: SelectorEarliest, Inclusive: inclusive}, nil
		}
		n, err := ParseOffset(rhs)
		if err != nil {
			return Selector{}, err
		}
		if n < 0 {
			return Selector{Raw: trimmed, Kind: SelectorEarliest, Inclusive: inclusive}, nil
		}
		return Selector{
			Raw:       trimmed,
			Kind:      SelectorOffset,
			Inclusive: inclusive,
			Offset:    n,
		}, nil

	case "amqp.annotation.x-opt-sequence-number":
		n, err := strconv.ParseInt(rhs, 10, 64)
		if err != nil {
			return Selector{}, fmt.Errorf("invalid sequence number in selector %q: %w", raw, err)
		}
		if n < 0 {
			return Selector{Raw: trimmed, Kind: SelectorEarliest, Inclusive: inclusive}, nil
		}
		return Selector{
			Raw:       trimmed,
			Kind:      SelectorSequenceNumber,
			Inclusive: inclusive,
			SeqNum:    n,
		}, nil

	case "amqp.annotation.x-opt-enqueued-time":
		ms, err := strconv.ParseInt(rhs, 10, 64)
		if err != nil {
			return Selector{}, fmt.Errorf("invalid enqueued-time ms in selector %q: %w", raw, err)
		}
		return Selector{
			Raw:       trimmed,
			Kind:      SelectorEnqueuedTime,
			Inclusive: inclusive,
			Enqueued:  time.UnixMilli(ms).UTC(),
		}, nil

	default:
		return Selector{}, fmt.Errorf("unsupported selector field %q", lhs)
	}
}

// Matches reports whether ev satisfies the selector predicate.
func (s Selector) Matches(ev EventData) bool {
	switch s.Kind {
	case SelectorDefault, SelectorEarliest:
		return true
	case SelectorLatest:
		// Events enqueued at or after receiver attach time (s.Enqueued) match.
		if s.Enqueued.IsZero() {
			return true
		}
		return ev.EnqueuedTimeUTC.UTC().UnixMilli() >= s.Enqueued.UTC().UnixMilli()
	case SelectorOffset:
		if s.Inclusive {
			return ev.SequenceNumber >= s.Offset
		}
		return ev.SequenceNumber > s.Offset
	case SelectorSequenceNumber:
		if s.Inclusive {
			return ev.SequenceNumber >= s.SeqNum
		}
		return ev.SequenceNumber > s.SeqNum
	case SelectorEnqueuedTime:
		evMs := ev.EnqueuedTimeUTC.UTC().UnixMilli()
		targetMs := s.Enqueued.UTC().UnixMilli()
		if s.Inclusive {
			return evMs >= targetMs
		}
		return evMs > targetMs
	default:
		return true
	}
}

func stripQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if (s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"') {
			return s[1 : len(s)-1]
		}
	}
	return s
}
