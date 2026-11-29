package eventbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/fxamacker/cbor/v2"
)

// FlexTime decodes AWS EventBridge timestamps across both JSON 1.1
// (epoch seconds float/int or RFC3339 string) and Smithy rpc-v2-cbor
// (CBOR Tag 1 epoch seconds int/float or RFC3339 string).
type FlexTime struct {
	Time time.Time
}

// UnmarshalJSON parses JSON numbers (Unix seconds) or RFC3339 strings.
func (t *FlexTime) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
		if err != nil {
			parsed, err = time.Parse(time.RFC3339, strings.TrimSpace(s))
		}
		if err != nil {
			return fmt.Errorf("invalid timestamp string %q: %w", s, err)
		}
		t.Time = parsed.UTC()
		return nil
	}
	sec, err := strconv.ParseFloat(string(trimmed), 64)
	if err != nil || math.IsNaN(sec) || math.IsInf(sec, 0) {
		return fmt.Errorf("invalid epoch timestamp %q", string(trimmed))
	}
	t.Time = epochSecondsToTime(sec)
	return nil
}

// UnmarshalCBOR parses CBOR Tag 1 epoch seconds, numbers, or RFC3339 strings.
func (t *FlexTime) UnmarshalCBOR(data []byte) error {
	if len(data) == 0 || data[0] == 0xf6 || data[0] == 0xf7 {
		return nil
	}
	var tm time.Time
	if err := cbor.Unmarshal(data, &tm); err == nil && !tm.IsZero() {
		t.Time = tm.UTC()
		return nil
	}
	var rawTag cbor.RawTag
	if err := cbor.Unmarshal(data, &rawTag); err == nil && rawTag.Number == 1 {
		var sec float64
		if err := cbor.Unmarshal(rawTag.Content, &sec); err == nil && !math.IsNaN(sec) && !math.IsInf(sec, 0) {
			t.Time = epochSecondsToTime(sec)
			return nil
		}
		var iSec int64
		if err := cbor.Unmarshal(rawTag.Content, &iSec); err == nil {
			t.Time = time.Unix(iSec, 0).UTC()
			return nil
		}
	}
	var f float64
	if err := cbor.Unmarshal(data, &f); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		t.Time = epochSecondsToTime(f)
		return nil
	}
	var s string
	if err := cbor.Unmarshal(data, &s); err == nil {
		parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
		if err != nil {
			return err
		}
		t.Time = parsed.UTC()
		return nil
	}
	return fmt.Errorf("invalid CBOR timestamp")
}

func epochSecondsToTime(sec float64) time.Time {
	whole, frac := math.Modf(sec)
	ns := int64(math.Round(frac * 1e9))
	return time.Unix(int64(whole), ns).UTC()
}

// PutEventsRequest represents AWSEvents.PutEvents input.
type PutEventsRequest struct {
	Entries    []PutEventsEntry `json:"Entries" cbor:"Entries"`
	EndpointId string           `json:"EndpointId,omitempty" cbor:"EndpointId,omitempty"`
}

// PutEventsEntry represents a single entry in PutEvents.
type PutEventsEntry struct {
	Time         *FlexTime `json:"Time,omitempty" cbor:"Time,omitempty"`
	Source       string    `json:"Source,omitempty" cbor:"Source,omitempty"`
	Resources    []string  `json:"Resources,omitempty" cbor:"Resources,omitempty"`
	DetailType   string    `json:"DetailType,omitempty" cbor:"DetailType,omitempty"`
	Detail       string    `json:"Detail,omitempty" cbor:"Detail,omitempty"`
	EventBusName string    `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	TraceHeader  string    `json:"TraceHeader,omitempty" cbor:"TraceHeader,omitempty"`
}

// PutEventsResponse represents AWSEvents.PutEvents output.
type PutEventsResponse struct {
	FailedEntryCount int                    `json:"FailedEntryCount" cbor:"FailedEntryCount"`
	Entries          []PutEventsResultEntry `json:"Entries" cbor:"Entries"`
}

// PutEventsResultEntry represents per-entry status in PutEventsResponse.
type PutEventsResultEntry struct {
	EventId      string `json:"EventId,omitempty" cbor:"EventId,omitempty"`
	ErrorCode    string `json:"ErrorCode,omitempty" cbor:"ErrorCode,omitempty"`
	ErrorMessage string `json:"ErrorMessage,omitempty" cbor:"ErrorMessage,omitempty"`
}

// PutPartnerEventsRequest represents AWSEvents.PutPartnerEvents input.
type PutPartnerEventsRequest struct {
	Entries []PutEventsEntry `json:"Entries" cbor:"Entries"`
}

// PutPartnerEventsResponse represents AWSEvents.PutPartnerEvents output.
type PutPartnerEventsResponse struct {
	FailedEntryCount int                    `json:"FailedEntryCount" cbor:"FailedEntryCount"`
	Entries          []PutEventsResultEntry `json:"Entries" cbor:"Entries"`
}

// EntrySize computes the exact AWS EventBridge PutEvents entry byte size:
//
//	(14 if Time != nil else 0) + len_utf8(Source) + len_utf8(DetailType)
//	+ len_utf8(Detail) + sum(len_utf8(r) for r in Resources) + len_utf8(TraceHeader)
//
// Note: EventBusName is excluded per AWS EventBridge documentation.
func EntrySize(e PutEventsEntry) int {
	size := 0
	if e.Time != nil {
		size += 14
	}
	size += len(e.Source) + len(e.DetailType) + len(e.Detail) + len(e.TraceHeader)
	for _, r := range e.Resources {
		size += len(r)
	}
	return size
}

// TestEventPatternRequest represents AWSEvents.TestEventPattern input.
type TestEventPatternRequest struct {
	EventPattern string `json:"EventPattern" cbor:"EventPattern"`
	Event        string `json:"Event" cbor:"Event"`
}

// TestEventPatternResponse represents AWSEvents.TestEventPattern output.
type TestEventPatternResponse struct {
	Result bool `json:"Result" cbor:"Result"`
}

// DescribeEventBusRequest represents AWSEvents.DescribeEventBus input.
type DescribeEventBusRequest struct {
	Name string `json:"Name,omitempty" cbor:"Name,omitempty"`
}

// DescribeEventBusResponse represents AWSEvents.DescribeEventBus output.
type DescribeEventBusResponse struct {
	Name   string `json:"Name" cbor:"Name"`
	Arn    string `json:"Arn" cbor:"Arn"`
	Policy string `json:"Policy,omitempty" cbor:"Policy,omitempty"`
}

// ListEventBusesRequest represents AWSEvents.ListEventBuses input.
type ListEventBusesRequest struct {
	NamePrefix string `json:"NamePrefix,omitempty" cbor:"NamePrefix,omitempty"`
	NextToken  string `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
	Limit      int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
}

// EventBusSummary represents a single bus in ListEventBuses.
type EventBusSummary struct {
	Name   string `json:"Name" cbor:"Name"`
	Arn    string `json:"Arn" cbor:"Arn"`
	Policy string `json:"Policy,omitempty" cbor:"Policy,omitempty"`
}

// ListEventBusesResponse represents AWSEvents.ListEventBuses output.
type ListEventBusesResponse struct {
	EventBuses []EventBusSummary `json:"EventBuses" cbor:"EventBuses"`
	NextToken  string            `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
}

// CreateEventBusRequest represents AWSEvents.CreateEventBus input.
type CreateEventBusRequest struct {
	Name        string `json:"Name" cbor:"Name"`
	Description string `json:"Description,omitempty" cbor:"Description,omitempty"`
	Tags        []Tag  `json:"Tags,omitempty" cbor:"Tags,omitempty"`
}

// CreateEventBusResponse represents AWSEvents.CreateEventBus output.
type CreateEventBusResponse struct {
	EventBusArn string `json:"EventBusArn" cbor:"EventBusArn"`
}

// DeleteEventBusRequest represents AWSEvents.DeleteEventBus input.
type DeleteEventBusRequest struct {
	Name string `json:"Name" cbor:"Name"`
}

// PutRuleRequest represents AWSEvents.PutRule input.
type PutRuleRequest struct {
	Name               string `json:"Name" cbor:"Name"`
	EventBusName       string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	EventPattern       string `json:"EventPattern,omitempty" cbor:"EventPattern,omitempty"`
	ScheduleExpression string `json:"ScheduleExpression,omitempty" cbor:"ScheduleExpression,omitempty"`
	State              string `json:"State,omitempty" cbor:"State,omitempty"`
	Description        string `json:"Description,omitempty" cbor:"Description,omitempty"`
	RoleArn            string `json:"RoleArn,omitempty" cbor:"RoleArn,omitempty"`
	Tags               []Tag  `json:"Tags,omitempty" cbor:"Tags,omitempty"`
}

// PutRuleResponse represents AWSEvents.PutRule output.
type PutRuleResponse struct {
	RuleArn string `json:"RuleArn" cbor:"RuleArn"`
}

// DescribeRuleRequest represents AWSEvents.DescribeRule input.
type DescribeRuleRequest struct {
	Name         string `json:"Name" cbor:"Name"`
	EventBusName string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
}

// DescribeRuleResponse represents AWSEvents.DescribeRule output.
type DescribeRuleResponse struct {
	Name               string `json:"Name" cbor:"Name"`
	Arn                string `json:"Arn" cbor:"Arn"`
	EventPattern       string `json:"EventPattern,omitempty" cbor:"EventPattern,omitempty"`
	ScheduleExpression string `json:"ScheduleExpression,omitempty" cbor:"ScheduleExpression,omitempty"`
	State              string `json:"State" cbor:"State"`
	Description        string `json:"Description,omitempty" cbor:"Description,omitempty"`
	EventBusName       string `json:"EventBusName" cbor:"EventBusName"`
}

// ListRulesRequest represents AWSEvents.ListRules input.
type ListRulesRequest struct {
	EventBusName string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	NamePrefix   string `json:"NamePrefix,omitempty" cbor:"NamePrefix,omitempty"`
	NextToken    string `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
	Limit        int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
}

// RuleSummary represents a rule item in ListRulesResponse.
type RuleSummary struct {
	Name               string `json:"Name" cbor:"Name"`
	Arn                string `json:"Arn" cbor:"Arn"`
	EventPattern       string `json:"EventPattern,omitempty" cbor:"EventPattern,omitempty"`
	ScheduleExpression string `json:"ScheduleExpression,omitempty" cbor:"ScheduleExpression,omitempty"`
	State              string `json:"State" cbor:"State"`
	Description        string `json:"Description,omitempty" cbor:"Description,omitempty"`
	EventBusName       string `json:"EventBusName" cbor:"EventBusName"`
}

// ListRulesResponse represents AWSEvents.ListRules output.
type ListRulesResponse struct {
	Rules     []RuleSummary `json:"Rules" cbor:"Rules"`
	NextToken string        `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
}

// RuleToggleRequest represents EnableRule / DisableRule / DeleteRule input.
type RuleToggleRequest struct {
	Name         string `json:"Name" cbor:"Name"`
	EventBusName string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
}

// Target represents an EventBridge rule target.
type Target struct {
	Id      string `json:"Id" cbor:"Id"`
	Arn     string `json:"Arn" cbor:"Arn"`
	RoleArn string `json:"RoleArn,omitempty" cbor:"RoleArn,omitempty"`
	Input   string `json:"Input,omitempty" cbor:"Input,omitempty"`
}

// PutTargetsRequest represents AWSEvents.PutTargets input.
type PutTargetsRequest struct {
	Rule         string   `json:"Rule" cbor:"Rule"`
	EventBusName string   `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	Targets      []Target `json:"Targets" cbor:"Targets"`
}

// PutTargetsResultEntry represents a failed target entry.
type PutTargetsResultEntry struct {
	TargetId     string `json:"TargetId,omitempty" cbor:"TargetId,omitempty"`
	ErrorCode    string `json:"ErrorCode,omitempty" cbor:"ErrorCode,omitempty"`
	ErrorMessage string `json:"ErrorMessage,omitempty" cbor:"ErrorMessage,omitempty"`
}

// PutTargetsResponse represents AWSEvents.PutTargets output.
type PutTargetsResponse struct {
	FailedEntryCount int                     `json:"FailedEntryCount" cbor:"FailedEntryCount"`
	FailedEntries    []PutTargetsResultEntry `json:"FailedEntries" cbor:"FailedEntries"`
}

// ListTargetsByRuleRequest represents AWSEvents.ListTargetsByRule input.
type ListTargetsByRuleRequest struct {
	Rule         string `json:"Rule" cbor:"Rule"`
	EventBusName string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	NextToken    string `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
	Limit        int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
}

// ListTargetsByRuleResponse represents AWSEvents.ListTargetsByRule output.
type ListTargetsByRuleResponse struct {
	Targets   []Target `json:"Targets" cbor:"Targets"`
	NextToken string   `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
}

// RemoveTargetsRequest represents AWSEvents.RemoveTargets input.
type RemoveTargetsRequest struct {
	Rule         string   `json:"Rule" cbor:"Rule"`
	EventBusName string   `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
	Ids          []string `json:"Ids" cbor:"Ids"`
}

// RemoveTargetsResponse represents AWSEvents.RemoveTargets output.
type RemoveTargetsResponse struct {
	FailedEntryCount int                     `json:"FailedEntryCount" cbor:"FailedEntryCount"`
	FailedEntries    []PutTargetsResultEntry `json:"FailedEntries" cbor:"FailedEntries"`
}

// ListRuleNamesByTargetRequest represents AWSEvents.ListRuleNamesByTarget input.
type ListRuleNamesByTargetRequest struct {
	TargetArn    string `json:"TargetArn" cbor:"TargetArn"`
	EventBusName string `json:"EventBusName,omitempty" cbor:"EventBusName,omitempty"`
}

// ListRuleNamesByTargetResponse represents AWSEvents.ListRuleNamesByTarget output.
type ListRuleNamesByTargetResponse struct {
	RuleNames []string `json:"RuleNames" cbor:"RuleNames"`
}

// Tag represents an AWS resource tag.
type Tag struct {
	Key   string `json:"Key" cbor:"Key"`
	Value string `json:"Value" cbor:"Value"`
}

// ListTagsForResourceRequest represents AWSEvents.ListTagsForResource input.
type ListTagsForResourceRequest struct {
	ResourceARN string `json:"ResourceARN" cbor:"ResourceARN"`
}

// ListTagsForResourceResponse represents AWSEvents.ListTagsForResource output.
type ListTagsForResourceResponse struct {
	Tags []Tag `json:"Tags" cbor:"Tags"`
}

// TagResourceRequest represents AWSEvents.TagResource input.
type TagResourceRequest struct {
	ResourceARN string `json:"ResourceARN" cbor:"ResourceARN"`
	Tags        []Tag  `json:"Tags" cbor:"Tags"`
}

// UntagResourceRequest represents AWSEvents.UntagResource input.
type UntagResourceRequest struct {
	ResourceARN string   `json:"ResourceARN" cbor:"ResourceARN"`
	TagKeys     []string `json:"TagKeys" cbor:"TagKeys"`
}
