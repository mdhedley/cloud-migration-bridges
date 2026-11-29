package asl

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
)

// StateMachine represents a parsed Amazon States Language (ASL) definition.
type StateMachine struct {
	Comment        string            `json:"Comment,omitempty"`
	StartAt        string            `json:"StartAt"`
	TimeoutSeconds *int              `json:"TimeoutSeconds,omitempty"`
	Version        string            `json:"Version,omitempty"`
	QueryLanguage  string            `json:"QueryLanguage,omitempty"`
	States         map[string]*State `json:"States"`
}

// State represents a single ASL state within a StateMachine.
type State struct {
	Type                 string          `json:"Type"`
	Comment              string          `json:"Comment,omitempty"`
	Next                 string          `json:"Next,omitempty"`
	End                  bool            `json:"End,omitempty"`
	InputPath            *string         `json:"InputPath,omitempty"`
	OutputPath           *string         `json:"OutputPath,omitempty"`
	ResultPath           *string         `json:"ResultPath,omitempty"`
	Parameters           json.RawMessage `json:"Parameters,omitempty"`
	ResultSelector       json.RawMessage `json:"ResultSelector,omitempty"`
	Result               json.RawMessage `json:"Result,omitempty"`
	Resource             string          `json:"Resource,omitempty"`
	TimeoutSeconds       *int            `json:"TimeoutSeconds,omitempty"`
	TimeoutSecondsPath   string          `json:"TimeoutSecondsPath,omitempty"`
	HeartbeatSeconds     *int            `json:"HeartbeatSeconds,omitempty"`
	HeartbeatSecondsPath string          `json:"HeartbeatSecondsPath,omitempty"`
	Retry                []RetryRule     `json:"Retry,omitempty"`
	Catch                []CatchRule     `json:"Catch,omitempty"`
	Choices              []ChoiceRule    `json:"Choices,omitempty"`
	Default              string          `json:"Default,omitempty"`
	Seconds              *float64        `json:"Seconds,omitempty"`
	SecondsPath          string          `json:"SecondsPath,omitempty"`
	Timestamp            string          `json:"Timestamp,omitempty"`
	TimestampPath        string          `json:"TimestampPath,omitempty"`
	Branches             []*StateMachine `json:"Branches,omitempty"`
	ItemsPath            string          `json:"ItemsPath,omitempty"`
	Iterator             *StateMachine   `json:"Iterator,omitempty"`
	ItemProcessor        *StateMachine   `json:"ItemProcessor,omitempty"`
	ItemSelector         json.RawMessage `json:"ItemSelector,omitempty"`
	MaxConcurrency       *int            `json:"MaxConcurrency,omitempty"`
	Mode                 string          `json:"Mode,omitempty"`
	Error                string          `json:"Error,omitempty"`
	Cause                string          `json:"Cause,omitempty"`
	ErrorPath            string          `json:"ErrorPath,omitempty"`
	CausePath            string          `json:"CausePath,omitempty"`

	// Raw tracking for optional/null path detection.
	hasInputPath  bool
	hasOutputPath bool
	hasResultPath bool
}

// RetryRule defines ASL retry policy on a Task, Parallel, or Map state.
type RetryRule struct {
	ErrorEquals     []string `json:"ErrorEquals"`
	IntervalSeconds *int     `json:"IntervalSeconds,omitempty"`
	MaxAttempts     *int     `json:"MaxAttempts,omitempty"`
	BackoffRate     *float64 `json:"BackoffRate,omitempty"`
	MaxDelaySeconds *int     `json:"MaxDelaySeconds,omitempty"`
	JitterStrategy  string   `json:"JitterStrategy,omitempty"`
}

// CatchRule defines ASL error fallback routing on Task, Parallel, or Map.
type CatchRule struct {
	ErrorEquals   []string `json:"ErrorEquals"`
	ResultPath    *string  `json:"ResultPath,omitempty"`
	Next          string   `json:"Next"`
	hasResultPath bool
}

// ChoiceRule defines one branch condition in an ASL Choice state.
type ChoiceRule struct {
	Variable                       string       `json:"Variable,omitempty"`
	Next                           string       `json:"Next,omitempty"`
	Comment                        string       `json:"Comment,omitempty"`
	StringEquals                   *string      `json:"StringEquals,omitempty"`
	StringEqualsPath               *string      `json:"StringEqualsPath,omitempty"`
	StringLessThan                 *string      `json:"StringLessThan,omitempty"`
	StringLessThanPath             *string      `json:"StringLessThanPath,omitempty"`
	StringGreaterThan              *string      `json:"StringGreaterThan,omitempty"`
	StringGreaterThanPath          *string      `json:"StringGreaterThanPath,omitempty"`
	StringLessThanEquals           *string      `json:"StringLessThanEquals,omitempty"`
	StringLessThanEqualsPath       *string      `json:"StringLessThanEqualsPath,omitempty"`
	StringGreaterThanEquals        *string      `json:"StringGreaterThanEquals,omitempty"`
	StringGreaterThanEqualsPath    *string      `json:"StringGreaterThanEqualsPath,omitempty"`
	StringMatches                  *string      `json:"StringMatches,omitempty"`
	NumericEquals                  *float64     `json:"NumericEquals,omitempty"`
	NumericEqualsPath              *string      `json:"NumericEqualsPath,omitempty"`
	NumericLessThan                *float64     `json:"NumericLessThan,omitempty"`
	NumericLessThanPath            *string      `json:"NumericLessThanPath,omitempty"`
	NumericGreaterThan             *float64     `json:"NumericGreaterThan,omitempty"`
	NumericGreaterThanPath         *string      `json:"NumericGreaterThanPath,omitempty"`
	NumericLessThanEquals          *float64     `json:"NumericLessThanEquals,omitempty"`
	NumericLessThanEqualsPath      *string      `json:"NumericLessThanEqualsPath,omitempty"`
	NumericGreaterThanEquals       *float64     `json:"NumericGreaterThanEquals,omitempty"`
	NumericGreaterThanEqualsPath   *string      `json:"NumericGreaterThanEqualsPath,omitempty"`
	BooleanEquals                  *bool        `json:"BooleanEquals,omitempty"`
	BooleanEqualsPath              *string      `json:"BooleanEqualsPath,omitempty"`
	TimestampEquals                *string      `json:"TimestampEquals,omitempty"`
	TimestampEqualsPath            *string      `json:"TimestampEqualsPath,omitempty"`
	TimestampLessThan              *string      `json:"TimestampLessThan,omitempty"`
	TimestampLessThanPath          *string      `json:"TimestampLessThanPath,omitempty"`
	TimestampGreaterThan           *string      `json:"TimestampGreaterThan,omitempty"`
	TimestampGreaterThanPath       *string      `json:"TimestampGreaterThanPath,omitempty"`
	TimestampLessThanEquals        *string      `json:"TimestampLessThanEquals,omitempty"`
	TimestampLessThanEqualsPath    *string      `json:"TimestampLessThanEqualsPath,omitempty"`
	TimestampGreaterThanEquals     *string      `json:"TimestampGreaterThanEquals,omitempty"`
	TimestampGreaterThanEqualsPath *string      `json:"TimestampGreaterThanEqualsPath,omitempty"`
	IsNull                         *bool        `json:"IsNull,omitempty"`
	IsPresent                      *bool        `json:"IsPresent,omitempty"`
	IsString                       *bool        `json:"IsString,omitempty"`
	IsNumeric                      *bool        `json:"IsNumeric,omitempty"`
	IsBoolean                      *bool        `json:"IsBoolean,omitempty"`
	IsTimestamp                    *bool        `json:"IsTimestamp,omitempty"`
	And                            []ChoiceRule `json:"And,omitempty"`
	Or                             []ChoiceRule `json:"Or,omitempty"`
	Not                            *ChoiceRule  `json:"Not,omitempty"`
}

// ValidationWarning captures non-fatal structural or scalability warnings
// (for example LIM-T202-01 loop ResultPath accumulation near 512 KiB).
type ValidationWarning struct {
	Code    string
	State   string
	Message string
}

// ParseAndValidate parses raw ASL JSON bytes and validates the full state machine
// structure recursively without panicking.
func ParseAndValidate(raw []byte) (*StateMachine, []ValidationWarning, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil, fmt.Errorf("asl parse error: invalid JSON: empty input")
	}

	var topCheck map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(&topCheck); err != nil {
		return nil, nil, fmt.Errorf("asl parse error: invalid JSON: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, nil, fmt.Errorf("asl parse error: invalid JSON: trailing data after root object")
	}
	if topCheck == nil {
		return nil, nil, fmt.Errorf("asl parse error: invalid JSON: root must be a JSON object")
	}

	var sm StateMachine
	if err := json.Unmarshal(trimmed, &sm); err != nil {
		return nil, nil, fmt.Errorf("asl parse error: invalid JSON: %w", err)
	}

	var warnings []ValidationWarning
	if err := validateStateMachine(&sm, topCheck, "root", &warnings); err != nil {
		return nil, nil, err
	}
	return &sm, warnings, nil
}

func validateStateMachine(sm *StateMachine, rawTop map[string]json.RawMessage, scope string, warnings *[]ValidationWarning) error {
	if sm == nil {
		return fmt.Errorf("asl validation error: nil state machine in %s", scope)
	}
	if strings.TrimSpace(sm.StartAt) == "" {
		return fmt.Errorf("asl validation error: missing StartAt in %s", scope)
	}
	if len(sm.States) == 0 {
		return fmt.Errorf("asl validation error: missing or empty States map in %s", scope)
	}
	if _, ok := sm.States[sm.StartAt]; !ok {
		return fmt.Errorf("asl validation error: StartAt state %q does not exist in States (%s)", sm.StartAt, scope)
	}
	if sm.TimeoutSeconds != nil && *sm.TimeoutSeconds <= 0 {
		return fmt.Errorf("asl validation error: TimeoutSeconds must be positive in %s", scope)
	}

	// Extract raw State JSON objects to distinguish omitted vs explicit null for InputPath/OutputPath/ResultPath.
	var rawStates map[string]map[string]json.RawMessage
	if rawTop != nil {
		if sr, ok := rawTop["States"]; ok {
			_ = json.Unmarshal(sr, &rawStates)
		}
	}

	names := make([]string, 0, len(sm.States))
	for name := range sm.States {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		st := sm.States[name]
		if st == nil {
			return fmt.Errorf("asl validation error: state %q is null in %s", name, scope)
		}
		if rawFields, ok := rawStates[name]; ok {
			_, st.hasInputPath = rawFields["InputPath"]
			_, st.hasOutputPath = rawFields["OutputPath"]
			_, st.hasResultPath = rawFields["ResultPath"]
			if rawCatch, okC := rawFields["Catch"]; okC {
				var catchMaps []map[string]json.RawMessage
				if json.Unmarshal(rawCatch, &catchMaps) == nil {
					for i := range st.Catch {
						if i < len(catchMaps) {
							_, st.Catch[i].hasResultPath = catchMaps[i]["ResultPath"]
						}
					}
				}
			}
		}

		if err := validateState(sm, name, st, rawStates[name], scope, warnings); err != nil {
			return err
		}
	}

	// Detect cycles / loop back-edges and warn on unbounded ResultPath accumulation (LIM-T202-01).
	cycleStates := findCycleStates(sm)
	for _, name := range names {
		st := sm.States[name]
		_, inCycle := cycleStates[name]
		if inCycle && (st.Type == "Task" || st.Type == "Pass" || st.Type == "Parallel" || st.Type == "Map") {
			rp := "$"
			if st.hasResultPath {
				if st.ResultPath == nil {
					continue
				}
				rp = *st.ResultPath
			}
			if rp != "" {
				*warnings = append(*warnings, ValidationWarning{
					Code:    "LIM-T202-01",
					State:   name,
					Message: fmt.Sprintf("State %q uses ResultPath %q inside a loop; unbounded accumulation may approach Cloud Workflows' 512 KiB active variable memory ceiling", name, rp),
				})
			}
		}
	}

	return nil
}

func validateState(sm *StateMachine, name string, st *State, rawState map[string]json.RawMessage, scope string, warnings *[]ValidationWarning) error {
	if st.hasInputPath && st.InputPath != nil {
		if err := ValidateReferencePath(*st.InputPath); err != nil {
			return fmt.Errorf("asl validation error: invalid InputPath in state %q: %w", name, err)
		}
	}
	if st.hasOutputPath && st.OutputPath != nil {
		if err := ValidateReferencePath(*st.OutputPath); err != nil {
			return fmt.Errorf("asl validation error: invalid OutputPath in state %q: %w", name, err)
		}
	}
	if st.hasResultPath && st.ResultPath != nil {
		if err := ValidateResultPath(*st.ResultPath); err != nil {
			return fmt.Errorf("asl validation error: invalid ResultPath in state %q: %w", name, err)
		}
	}
	if len(st.Parameters) > 0 {
		if err := ValidatePayloadTemplate(st.Parameters); err != nil {
			return fmt.Errorf("asl validation error: invalid Parameters in state %q: %w", name, err)
		}
	}
	if len(st.ResultSelector) > 0 {
		if err := ValidatePayloadTemplate(st.ResultSelector); err != nil {
			return fmt.Errorf("asl validation error: invalid ResultSelector in state %q: %w", name, err)
		}
	}

	switch st.Type {
	case "Task":
		if strings.TrimSpace(st.Resource) == "" {
			return fmt.Errorf("asl validation error: Task state %q requires non-empty Resource", name)
		}
		if err := validateTransition(sm, name, st); err != nil {
			return err
		}
		if st.TimeoutSeconds != nil && *st.TimeoutSeconds <= 0 {
			return fmt.Errorf("asl validation error: Task state %q TimeoutSeconds must be > 0", name)
		}
		if st.HeartbeatSeconds != nil && *st.HeartbeatSeconds <= 0 {
			return fmt.Errorf("asl validation error: Task state %q HeartbeatSeconds must be > 0", name)
		}
		if err := validateRetryAndCatch(sm, name, st); err != nil {
			return err
		}

	case "Pass":
		if err := validateTransition(sm, name, st); err != nil {
			return err
		}

	case "Wait":
		if err := validateTransition(sm, name, st); err != nil {
			return err
		}
		specs := 0
		if st.Seconds != nil {
			specs++
			if *st.Seconds < 0 {
				return fmt.Errorf("asl validation error: Wait state %q Seconds must be >= 0", name)
			}
		}
		if st.SecondsPath != "" {
			specs++
			if err := ValidateReferencePath(st.SecondsPath); err != nil {
				return fmt.Errorf("asl validation error: Wait state %q invalid SecondsPath: %w", name, err)
			}
		}
		if st.Timestamp != "" {
			specs++
		}
		if st.TimestampPath != "" {
			specs++
			if err := ValidateReferencePath(st.TimestampPath); err != nil {
				return fmt.Errorf("asl validation error: Wait state %q invalid TimestampPath: %w", name, err)
			}
		}
		if specs != 1 {
			return fmt.Errorf("asl validation error: Wait state %q must specify exactly one of Seconds, SecondsPath, Timestamp, or TimestampPath", name)
		}

	case "Choice":
		if st.Next != "" || st.End {
			return fmt.Errorf("asl validation error: Choice state %q must not specify Next or End", name)
		}
		if len(st.Choices) == 0 {
			return fmt.Errorf("asl validation error: Choice state %q requires non-empty Choices", name)
		}
		for i, cr := range st.Choices {
			if strings.TrimSpace(cr.Next) == "" {
				return fmt.Errorf("asl validation error: Choice state %q rule %d missing Next", name, i)
			}
			if _, ok := sm.States[cr.Next]; !ok {
				return fmt.Errorf("asl validation error: Choice state %q rule %d Next %q does not exist", name, i, cr.Next)
			}
			if err := validateChoiceRule(cr, name, true); err != nil {
				return err
			}
		}
		if st.Default != "" {
			if _, ok := sm.States[st.Default]; !ok {
				return fmt.Errorf("asl validation error: Choice state %q Default %q does not exist", name, st.Default)
			}
		}

	case "Parallel":
		if err := validateTransition(sm, name, st); err != nil {
			return err
		}
		if len(st.Branches) == 0 {
			return fmt.Errorf("asl validation error: Parallel state %q requires at least one branch", name)
		}
		var rawBranches []map[string]json.RawMessage
		if rawState != nil {
			if rb, ok := rawState["Branches"]; ok {
				_ = json.Unmarshal(rb, &rawBranches)
			}
		}
		for i, br := range st.Branches {
			var rawBr map[string]json.RawMessage
			if i < len(rawBranches) {
				rawBr = rawBranches[i]
			}
			if err := validateStateMachine(br, rawBr, fmt.Sprintf("%s.%s.Branches[%d]", scope, name, i), warnings); err != nil {
				return err
			}
		}
		if err := validateRetryAndCatch(sm, name, st); err != nil {
			return err
		}

	case "Map":
		if err := validateTransition(sm, name, st); err != nil {
			return err
		}
		sub := st.EffectiveIterator()
		if sub == nil {
			return fmt.Errorf("asl validation error: Map state %q requires Iterator or ItemProcessor", name)
		}
		if st.ItemsPath != "" {
			if err := ValidateReferencePath(st.ItemsPath); err != nil {
				return fmt.Errorf("asl validation error: Map state %q invalid ItemsPath: %w", name, err)
			}
		}
		if len(st.ItemSelector) > 0 {
			if err := ValidatePayloadTemplate(st.ItemSelector); err != nil {
				return fmt.Errorf("asl validation error: Map state %q invalid ItemSelector: %w", name, err)
			}
		}
		if st.MaxConcurrency != nil && *st.MaxConcurrency < 0 {
			return fmt.Errorf("asl validation error: Map state %q MaxConcurrency must be >= 0", name)
		}
		if strings.EqualFold(st.Mode, "DISTRIBUTED") || (st.MaxConcurrency != nil && *st.MaxConcurrency > 20) {
			*warnings = append(*warnings, ValidationWarning{
				Code:    "SCALE-T202-01",
				State:   name,
				Message: fmt.Sprintf("Map state %q exceeds Cloud Workflows 20-branch concurrent parallel limit (or uses DISTRIBUTED mode); consider cloud-workflows-plus-cloud-tasks", name),
			})
		}
		if !st.hasResultPath || (st.ResultPath != nil && *st.ResultPath != "") {
			rp := "$"
			if st.ResultPath != nil {
				rp = *st.ResultPath
			}
			*warnings = append(*warnings, ValidationWarning{
				Code:    "LIM-T202-01",
				State:   name,
				Message: fmt.Sprintf("Map state %q accumulates branch results into ResultPath %q; large arrays may approach Cloud Workflows' 512 KiB active variable ceiling", name, rp),
			})
		}
		var rawSub map[string]json.RawMessage
		if rawState != nil {
			if st.ItemProcessor != nil {
				if rs, ok := rawState["ItemProcessor"]; ok {
					_ = json.Unmarshal(rs, &rawSub)
				}
			} else if st.Iterator != nil {
				if rs, ok := rawState["Iterator"]; ok {
					_ = json.Unmarshal(rs, &rawSub)
				}
			}
		}
		if err := validateStateMachine(sub, rawSub, fmt.Sprintf("%s.%s.Iterator", scope, name), warnings); err != nil {
			return err
		}
		if err := validateRetryAndCatch(sm, name, st); err != nil {
			return err
		}

	case "Succeed":
		if st.Next != "" || st.End {
			return fmt.Errorf("asl validation error: Succeed state %q must not specify Next or End", name)
		}

	case "Fail":
		if st.Next != "" || st.End {
			return fmt.Errorf("asl validation error: Fail state %q must not specify Next or End", name)
		}
		if st.ErrorPath != "" {
			if err := ValidateReferencePath(st.ErrorPath); err != nil {
				return fmt.Errorf("asl validation error: Fail state %q invalid ErrorPath: %w", name, err)
			}
		}
		if st.CausePath != "" {
			if err := ValidateReferencePath(st.CausePath); err != nil {
				return fmt.Errorf("asl validation error: Fail state %q invalid CausePath: %w", name, err)
			}
		}

	default:
		return fmt.Errorf("unsupported or invalid ASL state type %q in state %q", st.Type, name)
	}

	return nil
}

// EffectiveIterator returns ItemProcessor if present, else Iterator.
func (s *State) EffectiveIterator() *StateMachine {
	if s == nil {
		return nil
	}
	if s.ItemProcessor != nil {
		return s.ItemProcessor
	}
	return s.Iterator
}

func validateTransition(sm *StateMachine, name string, st *State) error {
	if st.End && st.Next != "" {
		return fmt.Errorf("asl validation error: state %q cannot specify both Next and End: true", name)
	}
	if !st.End && strings.TrimSpace(st.Next) == "" {
		return fmt.Errorf("asl validation error: non-terminal state %q must specify Next or End: true", name)
	}
	if st.Next != "" {
		if _, ok := sm.States[st.Next]; !ok {
			return fmt.Errorf("asl validation error: state %q Next target %q does not exist in States", name, st.Next)
		}
	}
	return nil
}

func validateRetryAndCatch(sm *StateMachine, name string, st *State) error {
	for i, rr := range st.Retry {
		if len(rr.ErrorEquals) == 0 {
			return fmt.Errorf("asl validation error: state %q Retry[%d] requires non-empty ErrorEquals", name, i)
		}
		if rr.MaxAttempts != nil && *rr.MaxAttempts < 0 {
			return fmt.Errorf("asl validation error: state %q Retry[%d] MaxAttempts must be >= 0", name, i)
		}
		if rr.IntervalSeconds != nil && *rr.IntervalSeconds <= 0 {
			return fmt.Errorf("asl validation error: state %q Retry[%d] IntervalSeconds must be > 0", name, i)
		}
		if rr.BackoffRate != nil && *rr.BackoffRate < 1.0 {
			return fmt.Errorf("asl validation error: state %q Retry[%d] BackoffRate must be >= 1.0", name, i)
		}
	}
	for i, cr := range st.Catch {
		if len(cr.ErrorEquals) == 0 {
			return fmt.Errorf("asl validation error: state %q Catch[%d] requires non-empty ErrorEquals", name, i)
		}
		if strings.TrimSpace(cr.Next) == "" {
			return fmt.Errorf("asl validation error: state %q Catch[%d] requires Next", name, i)
		}
		if _, ok := sm.States[cr.Next]; !ok {
			return fmt.Errorf("asl validation error: state %q Catch[%d] Next target %q does not exist", name, i, cr.Next)
		}
		if cr.hasResultPath && cr.ResultPath != nil {
			if err := ValidateResultPath(*cr.ResultPath); err != nil {
				return fmt.Errorf("asl validation error: state %q Catch[%d] invalid ResultPath: %w", name, i, err)
			}
		}
	}
	return nil
}

func validateChoiceRule(cr ChoiceRule, stateName string, topLevel bool) error {
	if !topLevel && cr.Next != "" {
		return fmt.Errorf("asl validation error: nested Choice rule in state %q must not specify Next", stateName)
	}
	if len(cr.And) > 0 {
		for _, sub := range cr.And {
			if err := validateChoiceRule(sub, stateName, false); err != nil {
				return err
			}
		}
		return nil
	}
	if len(cr.Or) > 0 {
		for _, sub := range cr.Or {
			if err := validateChoiceRule(sub, stateName, false); err != nil {
				return err
			}
		}
		return nil
	}
	if cr.Not != nil {
		return validateChoiceRule(*cr.Not, stateName, false)
	}

	if strings.TrimSpace(cr.Variable) == "" {
		return fmt.Errorf("asl validation error: Choice rule in state %q missing Variable", stateName)
	}
	if err := ValidateReferencePath(cr.Variable); err != nil {
		return fmt.Errorf("asl validation error: Choice rule in state %q invalid Variable: %w", stateName, err)
	}

	count := countChoiceComparators(cr)
	if count == 0 {
		return fmt.Errorf("asl validation error: Choice rule in state %q has no supported comparator", stateName)
	}
	if count > 1 {
		return fmt.Errorf("asl validation error: Choice rule in state %q specifies multiple comparators", stateName)
	}
	return nil
}

func countChoiceComparators(cr ChoiceRule) int {
	n := 0
	for _, set := range []bool{
		cr.StringEquals != nil, cr.StringEqualsPath != nil,
		cr.StringLessThan != nil, cr.StringLessThanPath != nil,
		cr.StringGreaterThan != nil, cr.StringGreaterThanPath != nil,
		cr.StringLessThanEquals != nil, cr.StringLessThanEqualsPath != nil,
		cr.StringGreaterThanEquals != nil, cr.StringGreaterThanEqualsPath != nil,
		cr.StringMatches != nil,
		cr.NumericEquals != nil, cr.NumericEqualsPath != nil,
		cr.NumericLessThan != nil, cr.NumericLessThanPath != nil,
		cr.NumericGreaterThan != nil, cr.NumericGreaterThanPath != nil,
		cr.NumericLessThanEquals != nil, cr.NumericLessThanEqualsPath != nil,
		cr.NumericGreaterThanEquals != nil, cr.NumericGreaterThanEqualsPath != nil,
		cr.BooleanEquals != nil, cr.BooleanEqualsPath != nil,
		cr.TimestampEquals != nil, cr.TimestampEqualsPath != nil,
		cr.TimestampLessThan != nil, cr.TimestampLessThanPath != nil,
		cr.TimestampGreaterThan != nil, cr.TimestampGreaterThanPath != nil,
		cr.TimestampLessThanEquals != nil, cr.TimestampLessThanEqualsPath != nil,
		cr.TimestampGreaterThanEquals != nil, cr.TimestampGreaterThanEqualsPath != nil,
		cr.IsNull != nil, cr.IsPresent != nil,
		cr.IsString != nil, cr.IsNumeric != nil, cr.IsBoolean != nil, cr.IsTimestamp != nil,
	} {
		if set {
			n++
		}
	}
	return n
}

func findCycleStates(sm *StateMachine) map[string]struct{} {
	edges := make(map[string][]string, len(sm.States))
	for name, st := range sm.States {
		if st == nil {
			continue
		}
		if st.Next != "" {
			edges[name] = append(edges[name], st.Next)
		}
		for _, cr := range st.Choices {
			if cr.Next != "" {
				edges[name] = append(edges[name], cr.Next)
			}
		}
		if st.Default != "" {
			edges[name] = append(edges[name], st.Default)
		}
		for _, c := range st.Catch {
			if c.Next != "" {
				edges[name] = append(edges[name], c.Next)
			}
		}
	}

	inCycle := make(map[string]struct{})
	// A state is in a cycle if it can reach itself via >= 1 edge.
	for start := range sm.States {
		visited := make(map[string]bool)
		queue := append([]string(nil), edges[start]...)
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if cur == start {
				inCycle[start] = struct{}{}
				break
			}
			if visited[cur] {
				continue
			}
			visited[cur] = true
			queue = append(queue, edges[cur]...)
		}
	}
	return inCycle
}
