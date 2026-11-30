package asl

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// HoistedStep represents a Cloud Workflows step (such as calling a helper subworkflow)
// that must execute before the expression referencing TempVar is evaluated.
type HoistedStep struct {
	StepName    string
	Subworkflow string
	Args        map[string]string
	TempVar     string
}

// CompilerState tracks globally unique identifiers and emitted helper subworkflows across compilation.
type CompilerState struct {
	subworkflows     map[string]string
	subworkflowOrder []string
	usedSubNames     map[string]bool
	nextTmpID        int
}

// NewCompilerState creates a fresh CompilerState for a single Compile invocation.
func NewCompilerState() *CompilerState {
	return &CompilerState{
		subworkflows: make(map[string]string),
		usedSubNames: map[string]bool{"main": true},
	}
}

// AllocTempVar returns a globally unique temporary Cloud Workflows variable name.
func (cs *CompilerState) AllocTempVar() string {
	cs.nextTmpID++
	return fmt.Sprintf("_cw_tmp_%d", cs.nextTmpID)
}

// AllocSubworkflowName allocates a globally unique subworkflow name based on base.
func (cs *CompilerState) AllocSubworkflowName(base string) string {
	cand := base
	for k := 2; cs.usedSubNames[cand]; k++ {
		cand = fmt.Sprintf("%s_%d", base, k)
	}
	cs.usedSubNames[cand] = true
	return cand
}

// RegisterSubworkflow records a subworkflow YAML body if not already registered.
func (cs *CompilerState) RegisterSubworkflow(name, yamlBody string) {
	if cs == nil {
		return
	}
	if _, exists := cs.subworkflows[name]; exists {
		return
	}
	cs.usedSubNames[name] = true
	cs.subworkflows[name] = yamlBody
	cs.subworkflowOrder = append(cs.subworkflowOrder, name)
}

// EvalContext holds compilation context for resolving $$, state names, and callback tokens.
type EvalContext struct {
	StateName          string
	CallbackVar        string            // e.g. cb_ReserveInventory when inside .waitForTaskToken
	InSubFlow          bool              // true inside Parallel branch or Map iterator
	SubFlowCollectStep string            // target collect step name for End: true inside subflows
	StepNames          map[string]string // deterministic ASL state name -> unique YAML step ID
	Compiler           *CompilerState    // shared compiler state for subworkflows & hoisted calls
	Hoisted            *[]HoistedStep    // if non-nil, subworkflow intrinsic calls append here
}

// ValidateReferencePath checks that an ASL Reference Path ($ or $$ or $.field) is syntactically valid.
func ValidateReferencePath(p string) error {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return fmt.Errorf("empty JSONPath")
	}
	if trimmed == "$" || trimmed == "$$" {
		return nil
	}
	if !strings.HasPrefix(trimmed, "$.") && !strings.HasPrefix(trimmed, "$[") &&
		!strings.HasPrefix(trimmed, "$$.") && !strings.HasPrefix(trimmed, "$$[") {
		return fmt.Errorf("invalid JSONPath %q: must start with $ or $$", p)
	}
	if strings.Contains(trimmed, "..") {
		return fmt.Errorf("unsupported recursive descent in JSONPath %q", p)
	}
	depth := 0
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(trimmed); i++ {
		ch := trimmed[i]
		if escaped {
			escaped = false
			continue
		}
		if (inSingle || inDouble) && ch == '\\' {
			escaped = true
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if inSingle || inDouble {
			continue
		}
		switch ch {
		case '[':
			depth++
		case ']':
			depth--
			if depth < 0 {
				return fmt.Errorf("unbalanced brackets in JSONPath %q", p)
			}
		}
	}
	if inSingle || inDouble {
		return fmt.Errorf("unclosed quote in JSONPath %q", p)
	}
	if depth != 0 {
		return fmt.Errorf("unclosed bracket in JSONPath %q", p)
	}
	return nil
}

// ValidateResultPath checks that an ASL ResultPath ($ or $.field) is valid.
func ValidateResultPath(p string) error {
	if strings.HasPrefix(strings.TrimSpace(p), "$$") {
		return fmt.Errorf("ResultPath %q cannot target context object $$", p)
	}
	return ValidateReferencePath(p)
}

// ValidatePayloadTemplate recursively validates all .$ entries in Parameters/ResultSelector/ItemSelector.
func ValidatePayloadTemplate(raw json.RawMessage) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return fmt.Errorf("invalid JSON template: %w", err)
	}
	return validateTemplateValue(v)
}

func validateTemplateValue(v any) error {
	switch val := v.(type) {
	case map[string]any:
		for k, sub := range val {
			if strings.HasSuffix(k, ".$") {
				s, ok := sub.(string)
				if !ok {
					return fmt.Errorf("dynamic key %q must have string value", k)
				}
				if _, err := CompileValueExpr(s, "state_data", EvalContext{}); err != nil {
					return fmt.Errorf("key %q expression %q: %w", k, s, err)
				}
			} else {
				if err := validateTemplateValue(sub); err != nil {
					return err
				}
			}
		}
	case []any:
		for _, item := range val {
			if err := validateTemplateValue(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// CompileValueExpr compiles either an ASL JSONPath ($, $$.*) or a States.* intrinsic
// into a Cloud Workflows expression (without outer ${...}).
func CompileValueExpr(expr string, rootVar string, ctx EvalContext) (string, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return "", fmt.Errorf("empty ASL value expression")
	}
	if strings.HasPrefix(trimmed, "States.") {
		return CompileIntrinsic(trimmed, rootVar, ctx)
	}
	if strings.HasPrefix(trimmed, "$") {
		return CompileJSONPath(trimmed, rootVar, ctx)
	}
	return "", fmt.Errorf("invalid dynamic ASL expression %q: must start with $ or States.", expr)
}

// CompileJSONPath converts $, $.a.b[0], or $$.* into a Cloud Workflows expression (without outer ${...}).
func CompileJSONPath(path string, rootVar string, ctx EvalContext) (string, error) {
	if err := ValidateReferencePath(path); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(path)
	if trimmed == "$" {
		return rootVar, nil
	}
	if strings.HasPrefix(trimmed, "$$") {
		return compileContextPath(trimmed, ctx), nil
	}
	suffix := strings.TrimPrefix(trimmed, "$")
	return compilePathSuffix(rootVar, suffix), nil
}

func compileContextPath(path string, ctx EvalContext) string {
	switch {
	case path == "$$":
		return `{"Execution": {"Id": sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID"), "Input": input}, "State": {"Name": ` + quoteCWString(ctx.StateName) + `}}`
	case path == "$$.Task.Token":
		if ctx.CallbackVar != "" {
			return fmt.Sprintf(`base64.encode(text.encode(json.encode_to_string({"callbackUrl": %s.url})))`, ctx.CallbackVar)
		}
		return `base64.encode(text.encode(json.encode_to_string({"executionId": sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID")})))`
	case path == "$$.Execution.Id" || path == "$$.Execution.Name":
		return `sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID")`
	case path == "$$.Execution.StartTime":
		return `sys.now()`
	case path == "$$.Execution.Input" || strings.HasPrefix(path, "$$.Execution.Input.") || strings.HasPrefix(path, "$$.Execution.Input["):
		return compilePathSuffix("input", strings.TrimPrefix(path, "$$.Execution.Input"))
	case path == "$$.State.Name":
		return quoteCWString(ctx.StateName)
	case path == "$$.Map.Item.Value" || strings.HasPrefix(path, "$$.Map.Item.Value.") || strings.HasPrefix(path, "$$.Map.Item.Value["):
		return compilePathSuffix("map_item", strings.TrimPrefix(path, "$$.Map.Item.Value"))
	case path == "$$.Map.Item.Index":
		return `map_idx`
	default:
		base := `{"Execution": {"Id": sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID"), "Input": input}, "State": {"Name": ` + quoteCWString(ctx.StateName) + `}}`
		suffix := strings.TrimPrefix(path, "$$")
		return compilePathSuffix(base, suffix)
	}
}

func compilePathSuffix(base, suffix string) string {
	if suffix == "" {
		return base
	}
	var b strings.Builder
	b.WriteString(base)
	i := 0
	for i < len(suffix) {
		switch suffix[i] {
		case '.':
			i++
			start := i
			for i < len(suffix) && suffix[i] != '.' && suffix[i] != '[' {
				i++
			}
			seg := suffix[start:i]
			if seg != "" {
				if isSimpleIdent(seg) {
					b.WriteByte('.')
					b.WriteString(seg)
				} else {
					b.WriteByte('[')
					b.WriteString(quoteCWString(seg))
					b.WriteByte(']')
				}
			}
		case '[':
			closeIdx := findClosingBracket(suffix, i)
			if closeIdx < 0 {
				b.WriteString(suffix[i:])
				i = len(suffix)
			} else {
				inner := strings.TrimSpace(suffix[i+1 : closeIdx])
				if len(inner) >= 2 && ((inner[0] == '\'' && inner[len(inner)-1] == '\'') || (inner[0] == '"' && inner[len(inner)-1] == '"')) {
					inner = quoteCWString(unquoteIntrinsicString(inner))
				}
				b.WriteByte('[')
				b.WriteString(inner)
				b.WriteByte(']')
				i = closeIdx + 1
			}
		default:
			b.WriteByte(suffix[i])
			i++
		}
	}
	return b.String()
}

func findClosingBracket(s string, openIdx int) int {
	depth := 0
	inSingle := false
	inDouble := false
	escaped := false
	for i := openIdx; i < len(s); i++ {
		ch := s[i]
		if escaped {
			escaped = false
			continue
		}
		if (inSingle || inDouble) && ch == '\\' {
			escaped = true
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if inSingle || inDouble {
			continue
		}
		if ch == '[' {
			depth++
		} else if ch == ']' {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func isSimpleIdent(s string) bool {
	if s == "" {
		return false
	}
	switch s {
	case "and", "or", "not", "in", "true", "false", "null":
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9' && i > 0) || c == '_') {
			return false
		}
	}
	return true
}

func quoteCWString(s string) string {
	return strconv.Quote(s)
}

// CompileIntrinsic compiles all 18 ASL States.* intrinsic functions into Cloud Workflows expressions.
func CompileIntrinsic(expr string, rootVar string, ctx EvalContext) (string, error) {
	trimmed := strings.TrimSpace(expr)
	openIdx := strings.IndexByte(trimmed, '(')
	if openIdx <= 0 || !strings.HasSuffix(trimmed, ")") {
		return "", fmt.Errorf("malformed intrinsic call %q", expr)
	}
	fnName := strings.TrimSpace(trimmed[:openIdx])
	rawArgs := trimmed[openIdx+1 : len(trimmed)-1]
	args, err := splitIntrinsicArgs(rawArgs)
	if err != nil {
		return "", fmt.Errorf("intrinsic %s: %w", fnName, err)
	}

	compiled := make([]string, len(args))
	for i, a := range args {
		c, err := compileIntrinsicArg(a, rootVar, ctx)
		if err != nil {
			return "", fmt.Errorf("intrinsic %s arg %d: %w", fnName, i, err)
		}
		compiled[i] = c
	}

	switch fnName {
	case "States.Format":
		if len(compiled) < 1 {
			return "", fmt.Errorf("States.Format requires at least 1 argument")
		}
		return compileStatesFormat(args[0], compiled[0], compiled[1:]), nil

	case "States.StringToJson":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.StringToJson requires 1 argument")
		}
		return fmt.Sprintf("json.decode(%s)", compiled[0]), nil

	case "States.JsonToString":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.JsonToString requires 1 argument")
		}
		return fmt.Sprintf("json.encode_to_string(%s)", compiled[0]), nil

	case "States.Array":
		return "[" + strings.Join(compiled, ", ") + "]", nil

	case "States.ArrayPartition":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.ArrayPartition requires 2 arguments")
		}
		ctx.Compiler.RegisterSubworkflow("cw_states_array_partition", cwStatesArrayPartitionYAML)
		if ctx.Hoisted != nil && ctx.Compiler != nil {
			tmp := ctx.Compiler.AllocTempVar()
			*ctx.Hoisted = append(*ctx.Hoisted, HoistedStep{
				StepName:    "intrinsic_" + tmp,
				Subworkflow: "cw_states_array_partition",
				Args:        map[string]string{"arr": compiled[0], "size": compiled[1]},
				TempVar:     tmp,
			})
			return tmp, nil
		}
		return fmt.Sprintf("cw_states_array_partition(%s, %s)", compiled[0], compiled[1]), nil

	case "States.ArrayContains":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.ArrayContains requires 2 arguments")
		}
		return fmt.Sprintf("(%s in %s)", compiled[1], compiled[0]), nil

	case "States.ArrayRange":
		if len(compiled) != 3 {
			return "", fmt.Errorf("States.ArrayRange requires 3 arguments")
		}
		ctx.Compiler.RegisterSubworkflow("cw_states_array_range", cwStatesArrayRangeYAML)
		if ctx.Hoisted != nil && ctx.Compiler != nil {
			tmp := ctx.Compiler.AllocTempVar()
			*ctx.Hoisted = append(*ctx.Hoisted, HoistedStep{
				StepName:    "intrinsic_" + tmp,
				Subworkflow: "cw_states_array_range",
				Args:        map[string]string{"start_val": compiled[0], "end_val": compiled[1], "step_val": compiled[2]},
				TempVar:     tmp,
			})
			return tmp, nil
		}
		return fmt.Sprintf("cw_states_array_range(%s, %s, %s)", compiled[0], compiled[1], compiled[2]), nil

	case "States.ArrayGetItem":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.ArrayGetItem requires 2 arguments")
		}
		return fmt.Sprintf("%s[%s]", compiled[0], compiled[1]), nil

	case "States.ArrayLength":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.ArrayLength requires 1 argument")
		}
		return fmt.Sprintf("len(%s)", compiled[0]), nil

	case "States.ArrayUnique":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.ArrayUnique requires 1 argument")
		}
		ctx.Compiler.RegisterSubworkflow("cw_states_array_unique", cwStatesArrayUniqueYAML)
		if ctx.Hoisted != nil && ctx.Compiler != nil {
			tmp := ctx.Compiler.AllocTempVar()
			*ctx.Hoisted = append(*ctx.Hoisted, HoistedStep{
				StepName:    "intrinsic_" + tmp,
				Subworkflow: "cw_states_array_unique",
				Args:        map[string]string{"arr": compiled[0]},
				TempVar:     tmp,
			})
			return tmp, nil
		}
		return fmt.Sprintf("cw_states_array_unique(%s)", compiled[0]), nil

	case "States.Base64Encode":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.Base64Encode requires 1 argument")
		}
		return fmt.Sprintf("base64.encode(text.encode(%s))", compiled[0]), nil

	case "States.Base64Decode":
		if len(compiled) != 1 {
			return "", fmt.Errorf("States.Base64Decode requires 1 argument")
		}
		return fmt.Sprintf("text.decode(base64.decode(%s))", compiled[0]), nil

	case "States.Hash":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.Hash requires 2 arguments")
		}
		alg := strings.ToUpper(strings.Trim(strings.TrimSpace(args[1]), `'"`))
		switch alg {
		case "MD5":
			return fmt.Sprintf("hex.encode(hash.md5(text.encode(%s)))", compiled[0]), nil
		case "SHA-1", "SHA1":
			return fmt.Sprintf("hex.encode(hash.sha1(text.encode(%s)))", compiled[0]), nil
		case "SHA-512", "SHA512":
			return fmt.Sprintf("hex.encode(hash.sha512(text.encode(%s)))", compiled[0]), nil
		default:
			return fmt.Sprintf("hex.encode(hash.sha256(text.encode(%s)))", compiled[0]), nil
		}

	case "States.JsonMerge":
		if len(compiled) != 3 {
			return "", fmt.Errorf("States.JsonMerge requires 3 arguments")
		}
		if strings.TrimSpace(args[2]) == "false" {
			return fmt.Sprintf("map.merge(%s, %s)", compiled[0], compiled[1]), nil
		}
		ctx.Compiler.RegisterSubworkflow("cw_states_json_merge", cwStatesJsonMergeYAML)
		if ctx.Hoisted != nil && ctx.Compiler != nil {
			tmp := ctx.Compiler.AllocTempVar()
			*ctx.Hoisted = append(*ctx.Hoisted, HoistedStep{
				StepName:    "intrinsic_" + tmp,
				Subworkflow: "cw_states_json_merge",
				Args:        map[string]string{"a": compiled[0], "b": compiled[1], "deep": compiled[2]},
				TempVar:     tmp,
			})
			return tmp, nil
		}
		return fmt.Sprintf("cw_states_json_merge(%s, %s, %s)", compiled[0], compiled[1], compiled[2]), nil

	case "States.MathRandom":
		if len(compiled) < 2 || len(compiled) > 3 {
			return "", fmt.Errorf("States.MathRandom requires 2 or 3 arguments")
		}
		seedExpr := "null"
		if len(compiled) == 3 {
			seedExpr = compiled[2]
		}
		ctx.Compiler.RegisterSubworkflow("cw_states_math_random", cwStatesMathRandomYAML)
		if ctx.Hoisted != nil && ctx.Compiler != nil {
			tmp := ctx.Compiler.AllocTempVar()
			*ctx.Hoisted = append(*ctx.Hoisted, HoistedStep{
				StepName:    "intrinsic_" + tmp,
				Subworkflow: "cw_states_math_random",
				Args:        map[string]string{"start_val": compiled[0], "end_val": compiled[1], "seed_val": seedExpr},
				TempVar:     tmp,
			})
			return tmp, nil
		}
		return fmt.Sprintf("cw_states_math_random(%s, %s, %s)", compiled[0], compiled[1], seedExpr), nil

	case "States.MathAdd":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.MathAdd requires 2 arguments")
		}
		return fmt.Sprintf("(%s + %s)", compiled[0], compiled[1]), nil

	case "States.StringSplit":
		if len(compiled) != 2 {
			return "", fmt.Errorf("States.StringSplit requires 2 arguments")
		}
		return fmt.Sprintf("text.split(%s, %s)", compiled[0], compiled[1]), nil

	case "States.UUID":
		if len(compiled) != 0 {
			return "", fmt.Errorf("States.UUID takes 0 arguments")
		}
		return "uuid.generate()", nil

	default:
		return "", fmt.Errorf("unsupported States intrinsic function %q", fnName)
	}
}

func compileStatesFormat(rawTemplate, compiledTemplate string, argExprs []string) string {
	trimmed := strings.TrimSpace(rawTemplate)
	if len(trimmed) >= 2 && (trimmed[0] == '\'' || trimmed[0] == '"') {
		inner := trimmed[1 : len(trimmed)-1]
		var pieces []string
		var lit strings.Builder
		argIdx := 0
		for i := 0; i < len(inner); {
			if inner[i] == '\\' && i+1 < len(inner) {
				next := inner[i+1]
				switch next {
				case '\\', '{', '}', '\'', '"':
					lit.WriteByte(next)
					i += 2
					continue
				}
			}
			if i+1 < len(inner) && inner[i] == '{' && inner[i+1] == '}' && argIdx < len(argExprs) {
				if lit.Len() > 0 {
					pieces = append(pieces, quoteCWString(lit.String()))
					lit.Reset()
				}
				pieces = append(pieces, fmt.Sprintf("string(%s)", argExprs[argIdx]))
				argIdx++
				i += 2
				continue
			}
			lit.WriteByte(inner[i])
			i++
		}
		if lit.Len() > 0 {
			pieces = append(pieces, quoteCWString(lit.String()))
		}
		if len(pieces) == 0 {
			return `""`
		}
		return strings.Join(pieces, " + ")
	}
	if len(argExprs) == 0 {
		return compiledTemplate
	}
	if len(argExprs) == 1 {
		return fmt.Sprintf("text.replace_all(%s, \"{}\", string(%s))", compiledTemplate, argExprs[0])
	}
	var pieces []string
	for i, arg := range argExprs {
		pieces = append(pieces, fmt.Sprintf("text.split(%s, \"{}\")[%d]", compiledTemplate, i))
		pieces = append(pieces, fmt.Sprintf("string(%s)", arg))
	}
	pieces = append(pieces, fmt.Sprintf("text.split(%s, \"{}\")[%d]", compiledTemplate, len(argExprs)))
	return strings.Join(pieces, " + ")
}

func splitIntrinsicArgs(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var args []string
	var cur strings.Builder
	depth := 0
	inSingle := false
	inDouble := false
	escaped := false

	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if escaped {
			cur.WriteByte(ch)
			escaped = false
			continue
		}
		if (inSingle || inDouble) && ch == '\\' {
			cur.WriteByte(ch)
			escaped = true
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			cur.WriteByte(ch)
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			cur.WriteByte(ch)
			continue
		}
		if !inSingle && !inDouble {
			switch ch {
			case '(':
				depth++
			case ')':
				depth--
				if depth < 0 {
					return nil, fmt.Errorf("unbalanced parentheses in %q", raw)
				}
			case ',':
				if depth == 0 {
					args = append(args, strings.TrimSpace(cur.String()))
					cur.Reset()
					continue
				}
			}
		}
		cur.WriteByte(ch)
	}
	if inSingle || inDouble || depth != 0 {
		return nil, fmt.Errorf("unterminated string or parentheses in %q", raw)
	}
	if s := strings.TrimSpace(cur.String()); s != "" {
		args = append(args, s)
	}
	return args, nil
}

func compileIntrinsicArg(arg, rootVar string, ctx EvalContext) (string, error) {
	t := strings.TrimSpace(arg)
	if t == "" {
		return "", fmt.Errorf("empty argument")
	}
	if strings.HasPrefix(t, "States.") {
		return CompileIntrinsic(t, rootVar, ctx)
	}
	if strings.HasPrefix(t, "$") {
		return CompileJSONPath(t, rootVar, ctx)
	}
	if len(t) >= 2 && (t[0] == '\'' || t[0] == '"') {
		return quoteCWString(unquoteIntrinsicString(t)), nil
	}
	if t == "true" || t == "false" || t == "null" {
		return t, nil
	}
	if _, err := strconv.ParseFloat(t, 64); err == nil {
		return t, nil
	}
	return "", fmt.Errorf("invalid intrinsic argument %q", arg)
}

func unquoteIntrinsicString(s string) string {
	if len(s) < 2 {
		return s
	}
	inner := s[1 : len(s)-1]
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			switch inner[i+1] {
			case '\'', '"', '\\', '{', '}':
				b.WriteByte(inner[i+1])
				i++
				continue
			}
		}
		b.WriteByte(inner[i])
	}
	return b.String()
}

// SubworkflowsYAML returns all registered helper subworkflows concatenated in deterministic order.
func (cs *CompilerState) SubworkflowsYAML() string {
	if cs == nil || len(cs.subworkflowOrder) == 0 {
		return ""
	}
	var b strings.Builder
	for _, name := range cs.subworkflowOrder {
		b.WriteByte('\n')
		b.WriteString(strings.TrimRight(cs.subworkflows[name], "\n"))
		b.WriteByte('\n')
	}
	return b.String()
}

const cwStatesArrayPartitionYAML = `cw_states_array_partition:
  params: [arr, size]
  steps:
    - validate:
        switch:
          - condition: ${size <= 0}
            raise:
              Error: "States.IntrinsicFailure"
              Cause: "ArrayPartition chunk size must be > 0"
    - init:
        assign:
          - out: []
          - cur: []
    - iter:
        for:
          value: item
          in: ${arr}
          steps:
            - push:
                assign:
                  - cur: ${list.concat(cur, [item])}
            - flush_check:
                switch:
                  - condition: ${len(cur) >= size}
                    assign:
                      - out: ${list.concat(out, [cur])}
                      - cur: []
    - flush_tail:
        switch:
          - condition: ${len(cur) > 0}
            assign:
              - out: ${list.concat(out, [cur])}
    - done:
        return: ${out}`

const cwStatesArrayRangeYAML = `cw_states_array_range:
  params: [start_val, end_val, step_val]
  steps:
    - validate:
        switch:
          - condition: ${step_val == 0}
            raise:
              Error: "States.IntrinsicFailure"
              Cause: "ArrayRange step must be non-zero"
    - init:
        assign:
          - out: []
          - cur: ${int(start_val)}
          - end_i: ${int(end_val)}
          - step_i: ${int(step_val)}
    - loop_check:
        switch:
          - condition: ${(step_i > 0 and cur <= end_i) or (step_i < 0 and cur >= end_i)}
            assign:
              - out: ${list.concat(out, [cur])}
              - cur: ${cur + step_i}
            next: loop_check
    - done:
        return: ${out}`

const cwStatesArrayUniqueYAML = `cw_states_array_unique:
  params: [arr]
  steps:
    - init:
        assign:
          - out: []
    - iter:
        for:
          value: item
          in: ${arr}
          steps:
            - add_if_new:
                switch:
                  - condition: ${not (item in out)}
                    assign:
                      - out: ${list.concat(out, [item])}
    - done:
        return: ${out}`

const cwStatesJsonMergeYAML = `cw_states_json_merge:
  params: [a, b, deep]
  steps:
    - check_deep:
        switch:
          - condition: ${not deep}
            return: ${map.merge(a, b)}
    - init:
        assign:
          - out: ${a}
    - iter:
        for:
          value: k
          in: ${keys(b)}
          steps:
            - check_nested:
                switch:
                  - condition: '${(k in out) and get_type(out[k]) == "map" and get_type(b[k]) == "map"}'
                    next: merge_nested
                  - condition: true
                    assign:
                      - out[k]: ${b[k]}
                    next: iter_continue
            - merge_nested:
                call: cw_states_json_merge
                args:
                  a: ${out[k]}
                  b: ${b[k]}
                  deep: true
                result: merged_child
            - set_nested:
                assign:
                  - out[k]: ${merged_child}
            - iter_continue:
                assign:
                  - _noop: true
    - done:
        return: ${out}`

const cwStatesMathRandomYAML = `cw_states_math_random:
  params: [start_val, end_val, seed_val]
  steps:
    - validate:
        switch:
          - condition: ${end_val <= start_val}
            raise:
              Error: "States.IntrinsicFailure"
              Cause: "MathRandom end must be greater than start"
    - pick_seed:
        switch:
          - condition: ${seed_val == null}
            assign:
              - s: ${int(sys.now() * 1000000)}
          - condition: true
            assign:
              - s: ${int(seed_val)}
    - compute:
        assign:
          - span: ${int(end_val) - int(start_val)}
          - norm: ${math.abs(s) % 2147483647}
          - mixed: ${(norm * 48271 + 12345) % 2147483647}
          - out: ${int(start_val) + (mixed % span)}
    - done:
        return: ${out}`

// CompilePayloadTemplate compiles a JSON Parameters/ResultSelector/ItemSelector object
// into a Cloud Workflows expression string (without outer ${...}).
func CompilePayloadTemplate(raw json.RawMessage, rootVar string, ctx EvalContext) (string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return rootVar, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", err
	}
	return compileTemplateNode(v, rootVar, ctx)
}

func compileTemplateNode(v any, rootVar string, ctx EvalContext) (string, error) {
	switch val := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			sub := val[k]
			if strings.HasSuffix(k, ".$") {
				outKey := strings.TrimSuffix(k, ".$")
				s, ok := sub.(string)
				if !ok {
					return "", fmt.Errorf("key %q requires string expression", k)
				}
				compiledExpr, err := CompileValueExpr(s, rootVar, ctx)
				if err != nil {
					return "", err
				}
				parts = append(parts, fmt.Sprintf("%s: %s", quoteCWString(outKey), compiledExpr))
			} else {
				compiledSub, err := compileTemplateNode(sub, rootVar, ctx)
				if err != nil {
					return "", err
				}
				parts = append(parts, fmt.Sprintf("%s: %s", quoteCWString(k), compiledSub))
			}
		}
		return "{" + strings.Join(parts, ", ") + "}", nil

	case []any:
		parts := make([]string, 0, len(val))
		for _, item := range val {
			compiledItem, err := compileTemplateNode(item, rootVar, ctx)
			if err != nil {
				return "", err
			}
			parts = append(parts, compiledItem)
		}
		return "[" + strings.Join(parts, ", ") + "]", nil

	case string:
		return quoteCWString(val), nil
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64), nil
	case bool:
		if val {
			return "true", nil
		}
		return "false", nil
	case nil:
		return "null", nil
	default:
		return "null", nil
	}
}
