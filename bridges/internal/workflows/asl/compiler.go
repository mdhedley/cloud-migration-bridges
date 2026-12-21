package asl

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// CompileOptions configures ASL-to-Cloud-Workflows YAML compilation.
type CompileOptions struct {
	Strict          bool
	TargetURLPrefix string
}

// CompileResult holds the generated Cloud Workflows YAML and any non-fatal warnings.
type CompileResult struct {
	YAML     string
	Warnings []ValidationWarning
}

// Compile parses, validates, and deterministically compiles an ASL JSON document
// into Google Cloud Workflows YAML using pure Go stdlib.
func Compile(raw []byte, opts CompileOptions) (*CompileResult, error) {
	sm, warnings, err := ParseAndValidate(raw)
	if err != nil {
		return nil, err
	}
	if opts.Strict && len(warnings) > 0 {
		return nil, fmt.Errorf("asl strict validation failed: %s (%s)", warnings[0].Code, warnings[0].Message)
	}
	if strings.TrimSpace(opts.TargetURLPrefix) == "" {
		opts.TargetURLPrefix = "https://workflows-target.run.app"
	}
	opts.TargetURLPrefix = strings.TrimRight(strings.TrimSpace(opts.TargetURLPrefix), "/")

	var b strings.Builder
	b.WriteString("# Compiled by bridge-asl-transpiler from Amazon States Language (ASL)\n")
	if sm.Comment != "" {
		writeYAMLComment(&b, 0, "Comment: "+sm.Comment)
	}
	for _, w := range warnings {
		writeYAMLComment(&b, 0, fmt.Sprintf("WARNING [%s]: %s", w.Code, w.Message))
	}

	cs := NewCompilerState()

	b.WriteString("main:\n")
	b.WriteString("  params: [input]\n")
	b.WriteString("  steps:\n")
	b.WriteString("    - init_state:\n")
	b.WriteString("        assign:\n")
	b.WriteString("          - state_data: ${input}\n")

	if err := emitStateMachineSteps(&b, 4, sm, opts, EvalContext{Compiler: cs}, "init_state"); err != nil {
		return nil, err
	}

	b.WriteString(cs.SubworkflowsYAML())

	return &CompileResult{
		YAML:     b.String(),
		Warnings: warnings,
	}, nil
}

func emitStateMachineSteps(b *strings.Builder, indent int, sm *StateMachine, opts CompileOptions, parentCtx EvalContext, reserved ...string) error {
	scopeCtx := parentCtx
	scopeCtx.StepNames = buildStepNameMap(sm, reserved...)
	order := orderedStateNames(sm)
	for _, name := range order {
		st := sm.States[name]
		if err := emitState(b, indent, name, st, opts, scopeCtx); err != nil {
			return err
		}
	}
	return nil
}

func buildStepNameMap(sm *StateMachine, reserved ...string) map[string]string {
	used := map[string]bool{"end": true}
	for _, r := range reserved {
		if r != "" {
			used[r] = true
		}
	}
	order := orderedStateNames(sm)
	out := make(map[string]string, len(order))
	for _, name := range order {
		if sanitizeIdentifier(name) == name && !used[name] {
			out[name] = name
			used[name] = true
		}
	}
	for _, name := range order {
		if _, ok := out[name]; ok {
			continue
		}
		base := sanitizeIdentifier(name)
		cand := base
		for k := 2; used[cand]; k++ {
			cand = base + "_" + strconv.Itoa(k)
		}
		out[name] = cand
		used[cand] = true
	}
	return out
}

func (ctx EvalContext) resolveStepName(name string) string {
	if ctx.StepNames != nil {
		if mapped, ok := ctx.StepNames[name]; ok {
			return mapped
		}
	}
	return yamlSafeStepName(name)
}

func orderedStateNames(sm *StateMachine) []string {
	seen := make(map[string]bool, len(sm.States))
	var order []string
	queue := []string{sm.StartAt}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if seen[cur] {
			continue
		}
		st, ok := sm.States[cur]
		if !ok {
			continue
		}
		seen[cur] = true
		order = append(order, cur)
		if st.Next != "" {
			queue = append(queue, st.Next)
		}
		for _, cr := range st.Choices {
			if cr.Next != "" {
				queue = append(queue, cr.Next)
			}
		}
		if st.Default != "" {
			queue = append(queue, st.Default)
		}
		for _, c := range st.Catch {
			if c.Next != "" {
				queue = append(queue, c.Next)
			}
		}
	}
	var rest []string
	for name := range sm.States {
		if !seen[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	return append(order, rest...)
}

func emitState(b *strings.Builder, indent int, name string, st *State, opts CompileOptions, parentCtx EvalContext) error {
	ctx := EvalContext{
		StateName:          name,
		InSubFlow:          parentCtx.InSubFlow,
		SubFlowCollectStep: parentCtx.SubFlowCollectStep,
		StepNames:          parentCtx.StepNames,
		Compiler:           parentCtx.Compiler,
	}
	stepID := ctx.resolveStepName(name)
	safe := stepID

	if st.Comment != "" {
		writeYAMLComment(b, indent, name+": "+st.Comment)
	}
	writeIndent(b, indent)
	fmt.Fprintf(b, "- %s:\n", stepID)

	inner := indent + 4
	switch st.Type {
	case "Pass":
		return emitPassState(b, inner, safe, st, ctx)
	case "Succeed":
		return emitSucceedState(b, inner, st, ctx)
	case "Fail":
		return emitFailState(b, inner, st, ctx)
	case "Wait":
		return emitWaitState(b, inner, safe, st, ctx)
	case "Choice":
		return emitChoiceState(b, inner, safe, st, ctx)
	case "Task":
		return emitTaskState(b, inner, safe, st, opts, ctx)
	case "Parallel":
		return emitParallelState(b, inner, safe, st, opts, ctx)
	case "Map":
		return emitMapState(b, inner, safe, st, opts, ctx)
	default:
		return fmt.Errorf("unsupported or invalid ASL state type %q in state %q", st.Type, name)
	}
}

func emitPassState(b *strings.Builder, indent int, safe string, st *State, ctx EvalContext) error {
	var inHoisted []HoistedStep
	inCtx := ctx
	inCtx.Hoisted = &inHoisted

	effIn, err := compileInputPipeline(st, inCtx)
	if err != nil {
		return err
	}

	var rawOut string
	if len(st.Result) > 0 && string(bytesTrimSpace(st.Result)) != "" {
		compiledRes, err := compileStaticJSONExpr(st.Result)
		if err != nil {
			return err
		}
		rawOut = compiledRes
	} else {
		rawOut = effIn
	}

	hasSel := len(st.ResultSelector) > 0 && string(bytesTrimSpace(st.ResultSelector)) != "" && string(bytesTrimSpace(st.ResultSelector)) != "null"

	writeIndent(b, indent)
	b.WriteString("steps:\n")
	sub := indent + 4

	emitHoistedSteps(b, sub, inHoisted)

	if hasSel {
		var selHoisted []HoistedStep
		selCtx := ctx
		selCtx.Hoisted = &selHoisted

		rawVar := "raw_pass_" + safe
		writeIndent(b, sub)
		fmt.Fprintf(b, "- prep_%s:\n", safe)
		writeIndent(b, sub+4)
		b.WriteString("assign:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "- %s: %s\n", rawVar, quoteYAMLExpr(rawOut))

		selected, err := compileResultSelector(st, rawVar, selCtx)
		if err != nil {
			return err
		}
		emitHoistedSteps(b, sub, selHoisted)

		writeIndent(b, sub)
		fmt.Fprintf(b, "- pass_%s:\n", safe)
		writeIndent(b, sub+4)
		b.WriteString("assign:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "- eff_result_%s: %s\n", safe, quoteYAMLExpr(selected))
	} else {
		writeIndent(b, sub)
		fmt.Fprintf(b, "- pass_%s:\n", safe)
		writeIndent(b, sub+4)
		b.WriteString("assign:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "- eff_result_%s: %s\n", safe, quoteYAMLExpr(rawOut))
	}

	if err := emitResultAndOutputAssign(b, sub+6, st, "eff_result_"+safe, ctx); err != nil {
		return err
	}
	emitTransitionStep(b, sub, st, ctx)
	return nil
}

func emitSucceedState(b *strings.Builder, indent int, st *State, ctx EvalContext) error {
	inExpr, err := compileInputPathOnly(st, ctx)
	if err != nil {
		return err
	}
	outExpr, err := compileOutputPathOnly(st, inExpr, ctx)
	if err != nil {
		return err
	}
	if ctx.InSubFlow {
		target := ctx.SubFlowCollectStep
		if target == "" {
			target = "end"
		}
		writeIndent(b, indent)
		b.WriteString("steps:\n")
		writeIndent(b, indent+4)
		b.WriteString("- succeed_assign:\n")
		writeIndent(b, indent+8)
		b.WriteString("assign:\n")
		writeIndent(b, indent+10)
		fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(outExpr))
		writeIndent(b, indent+4)
		b.WriteString("- succeed_end:\n")
		writeIndent(b, indent+8)
		fmt.Fprintf(b, "next: %s\n", target)
		return nil
	}
	writeIndent(b, indent)
	fmt.Fprintf(b, "return: %s\n", quoteYAMLExpr(outExpr))
	return nil
}

func emitFailState(b *strings.Builder, indent int, st *State, ctx EvalContext) error {
	errExpr := quoteCWString(st.Error)
	if st.ErrorPath != "" {
		compiled, err := CompileJSONPath(st.ErrorPath, "state_data", ctx)
		if err != nil {
			return err
		}
		errExpr = compiled
	} else if st.Error == "" {
		errExpr = quoteCWString("States.TaskFailed")
	}

	causeExpr := quoteCWString(st.Cause)
	if st.CausePath != "" {
		compiled, err := CompileJSONPath(st.CausePath, "state_data", ctx)
		if err != nil {
			return err
		}
		causeExpr = compiled
	} else if st.Cause == "" {
		causeExpr = quoteCWString("State machine failed")
	}

	writeIndent(b, indent)
	fmt.Fprintf(b, "raise: %s\n", quoteYAMLExpr(fmt.Sprintf(`{"Error": %s, "Cause": %s}`, errExpr, causeExpr)))
	return nil
}

func emitWaitState(b *strings.Builder, indent int, safe string, st *State, ctx EvalContext) error {
	effIn, err := compileInputPathOnly(st, ctx)
	if err != nil {
		return err
	}

	writeIndent(b, indent)
	b.WriteString("steps:\n")
	sub := indent + 4

	writeIndent(b, sub)
	fmt.Fprintf(b, "- sleep_%s:\n", safe)
	switch {
	case st.Seconds != nil:
		writeIndent(b, sub+4)
		b.WriteString("call: sys.sleep\n")
		writeIndent(b, sub+4)
		b.WriteString("args:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "seconds: %s\n", strconv.FormatFloat(*st.Seconds, 'f', -1, 64))
	case st.SecondsPath != "":
		expr, err := CompileJSONPath(st.SecondsPath, effIn, ctx)
		if err != nil {
			return err
		}
		writeIndent(b, sub+4)
		b.WriteString("call: sys.sleep\n")
		writeIndent(b, sub+4)
		b.WriteString("args:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "seconds: %s\n", quoteYAMLExpr(expr))
	case st.Timestamp != "":
		writeIndent(b, sub+4)
		b.WriteString("call: sys.sleep_until\n")
		writeIndent(b, sub+4)
		b.WriteString("args:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "time: %s\n", quoteYAMLExpr("time.parse("+quoteCWString(st.Timestamp)+")"))
	case st.TimestampPath != "":
		expr, err := CompileJSONPath(st.TimestampPath, effIn, ctx)
		if err != nil {
			return err
		}
		writeIndent(b, sub+4)
		b.WriteString("call: sys.sleep_until\n")
		writeIndent(b, sub+4)
		b.WriteString("args:\n")
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "time: %s\n", quoteYAMLExpr("time.parse("+expr+")"))
	}

	if st.hasOutputPath && (st.OutputPath == nil || *st.OutputPath != "$") {
		writeIndent(b, sub)
		fmt.Fprintf(b, "- output_%s:\n", safe)
		writeIndent(b, sub+4)
		b.WriteString("assign:\n")
		writeIndent(b, sub+6)
		if st.OutputPath == nil {
			b.WriteString("- state_data: '{}'\n")
		} else {
			outExpr, err := CompileJSONPath(*st.OutputPath, "state_data", ctx)
			if err != nil {
				return err
			}
			fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(outExpr))
		}
	}

	emitTransitionStep(b, sub, st, ctx)
	return nil
}

func emitChoiceState(b *strings.Builder, indent int, safe string, st *State, ctx EvalContext) error {
	inExpr, err := compileInputPathOnly(st, ctx)
	if err != nil {
		return err
	}
	hasOutTransform := st.hasOutputPath && (st.OutputPath == nil || *st.OutputPath != "$")
	var outExpr string
	if hasOutTransform {
		if st.OutputPath == nil {
			outExpr = "{}"
		} else {
			outExpr, err = CompileJSONPath(*st.OutputPath, "state_data", ctx)
			if err != nil {
				return err
			}
		}
	}

	defaultTarget := "end"
	if st.Default != "" {
		defaultTarget = ctx.resolveStepName(st.Default)
	} else if ctx.InSubFlow && ctx.SubFlowCollectStep != "" {
		defaultTarget = ctx.SubFlowCollectStep
	}

	if !hasOutTransform {
		writeIndent(b, indent)
		b.WriteString("switch:\n")
		for _, cr := range st.Choices {
			cond, err := compileChoiceRule(cr, inExpr, ctx)
			if err != nil {
				return err
			}
			writeIndent(b, indent+2)
			fmt.Fprintf(b, "- condition: %s\n", quoteYAMLExpr(cond))
			writeIndent(b, indent+4)
			fmt.Fprintf(b, "next: %s\n", ctx.resolveStepName(cr.Next))
		}
		writeIndent(b, indent)
		fmt.Fprintf(b, "next: %s\n", defaultTarget)
		return nil
	}

	writeIndent(b, indent)
	b.WriteString("steps:\n")
	sub := indent + 4
	writeIndent(b, sub)
	fmt.Fprintf(b, "- choice_switch_%s:\n", safe)
	writeIndent(b, sub+4)
	b.WriteString("switch:\n")
	for _, cr := range st.Choices {
		cond, err := compileChoiceRule(cr, inExpr, ctx)
		if err != nil {
			return err
		}
		writeIndent(b, sub+6)
		fmt.Fprintf(b, "- condition: %s\n", quoteYAMLExpr(cond))
		writeIndent(b, sub+8)
		b.WriteString("assign:\n")
		writeIndent(b, sub+10)
		fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(outExpr))
		writeIndent(b, sub+8)
		fmt.Fprintf(b, "next: %s\n", ctx.resolveStepName(cr.Next))
	}
	writeIndent(b, sub)
	fmt.Fprintf(b, "- choice_default_%s:\n", safe)
	writeIndent(b, sub+4)
	b.WriteString("assign:\n")
	writeIndent(b, sub+6)
	fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(outExpr))
	writeIndent(b, sub+4)
	fmt.Fprintf(b, "next: %s\n", defaultTarget)
	return nil
}

func compileChoiceRule(cr ChoiceRule, rootVar string, ctx EvalContext) (string, error) {
	if len(cr.And) > 0 {
		parts := make([]string, 0, len(cr.And))
		for _, sub := range cr.And {
			c, err := compileChoiceRule(sub, rootVar, ctx)
			if err != nil {
				return "", err
			}
			parts = append(parts, c)
		}
		return "(" + strings.Join(parts, " and ") + ")", nil
	}
	if len(cr.Or) > 0 {
		parts := make([]string, 0, len(cr.Or))
		for _, sub := range cr.Or {
			c, err := compileChoiceRule(sub, rootVar, ctx)
			if err != nil {
				return "", err
			}
			parts = append(parts, c)
		}
		return "(" + strings.Join(parts, " or ") + ")", nil
	}
	if cr.Not != nil {
		c, err := compileChoiceRule(*cr.Not, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return "(not (" + c + "))", nil
	}

	lhs, err := CompileJSONPath(cr.Variable, rootVar, ctx)
	if err != nil {
		return "", err
	}

	switch {
	case cr.StringEquals != nil:
		return fmt.Sprintf("(%s == %s)", lhs, quoteCWString(*cr.StringEquals)), nil
	case cr.StringEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.StringEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s == %s)", lhs, rhs), nil
	case cr.StringLessThan != nil:
		return fmt.Sprintf("(%s < %s)", lhs, quoteCWString(*cr.StringLessThan)), nil
	case cr.StringLessThanPath != nil:
		rhs, err := CompileJSONPath(*cr.StringLessThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s < %s)", lhs, rhs), nil
	case cr.StringGreaterThan != nil:
		return fmt.Sprintf("(%s > %s)", lhs, quoteCWString(*cr.StringGreaterThan)), nil
	case cr.StringGreaterThanPath != nil:
		rhs, err := CompileJSONPath(*cr.StringGreaterThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s > %s)", lhs, rhs), nil
	case cr.StringLessThanEquals != nil:
		return fmt.Sprintf("(%s <= %s)", lhs, quoteCWString(*cr.StringLessThanEquals)), nil
	case cr.StringLessThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.StringLessThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s <= %s)", lhs, rhs), nil
	case cr.StringGreaterThanEquals != nil:
		return fmt.Sprintf("(%s >= %s)", lhs, quoteCWString(*cr.StringGreaterThanEquals)), nil
	case cr.StringGreaterThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.StringGreaterThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s >= %s)", lhs, rhs), nil
	case cr.StringMatches != nil:
		rx := globToRegex(*cr.StringMatches)
		return fmt.Sprintf("text.match_regex(string(%s), %s)", lhs, quoteCWString(rx)), nil
	case cr.NumericEquals != nil:
		return fmt.Sprintf("(%s == %s)", lhs, formatFloat(*cr.NumericEquals)), nil
	case cr.NumericEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.NumericEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s == %s)", lhs, rhs), nil
	case cr.NumericLessThan != nil:
		return fmt.Sprintf("(%s < %s)", lhs, formatFloat(*cr.NumericLessThan)), nil
	case cr.NumericLessThanPath != nil:
		rhs, err := CompileJSONPath(*cr.NumericLessThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s < %s)", lhs, rhs), nil
	case cr.NumericGreaterThan != nil:
		return fmt.Sprintf("(%s > %s)", lhs, formatFloat(*cr.NumericGreaterThan)), nil
	case cr.NumericGreaterThanPath != nil:
		rhs, err := CompileJSONPath(*cr.NumericGreaterThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s > %s)", lhs, rhs), nil
	case cr.NumericLessThanEquals != nil:
		return fmt.Sprintf("(%s <= %s)", lhs, formatFloat(*cr.NumericLessThanEquals)), nil
	case cr.NumericLessThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.NumericLessThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s <= %s)", lhs, rhs), nil
	case cr.NumericGreaterThanEquals != nil:
		return fmt.Sprintf("(%s >= %s)", lhs, formatFloat(*cr.NumericGreaterThanEquals)), nil
	case cr.NumericGreaterThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.NumericGreaterThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s >= %s)", lhs, rhs), nil
	case cr.BooleanEquals != nil:
		return fmt.Sprintf("(%s == %t)", lhs, *cr.BooleanEquals), nil
	case cr.BooleanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.BooleanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s == %s)", lhs, rhs), nil
	case cr.TimestampEquals != nil:
		return fmt.Sprintf("(time.parse(%s) == time.parse(%s))", lhs, quoteCWString(*cr.TimestampEquals)), nil
	case cr.TimestampEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.TimestampEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(time.parse(%s) == time.parse(%s))", lhs, rhs), nil
	case cr.TimestampLessThan != nil:
		return fmt.Sprintf("(time.parse(%s) < time.parse(%s))", lhs, quoteCWString(*cr.TimestampLessThan)), nil
	case cr.TimestampLessThanPath != nil:
		rhs, err := CompileJSONPath(*cr.TimestampLessThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(time.parse(%s) < time.parse(%s))", lhs, rhs), nil
	case cr.TimestampGreaterThan != nil:
		return fmt.Sprintf("(time.parse(%s) > time.parse(%s))", lhs, quoteCWString(*cr.TimestampGreaterThan)), nil
	case cr.TimestampGreaterThanPath != nil:
		rhs, err := CompileJSONPath(*cr.TimestampGreaterThanPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(time.parse(%s) > time.parse(%s))", lhs, rhs), nil
	case cr.TimestampLessThanEquals != nil:
		return fmt.Sprintf("(time.parse(%s) <= time.parse(%s))", lhs, quoteCWString(*cr.TimestampLessThanEquals)), nil
	case cr.TimestampLessThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.TimestampLessThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(time.parse(%s) <= time.parse(%s))", lhs, rhs), nil
	case cr.TimestampGreaterThanEquals != nil:
		return fmt.Sprintf("(time.parse(%s) >= time.parse(%s))", lhs, quoteCWString(*cr.TimestampGreaterThanEquals)), nil
	case cr.TimestampGreaterThanEqualsPath != nil:
		rhs, err := CompileJSONPath(*cr.TimestampGreaterThanEqualsPath, rootVar, ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(time.parse(%s) >= time.parse(%s))", lhs, rhs), nil
	case cr.IsNull != nil:
		if *cr.IsNull {
			return fmt.Sprintf("(%s == null)", lhs), nil
		}
		return fmt.Sprintf("(%s != null)", lhs), nil
	case cr.IsPresent != nil:
		return compileIsPresentExpr(cr.Variable, rootVar, ctx, *cr.IsPresent)
	case cr.IsString != nil:
		cond := fmt.Sprintf(`(get_type(%s) == "string")`, lhs)
		if !*cr.IsString {
			return "(not " + cond + ")", nil
		}
		return cond, nil
	case cr.IsNumeric != nil:
		cond := fmt.Sprintf(`(get_type(%s) == "integer" or get_type(%s) == "double")`, lhs, lhs)
		if !*cr.IsNumeric {
			return "(not " + cond + ")", nil
		}
		return cond, nil
	case cr.IsBoolean != nil:
		cond := fmt.Sprintf(`(get_type(%s) == "boolean")`, lhs)
		if !*cr.IsBoolean {
			return "(not " + cond + ")", nil
		}
		return cond, nil
	case cr.IsTimestamp != nil:
		cond := fmt.Sprintf(`(get_type(%s) == "string" and text.match_regex(%s, "^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$"))`, lhs, lhs)
		if !*cr.IsTimestamp {
			return "(not " + cond + ")", nil
		}
		return cond, nil
	default:
		return "", fmt.Errorf("unsupported Choice comparator in variable %q", cr.Variable)
	}
}

func emitTaskState(b *strings.Builder, indent int, safe string, st *State, opts CompileOptions, ctx EvalContext) error {
	isCallback := strings.HasSuffix(st.Resource, ".waitForTaskToken")
	if isCallback {
		ctx.CallbackVar = "cb_" + safe
	}

	var inHoisted []HoistedStep
	inCtx := ctx
	inCtx.Hoisted = &inHoisted

	effIn, err := compileInputPipeline(st, inCtx)
	if err != nil {
		return err
	}
	targetURL := resolveTaskURL(st.Resource, opts.TargetURLPrefix)

	writeIndent(b, indent)
	b.WriteString("try:\n")
	tryBody := indent + 4
	writeIndent(b, tryBody)
	b.WriteString("steps:\n")
	stepIndent := tryBody + 4

	if isCallback {
		cbVar := "cb_" + safe
		writeIndent(b, stepIndent)
		fmt.Fprintf(b, "- create_cb_%s:\n", safe)
		writeIndent(b, stepIndent+4)
		b.WriteString("call: events.create_callback_endpoint\n")
		writeIndent(b, stepIndent+4)
		b.WriteString("args:\n")
		writeIndent(b, stepIndent+6)
		b.WriteString("http_callback_method: POST\n")
		writeIndent(b, stepIndent+4)
		fmt.Fprintf(b, "result: %s\n", cbVar)

		emitHoistedSteps(b, stepIndent, inHoisted)

		writeIndent(b, stepIndent)
		fmt.Fprintf(b, "- dispatch_%s:\n", safe)
		writeIndent(b, stepIndent+4)
		b.WriteString("call: http.post\n")
		writeIndent(b, stepIndent+4)
		b.WriteString("args:\n")
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "url: %s\n", quoteYAMLPlain(targetURL))
		writeIndent(b, stepIndent+6)
		b.WriteString("auth:\n")
		writeIndent(b, stepIndent+8)
		b.WriteString("type: OIDC\n")
		writeIndent(b, stepIndent+6)
		if !strings.Contains(string(st.Parameters), "$$.Task.Token") {
			fmt.Fprintf(b, "body: %s\n", quoteYAMLExpr(fmt.Sprintf(`map.merge(%s, {"taskToken": base64.encode(text.encode(json.encode_to_string({"callbackUrl": %s.url})))})`, effIn, cbVar)))
		} else {
			fmt.Fprintf(b, "body: %s\n", quoteYAMLExpr(effIn))
		}

		timeoutSec := 31536000
		if st.HeartbeatSeconds != nil && *st.HeartbeatSeconds > 0 {
			timeoutSec = *st.HeartbeatSeconds
		} else if st.TimeoutSeconds != nil && *st.TimeoutSeconds > 0 {
			timeoutSec = *st.TimeoutSeconds
		}
		writeIndent(b, stepIndent)
		fmt.Fprintf(b, "- await_%s:\n", safe)
		writeIndent(b, stepIndent+4)
		b.WriteString("call: events.await_callback\n")
		writeIndent(b, stepIndent+4)
		b.WriteString("args:\n")
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "callback: %s\n", quoteYAMLExpr(cbVar))
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "timeout: %d\n", timeoutSec)
		writeIndent(b, stepIndent+4)
		fmt.Fprintf(b, "result: raw_result_%s\n", safe)
	} else {
		emitHoistedSteps(b, stepIndent, inHoisted)

		writeIndent(b, stepIndent)
		fmt.Fprintf(b, "- invoke_%s:\n", safe)
		writeIndent(b, stepIndent+4)
		b.WriteString("call: http.post\n")
		writeIndent(b, stepIndent+4)
		b.WriteString("args:\n")
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "url: %s\n", quoteYAMLPlain(targetURL))
		writeIndent(b, stepIndent+6)
		b.WriteString("auth:\n")
		writeIndent(b, stepIndent+8)
		b.WriteString("type: OIDC\n")
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "body: %s\n", quoteYAMLExpr(effIn))
		if st.TimeoutSeconds != nil && *st.TimeoutSeconds > 0 {
			writeIndent(b, stepIndent+6)
			fmt.Fprintf(b, "timeout: %d\n", *st.TimeoutSeconds)
		}
		writeIndent(b, stepIndent+4)
		fmt.Fprintf(b, "result: raw_http_%s\n", safe)

		writeIndent(b, stepIndent)
		fmt.Fprintf(b, "- unwrap_%s:\n", safe)
		writeIndent(b, stepIndent+4)
		b.WriteString("assign:\n")
		writeIndent(b, stepIndent+6)
		fmt.Fprintf(b, "- raw_result_%s: ${raw_http_%s.body}\n", safe, safe)
	}

	var selHoisted []HoistedStep
	selCtx := ctx
	selCtx.Hoisted = &selHoisted

	selected, err := compileResultSelector(st, "raw_result_"+safe, selCtx)
	if err != nil {
		return err
	}
	emitHoistedSteps(b, stepIndent, selHoisted)

	writeIndent(b, stepIndent)
	fmt.Fprintf(b, "- select_%s:\n", safe)
	writeIndent(b, stepIndent+4)
	b.WriteString("assign:\n")
	writeIndent(b, stepIndent+6)
	fmt.Fprintf(b, "- eff_result_%s: %s\n", safe, quoteYAMLExpr(selected))
	if err := emitResultAndOutputAssign(b, stepIndent+6, st, "eff_result_"+safe, ctx); err != nil {
		return err
	}
	emitTransitionStep(b, stepIndent, st, ctx)

	emitRetryAndCatchBlocks(b, indent, st, ctx)
	return nil
}

func emitParallelState(b *strings.Builder, indent int, safe string, st *State, opts CompileOptions, ctx EvalContext) error {
	var inHoisted []HoistedStep
	inCtx := ctx
	inCtx.Hoisted = &inHoisted

	effIn, err := compileInputPipeline(st, inCtx)
	if err != nil {
		return err
	}

	hasTry := len(st.Retry) > 0 || len(st.Catch) > 0
	innerStepsIndent := indent + 4
	if hasTry {
		writeIndent(b, indent)
		b.WriteString("try:\n")
		writeIndent(b, indent+4)
		b.WriteString("steps:\n")
		innerStepsIndent = indent + 8
	} else {
		writeIndent(b, indent)
		b.WriteString("steps:\n")
	}

	emitHoistedSteps(b, innerStepsIndent, inHoisted)

	sharedVar := "parallel_out_" + safe
	parInVar := "par_in_" + safe
	brVars := make([]string, len(st.Branches))
	for i := range st.Branches {
		brVars[i] = fmt.Sprintf("par_br_%s_%d", safe, i)
	}

	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- init_%s:\n", safe)
	writeIndent(b, innerStepsIndent+4)
	b.WriteString("assign:\n")
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "- %s: []\n", sharedVar)
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "- %s: %s\n", parInVar, quoteYAMLExpr(effIn))
	for _, bv := range brVars {
		writeIndent(b, innerStepsIndent+6)
		fmt.Fprintf(b, "- %s: null\n", bv)
	}

	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- run_parallel_%s:\n", safe)
	stepBase := innerStepsIndent + 4

	writeIndent(b, stepBase)
	b.WriteString("parallel:\n")
	writeIndent(b, stepBase+4)
	fmt.Fprintf(b, "shared: [%s]\n", strings.Join(brVars, ", "))
	writeIndent(b, stepBase+4)
	b.WriteString("branches:\n")

	for i, br := range st.Branches {
		collectStep := fmt.Sprintf("branch_%d_collect", i)
		subName := fmt.Sprintf("sub_%s_branch_%d", safe, i)
		if ctx.Compiler != nil {
			subName = ctx.Compiler.AllocSubworkflowName(subName)
		}

		var subBuf strings.Builder
		fmt.Fprintf(&subBuf, "%s:\n", subName)
		subBuf.WriteString("  params: [state_data, input]\n")
		subBuf.WriteString("  steps:\n")
		subCtx := EvalContext{
			StateName:          ctx.StateName,
			InSubFlow:          true,
			SubFlowCollectStep: collectStep,
			Compiler:           ctx.Compiler,
		}
		if err := emitStateMachineSteps(&subBuf, 4, br, opts, subCtx, collectStep); err != nil {
			return err
		}
		writeIndent(&subBuf, 4)
		fmt.Fprintf(&subBuf, "- %s:\n", collectStep)
		writeIndent(&subBuf, 8)
		bReturn := "${state_data}\n"
		subBuf.WriteString("return: " + bReturn)
		ctx.Compiler.RegisterSubworkflow(subName, subBuf.String())

		localRes := fmt.Sprintf("br_res_%s_%d", safe, i)
		writeIndent(b, stepBase+6)
		fmt.Fprintf(b, "- branch_%d:\n", i)
		writeIndent(b, stepBase+10)
		b.WriteString("steps:\n")
		writeIndent(b, stepBase+14)
		fmt.Fprintf(b, "- call_branch_%d:\n", i)
		writeIndent(b, stepBase+18)
		fmt.Fprintf(b, "call: %s\n", subName)
		writeIndent(b, stepBase+18)
		b.WriteString("args:\n")
		writeIndent(b, stepBase+20)
		fmt.Fprintf(b, "state_data: ${%s}\n", parInVar)
		writeIndent(b, stepBase+20)
		b.WriteString("input: ${input}\n")
		writeIndent(b, stepBase+18)
		fmt.Fprintf(b, "result: %s\n", localRes)
		writeIndent(b, stepBase+14)
		fmt.Fprintf(b, "- store_branch_%d:\n", i)
		writeIndent(b, stepBase+18)
		b.WriteString("assign:\n")
		writeIndent(b, stepBase+20)
		fmt.Fprintf(b, "- %s: ${%s}\n", brVars[i], localRes)
	}

	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- assemble_%s:\n", safe)
	writeIndent(b, innerStepsIndent+4)
	b.WriteString("assign:\n")
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "- %s: %s\n", sharedVar, quoteYAMLExpr("["+strings.Join(brVars, ", ")+"]"))

	if err := emitPostCompositeAssign(b, innerStepsIndent, safe, st, sharedVar, ctx); err != nil {
		return err
	}
	emitTransitionStep(b, innerStepsIndent, st, ctx)

	if hasTry {
		emitRetryAndCatchBlocks(b, indent, st, ctx)
	}
	return nil
}

func emitMapState(b *strings.Builder, indent int, safe string, st *State, opts CompileOptions, ctx EvalContext) error {
	effIn, err := compileInputPathOnly(st, ctx)
	if err != nil {
		return err
	}
	itemsExpr := effIn
	if st.ItemsPath != "" {
		itemsExpr, err = CompileJSONPath(st.ItemsPath, effIn, ctx)
		if err != nil {
			return err
		}
	}

	concurrency := 20
	if st.MaxConcurrency != nil && *st.MaxConcurrency > 0 && *st.MaxConcurrency < 20 {
		concurrency = *st.MaxConcurrency
	}

	hasTry := len(st.Retry) > 0 || len(st.Catch) > 0
	innerStepsIndent := indent + 4
	if hasTry {
		writeIndent(b, indent)
		b.WriteString("try:\n")
		writeIndent(b, indent+4)
		b.WriteString("steps:\n")
		innerStepsIndent = indent + 8
	} else {
		writeIndent(b, indent)
		b.WriteString("steps:\n")
	}

	sharedVar := "map_out_" + safe
	dictVar := "map_dict_" + safe
	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- init_%s:\n", safe)
	writeIndent(b, innerStepsIndent+4)
	b.WriteString("assign:\n")
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "- %s: []\n", sharedVar)
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "- %s: {}\n", dictVar)

	sub := st.EffectiveIterator()
	subName := fmt.Sprintf("sub_%s_iter", safe)
	if ctx.Compiler != nil {
		subName = ctx.Compiler.AllocSubworkflowName(subName)
	}
	var subBuf strings.Builder
	fmt.Fprintf(&subBuf, "%s:\n", subName)
	subBuf.WriteString("  params: [state_data, input, map_item, map_idx]\n")
	subBuf.WriteString("  steps:\n")
	subCtx := EvalContext{
		StateName:          ctx.StateName,
		InSubFlow:          true,
		SubFlowCollectStep: "map_item_collect",
		Compiler:           ctx.Compiler,
	}
	if err := emitStateMachineSteps(&subBuf, 4, sub, opts, subCtx, "map_item_collect"); err != nil {
		return err
	}
	writeIndent(&subBuf, 4)
	subBuf.WriteString("- map_item_collect:\n")
	writeIndent(&subBuf, 8)
	subBuf.WriteString("return: ${state_data}\n")
	ctx.Compiler.RegisterSubworkflow(subName, subBuf.String())

	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- run_map_%s:\n", safe)
	stepBase := innerStepsIndent + 4

	writeIndent(b, stepBase)
	b.WriteString("parallel:\n")
	writeIndent(b, stepBase+4)
	fmt.Fprintf(b, "concurrency_limit: %d\n", concurrency)
	writeIndent(b, stepBase+4)
	fmt.Fprintf(b, "shared: [%s]\n", dictVar)
	writeIndent(b, stepBase+4)
	b.WriteString("for:\n")
	writeIndent(b, stepBase+6)
	b.WriteString("value: map_item\n")
	writeIndent(b, stepBase+6)
	b.WriteString("index: map_idx\n")
	writeIndent(b, stepBase+6)
	fmt.Fprintf(b, "in: %s\n", quoteYAMLExpr(itemsExpr))
	writeIndent(b, stepBase+6)
	b.WriteString("steps:\n")

	var itemHoisted []HoistedStep
	itemCtx := ctx
	itemCtx.Hoisted = &itemHoisted

	itemInitExpr := "map_item"
	if len(st.ItemSelector) > 0 {
		itemInitExpr, err = CompilePayloadTemplate(st.ItemSelector, effIn, itemCtx)
		if err != nil {
			return err
		}
	} else if len(st.Parameters) > 0 {
		itemInitExpr, err = CompilePayloadTemplate(st.Parameters, effIn, itemCtx)
		if err != nil {
			return err
		}
	}

	emitHoistedSteps(b, stepBase+10, itemHoisted)

	itemResVar := "map_item_res_" + safe
	writeIndent(b, stepBase+10)
	fmt.Fprintf(b, "- call_item_%s:\n", safe)
	writeIndent(b, stepBase+14)
	fmt.Fprintf(b, "call: %s\n", subName)
	writeIndent(b, stepBase+14)
	b.WriteString("args:\n")
	writeIndent(b, stepBase+16)
	fmt.Fprintf(b, "state_data: %s\n", quoteYAMLExpr(itemInitExpr))
	writeIndent(b, stepBase+16)
	b.WriteString("input: ${input}\n")
	writeIndent(b, stepBase+16)
	b.WriteString("map_item: ${map_item}\n")
	writeIndent(b, stepBase+16)
	b.WriteString("map_idx: ${map_idx}\n")
	writeIndent(b, stepBase+14)
	fmt.Fprintf(b, "result: %s\n", itemResVar)

	writeIndent(b, stepBase+10)
	fmt.Fprintf(b, "- store_item_%s:\n", safe)
	writeIndent(b, stepBase+14)
	b.WriteString("assign:\n")
	writeIndent(b, stepBase+16)
	fmt.Fprintf(b, "- %s[string(map_idx)]: ${%s}\n", dictVar, itemResVar)

	writeIndent(b, innerStepsIndent)
	fmt.Fprintf(b, "- order_%s:\n", safe)
	writeIndent(b, innerStepsIndent+4)
	b.WriteString("for:\n")
	writeIndent(b, innerStepsIndent+6)
	b.WriteString("value: _map_ord_item\n")
	writeIndent(b, innerStepsIndent+6)
	b.WriteString("index: map_ord_idx\n")
	writeIndent(b, innerStepsIndent+6)
	fmt.Fprintf(b, "in: %s\n", quoteYAMLExpr(itemsExpr))
	writeIndent(b, innerStepsIndent+6)
	b.WriteString("steps:\n")
	writeIndent(b, innerStepsIndent+10)
	fmt.Fprintf(b, "- append_%s:\n", safe)
	writeIndent(b, innerStepsIndent+14)
	b.WriteString("assign:\n")
	writeIndent(b, innerStepsIndent+16)
	fmt.Fprintf(b, "- %s: ${list.concat(%s, [%s[string(map_ord_idx)]])}\n", sharedVar, sharedVar, dictVar)

	if err := emitPostCompositeAssign(b, innerStepsIndent, safe, st, sharedVar, ctx); err != nil {
		return err
	}
	emitTransitionStep(b, innerStepsIndent, st, ctx)

	if hasTry {
		emitRetryAndCatchBlocks(b, indent, st, ctx)
	}
	return nil
}

func emitPostCompositeAssign(b *strings.Builder, indent int, safe string, st *State, rawVar string, ctx EvalContext) error {
	var selHoisted []HoistedStep
	selCtx := ctx
	selCtx.Hoisted = &selHoisted

	selected, err := compileResultSelector(st, rawVar, selCtx)
	if err != nil {
		return err
	}
	emitHoistedSteps(b, indent, selHoisted)

	writeIndent(b, indent)
	fmt.Fprintf(b, "- post_%s:\n", safe)
	writeIndent(b, indent+4)
	b.WriteString("assign:\n")
	writeIndent(b, indent+6)
	fmt.Fprintf(b, "- eff_result_%s: %s\n", safe, quoteYAMLExpr(selected))
	return emitResultAndOutputAssign(b, indent+6, st, "eff_result_"+safe, ctx)
}

func emitRetryAndCatchBlocks(b *strings.Builder, indent int, st *State, ctx EvalContext) {
	if len(st.Retry) > 0 {
		preds := make([]string, 0, len(st.Retry))
		seenPred := make(map[string]bool)
		hasAll := false
		maxRetries := 0
		hasExplicitMax := false
		initialDelay := 0
		maxDelay := 0
		backoffRate := 0.0

		for _, rr := range st.Retry {
			p := compileErrorEqualsPredicate("e", rr.ErrorEquals)
			if p == "true" {
				hasAll = true
			} else if !seenPred[p] {
				seenPred[p] = true
				preds = append(preds, p)
			}

			ma := 3
			if rr.MaxAttempts != nil {
				ma = *rr.MaxAttempts
			}
			if !hasExplicitMax || ma > maxRetries {
				maxRetries = ma
				hasExplicitMax = true
			}
			if rr.IntervalSeconds != nil && *rr.IntervalSeconds > 0 {
				if initialDelay == 0 || *rr.IntervalSeconds < initialDelay {
					initialDelay = *rr.IntervalSeconds
				}
			}
			if rr.MaxDelaySeconds != nil && *rr.MaxDelaySeconds > 0 {
				if *rr.MaxDelaySeconds > maxDelay {
					maxDelay = *rr.MaxDelaySeconds
				}
			}
			if rr.BackoffRate != nil && backoffRate == 0 {
				backoffRate = *rr.BackoffRate
			}
		}

		combinedPred := "true"
		if !hasAll {
			if len(preds) == 1 {
				combinedPred = preds[0]
			} else if len(preds) > 1 {
				combinedPred = "(" + strings.Join(preds, " or ") + ")"
			}
		}
		if !hasExplicitMax {
			maxRetries = 3
		}
		if initialDelay == 0 {
			initialDelay = 1
		}
		if maxDelay == 0 {
			maxDelay = 300
		}
		if backoffRate == 0 {
			backoffRate = 2.0
		}

		if len(st.Retry) > 1 {
			writeYAMLComment(b, indent, fmt.Sprintf("Combined %d ASL Retry rules", len(st.Retry)))
		}
		writeIndent(b, indent)
		b.WriteString("retry:\n")
		writeIndent(b, indent+4)
		fmt.Fprintf(b, "predicate: %s\n", quoteYAMLExpr(combinedPred))
		writeIndent(b, indent+4)
		fmt.Fprintf(b, "max_retries: %d\n", maxRetries)
		writeIndent(b, indent+4)
		b.WriteString("backoff:\n")
		writeIndent(b, indent+8)
		fmt.Fprintf(b, "initial_delay: %d\n", initialDelay)
		writeIndent(b, indent+8)
		fmt.Fprintf(b, "max_delay: %d\n", maxDelay)
		writeIndent(b, indent+8)
		fmt.Fprintf(b, "multiplier: %s\n", formatFloat(backoffRate))
	}

	if len(st.Catch) > 0 {
		writeIndent(b, indent)
		b.WriteString("except:\n")
		writeIndent(b, indent+4)
		b.WriteString("as: task_err\n")
		writeIndent(b, indent+4)
		b.WriteString("steps:\n")
		writeIndent(b, indent+8)
		b.WriteString("- route_catch:\n")
		writeIndent(b, indent+12)
		b.WriteString("switch:\n")
		for i, cr := range st.Catch {
			cond := compileErrorEqualsPredicate("task_err", cr.ErrorEquals)
			writeIndent(b, indent+14)
			fmt.Fprintf(b, "- condition: %s\n", quoteYAMLExpr(cond))
			writeIndent(b, indent+16)
			fmt.Fprintf(b, "next: catch_apply_%d\n", i)
		}
		writeIndent(b, indent+8)
		b.WriteString("- rethrow_uncaught:\n")
		writeIndent(b, indent+12)
		b.WriteString("raise: ${task_err}\n")
		for i, cr := range st.Catch {
			writeIndent(b, indent+8)
			fmt.Fprintf(b, "- catch_apply_%d:\n", i)
			if !(cr.hasResultPath && cr.ResultPath == nil) {
				ctx.Compiler.RegisterSubworkflow("cw_normalize_asl_error", cwNormalizeASLErrorYAML)
				errVar := fmt.Sprintf("asl_err_%d", i)
				writeIndent(b, indent+12)
				b.WriteString("steps:\n")
				writeIndent(b, indent+16)
				fmt.Fprintf(b, "- catch_norm_%d:\n", i)
				writeIndent(b, indent+20)
				b.WriteString("call: cw_normalize_asl_error\n")
				writeIndent(b, indent+20)
				b.WriteString("args:\n")
				writeIndent(b, indent+22)
				b.WriteString("err: ${task_err}\n")
				writeIndent(b, indent+20)
				fmt.Fprintf(b, "result: %s\n", errVar)
				writeIndent(b, indent+16)
				fmt.Fprintf(b, "- catch_assign_%d:\n", i)
				writeIndent(b, indent+20)
				b.WriteString("assign:\n")
				writeIndent(b, indent+22)
				if !cr.hasResultPath || cr.ResultPath == nil || *cr.ResultPath == "$" {
					fmt.Fprintf(b, "- state_data: ${%s}\n", errVar)
				} else {
					assignedExpr := buildNestedMergeExpr("state_data", *cr.ResultPath, errVar)
					fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(assignedExpr))
				}
				writeIndent(b, indent+20)
				fmt.Fprintf(b, "next: %s\n", ctx.resolveStepName(cr.Next))
			} else {
				writeIndent(b, indent+12)
				fmt.Fprintf(b, "next: %s\n", ctx.resolveStepName(cr.Next))
			}
		}
	}
}

func compileErrorEqualsPredicate(errVar string, errorEquals []string) string {
	for _, code := range errorEquals {
		if code == "States.ALL" {
			return "true"
		}
	}
	parts := make([]string, 0, len(errorEquals))
	for _, code := range errorEquals {
		q := quoteCWString(code)
		switch code {
		case "States.Timeout":
			parts = append(parts, fmt.Sprintf(
				`("TimeoutError" in default(map.get(%s, "tags"), []) or default(map.get(%s, "Error"), "") == "States.Timeout" or default(map.get(%s, "error"), "") == "States.Timeout" or default(map.get(default(map.get(%s, "body"), {}), "Error"), "") == "States.Timeout" or default(map.get(%s, "code"), 0) == 408 or default(map.get(%s, "code"), 0) == 504)`,
				errVar, errVar, errVar, errVar, errVar, errVar,
			))
		case "States.TaskFailed":
			parts = append(parts, fmt.Sprintf(
				`((not ("TimeoutError" in default(map.get(%s, "tags"), []))) and (("HttpError" in default(map.get(%s, "tags"), [])) or ("ConnectionError" in default(map.get(%s, "tags"), [])) or default(map.get(%s, "Error"), "") == "States.TaskFailed" or default(map.get(%s, "error"), "") == "States.TaskFailed" or (default(map.get(%s, "Error"), "") != "" and default(map.get(%s, "Error"), "") != "States.Timeout")))`,
				errVar, errVar, errVar, errVar, errVar, errVar, errVar,
			))
		default:
			parts = append(parts, fmt.Sprintf(
				`(default(map.get(%s, "Error"), "") == %s or default(map.get(%s, "error"), "") == %s or default(map.get(%s, "message"), "") == %s or default(map.get(default(map.get(%s, "body"), {}), "Error"), "") == %s or default(map.get(default(map.get(%s, "body"), {}), "error"), "") == %s)`,
				errVar, q, errVar, q, errVar, q, errVar, q, errVar, q,
			))
		}
	}
	if len(parts) == 0 {
		return "true"
	}
	return "(" + strings.Join(parts, " or ") + ")"
}

func compileInputPathOnly(st *State, ctx EvalContext) (string, error) {
	if !st.hasInputPath {
		return "state_data", nil
	}
	if st.InputPath == nil {
		return "{}", nil
	}
	return CompileJSONPath(*st.InputPath, "state_data", ctx)
}

func compileInputPipeline(st *State, ctx EvalContext) (string, error) {
	inExpr, err := compileInputPathOnly(st, ctx)
	if err != nil {
		return "", err
	}
	if len(st.Parameters) > 0 && string(bytesTrimSpace(st.Parameters)) != "" && string(bytesTrimSpace(st.Parameters)) != "null" {
		return CompilePayloadTemplate(st.Parameters, inExpr, ctx)
	}
	return inExpr, nil
}

func compileResultSelector(st *State, rawVar string, ctx EvalContext) (string, error) {
	if len(st.ResultSelector) > 0 && string(bytesTrimSpace(st.ResultSelector)) != "" && string(bytesTrimSpace(st.ResultSelector)) != "null" {
		return CompilePayloadTemplate(st.ResultSelector, rawVar, ctx)
	}
	return rawVar, nil
}

func compileOutputPathOnly(st *State, expr string, ctx EvalContext) (string, error) {
	if !st.hasOutputPath {
		return expr, nil
	}
	if st.OutputPath == nil {
		return "{}", nil
	}
	return CompileJSONPath(*st.OutputPath, expr, ctx)
}

func emitResultAndOutputAssign(b *strings.Builder, indent int, st *State, resVar string, ctx EvalContext) error {
	// Stage 5: ResultPath
	if st.hasResultPath && st.ResultPath == nil {
		// ResultPath: null -> discard result and keep original state_data.
	} else {
		rp := "$"
		if st.ResultPath != nil && *st.ResultPath != "" {
			rp = *st.ResultPath
		}
		if rp == "$" {
			writeIndent(b, indent)
			fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(resVar))
		} else {
			assignedExpr := buildNestedMergeExpr("state_data", rp, resVar)
			writeIndent(b, indent)
			fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(assignedExpr))
		}
	}

	// Stage 6: OutputPath
	if st.hasOutputPath {
		if st.OutputPath == nil {
			writeIndent(b, indent)
			b.WriteString("- state_data: '{}'\n")
		} else if *st.OutputPath != "$" {
			outExpr, err := CompileJSONPath(*st.OutputPath, "state_data", ctx)
			if err != nil {
				return err
			}
			writeIndent(b, indent)
			fmt.Fprintf(b, "- state_data: %s\n", quoteYAMLExpr(outExpr))
		}
	}
	return nil
}

func buildNestedMergeExpr(rootVar, resultPath, valVar string) string {
	parts := parseReferencePathSegments(resultPath)
	if len(parts) == 0 {
		return valVar
	}
	curExprs := make([]string, len(parts))
	curExprs[0] = rootVar
	for i := 0; i < len(parts)-1; i++ {
		curExprs[i+1] = fmt.Sprintf("default(map.get(%s, %s), {})", curExprs[i], quoteCWString(parts[i]))
	}
	expr := valVar
	for i := len(parts) - 1; i >= 0; i-- {
		expr = fmt.Sprintf("map.merge(%s, {%s: %s})", curExprs[i], quoteCWString(parts[i]), expr)
	}
	return expr
}

func emitHoistedSteps(b *strings.Builder, indent int, steps []HoistedStep) {
	for _, hs := range steps {
		writeIndent(b, indent)
		fmt.Fprintf(b, "- %s:\n", hs.StepName)
		writeIndent(b, indent+4)
		fmt.Fprintf(b, "call: %s\n", hs.Subworkflow)
		writeIndent(b, indent+4)
		b.WriteString("args:\n")
		keys := make([]string, 0, len(hs.Args))
		for k := range hs.Args {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			writeIndent(b, indent+6)
			fmt.Fprintf(b, "%s: %s\n", k, quoteYAMLExpr(hs.Args[k]))
		}
		writeIndent(b, indent+4)
		fmt.Fprintf(b, "result: %s\n", hs.TempVar)
	}
}

const cwNormalizeASLErrorYAML = `cw_normalize_asl_error:
  params: [err]
  steps:
    - extract:
        assign:
          - code: '${default(map.get(err, "Error"), default(map.get(default(map.get(err, "body"), {}), "Error"), default(map.get(err, "error"), default(map.get(default(map.get(err, "body"), {}), "error"), ""))))}'
          - cause: '${default(map.get(err, "Cause"), default(map.get(default(map.get(err, "body"), {}), "Cause"), default(map.get(err, "cause"), default(map.get(err, "message"), ""))))}'
          - tags: ${default(map.get(err, "tags"), [])}
    - check_code:
        switch:
          - condition: ${code != ""}
            return: '${{"Error": code, "Cause": cause}}'
          - condition: '${"TimeoutError" in tags}'
            return: '${{"Error": "States.Timeout", "Cause": cause}}'
          - condition: true
            return: '${{"Error": "States.TaskFailed", "Cause": cause}}'`

func parseReferencePathSegments(resultPath string) []string {
	s := strings.TrimSpace(resultPath)
	if s == "" || s == "$" {
		return nil
	}
	if strings.HasPrefix(s, "$$") {
		s = strings.TrimPrefix(s, "$$")
	} else {
		s = strings.TrimPrefix(s, "$")
	}
	var parts []string
	i := 0
	for i < len(s) {
		switch s[i] {
		case '.':
			i++
			start := i
			for i < len(s) && s[i] != '.' && s[i] != '[' {
				i++
			}
			if seg := s[start:i]; seg != "" {
				parts = append(parts, seg)
			}
		case '[':
			closeIdx := findClosingBracket(s, i)
			if closeIdx < 0 {
				if rest := strings.TrimSpace(s[i+1:]); rest != "" {
					parts = append(parts, rest)
				}
				i = len(s)
				continue
			}
			inner := strings.TrimSpace(s[i+1 : closeIdx])
			if len(inner) >= 2 && ((inner[0] == '\'' && inner[len(inner)-1] == '\'') || (inner[0] == '"' && inner[len(inner)-1] == '"')) {
				inner = unquoteIntrinsicString(inner)
			}
			if inner != "" {
				parts = append(parts, inner)
			}
			i = closeIdx + 1
		default:
			start := i
			for i < len(s) && s[i] != '.' && s[i] != '[' {
				i++
			}
			if seg := s[start:i]; seg != "" {
				parts = append(parts, seg)
			}
		}
	}
	return parts
}

func emitTransitionStep(b *strings.Builder, indent int, st *State, ctx EvalContext) {
	if st.End {
		writeIndent(b, indent)
		b.WriteString("- end_state:\n")
		writeIndent(b, indent+4)
		if ctx.InSubFlow {
			target := ctx.SubFlowCollectStep
			if target == "" {
				target = "end"
			}
			fmt.Fprintf(b, "next: %s\n", target)
		} else {
			b.WriteString("return: ${state_data}\n")
		}
	} else if st.Next != "" {
		writeIndent(b, indent)
		fmt.Fprintf(b, "- next_state:\n")
		writeIndent(b, indent+4)
		fmt.Fprintf(b, "next: %s\n", ctx.resolveStepName(st.Next))
	}
}

func resolveTaskURL(resource, prefix string) string {
	trimmed := strings.TrimSpace(resource)
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	clean := strings.TrimSuffix(trimmed, ".waitForTaskToken")
	clean = strings.TrimPrefix(clean, "arn:aws:states:::")
	clean = strings.TrimPrefix(clean, "arn:aws:lambda:")
	clean = strings.ReplaceAll(clean, ":", "/")
	clean = strings.TrimLeft(clean, "/")
	if clean == "" {
		clean = "invoke"
	}
	return prefix + "/" + clean
}

func compileStaticJSONExpr(raw json.RawMessage) (string, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", err
	}
	switch val := v.(type) {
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
		// Google Cloud Workflows expressions (${...}) do not allow inline `{...}` map literals,
		// and ASL Pass.Result is strictly static JSON (no `.$` JSONPath template expansion).
		canonical, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("json.decode(%s)", quoteCWString(string(canonical))), nil
	}
}

type pathStep struct {
	key      string
	isIndex  bool
	indexVal int64
}

func compileIsPresentExpr(variable, rootVar string, ctx EvalContext, wantPresent bool) (string, error) {
	if err := ValidateReferencePath(variable); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(variable)

	var baseExpr string
	var suffix string
	switch {
	case trimmed == "$":
		baseExpr = rootVar
	case strings.HasPrefix(trimmed, "$$"):
		switch {
		case trimmed == "$$":
			baseExpr = contextObjectExpr(ctx)
		case trimmed == "$$.Task.Token",
			trimmed == "$$.Execution.Id",
			trimmed == "$$.Execution.Name",
			trimmed == "$$.Execution.StartTime",
			trimmed == "$$.State.Name",
			trimmed == "$$.Map.Item.Index":
			if wantPresent {
				return "true", nil
			}
			return "false", nil
		case trimmed == "$$.Execution.Input" ||
			strings.HasPrefix(trimmed, "$$.Execution.Input.") ||
			strings.HasPrefix(trimmed, "$$.Execution.Input["):
			baseExpr = "input"
			suffix = strings.TrimPrefix(trimmed, "$$.Execution.Input")
		case trimmed == "$$.Map.Item.Value" ||
			strings.HasPrefix(trimmed, "$$.Map.Item.Value.") ||
			strings.HasPrefix(trimmed, "$$.Map.Item.Value["):
			baseExpr = "map_item"
			suffix = strings.TrimPrefix(trimmed, "$$.Map.Item.Value")
		default:
			baseExpr = contextObjectExpr(ctx)
			suffix = strings.TrimPrefix(trimmed, "$$")
		}
	case strings.HasPrefix(trimmed, "$"):
		baseExpr = rootVar
		suffix = strings.TrimPrefix(trimmed, "$")
	default:
		return "", fmt.Errorf("invalid JSONPath %q: must start with $ or $$", variable)
	}

	steps, err := parseJSONPathSteps(suffix)
	if err != nil {
		return "", err
	}
	if len(steps) == 0 {
		if wantPresent {
			return "true", nil
		}
		return "false", nil
	}

	conds := make([]string, 0, len(steps)*2)
	cur := baseExpr
	for _, st := range steps {
		if st.isIndex {
			conds = append(conds, fmt.Sprintf(`get_type(%s) == "list"`, cur))
			if st.indexVal >= 0 {
				conds = append(conds, fmt.Sprintf(`len(%s) > %d`, cur, st.indexVal))
			} else {
				conds = append(conds, fmt.Sprintf(`len(%s) >= %d`, cur, uint64(-st.indexVal)))
			}
			cur = fmt.Sprintf("%s[%d]", cur, st.indexVal)
			continue
		}
		conds = append(conds, fmt.Sprintf(`get_type(%s) == "map"`, cur))
		conds = append(conds, fmt.Sprintf(`(%s in %s)`, quoteCWString(st.key), cur))
		if isSimpleIdent(st.key) {
			cur = cur + "." + st.key
		} else {
			cur = cur + "[" + quoteCWString(st.key) + "]"
		}
	}

	presentCond := "(" + strings.Join(conds, " and ") + ")"
	if wantPresent {
		return presentCond, nil
	}
	return "(not " + presentCond + ")", nil
}

func contextObjectExpr(ctx EvalContext) string {
	return `{"Execution": {"Id": sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID"), "Input": input}, "State": {"Name": ` + quoteCWString(ctx.StateName) + `}}`
}

func parseJSONPathSteps(suffix string) ([]pathStep, error) {
	if suffix == "" {
		return nil, nil
	}
	var steps []pathStep
	i := 0
	for i < len(suffix) {
		switch suffix[i] {
		case '.':
			i++
			start := i
			for i < len(suffix) && suffix[i] != '.' && suffix[i] != '[' {
				i++
			}
			if seg := suffix[start:i]; seg != "" {
				steps = append(steps, pathStep{key: seg})
			}
		case '[':
			closeIdx := findClosingBracket(suffix, i)
			if closeIdx < 0 {
				return nil, fmt.Errorf("unclosed bracket in JSONPath suffix %q", suffix)
			}
			inner := strings.TrimSpace(suffix[i+1 : closeIdx])
			if len(inner) >= 2 && ((inner[0] == '\'' && inner[len(inner)-1] == '\'') || (inner[0] == '"' && inner[len(inner)-1] == '"')) {
				steps = append(steps, pathStep{key: unquoteIntrinsicString(inner)})
			} else if idx, err := strconv.ParseInt(inner, 10, 64); err == nil {
				steps = append(steps, pathStep{isIndex: true, indexVal: idx})
			} else if inner != "" {
				steps = append(steps, pathStep{key: inner})
			}
			i = closeIdx + 1
		default:
			start := i
			for i < len(suffix) && suffix[i] != '.' && suffix[i] != '[' {
				i++
			}
			if seg := suffix[start:i]; seg != "" {
				steps = append(steps, pathStep{key: seg})
			}
		}
	}
	return steps, nil
}

func globToRegex(glob string) string {
	var b strings.Builder
	b.WriteByte('^')
	for i := 0; i < len(glob); i++ {
		switch glob[i] {
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteByte('.')
		case '.', '+', '(', ')', '|', '[', ']', '{', '}', '^', '$', '\\':
			b.WriteByte('\\')
			b.WriteByte(glob[i])
		default:
			b.WriteByte(glob[i])
		}
	}
	b.WriteByte('$')
	return b.String()
}

func sanitizeIdentifier(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "state"
	}
	return b.String()
}

func yamlSafeStepName(name string) string {
	return sanitizeIdentifier(name)
}

func quoteYAMLPlain(s string) string {
	if s == "" || strings.ContainsAny(s, ":#{}[],&*!|>'\"%@`\n\r\t") || strings.TrimSpace(s) != s {
		return strconv.Quote(s)
	}
	return s
}

func quoteYAMLExpr(inner string) string {
	full := "${" + inner + "}"
	if strings.ContainsAny(inner, ":#{}[],&*!|>'\"%@`\n\r") {
		return "'" + strings.ReplaceAll(full, "'", "''") + "'"
	}
	return full
}

func writeIndent(b *strings.Builder, spaces int) {
	for i := 0; i < spaces; i++ {
		b.WriteByte(' ')
	}
}

func writeYAMLComment(b *strings.Builder, indent int, text string) {
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		writeIndent(b, indent)
		b.WriteString("# ")
		b.WriteString(strings.ReplaceAll(line, "\r", ""))
		b.WriteByte('\n')
	}
}

func formatFloat(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func bytesTrimSpace(in []byte) []byte {
	return []byte(strings.TrimSpace(string(in)))
}
