package handlers

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// WorkflowProgram represents a validated Google Cloud Workflows YAML AST.
type WorkflowProgram struct {
	Main         *SubworkflowAST
	Subworkflows map[string]*SubworkflowAST
}

// ParamDef describes a subworkflow parameter.
type ParamDef struct {
	Name       string
	HasDefault bool
	DefaultVal *compiledTemplate
}

// SubworkflowAST represents main or a named subworkflow.
type SubworkflowAST struct {
	Name      string
	Params    []ParamDef
	Steps     []*StepAST
	StepIndex map[string]int
}

// StepAST represents one named step inside a steps sequence.
type StepAST struct {
	Name     string
	Line     int
	Assign   []AssignStmt
	Call     string
	Args     *compiledTemplate
	Result   string
	Switch   []SwitchBranchAST
	Next     string
	HasRet   bool
	Return   *compiledTemplate
	HasRaise bool
	Raise    *compiledTemplate
	Try      *TryAST
	Retry    *RetryAST
	Except   *ExceptAST
	Parallel *ParallelAST
	For      *ForAST
	Steps    []*StepAST
	StepIdx  map[string]int
}

// AssignStmt assigns rhs to Target.
type AssignStmt struct {
	Target AssignTarget
	Expr   *compiledTemplate
}

// AssignTarget represents lhs in assign (var or var[key]... or var.field...).
type AssignTarget struct {
	Root string
	Segs []AssignSeg
}

// AssignSeg is either a static field name or a dynamic index expression.
type AssignSeg struct {
	Field string
	Index exprNode
}

// SwitchBranchAST represents one branch in a switch step.
type SwitchBranchAST struct {
	Condition *compiledTemplate
	Assign    []AssignStmt
	Next      string
	HasRet    bool
	Return    *compiledTemplate
	HasRaise  bool
	Raise     *compiledTemplate
}

// TryAST represents a try body (steps or inline single step).
type TryAST struct {
	Steps   []*StepAST
	StepIdx map[string]int
}

// RetryAST represents a retry policy.
type RetryAST struct {
	Predicate    *compiledTemplate
	MaxRetries   int
	InitialDelay float64
	MaxDelay     float64
	Multiplier   float64
}

// ExceptAST represents an except handler.
type ExceptAST struct {
	As      string
	Steps   []*StepAST
	StepIdx map[string]int
}

// ParallelAST represents parallel branches or parallel for.
type ParallelAST struct {
	Shared           []string
	ConcurrencyLimit int
	Branches         []*BranchAST
	For              *ForAST
}

// BranchAST represents a named branch inside parallel.branches.
type BranchAST struct {
	Name    string
	Steps   []*StepAST
	StepIdx map[string]int
}

// ForAST represents a sequential or parallel for loop.
type ForAST struct {
	ValueVar string
	IndexVar string
	In       *compiledTemplate
	Range    *[2]*compiledTemplate
	Steps    []*StepAST
	StepIdx  map[string]int
}

var stdlibCallTargets = map[string]bool{
	"http.post":                       true,
	"http.get":                        true,
	"http.put":                        true,
	"http.delete":                     true,
	"http.request":                    true,
	"sys.sleep":                       true,
	"sys.sleep_until":                 true,
	"sys.log":                         true,
	"events.create_callback_endpoint": true,
	"events.await_callback":           true,
}

var allowedStepKeys = map[string]bool{
	"assign":   true,
	"call":     true,
	"args":     true,
	"result":   true,
	"switch":   true,
	"next":     true,
	"return":   true,
	"raise":    true,
	"try":      true,
	"retry":    true,
	"except":   true,
	"parallel": true,
	"for":      true,
	"steps":    true,
}

// ParseWorkflowYAML parses and validates Google Cloud Workflows YAML syntax into an AST.
func ParseWorkflowYAML(src string) (*WorkflowProgram, error) {
	if strings.TrimSpace(src) == "" {
		return nil, fmt.Errorf("workflows yaml: empty sourceContents")
	}
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(src), &doc); err != nil {
		return nil, fmt.Errorf("workflows yaml syntax error: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, fmt.Errorf("workflows yaml: expected root document")
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: root must be a mapping", root.Line)
	}

	prog := &WorkflowProgram{
		Subworkflows: make(map[string]*SubworkflowAST),
	}

	for i := 0; i < len(root.Content); i += 2 {
		kNode := root.Content[i]
		vNode := root.Content[i+1]
		name := kNode.Value
		if name == "" {
			return nil, fmt.Errorf("workflows yaml line %d: empty subworkflow name", kNode.Line)
		}
		if _, dup := prog.Subworkflows[name]; dup {
			return nil, fmt.Errorf("workflows yaml line %d: duplicate subworkflow %q", kNode.Line, name)
		}
		sub, err := parseSubworkflowNode(name, vNode)
		if err != nil {
			return nil, err
		}
		prog.Subworkflows[name] = sub
		if name == "main" {
			prog.Main = sub
		}
	}

	if prog.Main == nil {
		return nil, fmt.Errorf("workflows yaml: missing required 'main' workflow")
	}
	if err := validateWorkflowProgram(prog); err != nil {
		return nil, err
	}
	return prog, nil
}

func parseSubworkflowNode(name string, node *yaml.Node) (*SubworkflowAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: subworkflow %q must be a mapping", node.Line, name)
	}
	sub := &SubworkflowAST{Name: name}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i].Value
		v := node.Content[i+1]
		switch k {
		case "params":
			if v.Kind != yaml.SequenceNode {
				return nil, fmt.Errorf("workflows yaml line %d: params must be a list", v.Line)
			}
			for _, pNode := range v.Content {
				switch pNode.Kind {
				case yaml.ScalarNode:
					if !isValidIdent(pNode.Value) {
						return nil, fmt.Errorf("workflows yaml line %d: invalid param name %q", pNode.Line, pNode.Value)
					}
					sub.Params = append(sub.Params, ParamDef{Name: pNode.Value})
				case yaml.MappingNode:
					if len(pNode.Content) != 2 {
						return nil, fmt.Errorf("workflows yaml line %d: param default mapping must have 1 entry", pNode.Line)
					}
					pName := pNode.Content[0].Value
					if !isValidIdent(pName) {
						return nil, fmt.Errorf("workflows yaml line %d: invalid param name %q", pNode.Line, pName)
					}
					defVal, err := nodeToAny(pNode.Content[1])
					if err != nil {
						return nil, err
					}
					ct, err := compileTemplate(defVal)
					if err != nil {
						return nil, fmt.Errorf("workflows yaml line %d: param %q default: %w", pNode.Line, pName, err)
					}
					sub.Params = append(sub.Params, ParamDef{Name: pName, HasDefault: true, DefaultVal: ct})
				default:
					return nil, fmt.Errorf("workflows yaml line %d: invalid param entry", pNode.Line)
				}
			}
		case "steps":
			steps, idx, err := parseStepsNode(v)
			if err != nil {
				return nil, err
			}
			sub.Steps = steps
			sub.StepIndex = idx
		default:
			return nil, fmt.Errorf("workflows yaml line %d: unknown key %q in subworkflow %q", node.Content[i].Line, k, name)
		}
	}
	if len(sub.Steps) == 0 {
		return nil, fmt.Errorf("workflows yaml line %d: subworkflow %q must define non-empty steps", node.Line, name)
	}
	return sub, nil
}

func parseStepsNode(node *yaml.Node) ([]*StepAST, map[string]int, error) {
	if node.Kind != yaml.SequenceNode {
		return nil, nil, fmt.Errorf("workflows yaml line %d: steps must be a sequence", node.Line)
	}
	steps := make([]*StepAST, 0, len(node.Content))
	idxMap := make(map[string]int, len(node.Content))
	for _, item := range node.Content {
		if item.Kind != yaml.MappingNode || len(item.Content) != 2 {
			return nil, nil, fmt.Errorf("workflows yaml line %d: each step must be a single-key mapping", item.Line)
		}
		stepName := item.Content[0].Value
		if stepName == "" {
			return nil, nil, fmt.Errorf("workflows yaml line %d: empty step name", item.Line)
		}
		if _, dup := idxMap[stepName]; dup {
			return nil, nil, fmt.Errorf("workflows yaml line %d: duplicate step name %q", item.Line, stepName)
		}
		st, err := parseStepBody(stepName, item.Content[1])
		if err != nil {
			return nil, nil, err
		}
		idxMap[stepName] = len(steps)
		steps = append(steps, st)
	}
	return steps, idxMap, nil
}

func parseStepBody(name string, node *yaml.Node) (*StepAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: step %q body must be a mapping", node.Line, name)
	}
	st := &StepAST{Name: name, Line: node.Line}
	for i := 0; i < len(node.Content); i += 2 {
		kNode := node.Content[i]
		vNode := node.Content[i+1]
		k := kNode.Value
		if !allowedStepKeys[k] {
			return nil, fmt.Errorf("workflows yaml line %d: unknown step field %q in step %q", kNode.Line, k, name)
		}
		switch k {
		case "assign":
			stmts, err := parseAssignNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Assign = stmts
		case "call":
			if vNode.Kind != yaml.ScalarNode || strings.TrimSpace(vNode.Value) == "" {
				return nil, fmt.Errorf("workflows yaml line %d: call must be a non-empty string", vNode.Line)
			}
			st.Call = strings.TrimSpace(vNode.Value)
		case "args":
			raw, err := nodeToAny(vNode)
			if err != nil {
				return nil, err
			}
			ct, err := compileTemplate(raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: args: %w", vNode.Line, err)
			}
			st.Args = ct
		case "result":
			if vNode.Kind != yaml.ScalarNode || !isValidIdent(vNode.Value) {
				return nil, fmt.Errorf("workflows yaml line %d: result must be a valid variable identifier", vNode.Line)
			}
			st.Result = vNode.Value
		case "switch":
			branches, err := parseSwitchNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Switch = branches
		case "next":
			if vNode.Kind != yaml.ScalarNode || strings.TrimSpace(vNode.Value) == "" {
				return nil, fmt.Errorf("workflows yaml line %d: next must be a step name", vNode.Line)
			}
			st.Next = strings.TrimSpace(vNode.Value)
		case "return":
			st.HasRet = true
			raw, err := nodeToAny(vNode)
			if err != nil {
				return nil, err
			}
			ct, err := compileTemplate(raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: return: %w", vNode.Line, err)
			}
			st.Return = ct
		case "raise":
			st.HasRaise = true
			raw, err := nodeToAny(vNode)
			if err != nil {
				return nil, err
			}
			ct, err := compileTemplate(raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: raise: %w", vNode.Line, err)
			}
			st.Raise = ct
		case "try":
			tr, err := parseTryNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Try = tr
		case "retry":
			rt, err := parseRetryNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Retry = rt
		case "except":
			ex, err := parseExceptNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Except = ex
		case "parallel":
			par, err := parseParallelNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Parallel = par
		case "for":
			fl, err := parseForNode(vNode)
			if err != nil {
				return nil, err
			}
			st.For = fl
		case "steps":
			subSteps, idx, err := parseStepsNode(vNode)
			if err != nil {
				return nil, err
			}
			st.Steps = subSteps
			st.StepIdx = idx
		}
	}
	if (st.Retry != nil || st.Except != nil) && st.Try == nil {
		return nil, fmt.Errorf("workflows yaml line %d: retry/except require try in step %q", node.Line, name)
	}
	if st.Args != nil && st.Call == "" {
		return nil, fmt.Errorf("workflows yaml line %d: args requires call in step %q", node.Line, name)
	}
	if st.Result != "" && st.Call == "" {
		return nil, fmt.Errorf("workflows yaml line %d: result requires call in step %q", node.Line, name)
	}
	return st, nil
}

func parseAssignNode(node *yaml.Node) ([]AssignStmt, error) {
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("workflows yaml line %d: assign must be a list", node.Line)
	}
	out := make([]AssignStmt, 0, len(node.Content))
	for _, item := range node.Content {
		if item.Kind != yaml.MappingNode || len(item.Content) != 2 {
			return nil, fmt.Errorf("workflows yaml line %d: assign item must be a single-key mapping", item.Line)
		}
		lhsStr := strings.TrimSpace(item.Content[0].Value)
		target, err := parseAssignTarget(lhsStr)
		if err != nil {
			return nil, fmt.Errorf("workflows yaml line %d: %w", item.Line, err)
		}
		raw, err := nodeToAny(item.Content[1])
		if err != nil {
			return nil, err
		}
		ct, err := compileTemplate(raw)
		if err != nil {
			return nil, fmt.Errorf("workflows yaml line %d: assign %q: %w", item.Line, lhsStr, err)
		}
		out = append(out, AssignStmt{Target: target, Expr: ct})
	}
	return out, nil
}

func parseAssignTarget(lhs string) (AssignTarget, error) {
	p := &exprParser{tokens: nil}
	toks, err := tokenizeExpr(lhs)
	if err != nil {
		return AssignTarget{}, fmt.Errorf("invalid assign target %q: %w", lhs, err)
	}
	p.tokens = toks
	if len(toks) == 0 || toks[0].kind != tokIdent {
		return AssignTarget{}, fmt.Errorf("invalid assign target %q", lhs)
	}
	target := AssignTarget{Root: toks[0].val}
	p.pos = 1
	for p.pos < len(toks) {
		switch toks[p.pos].kind {
		case tokDot:
			p.pos++
			if p.pos >= len(toks) || !isFieldNameToken(toks[p.pos].kind) {
				return AssignTarget{}, fmt.Errorf("invalid field in assign target %q", lhs)
			}
			target.Segs = append(target.Segs, AssignSeg{Field: toks[p.pos].val})
			p.pos++
		case tokLBrack:
			p.pos++
			idxExpr, err := p.parseOr()
			if err != nil {
				return AssignTarget{}, fmt.Errorf("invalid index in assign target %q: %w", lhs, err)
			}
			if p.pos >= len(toks) || toks[p.pos].kind != tokRBrack {
				return AssignTarget{}, fmt.Errorf("unclosed '[' in assign target %q", lhs)
			}
			p.pos++
			target.Segs = append(target.Segs, AssignSeg{Index: idxExpr})
		default:
			return AssignTarget{}, fmt.Errorf("unexpected token %q in assign target %q", toks[p.pos].val, lhs)
		}
	}
	return target, nil
}

func parseSwitchNode(node *yaml.Node) ([]SwitchBranchAST, error) {
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("workflows yaml line %d: switch must be a list", node.Line)
	}
	branches := make([]SwitchBranchAST, 0, len(node.Content))
	for _, bNode := range node.Content {
		if bNode.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("workflows yaml line %d: switch branch must be a mapping", bNode.Line)
		}
		var br SwitchBranchAST
		hasCond := false
		for i := 0; i < len(bNode.Content); i += 2 {
			k := bNode.Content[i].Value
			v := bNode.Content[i+1]
			switch k {
			case "condition":
				hasCond = true
				raw, err := nodeToAny(v)
				if err != nil {
					return nil, err
				}
				ct, err := compileTemplate(raw)
				if err != nil {
					return nil, fmt.Errorf("workflows yaml line %d: switch condition: %w", v.Line, err)
				}
				br.Condition = ct
			case "assign":
				stmts, err := parseAssignNode(v)
				if err != nil {
					return nil, err
				}
				br.Assign = stmts
			case "next":
				if v.Kind != yaml.ScalarNode || strings.TrimSpace(v.Value) == "" {
					return nil, fmt.Errorf("workflows yaml line %d: switch next must be a step name", v.Line)
				}
				br.Next = strings.TrimSpace(v.Value)
			case "return":
				br.HasRet = true
				raw, err := nodeToAny(v)
				if err != nil {
					return nil, err
				}
				ct, err := compileTemplate(raw)
				if err != nil {
					return nil, fmt.Errorf("workflows yaml line %d: switch return: %w", v.Line, err)
				}
				br.Return = ct
			case "raise":
				br.HasRaise = true
				raw, err := nodeToAny(v)
				if err != nil {
					return nil, err
				}
				ct, err := compileTemplate(raw)
				if err != nil {
					return nil, fmt.Errorf("workflows yaml line %d: switch raise: %w", v.Line, err)
				}
				br.Raise = ct
			default:
				return nil, fmt.Errorf("workflows yaml line %d: unsupported key %q in switch branch", bNode.Content[i].Line, k)
			}
		}
		if !hasCond {
			return nil, fmt.Errorf("workflows yaml line %d: switch branch missing condition", bNode.Line)
		}
		branches = append(branches, br)
	}
	return branches, nil
}

func parseTryNode(node *yaml.Node) (*TryAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: try must be a mapping", node.Line)
	}
	// try can have steps: [...] or inline single step fields
	hasStepsKey := false
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == "steps" {
			hasStepsKey = true
			if len(node.Content) != 2 {
				return nil, fmt.Errorf("workflows yaml line %d: try with steps cannot mix inline step keys", node.Line)
			}
			steps, idx, err := parseStepsNode(node.Content[i+1])
			if err != nil {
				return nil, err
			}
			return &TryAST{Steps: steps, StepIdx: idx}, nil
		}
	}
	if !hasStepsKey {
		st, err := parseStepBody("try_inline", node)
		if err != nil {
			return nil, err
		}
		return &TryAST{Steps: []*StepAST{st}, StepIdx: map[string]int{"try_inline": 0}}, nil
	}
	return nil, fmt.Errorf("workflows yaml line %d: invalid try block", node.Line)
}

func parseRetryNode(node *yaml.Node) (*RetryAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: retry must be a mapping", node.Line)
	}
	rt := &RetryAST{MaxRetries: 3, InitialDelay: 1, MaxDelay: 60, Multiplier: 1.5}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i].Value
		v := node.Content[i+1]
		switch k {
		case "predicate":
			raw, err := nodeToAny(v)
			if err != nil {
				return nil, err
			}
			ct, err := compileTemplate(raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: retry predicate: %w", v.Line, err)
			}
			rt.Predicate = ct
		case "max_retries":
			n, err := strconv.Atoi(v.Value)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("workflows yaml line %d: invalid max_retries %q", v.Line, v.Value)
			}
			rt.MaxRetries = n
		case "backoff":
			if v.Kind != yaml.MappingNode {
				return nil, fmt.Errorf("workflows yaml line %d: backoff must be a mapping", v.Line)
			}
			for j := 0; j < len(v.Content); j += 2 {
				bk := v.Content[j].Value
				bv := v.Content[j+1].Value
				switch bk {
				case "initial_delay":
					f, err := strconv.ParseFloat(bv, 64)
					if err != nil {
						return nil, fmt.Errorf("workflows yaml line %d: invalid initial_delay %q", v.Content[j+1].Line, bv)
					}
					rt.InitialDelay = f
				case "max_delay":
					f, err := strconv.ParseFloat(bv, 64)
					if err != nil {
						return nil, fmt.Errorf("workflows yaml line %d: invalid max_delay %q", v.Content[j+1].Line, bv)
					}
					rt.MaxDelay = f
				case "multiplier":
					f, err := strconv.ParseFloat(bv, 64)
					if err != nil {
						return nil, fmt.Errorf("workflows yaml line %d: invalid multiplier %q", v.Content[j+1].Line, bv)
					}
					rt.Multiplier = f
				default:
					return nil, fmt.Errorf("workflows yaml line %d: unknown backoff field %q", v.Content[j].Line, bk)
				}
			}
		default:
			return nil, fmt.Errorf("workflows yaml line %d: unknown retry field %q", node.Content[i].Line, k)
		}
	}
	return rt, nil
}

func parseExceptNode(node *yaml.Node) (*ExceptAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: except must be a mapping", node.Line)
	}
	ex := &ExceptAST{As: "e"}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i].Value
		v := node.Content[i+1]
		switch k {
		case "as":
			if v.Kind != yaml.ScalarNode || !isValidIdent(v.Value) {
				return nil, fmt.Errorf("workflows yaml line %d: except.as must be an identifier", v.Line)
			}
			ex.As = v.Value
		case "steps":
			steps, idx, err := parseStepsNode(v)
			if err != nil {
				return nil, err
			}
			ex.Steps = steps
			ex.StepIdx = idx
		default:
			return nil, fmt.Errorf("workflows yaml line %d: unknown except field %q", node.Content[i].Line, k)
		}
	}
	if len(ex.Steps) == 0 {
		return nil, fmt.Errorf("workflows yaml line %d: except requires steps", node.Line)
	}
	return ex, nil
}

func parseParallelNode(node *yaml.Node) (*ParallelAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: parallel must be a mapping", node.Line)
	}
	par := &ParallelAST{}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i].Value
		v := node.Content[i+1]
		switch k {
		case "shared":
			if v.Kind != yaml.SequenceNode {
				return nil, fmt.Errorf("workflows yaml line %d: shared must be a list", v.Line)
			}
			for _, sNode := range v.Content {
				if !isValidIdent(sNode.Value) {
					return nil, fmt.Errorf("workflows yaml line %d: invalid shared var %q", sNode.Line, sNode.Value)
				}
				par.Shared = append(par.Shared, sNode.Value)
			}
		case "concurrency_limit":
			n, err := strconv.Atoi(v.Value)
			if err != nil || n < 1 {
				return nil, fmt.Errorf("workflows yaml line %d: invalid concurrency_limit %q", v.Line, v.Value)
			}
			par.ConcurrencyLimit = n
		case "branches":
			if v.Kind != yaml.SequenceNode {
				return nil, fmt.Errorf("workflows yaml line %d: branches must be a list", v.Line)
			}
			for _, bItem := range v.Content {
				if bItem.Kind != yaml.MappingNode || len(bItem.Content) != 2 {
					return nil, fmt.Errorf("workflows yaml line %d: branch must be a single-key mapping", bItem.Line)
				}
				bName := bItem.Content[0].Value
				bBody := bItem.Content[1]
				if bBody.Kind != yaml.MappingNode {
					return nil, fmt.Errorf("workflows yaml line %d: branch %q body must be a mapping", bBody.Line, bName)
				}
				var br BranchAST
				br.Name = bName
				for j := 0; j < len(bBody.Content); j += 2 {
					if bBody.Content[j].Value != "steps" {
						return nil, fmt.Errorf("workflows yaml line %d: branch %q only supports steps", bBody.Content[j].Line, bName)
					}
					steps, idx, err := parseStepsNode(bBody.Content[j+1])
					if err != nil {
						return nil, err
					}
					br.Steps = steps
					br.StepIdx = idx
				}
				if len(br.Steps) == 0 {
					return nil, fmt.Errorf("workflows yaml line %d: branch %q missing steps", bItem.Line, bName)
				}
				par.Branches = append(par.Branches, &br)
			}
		case "for":
			fl, err := parseForNode(v)
			if err != nil {
				return nil, err
			}
			par.For = fl
		default:
			return nil, fmt.Errorf("workflows yaml line %d: unknown parallel field %q", node.Content[i].Line, k)
		}
	}
	if len(par.Branches) > 0 && par.For != nil {
		return nil, fmt.Errorf("workflows yaml line %d: parallel cannot specify both branches and for", node.Line)
	}
	if len(par.Branches) == 0 && par.For == nil {
		return nil, fmt.Errorf("workflows yaml line %d: parallel requires branches or for", node.Line)
	}
	return par, nil
}

func parseForNode(node *yaml.Node) (*ForAST, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflows yaml line %d: for must be a mapping", node.Line)
	}
	fl := &ForAST{}
	for i := 0; i < len(node.Content); i += 2 {
		k := node.Content[i].Value
		v := node.Content[i+1]
		switch k {
		case "value":
			if !isValidIdent(v.Value) {
				return nil, fmt.Errorf("workflows yaml line %d: for.value must be an identifier", v.Line)
			}
			fl.ValueVar = v.Value
		case "index":
			if !isValidIdent(v.Value) {
				return nil, fmt.Errorf("workflows yaml line %d: for.index must be an identifier", v.Line)
			}
			fl.IndexVar = v.Value
		case "in":
			raw, err := nodeToAny(v)
			if err != nil {
				return nil, err
			}
			ct, err := compileTemplate(raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: for.in: %w", v.Line, err)
			}
			fl.In = ct
		case "range":
			if v.Kind != yaml.SequenceNode || len(v.Content) != 2 {
				return nil, fmt.Errorf("workflows yaml line %d: for.range must be a 2-element list", v.Line)
			}
			r0Raw, err := nodeToAny(v.Content[0])
			if err != nil {
				return nil, err
			}
			r1Raw, err := nodeToAny(v.Content[1])
			if err != nil {
				return nil, err
			}
			c0, err := compileTemplate(r0Raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: for.range[0]: %w", v.Content[0].Line, err)
			}
			c1, err := compileTemplate(r1Raw)
			if err != nil {
				return nil, fmt.Errorf("workflows yaml line %d: for.range[1]: %w", v.Content[1].Line, err)
			}
			fl.Range = &[2]*compiledTemplate{c0, c1}
		case "steps":
			steps, idx, err := parseStepsNode(v)
			if err != nil {
				return nil, err
			}
			fl.Steps = steps
			fl.StepIdx = idx
		default:
			return nil, fmt.Errorf("workflows yaml line %d: unknown for field %q", node.Content[i].Line, k)
		}
	}
	if fl.ValueVar == "" {
		return nil, fmt.Errorf("workflows yaml line %d: for requires value", node.Line)
	}
	if fl.In == nil && fl.Range == nil {
		return nil, fmt.Errorf("workflows yaml line %d: for requires in or range", node.Line)
	}
	if len(fl.Steps) == 0 {
		return nil, fmt.Errorf("workflows yaml line %d: for requires steps", node.Line)
	}
	return fl, nil
}

func validateWorkflowProgram(prog *WorkflowProgram) error {
	for _, sub := range prog.Subworkflows {
		if err := validateStepsBlock(prog, sub.Steps, sub.StepIndex, nil); err != nil {
			return err
		}
	}
	return nil
}

func mergeVisibleSteps(outer, inner map[string]int) map[string]int {
	out := make(map[string]int, len(outer)+len(inner))
	for k, v := range outer {
		out[k] = v
	}
	for k, v := range inner {
		out[k] = v
	}
	return out
}

func validateStepsBlock(prog *WorkflowProgram, steps []*StepAST, idx map[string]int, outerVisible map[string]int) error {
	visible := mergeVisibleSteps(outerVisible, idx)
	for _, st := range steps {
		if st.Call != "" {
			if !stdlibCallTargets[st.Call] {
				if _, ok := prog.Subworkflows[st.Call]; !ok {
					return fmt.Errorf("workflows yaml line %d: unknown call target %q in step %q", st.Line, st.Call, st.Name)
				}
			}
		}
		if st.Next != "" {
			if err := checkNextTarget(st.Next, visible, st.Line, st.Name); err != nil {
				return err
			}
		}
		for _, br := range st.Switch {
			if br.Next != "" {
				if err := checkNextTarget(br.Next, visible, st.Line, st.Name); err != nil {
					return err
				}
			}
		}
		if st.Try != nil {
			if err := validateStepsBlock(prog, st.Try.Steps, st.Try.StepIdx, visible); err != nil {
				return err
			}
		}
		if st.Except != nil {
			if err := validateStepsBlock(prog, st.Except.Steps, st.Except.StepIdx, visible); err != nil {
				return err
			}
		}
		if st.Parallel != nil {
			for _, br := range st.Parallel.Branches {
				if err := validateStepsBlock(prog, br.Steps, br.StepIdx, nil); err != nil {
					return err
				}
			}
			if st.Parallel.For != nil {
				if err := validateStepsBlock(prog, st.Parallel.For.Steps, st.Parallel.For.StepIdx, nil); err != nil {
					return err
				}
			}
		}
		if st.For != nil {
			if err := validateStepsBlock(prog, st.For.Steps, st.For.StepIdx, nil); err != nil {
				return err
			}
		}
		if len(st.Steps) > 0 {
			if err := validateStepsBlock(prog, st.Steps, st.StepIdx, visible); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkNextTarget(target string, idx map[string]int, line int, stepName string) error {
	if target == "end" || target == "continue" || target == "break" {
		return nil
	}
	if _, ok := idx[target]; !ok {
		return fmt.Errorf("workflows yaml line %d: step %q next target %q does not exist in block", line, stepName, target)
	}
	return nil
}

func nodeToAny(n *yaml.Node) (any, error) {
	switch n.Kind {
	case yaml.AliasNode:
		if n.Alias != nil {
			return nodeToAny(n.Alias)
		}
		return nil, nil
	case yaml.ScalarNode:
		switch n.Tag {
		case "!!null":
			return nil, nil
		case "!!bool":
			return n.Value == "true" || n.Value == "True" || n.Value == "TRUE", nil
		case "!!int":
			v, err := strconv.ParseInt(n.Value, 0, 64)
			if err != nil {
				f, ferr := strconv.ParseFloat(n.Value, 64)
				if ferr != nil {
					return n.Value, nil
				}
				return f, nil
			}
			return v, nil
		case "!!float":
			f, err := strconv.ParseFloat(n.Value, 64)
			if err != nil {
				return n.Value, nil
			}
			return f, nil
		default:
			return n.Value, nil
		}
	case yaml.SequenceNode:
		out := make([]any, 0, len(n.Content))
		for _, c := range n.Content {
			v, err := nodeToAny(c)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case yaml.MappingNode:
		out := make(map[string]any, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i].Value
			v, err := nodeToAny(n.Content[i+1])
			if err != nil {
				return nil, err
			}
			out[k] = v
		}
		return out, nil
	default:
		return nil, nil
	}
}

func isValidIdent(s string) bool {
	if s == "" {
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

// ---------- Template & Expression Compiler ----------

type compiledTemplate struct {
	literal     any
	hasLiteral  bool
	singleExpr  exprNode
	interpParts []interpPart
	listItems   []*compiledTemplate
	mapEntries  []compiledMapEntry
}

type interpPart struct {
	lit  string
	expr exprNode
}

type compiledMapEntry struct {
	key string
	val *compiledTemplate
}

func compileTemplate(v any) (*compiledTemplate, error) {
	switch val := v.(type) {
	case string:
		if !strings.Contains(val, "${") {
			return &compiledTemplate{literal: val, hasLiteral: true}, nil
		}
		parts, isSingle, err := splitTemplateExprs(val)
		if err != nil {
			return nil, err
		}
		if isSingle && len(parts) == 1 && parts[0].expr != nil {
			return &compiledTemplate{singleExpr: parts[0].expr}, nil
		}
		return &compiledTemplate{interpParts: parts}, nil
	case []any:
		items := make([]*compiledTemplate, len(val))
		for i, item := range val {
			ct, err := compileTemplate(item)
			if err != nil {
				return nil, err
			}
			items[i] = ct
		}
		return &compiledTemplate{listItems: items}, nil
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		entries := make([]compiledMapEntry, 0, len(keys))
		for _, k := range keys {
			ct, err := compileTemplate(val[k])
			if err != nil {
				return nil, err
			}
			entries = append(entries, compiledMapEntry{key: k, val: ct})
		}
		return &compiledTemplate{mapEntries: entries}, nil
	default:
		return &compiledTemplate{literal: val, hasLiteral: true}, nil
	}
}

func splitTemplateExprs(s string) ([]interpPart, bool, error) {
	var parts []interpPart
	i := 0
	for i < len(s) {
		idx := strings.Index(s[i:], "${")
		if idx < 0 {
			if i < len(s) {
				parts = append(parts, interpPart{lit: s[i:]})
			}
			break
		}
		if idx > 0 {
			parts = append(parts, interpPart{lit: s[i : i+idx]})
		}
		exprStart := i + idx + 2
		exprEnd, err := findMatchingExprBrace(s, exprStart)
		if err != nil {
			return nil, false, err
		}
		inner := s[exprStart:exprEnd]
		node, err := parseExpr(inner)
		if err != nil {
			return nil, false, fmt.Errorf("expression ${%s}: %w", inner, err)
		}
		parts = append(parts, interpPart{expr: node})
		i = exprEnd + 1
	}
	isSingle := len(parts) == 1 && parts[0].expr != nil && strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}")
	return parts, isSingle, nil
}

func findMatchingExprBrace(s string, start int) (int, error) {
	depth := 1
	inSingle := false
	inDouble := false
	escaped := false
	for i := start; i < len(s); i++ {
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
		if ch == '{' {
			depth++
		} else if ch == '}' {
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return -1, fmt.Errorf("unterminated ${...} expression")
}

// ---------- Expression Tokenizer & AST ----------

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokInt
	tokFloat
	tokString
	tokBool
	tokNull
	tokAnd
	tokOr
	tokNot
	tokIn
	tokEq
	tokNeq
	tokLt
	tokLte
	tokGt
	tokGte
	tokPlus
	tokMinus
	tokMul
	tokDiv
	tokIntDiv
	tokMod
	tokLParen
	tokRParen
	tokLBrack
	tokRBrack
	tokLBrace
	tokRBrace
	tokDot
	tokColon
	tokComma
)

type exprToken struct {
	kind tokKind
	val  string
}

func tokenizeExpr(src string) ([]exprToken, error) {
	var toks []exprToken
	i := 0
	for i < len(src) {
		ch := src[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		switch ch {
		case '(':
			toks = append(toks, exprToken{tokLParen, "("})
			i++
		case ')':
			toks = append(toks, exprToken{tokRParen, ")"})
			i++
		case '[':
			toks = append(toks, exprToken{tokLBrack, "["})
			i++
		case ']':
			toks = append(toks, exprToken{tokRBrack, "]"})
			i++
		case '{':
			toks = append(toks, exprToken{tokLBrace, "{"})
			i++
		case '}':
			toks = append(toks, exprToken{tokRBrace, "}"})
			i++
		case '.':
			toks = append(toks, exprToken{tokDot, "."})
			i++
		case ':':
			toks = append(toks, exprToken{tokColon, ":"})
			i++
		case ',':
			toks = append(toks, exprToken{tokComma, ","})
			i++
		case '+':
			toks = append(toks, exprToken{tokPlus, "+"})
			i++
		case '-':
			toks = append(toks, exprToken{tokMinus, "-"})
			i++
		case '*':
			toks = append(toks, exprToken{tokMul, "*"})
			i++
		case '%':
			toks = append(toks, exprToken{tokMod, "%"})
			i++
		case '/':
			if i+1 < len(src) && src[i+1] == '/' {
				toks = append(toks, exprToken{tokIntDiv, "//"})
				i += 2
			} else {
				toks = append(toks, exprToken{tokDiv, "/"})
				i++
			}
		case '=':
			if i+1 < len(src) && src[i+1] == '=' {
				toks = append(toks, exprToken{tokEq, "=="})
				i += 2
			} else {
				return nil, fmt.Errorf("unexpected '=' in expression")
			}
		case '!':
			if i+1 < len(src) && src[i+1] == '=' {
				toks = append(toks, exprToken{tokNeq, "!="})
				i += 2
			} else {
				return nil, fmt.Errorf("unexpected '!' in expression")
			}
		case '<':
			if i+1 < len(src) && src[i+1] == '=' {
				toks = append(toks, exprToken{tokLte, "<="})
				i += 2
			} else {
				toks = append(toks, exprToken{tokLt, "<"})
				i++
			}
		case '>':
			if i+1 < len(src) && src[i+1] == '=' {
				toks = append(toks, exprToken{tokGte, ">="})
				i += 2
			} else {
				toks = append(toks, exprToken{tokGt, ">"})
				i++
			}
		case '"', '\'':
			str, nextIdx, err := scanQuotedString(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, exprToken{tokString, str})
			i = nextIdx
		default:
			if ch >= '0' && ch <= '9' {
				numStr, isFloat, nextIdx := scanNumber(src, i)
				if isFloat {
					toks = append(toks, exprToken{tokFloat, numStr})
				} else {
					toks = append(toks, exprToken{tokInt, numStr})
				}
				i = nextIdx
			} else if isIdentStart(ch) {
				start := i
				i++
				for i < len(src) && isIdentCont(src[i]) {
					i++
				}
				word := src[start:i]
				switch word {
				case "true", "false":
					toks = append(toks, exprToken{tokBool, word})
				case "null":
					toks = append(toks, exprToken{tokNull, word})
				case "and":
					toks = append(toks, exprToken{tokAnd, word})
				case "or":
					toks = append(toks, exprToken{tokOr, word})
				case "not":
					toks = append(toks, exprToken{tokNot, word})
				case "in":
					toks = append(toks, exprToken{tokIn, word})
				default:
					toks = append(toks, exprToken{tokIdent, word})
				}
			} else {
				return nil, fmt.Errorf("unexpected character %q in expression", ch)
			}
		}
	}
	return toks, nil
}

func scanQuotedString(src string, start int) (string, int, error) {
	quote := src[start]
	var b strings.Builder
	i := start + 1
	for i < len(src) {
		ch := src[i]
		if ch == quote {
			return b.String(), i + 1, nil
		}
		if ch == '\\' {
			i++
			if i >= len(src) {
				return "", 0, fmt.Errorf("unterminated escape sequence")
			}
			esc := src[i]
			switch esc {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case '\\', '"', '\'', '/':
				b.WriteByte(esc)
			case 'u':
				if i+4 >= len(src) {
					return "", 0, fmt.Errorf("invalid \\u escape")
				}
				code, err := strconv.ParseUint(src[i+1:i+5], 16, 32)
				if err != nil {
					return "", 0, fmt.Errorf("invalid \\u escape: %w", err)
				}
				b.WriteRune(rune(code))
				i += 4
			default:
				b.WriteByte(esc)
			}
			i++
			continue
		}
		b.WriteByte(ch)
		i++
	}
	return "", 0, fmt.Errorf("unterminated string literal")
}

func scanNumber(src string, start int) (string, bool, int) {
	i := start
	isFloat := false
	for i < len(src) && src[i] >= '0' && src[i] <= '9' {
		i++
	}
	if i < len(src) && src[i] == '.' && i+1 < len(src) && src[i+1] >= '0' && src[i+1] <= '9' {
		isFloat = true
		i++
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
		isFloat = true
		i++
		if i < len(src) && (src[i] == '+' || src[i] == '-') {
			i++
		}
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	return src[start:i], isFloat, i
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

type exprNode interface {
	eval(rt *evalRuntime, sc *evalScope) (any, error)
}

type litNode struct{ val any }

func (n litNode) eval(_ *evalRuntime, _ *evalScope) (any, error) { return cloneValue(n.val), nil }

type identNode struct{ name string }

func (n identNode) eval(_ *evalRuntime, sc *evalScope) (any, error) {
	v, ok := sc.get(n.name)
	if !ok {
		return nil, &keyError{msg: fmt.Sprintf("undefined variable %q", n.name)}
	}
	return cloneValue(v), nil
}

type listNode struct{ items []exprNode }

func (n listNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	out := make([]any, len(n.items))
	for i, it := range n.items {
		v, err := it.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

type mapPairNode struct {
	litKey  string
	hasLit  bool
	keyExpr exprNode
	valExpr exprNode
}

type mapLitNode struct{ pairs []mapPairNode }

func (n mapLitNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	out := make(map[string]any, len(n.pairs))
	for _, p := range n.pairs {
		k := p.litKey
		if !p.hasLit {
			kv, err := p.keyExpr.eval(rt, sc)
			if err != nil {
				return nil, err
			}
			ks, ok := kv.(string)
			if !ok {
				ks = toStringVal(kv)
			}
			k = ks
		}
		vv, err := p.valExpr.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		out[k] = vv
	}
	return out, nil
}

type fieldAccessNode struct {
	base  exprNode
	field string
}

func (n fieldAccessNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	bv, err := n.base.eval(rt, sc)
	if err != nil {
		return nil, err
	}
	m, ok := bv.(map[string]any)
	if !ok {
		return nil, &keyError{msg: fmt.Sprintf("cannot access field %q on %s", n.field, cwTypeName(bv))}
	}
	v, exists := m[n.field]
	if !exists {
		return nil, &keyError{msg: fmt.Sprintf("key %q not found", n.field)}
	}
	return v, nil
}

type indexAccessNode struct {
	base  exprNode
	index exprNode
}

func (n indexAccessNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	bv, err := n.base.eval(rt, sc)
	if err != nil {
		return nil, err
	}
	iv, err := n.index.eval(rt, sc)
	if err != nil {
		return nil, err
	}
	switch col := bv.(type) {
	case map[string]any:
		ks, ok := iv.(string)
		if !ok {
			ks = toStringVal(iv)
		}
		v, exists := col[ks]
		if !exists {
			return nil, &keyError{msg: fmt.Sprintf("key %q not found", ks)}
		}
		return v, nil
	case []any:
		idx, ok := toInt64(iv)
		if !ok {
			return nil, fmt.Errorf("list index must be integer, got %s", cwTypeName(iv))
		}
		if idx < 0 {
			idx += int64(len(col))
		}
		if idx < 0 || idx >= int64(len(col)) {
			return nil, &keyError{msg: fmt.Sprintf("list index %d out of range (len=%d)", idx, len(col))}
		}
		return col[idx], nil
	case string:
		idx, ok := toInt64(iv)
		if !ok {
			return nil, fmt.Errorf("string index must be integer")
		}
		runes := []rune(col)
		if idx < 0 || idx >= int64(len(runes)) {
			return nil, &keyError{msg: fmt.Sprintf("string index %d out of range", idx)}
		}
		return string(runes[idx]), nil
	default:
		return nil, &keyError{msg: fmt.Sprintf("cannot index %s", cwTypeName(bv))}
	}
}

type unaryNode struct {
	op   tokKind
	expr exprNode
}

func (n unaryNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	v, err := n.expr.eval(rt, sc)
	if err != nil {
		return nil, err
	}
	switch n.op {
	case tokNot:
		return !isTruthy(v), nil
	case tokMinus:
		if iv, ok := v.(int64); ok {
			return -iv, nil
		}
		if fv, ok := toFloat64(v); ok {
			return -fv, nil
		}
		return nil, fmt.Errorf("unary '-' requires number, got %s", cwTypeName(v))
	case tokPlus:
		return v, nil
	}
	return nil, fmt.Errorf("unsupported unary op")
}

type binaryNode struct {
	op    tokKind
	left  exprNode
	right exprNode
}

func (n binaryNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	if n.op == tokAnd {
		lv, err := n.left.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		if !isTruthy(lv) {
			return false, nil
		}
		rv, err := n.right.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		return isTruthy(rv), nil
	}
	if n.op == tokOr {
		lv, err := n.left.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		if isTruthy(lv) {
			return true, nil
		}
		rv, err := n.right.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		return isTruthy(rv), nil
	}

	lv, err := n.left.eval(rt, sc)
	if err != nil {
		return nil, err
	}
	rv, err := n.right.eval(rt, sc)
	if err != nil {
		return nil, err
	}

	switch n.op {
	case tokEq:
		return valuesEqual(lv, rv), nil
	case tokNeq:
		return !valuesEqual(lv, rv), nil
	case tokIn:
		return evalInOp(lv, rv)
	case tokLt, tokLte, tokGt, tokGte:
		cmp, err := compareValues(lv, rv)
		if err != nil {
			return nil, err
		}
		switch n.op {
		case tokLt:
			return cmp < 0, nil
		case tokLte:
			return cmp <= 0, nil
		case tokGt:
			return cmp > 0, nil
		case tokGte:
			return cmp >= 0, nil
		}
	case tokPlus:
		if ls, ok := lv.(string); ok {
			if rs, ok2 := rv.(string); ok2 {
				return ls + rs, nil
			}
			return nil, fmt.Errorf("cannot add %s and %s", cwTypeName(lv), cwTypeName(rv))
		}
		return evalNumericOp(lv, rv, tokPlus)
	case tokMinus, tokMul, tokDiv, tokIntDiv, tokMod:
		return evalNumericOp(lv, rv, n.op)
	}
	return nil, fmt.Errorf("unsupported binary op")
}

type funcCallNode struct {
	fnName string
	args   []exprNode
}

func (n funcCallNode) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	if n.fnName == "default" {
		if len(n.args) != 2 {
			return nil, fmt.Errorf("default() requires 2 arguments")
		}
		v, err := n.args[0].eval(rt, sc)
		if err != nil {
			var ke *keyError
			if errors.As(err, &ke) {
				return n.args[1].eval(rt, sc)
			}
			return nil, err
		}
		if v == nil {
			return n.args[1].eval(rt, sc)
		}
		return v, nil
	}
	evalArgs := make([]any, len(n.args))
	for i, a := range n.args {
		v, err := a.eval(rt, sc)
		if err != nil {
			return nil, err
		}
		evalArgs[i] = v
	}
	return callBuiltinFunc(n.fnName, evalArgs, rt)
}

type keyError struct{ msg string }

func (e *keyError) Error() string { return e.msg }

type exprParser struct {
	tokens []exprToken
	pos    int
}

func parseExpr(src string) (exprNode, error) {
	toks, err := tokenizeExpr(src)
	if err != nil {
		return nil, err
	}
	if len(toks) == 0 {
		return nil, fmt.Errorf("empty expression")
	}
	p := &exprParser{tokens: toks}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.pos < len(p.tokens) {
		return nil, fmt.Errorf("unexpected token %q", p.tokens[p.pos].val)
	}
	return node, nil
}

func (p *exprParser) peek() exprToken {
	if p.pos >= len(p.tokens) {
		return exprToken{kind: tokEOF}
	}
	return p.tokens[p.pos]
}

func (p *exprParser) parseOr() (exprNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokOr {
		p.pos++
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: tokOr, left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseAnd() (exprNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokAnd {
		p.pos++
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: tokAnd, left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseNot() (exprNode, error) {
	if p.peek().kind == tokNot {
		p.pos++
		sub, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return unaryNode{op: tokNot, expr: sub}, nil
	}
	return p.parseCompare()
}

func (p *exprParser) parseCompare() (exprNode, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	for {
		k := p.peek().kind
		if k == tokEq || k == tokNeq || k == tokLt || k == tokLte || k == tokGt || k == tokGte || k == tokIn {
			p.pos++
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			left = binaryNode{op: k, left: left, right: right}
		} else {
			break
		}
	}
	return left, nil
}

func (p *exprParser) parseAdd() (exprNode, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokPlus || p.peek().kind == tokMinus {
		op := p.peek().kind
		p.pos++
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: op, left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseMul() (exprNode, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		k := p.peek().kind
		if k == tokMul || k == tokDiv || k == tokIntDiv || k == tokMod {
			p.pos++
			right, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			left = binaryNode{op: k, left: left, right: right}
		} else {
			break
		}
	}
	return left, nil
}

func (p *exprParser) parseUnary() (exprNode, error) {
	if p.peek().kind == tokMinus || p.peek().kind == tokPlus {
		op := p.peek().kind
		p.pos++
		sub, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return unaryNode{op: op, expr: sub}, nil
	}
	return p.parsePostfix()
}

func isFieldNameToken(k tokKind) bool {
	switch k {
	case tokIdent, tokIn, tokAnd, tokOr, tokNot, tokBool, tokNull:
		return true
	default:
		return false
	}
}

func (p *exprParser) parsePostfix() (exprNode, error) {
	node, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		switch p.peek().kind {
		case tokDot:
			p.pos++
			if !isFieldNameToken(p.peek().kind) {
				return nil, fmt.Errorf("expected field name after '.'")
			}
			field := p.peek().val
			p.pos++
			node = fieldAccessNode{base: node, field: field}
		case tokLBrack:
			p.pos++
			idx, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			if p.peek().kind != tokRBrack {
				return nil, fmt.Errorf("expected ']'")
			}
			p.pos++
			node = indexAccessNode{base: node, index: idx}
		case tokLParen:
			fnName, ok := extractFuncName(node)
			if !ok {
				return nil, fmt.Errorf("invalid function call target")
			}
			p.pos++
			var args []exprNode
			if p.peek().kind != tokRParen {
				for {
					arg, err := p.parseOr()
					if err != nil {
						return nil, err
					}
					args = append(args, arg)
					if p.peek().kind == tokComma {
						p.pos++
						continue
					}
					break
				}
			}
			if p.peek().kind != tokRParen {
				return nil, fmt.Errorf("expected ')' after function args")
			}
			p.pos++
			node = funcCallNode{fnName: fnName, args: args}
		default:
			return node, nil
		}
	}
}

func extractFuncName(node exprNode) (string, bool) {
	switch n := node.(type) {
	case identNode:
		return n.name, true
	case fieldAccessNode:
		prefix, ok := extractFuncName(n.base)
		if !ok {
			return "", false
		}
		return prefix + "." + n.field, true
	default:
		return "", false
	}
}

func (p *exprParser) parsePrimary() (exprNode, error) {
	tok := p.peek()
	switch tok.kind {
	case tokInt:
		p.pos++
		v, err := strconv.ParseInt(tok.val, 10, 64)
		if err != nil {
			f, ferr := strconv.ParseFloat(tok.val, 64)
			if ferr != nil {
				return nil, err
			}
			return litNode{val: f}, nil
		}
		return litNode{val: v}, nil
	case tokFloat:
		p.pos++
		f, err := strconv.ParseFloat(tok.val, 64)
		if err != nil {
			return nil, err
		}
		return litNode{val: f}, nil
	case tokString:
		p.pos++
		return litNode{val: tok.val}, nil
	case tokBool:
		p.pos++
		return litNode{val: tok.val == "true"}, nil
	case tokNull:
		p.pos++
		return litNode{val: nil}, nil
	case tokIdent:
		p.pos++
		return identNode{name: tok.val}, nil
	case tokLParen:
		p.pos++
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tokRParen {
			return nil, fmt.Errorf("expected ')'")
		}
		p.pos++
		return inner, nil
	case tokLBrack:
		p.pos++
		var items []exprNode
		if p.peek().kind != tokRBrack {
			for {
				item, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				items = append(items, item)
				if p.peek().kind == tokComma {
					p.pos++
					if p.peek().kind == tokRBrack {
						break
					}
					continue
				}
				break
			}
		}
		if p.peek().kind != tokRBrack {
			return nil, fmt.Errorf("expected ']'")
		}
		p.pos++
		return listNode{items: items}, nil
	case tokLBrace:
		p.pos++
		var pairs []mapPairNode
		if p.peek().kind != tokRBrace {
			for {
				var pair mapPairNode
				switch p.peek().kind {
				case tokIdent:
					pair.litKey = p.peek().val
					pair.hasLit = true
					p.pos++
				case tokString:
					pair.litKey = p.peek().val
					pair.hasLit = true
					p.pos++
				default:
					ke, err := p.parseOr()
					if err != nil {
						return nil, err
					}
					pair.keyExpr = ke
				}
				if p.peek().kind != tokColon {
					return nil, fmt.Errorf("expected ':' in map literal")
				}
				p.pos++
				ve, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				pair.valExpr = ve
				pairs = append(pairs, pair)
				if p.peek().kind == tokComma {
					p.pos++
					if p.peek().kind == tokRBrace {
						break
					}
					continue
				}
				break
			}
		}
		if p.peek().kind != tokRBrace {
			return nil, fmt.Errorf("expected '}'")
		}
		p.pos++
		return mapLitNode{pairs: pairs}, nil
	default:
		return nil, fmt.Errorf("unexpected token %q in expression", tok.val)
	}
}

// ---------- Value Semantics & Builtins ----------

func (ct *compiledTemplate) eval(rt *evalRuntime, sc *evalScope) (any, error) {
	if ct == nil {
		return nil, nil
	}
	if ct.hasLiteral {
		return cloneValue(ct.literal), nil
	}
	if ct.singleExpr != nil {
		return ct.singleExpr.eval(rt, sc)
	}
	if ct.interpParts != nil {
		var b strings.Builder
		for _, p := range ct.interpParts {
			if p.expr != nil {
				v, err := p.expr.eval(rt, sc)
				if err != nil {
					return nil, err
				}
				b.WriteString(toStringVal(v))
			} else {
				b.WriteString(p.lit)
			}
		}
		return b.String(), nil
	}
	if ct.listItems != nil {
		out := make([]any, len(ct.listItems))
		for i, item := range ct.listItems {
			v, err := item.eval(rt, sc)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	}
	if ct.mapEntries != nil {
		out := make(map[string]any, len(ct.mapEntries))
		for _, ent := range ct.mapEntries {
			v, err := ent.val.eval(rt, sc)
			if err != nil {
				return nil, err
			}
			out[ent.key] = v
		}
		return out, nil
	}
	return nil, nil
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = cloneValue(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = cloneValue(val)
		}
		return out
	case []byte:
		cp := make([]byte, len(x))
		copy(cp, x)
		return cp
	default:
		return x
	}
}

func cwTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case int64:
		return "integer"
	case float64:
		return "double"
	case string:
		return "string"
	case []byte:
		return "bytes"
	case []any:
		return "list"
	case map[string]any:
		return "map"
	default:
		return fmt.Sprintf("%T", v)
	}
}

func isTruthy(v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case float64:
		return x != 0
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return i, err == nil
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func toStringVal(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprintf("%v", x)
		}
		return string(b)
	}
}

func valuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if ai, ok := a.(int64); ok {
		if bi, ok2 := b.(int64); ok2 {
			return ai == bi
		}
		if bf, ok2 := b.(float64); ok2 {
			return float64(ai) == bf
		}
	}
	if af, ok := a.(float64); ok {
		if bi, ok2 := b.(int64); ok2 {
			return af == float64(bi)
		}
		if bf, ok2 := b.(float64); ok2 {
			return af == bf
		}
	}
	switch ax := a.(type) {
	case []any:
		bx, ok := b.([]any)
		if !ok || len(ax) != len(bx) {
			return false
		}
		for i := range ax {
			if !valuesEqual(ax[i], bx[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bx, ok := b.(map[string]any)
		if !ok || len(ax) != len(bx) {
			return false
		}
		for k, av := range ax {
			bv, exists := bx[k]
			if !exists || !valuesEqual(av, bv) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a, b)
	}
}

func compareValues(a, b any) (int, error) {
	if as, ok := a.(string); ok {
		if bs, ok2 := b.(string); ok2 {
			return strings.Compare(as, bs), nil
		}
	}
	if af, ok := toFloat64(a); ok {
		if bf, ok2 := toFloat64(b); ok2 {
			switch {
			case af < bf:
				return -1, nil
			case af > bf:
				return 1, nil
			default:
				return 0, nil
			}
		}
	}
	return 0, fmt.Errorf("cannot compare %s and %s", cwTypeName(a), cwTypeName(b))
}

func evalInOp(needle, haystack any) (bool, error) {
	switch h := haystack.(type) {
	case []any:
		for _, item := range h {
			if valuesEqual(needle, item) {
				return true, nil
			}
		}
		return false, nil
	case map[string]any:
		ks, ok := needle.(string)
		if !ok {
			ks = toStringVal(needle)
		}
		_, exists := h[ks]
		return exists, nil
	case string:
		ns, ok := needle.(string)
		if !ok {
			ns = toStringVal(needle)
		}
		return strings.Contains(h, ns), nil
	default:
		return false, fmt.Errorf("'in' requires list, map, or string, got %s", cwTypeName(haystack))
	}
}

func evalNumericOp(lv, rv any, op tokKind) (any, error) {
	li, lIsInt := lv.(int64)
	ri, rIsInt := rv.(int64)
	if lIsInt && rIsInt && op != tokDiv {
		switch op {
		case tokPlus:
			return li + ri, nil
		case tokMinus:
			return li - ri, nil
		case tokMul:
			return li * ri, nil
		case tokIntDiv:
			if ri == 0 {
				return nil, fmt.Errorf("integer division by zero")
			}
			return li / ri, nil
		case tokMod:
			if ri == 0 {
				return nil, fmt.Errorf("modulo by zero")
			}
			return li % ri, nil
		}
	}
	lf, ok1 := toFloat64(lv)
	rf, ok2 := toFloat64(rv)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("numeric operator requires numbers, got %s and %s", cwTypeName(lv), cwTypeName(rv))
	}
	switch op {
	case tokPlus:
		return lf + rf, nil
	case tokMinus:
		return lf - rf, nil
	case tokMul:
		return lf * rf, nil
	case tokDiv:
		if rf == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return lf / rf, nil
	case tokIntDiv:
		if rf == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return int64(math.Floor(lf / rf)), nil
	case tokMod:
		if rf == 0 {
			return nil, fmt.Errorf("modulo by zero")
		}
		return int64(lf) % int64(rf), nil
	}
	return nil, fmt.Errorf("unsupported numeric operator")
}

func toBytesVal(v any) ([]byte, error) {
	switch x := v.(type) {
	case []byte:
		return x, nil
	case string:
		return []byte(x), nil
	default:
		return nil, fmt.Errorf("expected bytes or string, got %s", cwTypeName(v))
	}
}

func callBuiltinFunc(name string, args []any, rt *evalRuntime) (any, error) {
	switch name {
	case "get_type":
		if len(args) != 1 {
			return nil, fmt.Errorf("get_type() takes 1 arg")
		}
		return cwTypeName(args[0]), nil
	case "string":
		if len(args) != 1 {
			return nil, fmt.Errorf("string() takes 1 arg")
		}
		return toStringVal(args[0]), nil
	case "int":
		if len(args) != 1 {
			return nil, fmt.Errorf("int() takes 1 arg")
		}
		v, ok := toInt64(args[0])
		if !ok {
			return nil, fmt.Errorf("cannot convert %s to integer", cwTypeName(args[0]))
		}
		return v, nil
	case "double":
		if len(args) != 1 {
			return nil, fmt.Errorf("double() takes 1 arg")
		}
		v, ok := toFloat64(args[0])
		if !ok {
			return nil, fmt.Errorf("cannot convert %s to double", cwTypeName(args[0]))
		}
		return v, nil
	case "len":
		if len(args) != 1 {
			return nil, fmt.Errorf("len() takes 1 arg")
		}
		switch x := args[0].(type) {
		case []any:
			return int64(len(x)), nil
		case map[string]any:
			return int64(len(x)), nil
		case string:
			return int64(utf8.RuneCountInString(x)), nil
		case []byte:
			return int64(len(x)), nil
		default:
			return nil, fmt.Errorf("len() unsupported for %s", cwTypeName(args[0]))
		}
	case "keys":
		if len(args) != 1 {
			return nil, fmt.Errorf("keys() takes 1 arg")
		}
		m, ok := args[0].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("keys() requires map, got %s", cwTypeName(args[0]))
		}
		ks := make([]string, 0, len(m))
		for k := range m {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		out := make([]any, len(ks))
		for i, k := range ks {
			out[i] = k
		}
		return out, nil
	case "text.encode":
		if len(args) != 1 {
			return nil, fmt.Errorf("text.encode() takes 1 arg")
		}
		return []byte(toStringVal(args[0])), nil
	case "text.decode":
		if len(args) != 1 {
			return nil, fmt.Errorf("text.decode() takes 1 arg")
		}
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case "text.split":
		if len(args) != 2 {
			return nil, fmt.Errorf("text.split() takes 2 args")
		}
		parts := strings.Split(toStringVal(args[0]), toStringVal(args[1]))
		out := make([]any, len(parts))
		for i, p := range parts {
			out[i] = p
		}
		return out, nil
	case "text.replace_all":
		if len(args) != 3 {
			return nil, fmt.Errorf("text.replace_all() takes 3 args")
		}
		return strings.ReplaceAll(toStringVal(args[0]), toStringVal(args[1]), toStringVal(args[2])), nil
	case "text.match_regex":
		if len(args) != 2 {
			return nil, fmt.Errorf("text.match_regex() takes 2 args")
		}
		re, err := regexp.Compile(toStringVal(args[1]))
		if err != nil {
			return nil, fmt.Errorf("invalid regex: %w", err)
		}
		return re.MatchString(toStringVal(args[0])), nil
	case "text.find_all_regex":
		if len(args) != 2 {
			return nil, fmt.Errorf("text.find_all_regex() takes 2 args")
		}
		re, err := regexp.Compile(toStringVal(args[1]))
		if err != nil {
			return nil, fmt.Errorf("invalid regex: %w", err)
		}
		matches := re.FindAllString(toStringVal(args[0]), -1)
		out := make([]any, len(matches))
		for i, m := range matches {
			out[i] = m
		}
		return out, nil
	case "text.to_lower":
		return strings.ToLower(toStringVal(args[0])), nil
	case "text.to_upper":
		return strings.ToUpper(toStringVal(args[0])), nil
	case "text.trim_space":
		return strings.TrimSpace(toStringVal(args[0])), nil
	case "text.substring":
		if len(args) != 3 {
			return nil, fmt.Errorf("text.substring() takes 3 args")
		}
		runes := []rune(toStringVal(args[0]))
		s, ok1 := toInt64(args[1])
		e, ok2 := toInt64(args[2])
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("text.substring indices must be integers")
		}
		if s < 0 {
			s = 0
		}
		if e > int64(len(runes)) {
			e = int64(len(runes))
		}
		if s >= e {
			return "", nil
		}
		return string(runes[s:e]), nil
	case "json.decode":
		if len(args) != 1 {
			return nil, fmt.Errorf("json.decode() takes 1 arg")
		}
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		return decodeJSONPreservingInts(b)
	case "json.encode":
		if len(args) != 1 {
			return nil, fmt.Errorf("json.encode() takes 1 arg")
		}
		return json.Marshal(args[0])
	case "json.encode_to_string":
		if len(args) != 1 {
			return nil, fmt.Errorf("json.encode_to_string() takes 1 arg")
		}
		b, err := json.Marshal(args[0])
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case "list.concat":
		var out []any
		for _, a := range args {
			if a == nil {
				continue
			}
			lst, ok := a.([]any)
			if !ok {
				return nil, fmt.Errorf("list.concat() requires lists, got %s", cwTypeName(a))
			}
			for _, item := range lst {
				out = append(out, cloneValue(item))
			}
		}
		if out == nil {
			out = []any{}
		}
		return out, nil
	case "map.merge":
		out := make(map[string]any)
		for _, a := range args {
			if a == nil {
				continue
			}
			m, ok := a.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("map.merge() requires maps, got %s", cwTypeName(a))
			}
			for k, v := range m {
				out[k] = cloneValue(v)
			}
		}
		return out, nil
	case "map.get":
		if len(args) != 2 {
			return nil, fmt.Errorf("map.get() takes 2 args")
		}
		if args[0] == nil {
			return nil, nil
		}
		m, ok := args[0].(map[string]any)
		if !ok {
			return nil, nil
		}
		switch path := args[1].(type) {
		case string:
			v, exists := m[path]
			if !exists {
				return nil, nil
			}
			return cloneValue(v), nil
		case []any:
			var cur any = m
			for _, seg := range path {
				cm, ok := cur.(map[string]any)
				if !ok {
					return nil, nil
				}
				ks := toStringVal(seg)
				nxt, exists := cm[ks]
				if !exists {
					return nil, nil
				}
				cur = nxt
			}
			return cloneValue(cur), nil
		default:
			v, exists := m[toStringVal(path)]
			if !exists {
				return nil, nil
			}
			return cloneValue(v), nil
		}
	case "base64.encode":
		if len(args) != 1 {
			return nil, fmt.Errorf("base64.encode() takes 1 arg")
		}
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case "base64.decode":
		if len(args) != 1 {
			return nil, fmt.Errorf("base64.decode() takes 1 arg")
		}
		s := toStringVal(args[0])
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			b, err = base64.RawStdEncoding.DecodeString(s)
			if err != nil {
				return nil, err
			}
		}
		return b, nil
	case "hex.encode":
		if len(args) != 1 {
			return nil, fmt.Errorf("hex.encode() takes 1 arg")
		}
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		return hex.EncodeToString(b), nil
	case "hash.md5":
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		sum := md5.Sum(b)
		return sum[:], nil
	case "hash.sha1":
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		sum := sha1.Sum(b)
		return sum[:], nil
	case "hash.sha256":
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(b)
		return sum[:], nil
	case "hash.sha512":
		b, err := toBytesVal(args[0])
		if err != nil {
			return nil, err
		}
		sum := sha512.Sum512(b)
		return sum[:], nil
	case "math.floor":
		f, ok := toFloat64(args[0])
		if !ok {
			return nil, fmt.Errorf("math.floor requires number")
		}
		return int64(math.Floor(f)), nil
	case "math.ceil":
		f, ok := toFloat64(args[0])
		if !ok {
			return nil, fmt.Errorf("math.ceil requires number")
		}
		return int64(math.Ceil(f)), nil
	case "math.round":
		f, ok := toFloat64(args[0])
		if !ok {
			return nil, fmt.Errorf("math.round requires number")
		}
		return int64(math.Round(f)), nil
	case "math.abs":
		if iv, ok := args[0].(int64); ok {
			if iv < 0 {
				return -iv, nil
			}
			return iv, nil
		}
		f, ok := toFloat64(args[0])
		if !ok {
			return nil, fmt.Errorf("math.abs requires number")
		}
		return math.Abs(f), nil
	case "math.min":
		if len(args) == 0 {
			return nil, fmt.Errorf("math.min requires >= 1 arg")
		}
		best := args[0]
		for _, a := range args[1:] {
			cmp, err := compareValues(a, best)
			if err != nil {
				return nil, err
			}
			if cmp < 0 {
				best = a
			}
		}
		return best, nil
	case "math.max":
		if len(args) == 0 {
			return nil, fmt.Errorf("math.max requires >= 1 arg")
		}
		best := args[0]
		for _, a := range args[1:] {
			cmp, err := compareValues(a, best)
			if err != nil {
				return nil, err
			}
			if cmp > 0 {
				best = a
			}
		}
		return best, nil
	case "uuid.generate":
		var u [16]byte
		_, _ = rand.Read(u[:])
		u[6] = (u[6] & 0x0f) | 0x40
		u[8] = (u[8] & 0x3f) | 0x80
		return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16]), nil
	case "sys.get_env":
		if len(args) != 1 {
			return nil, fmt.Errorf("sys.get_env() takes 1 arg")
		}
		key := toStringVal(args[0])
		if rt != nil && rt.env != nil {
			if val, ok := rt.env[key]; ok {
				return val, nil
			}
		}
		return "", nil
	case "sys.now":
		return float64(time.Now().UTC().UnixNano()) / 1e9, nil
	case "time.parse":
		if len(args) != 1 {
			return nil, fmt.Errorf("time.parse() takes 1 arg")
		}
		tsStr := toStringVal(args[0])
		parsed, err := parseWorkflowTimestamp(tsStr)
		if err != nil {
			return nil, err
		}
		return float64(parsed.Unix()) + float64(parsed.Nanosecond())/1e9, nil
	default:
		return nil, fmt.Errorf("unknown Cloud Workflows function %q", name)
	}
}

func parseWorkflowTimestamp(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, strings.TrimSpace(s)); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid timestamp %q", s)
}

func decodeJSONPreservingInts(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(v), nil
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return s
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeJSONNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeJSONNumbers(val)
		}
		return out
	default:
		return x
	}
}

// ---------- Runtime Execution Engine ----------

type sharedVarSlot struct {
	mu  sync.Mutex
	val any
}

type evalScope struct {
	vars            map[string]any
	parent          *evalScope
	shared          map[string]*sharedVarSlot
	isParallelChild bool
}

func newRootScope() *evalScope {
	return &evalScope{vars: make(map[string]any)}
}

func (s *evalScope) newChild(parallel bool, shared map[string]*sharedVarSlot) *evalScope {
	return &evalScope{
		vars:            make(map[string]any),
		parent:          s,
		shared:          shared,
		isParallelChild: parallel,
	}
}

func (s *evalScope) get(name string) (any, bool) {
	if s.shared != nil {
		if slot, ok := s.shared[name]; ok {
			slot.mu.Lock()
			v := cloneValue(slot.val)
			slot.mu.Unlock()
			return v, true
		}
	}
	if v, ok := s.vars[name]; ok {
		return v, true
	}
	if s.parent != nil {
		return s.parent.get(name)
	}
	return nil, false
}

func (s *evalScope) existsInAncestor(name string) bool {
	if s.parent == nil {
		return false
	}
	if _, ok := s.parent.vars[name]; ok {
		return true
	}
	return s.parent.existsInAncestor(name)
}

func (s *evalScope) setRoot(name string, val any) error {
	if s.shared != nil {
		if slot, ok := s.shared[name]; ok {
			slot.mu.Lock()
			slot.val = cloneValue(val)
			slot.mu.Unlock()
			return nil
		}
	}
	if s.isParallelChild {
		if _, local := s.vars[name]; !local && s.existsInAncestor(name) {
			return fmt.Errorf("cannot assign to unshared outer variable %q inside parallel block", name)
		}
		s.vars[name] = cloneValue(val)
		return nil
	}
	// In sequential blocks/loops, update nearest scope owning name if present, else local
	for cur := s; cur != nil; cur = cur.parent {
		if cur.shared != nil {
			if slot, ok := cur.shared[name]; ok {
				slot.mu.Lock()
				slot.val = cloneValue(val)
				slot.mu.Unlock()
				return nil
			}
		}
		if _, ok := cur.vars[name]; ok {
			cur.vars[name] = cloneValue(val)
			return nil
		}
		if cur.isParallelChild {
			break
		}
	}
	s.vars[name] = cloneValue(val)
	return nil
}

func (s *evalScope) assignTarget(rt *evalRuntime, tgt AssignTarget, val any) error {
	if len(tgt.Segs) == 0 {
		return s.setRoot(tgt.Root, val)
	}
	curRoot, ok := s.get(tgt.Root)
	if !ok {
		curRoot = make(map[string]any)
	} else {
		curRoot = cloneValue(curRoot)
	}
	evalKeys := make([]any, len(tgt.Segs))
	for i, seg := range tgt.Segs {
		if seg.Index != nil {
			kv, err := seg.Index.eval(rt, s)
			if err != nil {
				return err
			}
			evalKeys[i] = kv
		} else {
			evalKeys[i] = seg.Field
		}
	}
	updated, err := setNestedValue(curRoot, evalKeys, val)
	if err != nil {
		return err
	}
	return s.setRoot(tgt.Root, updated)
}

func setNestedValue(container any, keys []any, val any) (any, error) {
	if len(keys) == 0 {
		return cloneValue(val), nil
	}
	switch c := container.(type) {
	case map[string]any:
		ks := toStringVal(keys[0])
		if len(keys) == 1 {
			c[ks] = cloneValue(val)
			return c, nil
		}
		child, exists := c[ks]
		if !exists || child == nil {
			child = make(map[string]any)
		}
		updated, err := setNestedValue(child, keys[1:], val)
		if err != nil {
			return nil, err
		}
		c[ks] = updated
		return c, nil
	case []any:
		idx, ok := toInt64(keys[0])
		if !ok {
			return nil, fmt.Errorf("list assignment requires integer index")
		}
		if idx < 0 || idx >= int64(len(c)) {
			return nil, fmt.Errorf("list assignment index %d out of range", idx)
		}
		if len(keys) == 1 {
			c[idx] = cloneValue(val)
			return c, nil
		}
		updated, err := setNestedValue(c[idx], keys[1:], val)
		if err != nil {
			return nil, err
		}
		c[idx] = updated
		return c, nil
	default:
		return nil, fmt.Errorf("cannot assign nested key on %s", cwTypeName(container))
	}
}

type flowSignalKind int

const (
	flowNone flowSignalKind = iota
	flowNext
	flowEnd
	flowContinue
	flowBreak
	flowReturn
	flowRaise
)

type flowResult struct {
	kind flowSignalKind
	next string
	val  any
}

type callbackSignal struct {
	payload string
	ok      bool
	errCode string
	cause   string
}

type callbackWaitState struct {
	cbID   string
	ch     chan callbackSignal
	doneCh chan struct{}
}

type evalRuntime struct {
	prog            *WorkflowProgram
	execName        string
	env             map[string]string
	httpClient      *http.Client
	handler         *WorkflowsHandler
	callbackBaseURL string

	mu          sync.Mutex
	stepCounter int
	steps       []map[string]any
	callbacks   map[string]*callbackWaitState
	onAwaitCB   func(cb *callbackWaitState)
}

func (rt *evalRuntime) recordStep(stepName, state string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.stepCounter++
	rt.steps = append(rt.steps, map[string]any{
		"name":       fmt.Sprintf("%s/stepEntries/%d", rt.execName, rt.stepCounter),
		"step":       stepName,
		"state":      state,
		"createTime": time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func (rt *evalRuntime) run(inputVal any) (any, *workflowExecError, []map[string]any) {
	sc := newRootScope()
	argsMap := map[string]any{}
	if len(rt.prog.Main.Params) > 0 {
		argsMap[rt.prog.Main.Params[0].Name] = inputVal
	}
	res, err := rt.execSubworkflow(rt.prog.Main, argsMap, sc)
	if err != nil {
		rt.recordStep("execution_error", "STATE_FAILED")
		return nil, &workflowExecError{Payload: "WorkflowExecutionError", Context: err.Error()}, rt.steps
	}
	if res.kind == flowRaise {
		return nil, raisedValToExecError(res.val), rt.steps
	}
	return res.val, nil, rt.steps
}

func raisedValToExecError(val any) *workflowExecError {
	if m, ok := val.(map[string]any); ok {
		errCode := ""
		cause := ""
		if v, ok := m["Error"].(string); ok {
			errCode = v
		} else if v, ok := m["error"].(string); ok {
			errCode = v
		} else if body, ok := m["body"].(map[string]any); ok {
			if v, ok := body["Error"].(string); ok {
				errCode = v
			} else if v, ok := body["error"].(string); ok {
				errCode = v
			}
			if c, ok := body["Cause"].(string); ok {
				cause = c
			}
		}
		if errCode == "" {
			if tags, ok := m["tags"].([]any); ok {
				for _, t := range tags {
					if ts, ok := t.(string); ok {
						errCode = ts
						break
					}
				}
			}
		}
		if cause == "" {
			if c, ok := m["Cause"].(string); ok {
				cause = c
			} else if c, ok := m["cause"].(string); ok {
				cause = c
			} else if c, ok := m["message"].(string); ok {
				cause = c
			}
		}
		if errCode == "" {
			raw, _ := json.Marshal(m)
			errCode = string(raw)
		}
		return &workflowExecError{Payload: errCode, Context: cause}
	}
	return &workflowExecError{Payload: toStringVal(val)}
}

func (rt *evalRuntime) execSubworkflow(sub *SubworkflowAST, args map[string]any, callerScope *evalScope) (flowResult, error) {
	sc := newRootScope()
	for _, p := range sub.Params {
		if v, exists := args[p.Name]; exists {
			sc.vars[p.Name] = cloneValue(v)
		} else if p.HasDefault {
			dv, err := p.DefaultVal.eval(rt, callerScope)
			if err != nil {
				return flowResult{}, err
			}
			sc.vars[p.Name] = dv
		} else {
			return flowResult{}, fmt.Errorf("subworkflow %q missing required parameter %q", sub.Name, p.Name)
		}
	}
	res, err := rt.execSteps(sub.Steps, sub.StepIndex, sc)
	if err != nil {
		return flowResult{}, err
	}
	switch res.kind {
	case flowReturn:
		return flowResult{kind: flowReturn, val: res.val}, nil
	case flowRaise:
		return res, nil
	case flowEnd, flowNone:
		return flowResult{kind: flowReturn, val: nil}, nil
	default:
		return flowResult{kind: flowReturn, val: res.val}, nil
	}
}

func (rt *evalRuntime) execSteps(steps []*StepAST, idxMap map[string]int, sc *evalScope) (flowResult, error) {
	idx := 0
	for idx >= 0 && idx < len(steps) {
		st := steps[idx]
		res, err := rt.execStep(st, sc)
		if err != nil {
			rt.recordStep(st.Name, "STATE_FAILED")
			return flowResult{}, err
		}
		switch res.kind {
		case flowNone:
			rt.recordStep(st.Name, "STATE_SUCCEEDED")
			idx++
		case flowNext:
			rt.recordStep(st.Name, "STATE_SUCCEEDED")
			nextIdx, ok := idxMap[res.next]
			if !ok {
				// Target belongs to an enclosing steps block; unwind to parent block.
				return res, nil
			}
			idx = nextIdx
		case flowEnd, flowContinue, flowBreak, flowReturn:
			rt.recordStep(st.Name, "STATE_SUCCEEDED")
			return res, nil
		case flowRaise:
			rt.recordStep(st.Name, "STATE_FAILED")
			return res, nil
		}
	}
	return flowResult{kind: flowNone}, nil
}

func (rt *evalRuntime) execStep(st *StepAST, sc *evalScope) (flowResult, error) {
	if st.Try != nil {
		return rt.execTryStep(st, sc)
	}
	if st.Parallel != nil {
		return rt.execParallelStep(st.Parallel, sc)
	}
	if st.For != nil {
		return rt.execForStep(st.For, sc)
	}
	if len(st.Steps) > 0 {
		res, err := rt.execSteps(st.Steps, st.StepIdx, sc)
		if err != nil || res.kind != flowNone {
			return res, err
		}
		if st.Next != "" {
			return nextSignal(st.Next), nil
		}
		return flowResult{kind: flowNone}, nil
	}
	if len(st.Assign) > 0 {
		for _, a := range st.Assign {
			v, err := a.Expr.eval(rt, sc)
			if err != nil {
				return flowResult{}, err
			}
			if err := sc.assignTarget(rt, a.Target, v); err != nil {
				return flowResult{}, err
			}
		}
	}
	if st.Call != "" {
		var argsMap map[string]any
		if st.Args != nil {
			av, err := st.Args.eval(rt, sc)
			if err != nil {
				return flowResult{}, err
			}
			if av != nil {
				m, ok := av.(map[string]any)
				if !ok {
					return flowResult{}, fmt.Errorf("step %q args must evaluate to map", st.Name)
				}
				argsMap = m
			}
		}
		if argsMap == nil {
			argsMap = map[string]any{}
		}
		callRes, raised, err := rt.dispatchCall(st.Call, argsMap, sc)
		if err != nil {
			return flowResult{}, err
		}
		if raised != nil {
			return flowResult{kind: flowRaise, val: raised}, nil
		}
		if st.Result != "" {
			if err := sc.setRoot(st.Result, callRes); err != nil {
				return flowResult{}, err
			}
		}
	}
	if st.Switch != nil {
		for _, br := range st.Switch {
			condVal, err := br.Condition.eval(rt, sc)
			if err != nil {
				return flowResult{}, err
			}
			if isTruthy(condVal) {
				for _, a := range br.Assign {
					v, err := a.Expr.eval(rt, sc)
					if err != nil {
						return flowResult{}, err
					}
					if err := sc.assignTarget(rt, a.Target, v); err != nil {
						return flowResult{}, err
					}
				}
				if br.HasRaise {
					rv, err := br.Raise.eval(rt, sc)
					if err != nil {
						return flowResult{}, err
					}
					return flowResult{kind: flowRaise, val: rv}, nil
				}
				if br.HasRet {
					rv, err := br.Return.eval(rt, sc)
					if err != nil {
						return flowResult{}, err
					}
					return flowResult{kind: flowReturn, val: rv}, nil
				}
				if br.Next != "" {
					return nextSignal(br.Next), nil
				}
				return flowResult{kind: flowNone}, nil
			}
		}
	}
	if st.HasRaise {
		rv, err := st.Raise.eval(rt, sc)
		if err != nil {
			return flowResult{}, err
		}
		return flowResult{kind: flowRaise, val: rv}, nil
	}
	if st.HasRet {
		rv, err := st.Return.eval(rt, sc)
		if err != nil {
			return flowResult{}, err
		}
		return flowResult{kind: flowReturn, val: rv}, nil
	}
	if st.Next != "" {
		return nextSignal(st.Next), nil
	}
	return flowResult{kind: flowNone}, nil
}

func nextSignal(target string) flowResult {
	switch target {
	case "end":
		return flowResult{kind: flowEnd}
	case "continue":
		return flowResult{kind: flowContinue}
	case "break":
		return flowResult{kind: flowBreak}
	default:
		return flowResult{kind: flowNext, next: target}
	}
}

func (rt *evalRuntime) execTryStep(st *StepAST, sc *evalScope) (flowResult, error) {
	maxAttempts := 1
	if st.Retry != nil {
		maxAttempts = 1 + st.Retry.MaxRetries
	}
	var lastRes flowResult
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		res, err := rt.execSteps(st.Try.Steps, st.Try.StepIdx, sc)
		if err != nil {
			return flowResult{}, err
		}
		if res.kind != flowRaise {
			return res, nil
		}
		lastRes = res
		if st.Retry != nil && attempt < maxAttempts {
			shouldRetry := true
			if st.Retry.Predicate != nil {
				retrySc := sc.newChild(false, nil)
				retrySc.vars["e"] = cloneValue(res.val)
				pv, perr := st.Retry.Predicate.eval(rt, retrySc)
				if perr != nil {
					return flowResult{}, perr
				}
				shouldRetry = isTruthy(pv)
			}
			if shouldRetry {
				// Fast-forwarded retry backoff in mockgcp (record step, no wall-clock sleep)
				rt.recordStep(st.Name+"_retry", "STATE_SUCCEEDED")
				continue
			}
		}
		break
	}
	if st.Except != nil && lastRes.kind == flowRaise {
		exSc := sc.newChild(false, nil)
		exSc.vars[st.Except.As] = cloneValue(lastRes.val)
		return rt.execSteps(st.Except.Steps, st.Except.StepIdx, exSc)
	}
	return lastRes, nil
}

func (rt *evalRuntime) execParallelStep(par *ParallelAST, sc *evalScope) (flowResult, error) {
	sharedMap := make(map[string]*sharedVarSlot, len(par.Shared))
	for _, name := range par.Shared {
		cur, _ := sc.get(name)
		sharedMap[name] = &sharedVarSlot{val: cloneValue(cur)}
	}

	commitShared := func() error {
		for _, name := range par.Shared {
			if err := sc.setRoot(name, sharedMap[name].val); err != nil {
				return err
			}
		}
		return nil
	}

	if len(par.Branches) > 0 {
		type brOutcome struct {
			res flowResult
			err error
		}
		outcomes := make([]brOutcome, len(par.Branches))
		var wg sync.WaitGroup
		for i, br := range par.Branches {
			wg.Add(1)
			go func(idx int, b *BranchAST) {
				defer wg.Done()
				childSc := sc.newChild(true, sharedMap)
				res, err := rt.execSteps(b.Steps, b.StepIdx, childSc)
				outcomes[idx] = brOutcome{res: res, err: err}
			}(i, br)
		}
		wg.Wait()
		if err := commitShared(); err != nil {
			return flowResult{}, err
		}
		for _, out := range outcomes {
			if out.err != nil {
				return flowResult{}, out.err
			}
			if out.res.kind == flowRaise {
				return out.res, nil
			}
		}
		return flowResult{kind: flowNone}, nil
	}

	// parallel for
	items, indices, err := evalForCollection(par.For, rt, sc)
	if err != nil {
		return flowResult{}, err
	}
	limit := par.ConcurrencyLimit
	if limit <= 0 {
		limit = 20
	}
	sem := make(chan struct{}, limit)
	type iterOutcome struct {
		res flowResult
		err error
	}
	outcomes := make([]iterOutcome, len(items))
	var wg sync.WaitGroup
	for i := range items {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			childSc := sc.newChild(true, sharedMap)
			childSc.vars[par.For.ValueVar] = cloneValue(items[idx])
			if par.For.IndexVar != "" {
				childSc.vars[par.For.IndexVar] = indices[idx]
			}
			res, err := rt.execSteps(par.For.Steps, par.For.StepIdx, childSc)
			outcomes[idx] = iterOutcome{res: res, err: err}
		}(i)
	}
	wg.Wait()
	if err := commitShared(); err != nil {
		return flowResult{}, err
	}
	for _, out := range outcomes {
		if out.err != nil {
			return flowResult{}, out.err
		}
		if out.res.kind == flowRaise {
			return out.res, nil
		}
	}
	return flowResult{kind: flowNone}, nil
}

func (rt *evalRuntime) execForStep(fl *ForAST, sc *evalScope) (flowResult, error) {
	items, indices, err := evalForCollection(fl, rt, sc)
	if err != nil {
		return flowResult{}, err
	}
	for i := range items {
		iterSc := sc.newChild(false, nil)
		iterSc.vars[fl.ValueVar] = cloneValue(items[i])
		if fl.IndexVar != "" {
			iterSc.vars[fl.IndexVar] = indices[i]
		}
		res, err := rt.execSteps(fl.Steps, fl.StepIdx, iterSc)
		if err != nil {
			return flowResult{}, err
		}
		switch res.kind {
		case flowBreak:
			return flowResult{kind: flowNone}, nil
		case flowReturn, flowRaise, flowEnd:
			return res, nil
		case flowContinue, flowNone:
			continue
		}
	}
	return flowResult{kind: flowNone}, nil
}

func evalForCollection(fl *ForAST, rt *evalRuntime, sc *evalScope) ([]any, []int64, error) {
	if fl.Range != nil {
		sVal, err := fl.Range[0].eval(rt, sc)
		if err != nil {
			return nil, nil, err
		}
		eVal, err := fl.Range[1].eval(rt, sc)
		if err != nil {
			return nil, nil, err
		}
		start, ok1 := toInt64(sVal)
		end, ok2 := toInt64(eVal)
		if !ok1 || !ok2 {
			return nil, nil, fmt.Errorf("for.range bounds must be integers")
		}
		if end < start {
			return nil, nil, nil
		}
		items := make([]any, 0, end-start+1)
		indices := make([]int64, 0, end-start+1)
		for v := start; v <= end; v++ {
			items = append(items, v)
			indices = append(indices, v-start)
		}
		return items, indices, nil
	}
	inVal, err := fl.In.eval(rt, sc)
	if err != nil {
		return nil, nil, err
	}
	lst, ok := inVal.([]any)
	if !ok {
		return nil, nil, fmt.Errorf("for.in requires a list, got %s", cwTypeName(inVal))
	}
	indices := make([]int64, len(lst))
	for i := range lst {
		indices[i] = int64(i)
	}
	return lst, indices, nil
}

func (rt *evalRuntime) dispatchCall(target string, args map[string]any, sc *evalScope) (any, any, error) {
	if sub, ok := rt.prog.Subworkflows[target]; ok {
		res, err := rt.execSubworkflow(sub, args, sc)
		if err != nil {
			return nil, nil, err
		}
		if res.kind == flowRaise {
			return nil, res.val, nil
		}
		return res.val, nil, nil
	}

	switch target {
	case "http.post", "http.get", "http.put", "http.delete", "http.request":
		method := strings.ToUpper(strings.TrimPrefix(target, "http."))
		if target == "http.request" {
			if m, ok := args["method"].(string); ok && m != "" {
				method = strings.ToUpper(m)
			} else {
				method = http.MethodGet
			}
		}
		return rt.execHTTPCall(method, args)
	case "sys.sleep", "sys.sleep_until":
		// Fast-forwarded in mockgcp
		return nil, nil, nil
	case "sys.log":
		return nil, nil, nil
	case "events.create_callback_endpoint":
		if rt.handler == nil {
			return map[string]any{"url": "http://127.0.0.1/_mockgcp/workflows/callbacks/cb-unit"}, nil, nil
		}
		n := rt.handler.seq.Add(1)
		cbID := fmt.Sprintf("cb-%d", n)
		wait := &callbackWaitState{
			cbID:   cbID,
			ch:     make(chan callbackSignal, 1),
			doneCh: make(chan struct{}),
		}
		rt.mu.Lock()
		rt.callbacks[cbID] = wait
		rt.mu.Unlock()
		rt.handler.mu.Lock()
		rt.handler.byCB[cbID] = rt.execName
		rt.handler.cbWaits[cbID] = wait
		rt.handler.mu.Unlock()
		base := strings.TrimRight(rt.callbackBaseURL, "/")
		if base == "" {
			base = "http://127.0.0.1"
		}
		return map[string]any{
			"url": fmt.Sprintf("%s/_mockgcp/workflows/callbacks/%s", base, cbID),
			"id":  cbID,
		}, nil, nil
	case "events.await_callback":
		cbArg, _ := args["callback"].(map[string]any)
		cbID, _ := cbArg["id"].(string)
		if cbID == "" {
			if u, ok := cbArg["url"].(string); ok {
				if idx := strings.LastIndexByte(u, '/'); idx >= 0 {
					cbID = u[idx+1:]
				}
			}
		}
		rt.mu.Lock()
		wait := rt.callbacks[cbID]
		rt.mu.Unlock()
		if wait == nil {
			return nil, map[string]any{
				"Error": "States.TaskFailed",
				"Cause": "callback endpoint not found",
			}, nil
		}
		select {
		case sig := <-wait.ch:
			return callbackSignalResult(sig)
		default:
		}
		if rt.onAwaitCB != nil {
			rt.onAwaitCB(wait)
		}
		sig := <-wait.ch
		return callbackSignalResult(sig)
	default:
		return nil, nil, fmt.Errorf("unsupported call target %q", target)
	}
}

func callbackSignalResult(sig callbackSignal) (any, any, error) {
	if !sig.ok {
		errCode := sig.errCode
		if errCode == "" {
			errCode = "TaskFailed"
		}
		return nil, map[string]any{
			"Error": errCode,
			"Cause": sig.cause,
			"error": errCode,
			"cause": sig.cause,
		}, nil
	}
	if strings.TrimSpace(sig.payload) == "" {
		return map[string]any{"callback": "resumed"}, nil, nil
	}
	decoded, err := decodeJSONPreservingInts([]byte(sig.payload))
	if err != nil {
		return sig.payload, nil, nil
	}
	return decoded, nil, nil
}

func (rt *evalRuntime) execHTTPCall(method string, args map[string]any) (any, any, error) {
	rawURL, _ := args["url"].(string)
	if strings.TrimSpace(rawURL) == "" {
		return nil, nil, fmt.Errorf("http call missing url")
	}
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid http url %q: %w", rawURL, err)
	}
	if qMap, ok := args["query"].(map[string]any); ok && len(qMap) > 0 {
		q := parsedURL.Query()
		for k, v := range qMap {
			q.Set(k, toStringVal(v))
		}
		parsedURL.RawQuery = q.Encode()
	}

	var bodyReader io.Reader
	hasBody := false
	if bVal, exists := args["body"]; exists && bVal != nil {
		hasBody = true
		switch bx := bVal.(type) {
		case string:
			bodyReader = strings.NewReader(bx)
		case []byte:
			bodyReader = bytes.NewReader(bx)
		default:
			encoded, err := json.Marshal(bx)
			if err != nil {
				return nil, nil, err
			}
			bodyReader = bytes.NewReader(encoded)
		}
	}

	timeout := 30 * time.Second
	if tVal, ok := args["timeout"]; ok {
		if tf, ok := toFloat64(tVal); ok && tf > 0 {
			timeout = time.Duration(tf * float64(time.Second))
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, parsedURL.String(), bodyReader)
	if err != nil {
		return nil, nil, err
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if hdrs, ok := args["headers"].(map[string]any); ok {
		for k, v := range hdrs {
			req.Header.Set(k, toStringVal(v))
		}
	}

	client := rt.httpClient
	if client == nil {
		client = &http.Client{}
	}
	resp, err := client.Do(req)
	if err != nil {
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			return nil, map[string]any{
				"message": err.Error(),
				"tags":    []any{"TimeoutError"},
			}, nil
		}
		return nil, map[string]any{
			"message": err.Error(),
			"tags":    []any{"ConnectionError"},
		}, nil
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var parsedBody any
	if len(bytes.TrimSpace(respBytes)) > 0 {
		if dec, derr := decodeJSONPreservingInts(respBytes); derr == nil {
			parsedBody = dec
		} else {
			parsedBody = string(respBytes)
		}
	}

	respHdrs := make(map[string]any, len(resp.Header))
	for k, vals := range resp.Header {
		if len(vals) == 1 {
			respHdrs[k] = vals[0]
		} else if len(vals) > 1 {
			respHdrs[k] = vals[0]
		}
	}

	if resp.StatusCode >= 400 {
		if resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusGatewayTimeout {
			return nil, map[string]any{
				"code":    int64(resp.StatusCode),
				"message": fmt.Sprintf("HTTP %d", resp.StatusCode),
				"body":    parsedBody,
				"headers": respHdrs,
				"tags":    []any{"TimeoutError", "HttpError"},
			}, nil
		}
		return nil, map[string]any{
			"code":    int64(resp.StatusCode),
			"message": fmt.Sprintf("HTTP %d", resp.StatusCode),
			"body":    parsedBody,
			"headers": respHdrs,
			"tags":    []any{"HttpError"},
		}, nil
	}

	return map[string]any{
		"code":    int64(resp.StatusCode),
		"headers": respHdrs,
		"body":    parsedBody,
	}, nil, nil
}
