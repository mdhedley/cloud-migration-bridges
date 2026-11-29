package asl

import (
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"
)

func assertValidYAML(t *testing.T, src string) {
	t.Helper()
	var parsed map[string]any
	if err := yaml.Unmarshal([]byte(src), &parsed); err != nil {
		t.Fatalf("generated YAML failed parse: %v\n---\n%s", err, src)
	}
	if _, ok := parsed["main"]; !ok {
		t.Fatalf("generated YAML missing main key:\n%s", src)
	}
}

func TestCompileE2EWorkflowAndCallback(t *testing.T) {
	aslJSON := `{
		"Comment": "E2E ASL transpiler verification workflow",
		"StartAt": "CheckOrder",
		"States": {
			"CheckOrder": {
				"Type": "Choice",
				"Choices": [
					{"Variable": "$.status", "StringEquals": "READY", "Next": "WaitBeforeCharge"},
					{"Variable": "$.amount", "NumericGreaterThan": 100, "Next": "ParallelChecks"}
				],
				"Default": "AwaitApproval"
			},
			"WaitBeforeCharge": {"Type": "Wait", "Seconds": 5, "Next": "ParallelChecks"},
			"ParallelChecks": {
				"Type": "Parallel",
				"Branches": [
					{"StartAt": "B1", "States": {"B1": {"Type": "Pass", "End": true}}},
					{"StartAt": "B2", "States": {"B2": {"Type": "Pass", "End": true}}}
				],
				"Next": "AwaitApproval"
			},
			"AwaitApproval": {
				"Type": "Task",
				"Resource": "arn:aws:states:::sqs:sendMessage.waitForTaskToken",
				"Parameters": {"QueueUrl": "https://sqs.local/q", "MessageBody.$": "$$.Task.Token"},
				"Catch": [{"ErrorEquals": ["States.ALL"], "Next": "Compensate"}],
				"End": true
			},
			"Compensate": {"Type": "Pass", "End": true}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	assertValidYAML(t, res.YAML)

	for _, tok := range []string{
		"main:", "steps:", "switch:", "parallel:", "sys.sleep",
		"try:", "except:", "events.create_callback_endpoint", "events.await_callback",
		"callbackUrl", "base64.encode",
		"post_ParallelChecks:", "parallel_out_ParallelChecks", "eff_result_ParallelChecks",
	} {
		if !strings.Contains(res.YAML, tok) {
			t.Errorf("compiled YAML missing %q:\n%s", tok, res.YAML)
		}
	}
}

func TestF43CorpusChoiceAllComparators(t *testing.T) {
	aslJSON := `{
		"StartAt": "ChoiceMatrix",
		"States": {
			"ChoiceMatrix": {
				"Type": "Choice",
				"Choices": [
					{"Variable": "$.s", "StringEquals": "ok", "Next": "Done"},
					{"Variable": "$.s", "StringMatches": "ord-*", "Next": "Done"},
					{"Variable": "$.s", "StringLessThanPath": "$.maxS", "Next": "Done"},
					{"Variable": "$.n", "NumericGreaterThanEquals": 10, "Next": "Done"},
					{"Variable": "$.n", "NumericLessThanPath": "$.limit", "Next": "Done"},
					{"Variable": "$.flag", "BooleanEquals": true, "Next": "Done"},
					{"Variable": "$.ts", "TimestampGreaterThan": "2026-01-01T00:00:00Z", "Next": "Done"},
					{"Variable": "$.opt", "IsPresent": true, "Next": "Done"},
					{"Variable": "$.nilVal", "IsNull": false, "Next": "Done"},
					{"Variable": "$.strVal", "IsString": true, "Next": "Done"},
					{"Variable": "$.numVal", "IsNumeric": true, "Next": "Done"},
					{"Variable": "$.boolVal", "IsBoolean": true, "Next": "Done"},
					{
						"And": [
							{"Variable": "$.a", "NumericEquals": 1},
							{"Or": [
								{"Variable": "$.b", "StringEquals": "x"},
								{"Not": {"Variable": "$.c", "BooleanEquals": true}}
							]}
						],
						"Next": "Done"
					}
				],
				"Default": "Fallback"
			},
			"Done": {"Type": "Succeed"},
			"Fallback": {"Type": "Fail", "Error": "NoMatch", "Cause": "unmatched choice"}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile ChoiceMatrix: %v", err)
	}
	assertValidYAML(t, res.YAML)
	for _, want := range []string{"text.match_regex", "get_type(", " in ", " and ", " or ", "not (", "return:", "raise:"} {
		if !strings.Contains(res.YAML, want) {
			t.Errorf("ChoiceMatrix YAML missing %q:\n%s", want, res.YAML)
		}
	}
}

func TestF43CorpusAll18IntrinsicsAnd5StageIOPipeline(t *testing.T) {
	aslJSON := `{
		"StartAt": "ExerciseIntrinsics",
		"States": {
			"ExerciseIntrinsics": {
				"Type": "Task",
				"Resource": "https://worker.internal/run",
				"InputPath": "$.payload",
				"Parameters": {
					"fmt.$": "States.Format('order-{}-{}', $.id, States.UUID())",
					"parsed.$": "States.StringToJson($.rawJson)",
					"dumped.$": "States.JsonToString($.obj)",
					"arr.$": "States.Array($.a, $.b, 3)",
					"part.$": "States.ArrayPartition($.items, 2)",
					"has.$": "States.ArrayContains($.items, 'x')",
					"rng.$": "States.ArrayRange(1, 5, 1)",
					"item.$": "States.ArrayGetItem($.items, 0)",
					"len.$": "States.ArrayLength($.items)",
					"uniq.$": "States.ArrayUnique($.items)",
					"b64e.$": "States.Base64Encode($.txt)",
					"b64d.$": "States.Base64Decode($.b64)",
					"digest.$": "States.Hash($.txt, 'SHA-256')",
					"merged.$": "States.JsonMerge($.left, $.right, false)",
					"rnd.$": "States.MathRandom(1, 100)",
					"sum.$": "States.MathAdd($.x, 5)",
					"parts.$": "States.StringSplit($.csv, ',')",
					"execId.$": "$$.Execution.Id"
				},
				"ResultSelector": {
					"status.$": "$.code",
					"nested.$": "States.Format('res={}', $.msg)"
				},
				"ResultPath": "$.taskOutput",
				"OutputPath": "$.taskOutput",
				"Retry": [
					{
						"ErrorEquals": ["States.Timeout", "CustomError"],
						"IntervalSeconds": 2,
						"MaxAttempts": 4,
						"BackoffRate": 1.5
					}
				],
				"Catch": [
					{"ErrorEquals": ["States.ALL"], "Next": "Recover"}
				],
				"End": true
			},
			"Recover": {"Type": "Pass", "Result": {"recovered": true}, "ResultPath": null, "End": true}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile Intrinsics: %v", err)
	}
	assertValidYAML(t, res.YAML)
	for _, want := range []string{
		"uuid.generate()",
		"json.decode(",
		"json.encode_to_string(",
		"list.slice(",
		"list.range(",
		"len(",
		"list.distinct(",
		"base64.encode(text.encode(",
		"text.decode(base64.decode(",
		"hex.encode(hash.sha256(",
		"map.merge(",
		"math.random()",
		"text.split(",
		"GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID",
		"retry:",
		"max_retries: 4",
		"multiplier: 1.5",
		"except:",
	} {
		if !strings.Contains(res.YAML, want) {
			t.Errorf("Intrinsics YAML missing %q:\n%s", want, res.YAML)
		}
	}
}

func TestF43CorpusMapAndLoop512KiBWarning(t *testing.T) {
	aslJSON := `{
		"StartAt": "BatchMap",
		"States": {
			"BatchMap": {
				"Type": "Map",
				"Mode": "DISTRIBUTED",
				"ItemsPath": "$.orders",
				"MaxConcurrency": 50,
				"ResultPath": "$.results",
				"ItemProcessor": {
					"StartAt": "ProcessItem",
					"States": {
						"ProcessItem": {"Type": "Pass", "End": true}
					}
				},
				"Next": "PollLoop"
			},
			"PollLoop": {
				"Type": "Task",
				"Resource": "https://svc.local/poll",
				"ResultPath": "$.history",
				"Next": "CheckDone"
			},
			"CheckDone": {
				"Type": "Choice",
				"Choices": [{"Variable": "$.done", "BooleanEquals": true, "Next": "Finish"}],
				"Default": "PollLoop"
			},
			"Finish": {"Type": "Succeed"}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile Map+Loop: %v", err)
	}
	assertValidYAML(t, res.YAML)
	for _, want := range []string{
		"post_BatchMap:",
		"map_out_BatchMap",
		`map.merge(state_data, {"results": eff_result_BatchMap})`,
	} {
		if !strings.Contains(res.YAML, want) {
			t.Errorf("BatchMap YAML missing %q:\n%s", want, res.YAML)
		}
	}
	if !strings.Contains(res.YAML, "concurrency_limit: 20") {
		t.Errorf("expected concurrency_limit capped at 20:\n%s", res.YAML)
	}
	if !strings.Contains(res.YAML, "512 KiB") || !strings.Contains(res.YAML, "LIM-T202-01") {
		t.Errorf("expected 512 KiB / LIM-T202-01 warning comment:\n%s", res.YAML)
	}
	if len(res.Warnings) < 2 {
		t.Errorf("expected >=2 warnings (SCALE-T202-01 + LIM-T202-01), got %+v", res.Warnings)
	}

	// --strict mode fails when warnings exist.
	if _, err := Compile([]byte(aslJSON), CompileOptions{Strict: true}); err == nil {
		t.Fatalf("expected Strict=true to fail on warnings")
	}
}

func TestParserRejectsInvalidInputsGracefully(t *testing.T) {
	badInputs := []struct {
		name string
		raw  string
		want string
	}{
		{"empty", "", "invalid JSON"},
		{"malformed_json", "{not-valid-json", "invalid JSON"},
		{"missing_start_at", `{"States":{"A":{"Type":"Pass","End":true}}}`, "StartAt"},
		{"dangling_next", `{"StartAt":"A","States":{"A":{"Type":"Pass","Next":"Missing"}}}`, "does not exist"},
		{"unknown_type", `{"StartAt":"X","States":{"X":{"Type":"BogusUnsupportedState","End":true}}}`, "unsupported or invalid ASL state type"},
		{"fail_with_next", `{"StartAt":"F","States":{"F":{"Type":"Fail","Next":"B"},"B":{"Type":"Pass","End":true}}}`, "Fail"},
		{"unknown_intrinsic", `{"StartAt":"P","States":{"P":{"Type":"Pass","Parameters":{"x.$":"States.NotARealFunc($.a)"},"End":true}}}`, "unsupported States intrinsic"},
		{"bad_wait", `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":-1,"End":true}}}`, "Seconds"},
	}
	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ParseAndValidate([]byte(tc.raw))
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q missing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestCompileParallelAndMapResultPipeline(t *testing.T) {
	aslJSON := `{
		"StartAt": "Par",
		"States": {
			"Par": {
				"Type": "Parallel",
				"Branches": [
					{"StartAt": "B1", "States": {"B1": {"Type": "Pass", "Result": {"v": 1}, "End": true}}},
					{"StartAt": "B2", "States": {"B2": {"Type": "Pass", "Result": {"v": 2}, "End": true}}}
				],
				"ResultSelector": {"first.$": "$[0]"},
				"ResultPath": "$.parOut",
				"OutputPath": "$.parOut",
				"Next": "MapStep"
			},
			"MapStep": {
				"Type": "Map",
				"InputPath": "$.batch",
				"ItemsPath": "$.items",
				"ItemProcessor": {
					"StartAt": "Echo",
					"States": {
						"Echo": {"Type": "Pass", "End": true}
					}
				},
				"ResultPath": "$.mapped",
				"End": true
			}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	assertValidYAML(t, res.YAML)
	for _, want := range []string{
		"- init_Par:",
		"- parallel_out_Par: []",
		"- post_Par:",
		`{"first": parallel_out_Par[0]}`,
		`map.merge(state_data, {"parOut": eff_result_Par})`,
		"- state_data: ${state_data.parOut}",
		"- init_MapStep:",
		"- map_out_MapStep: []",
		"in: ${state_data.batch.items}",
		"- post_MapStep:",
		`map.merge(state_data, {"mapped": eff_result_MapStep})`,
	} {
		if !strings.Contains(res.YAML, want) {
			t.Errorf("Parallel/Map pipeline YAML missing %q:\n%s", want, res.YAML)
		}
	}
}

func TestCompileSubflowMultiStateCollectRouting(t *testing.T) {
	aslJSON := `{
		"StartAt": "ParBranchChoice",
		"States": {
			"ParBranchChoice": {
				"Type": "Parallel",
				"Branches": [
					{
						"StartAt": "BranchSwitch",
						"States": {
							"BranchSwitch": {
								"Type": "Choice",
								"Choices": [
									{"Variable": "$.fast", "BooleanEquals": true, "Next": "FastEnd"}
								],
								"Default": "SlowEnd"
							},
							"FastEnd": {
								"Type": "Pass",
								"Result": {"ignored": true},
								"ResultPath": null,
								"End": true
							},
							"SlowEnd": {
								"Type": "Succeed"
							}
						}
					}
				],
				"ResultPath": "$.branchRes",
				"End": true
			}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	assertValidYAML(t, res.YAML)
	if !strings.Contains(res.YAML, "next: branch_0_collect") {
		t.Fatalf("expected subflow terminal states to route to branch_0_collect:\n%s", res.YAML)
	}
	if strings.Contains(res.YAML, "next: end") {
		t.Fatalf("subflow should not emit next: end fallthrough:\n%s", res.YAML)
	}
	// Verify ResultPath: null inside Parallel branch did NOT overwrite state_data with eff_result_FastEnd.
	if strings.Contains(res.YAML, "- state_data: ${eff_result_FastEnd}") {
		t.Fatalf("expected ResultPath: null inside Parallel branch to preserve state_data:\n%s", res.YAML)
	}
}

func TestCompileTranspilerEdgeCases(t *testing.T) {
	aslJSON := `{
		"StartAt": "Step-1",
		"States": {
			"Step-1": {
				"Type": "Task",
				"Resource": "https://worker.internal/edge",
				"Parameters": {
					"formatted.$": "States.Format($.tmpl, $.x)"
				},
				"Retry": [
					{"ErrorEquals": ["ErrA"], "IntervalSeconds": 2, "MaxAttempts": 2, "BackoffRate": 1.5},
					{"ErrorEquals": ["ErrB"], "IntervalSeconds": 1, "MaxAttempts": 4, "BackoffRate": 2.0}
				],
				"Catch": [
					{"ErrorEquals": ["RecoverableError"], "ResultPath": "$.caughtErr", "Next": "Step_1"},
					{"ErrorEquals": ["States.ALL"], "ResultPath": null, "Next": "CheckKeys"}
				],
				"Next": "Step_1"
			},
			"Step_1": {
				"Type": "Pass",
				"Next": "CheckKeys"
			},
			"CheckKeys": {
				"Type": "Choice",
				"Choices": [
					{"Variable": "$['a.b']", "IsPresent": true, "Next": "Done"},
					{"Variable": "$.x['a.b']", "IsPresent": true, "Next": "Done"}
				],
				"Default": "Done"
			},
			"Done": {"Type": "Succeed"}
		}
	}`

	res, err := Compile([]byte(aslJSON), CompileOptions{})
	if err != nil {
		t.Fatalf("Compile edge cases: %v", err)
	}
	assertValidYAML(t, res.YAML)

	// 1. Dynamic States.Format compiles template path (never raw $.tmpl)
	if strings.Contains(res.YAML, "$.tmpl") {
		t.Fatalf("dynamic States.Format leaked raw $.tmpl:\n%s", res.YAML)
	}
	if !strings.Contains(res.YAML, `text.replace_all(state_data.tmpl, "{}", string(state_data.x))`) {
		t.Errorf("missing compiled dynamic States.Format:\n%s", res.YAML)
	}

	// 2. Multi-Retry preserves both ErrA and ErrB
	if !strings.Contains(res.YAML, `"ErrA"`) || !strings.Contains(res.YAML, `"ErrB"`) {
		t.Errorf("multi-Retry predicate missing ErrA or ErrB:\n%s", res.YAML)
	}

	// 3. Catch ResultPath merges task_err into $.caughtErr via catch_apply_0, and ResultPath: null omits assign on catch_apply_1
	if !strings.Contains(res.YAML, "- catch_apply_0:") || !strings.Contains(res.YAML, `map.merge(state_data, {"caughtErr": task_err})`) {
		t.Errorf("Catch ResultPath assignment missing:\n%s", res.YAML)
	}
	if !strings.Contains(res.YAML, "- catch_apply_1:") {
		t.Errorf("Catch second rule missing catch_apply_1:\n%s", res.YAML)
	}

	// 4. Bracket-aware IsPresent on $['a.b'] and $.x['a.b']
	if !strings.Contains(res.YAML, `("a.b" in state_data)`) {
		t.Errorf("missing bracketed root IsPresent expression:\n%s", res.YAML)
	}
	if !strings.Contains(res.YAML, `("a.b" in state_data.x)`) {
		t.Errorf("missing bracketed nested IsPresent expression:\n%s", res.YAML)
	}

	// 5. Punctuation step collision disambiguated: Step-1 -> Step_1_2 with next: Step_1, Step_1 stays Step_1
	if !strings.Contains(res.YAML, "- Step_1_2:") || !strings.Contains(res.YAML, "- Step_1:") {
		t.Errorf("colliding step names not disambiguated:\n%s", res.YAML)
	}
	if strings.Count(res.YAML, "- Step_1:") != 1 {
		t.Errorf("expected exactly 1 '- Step_1:' step definition:\n%s", res.YAML)
	}
}

func TestASLCompilerAndJSONPathRegressions(t *testing.T) {
	// 1. Bracketed ResultPath with dots ($['a.b']) preserves literal key "a.b" in map.merge.
	gotMerge := buildNestedMergeExpr("state_data", "$['a.b']", "res")
	wantMerge := `map.merge(state_data, {"a.b": res})`
	if gotMerge != wantMerge {
		t.Fatalf("buildNestedMergeExpr($['a.b']) = %q, want %q", gotMerge, wantMerge)
	}
	gotNested := buildNestedMergeExpr("state_data", "$.outer['a.b'].leaf", "res")
	wantNested := `map.merge(state_data, {"outer": {"a.b": {"leaf": res}}})`
	if gotNested != wantNested {
		t.Fatalf("buildNestedMergeExpr($.outer['a.b'].leaf) = %q, want %q", gotNested, wantNested)
	}

	// 2. Quote-aware bracket JSONPath with literal ']' inside quotes ($['a]b']).
	gotPath, err := CompileJSONPath("$['a]b']", "state_data", EvalContext{})
	if err != nil {
		t.Fatalf("CompileJSONPath($['a]b']) err = %v", err)
	}
	if gotPath != `state_data["a]b"]` {
		t.Fatalf("CompileJSONPath($['a]b']) = %q, want %q", gotPath, `state_data["a]b"]`)
	}

	// 3. Dynamic multi-placeholder States.Format preserves ALL arguments (never drops $.b).
	gotFmt, err := CompileIntrinsic("States.Format($.tmpl, $.a, $.b)", "state_data", EvalContext{})
	if err != nil {
		t.Fatalf("CompileIntrinsic(States.Format) err = %v", err)
	}
	if !strings.Contains(gotFmt, "string(state_data.a)") || !strings.Contains(gotFmt, "string(state_data.b)") {
		t.Fatalf("States.Format dropped argument(s): %q", gotFmt)
	}
}
