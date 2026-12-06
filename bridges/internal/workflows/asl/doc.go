// Package asl implements a pure Go stdlib parser, validator, and deterministic
// compiler converting AWS Step Functions Amazon States Language (ASL) JSON
// state machines into Google Cloud Workflows YAML.
//
// Supported ASL features:
//   - States: Task, Pass, Choice, Wait, Succeed, Fail, Parallel, and Map
//   - Error handling and expressions: Retry, Catch, JSONPath, Payload
//     Templates, and States.* intrinsic functions
//
// Key exports: Compile, CompileOptions, CompileResult, ParseAndValidate,
// StateMachine, State.
package asl
