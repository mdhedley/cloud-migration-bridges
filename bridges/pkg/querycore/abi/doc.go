// Package abi implements the single-crossing 64 KiB linear-memory WASI reactor
// ABI and request dispatcher shared between host runtimes and the WebAssembly
// query kernel.
//
// Key components:
//   - Scratch buffer and pinned linear-memory allocation helpers (GetScratchBuf,
//     ScratchSlice, Alloc, Free, LiveAllocCount, LiveAllocBytes, ReadInput,
//     WriteOutput, PackPtrLen, UnpackPtrLen, ReadPackedOutput)
//   - Dispatch entry points (DispatchCompileQuery, DispatchEvalResidualBatch,
//     DispatchEvalCosmosPatch, DispatchEvalSNSFilter, DispatchEvalSBSQLFilter)
//     and in-process equivalents (CompileQuery, EvalResidualBatch,
//     EvalCosmosPatch, EvalSNSFilter, EvalSBSQLFilter)
package abi
