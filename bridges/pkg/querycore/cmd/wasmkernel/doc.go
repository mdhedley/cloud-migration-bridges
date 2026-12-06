// Package main builds the WASI reactor query kernel binary
// (bridge-kernel.wasm) compiled with GOOS=wasip1 GOARCH=wasm -buildmode=c-shared.
//
// Under wasip1/wasm builds it exports linear-memory ABI entry points
// (get_scratch_buf, alloc, free, live_alloc_count, compile_query,
// eval_residual_batch, eval_cosmos_patch, eval_sns_filter, eval_sb_sql_filter)
// backed by querycore/abi; on non-Wasm hosts it provides a minimal main stub so
// host builds and tests succeed cleanly.
package main
