//go:build wasip1 && wasm

package main

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/abi"

func main() {}

//go:wasmexport get_scratch_buf
func get_scratch_buf() uint32 {
	return abi.GetScratchBuf()
}

//go:wasmexport alloc
func alloc(size uint32) uint32 {
	return abi.Alloc(size)
}

//go:wasmexport free
func free(ptr uint32) {
	abi.Free(ptr)
}

//go:wasmexport live_alloc_count
func live_alloc_count() uint32 {
	return abi.LiveAllocCount()
}

//go:wasmexport compile_query
func compile_query(inPtr uint32, inLen uint32) uint64 {
	return abi.DispatchCompileQuery(inPtr, inLen)
}

//go:wasmexport eval_residual_batch
func eval_residual_batch(inPtr uint32, inLen uint32) uint64 {
	return abi.DispatchEvalResidualBatch(inPtr, inLen)
}

//go:wasmexport eval_cosmos_patch
func eval_cosmos_patch(inPtr uint32, inLen uint32) uint64 {
	return abi.DispatchEvalCosmosPatch(inPtr, inLen)
}

//go:wasmexport eval_sns_filter
func eval_sns_filter(inPtr uint32, inLen uint32) uint64 {
	return abi.DispatchEvalSNSFilter(inPtr, inLen)
}

//go:wasmexport eval_sb_sql_filter
func eval_sb_sql_filter(inPtr uint32, inLen uint32) uint64 {
	return abi.DispatchEvalSBSQLFilter(inPtr, inLen)
}
