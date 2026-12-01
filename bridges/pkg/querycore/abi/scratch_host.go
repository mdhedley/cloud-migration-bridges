//go:build !(wasip1 && wasm)

package abi

import "sync/atomic"

var nextHostAllocID atomic.Uint32

func init() {
	nextHostAllocID.Store(0x1000)
}

func initScratchPtr() uint32 {
	return 0x0100
}

func nextBufPtr(b []byte) uint32 {
	if len(b) == 0 {
		return 0
	}
	return nextHostAllocID.Add(1)
}

func nextFallbackPtr(_ uint32) uint32 {
	return nextHostAllocID.Add(1)
}
