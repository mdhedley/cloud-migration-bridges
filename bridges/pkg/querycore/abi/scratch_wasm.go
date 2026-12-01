//go:build wasip1 && wasm

package abi

import "unsafe"

func initScratchPtr() uint32 {
	return uint32(uintptr(unsafe.Pointer(&scratchBuf[0])))
}

func nextBufPtr(b []byte) uint32 {
	if len(b) == 0 {
		return 0
	}
	return uint32(uintptr(unsafe.Pointer(&b[0])))
}

func nextFallbackPtr(cur uint32) uint32 {
	// Linear memory addresses of distinct live Go heap slices never collide on wasm32.
	return cur + 1
}
