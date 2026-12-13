package abi

import (
	"math"
	"testing"
)

func TestAllocEnforcesPreLockAndCumulativeMemoryBudget(t *testing.T) {
	baseCount := LiveAllocCount()
	baseBytes := LiveAllocBytes()

	// Pre-lock fast rejection when single request exceeds MaxLiveAllocBytes.
	if ptr := Alloc(uint32(MaxLiveAllocBytes + 1)); ptr != 0 {
		Free(ptr)
		t.Fatalf("Alloc(MaxLiveAllocBytes+1) = 0x%x, want 0", ptr)
	}
	if ptr := Alloc(math.MaxUint32); ptr != 0 {
		Free(ptr)
		t.Fatalf("Alloc(MaxUint32) = 0x%x, want 0", ptr)
	}
	if LiveAllocCount() != baseCount || LiveAllocBytes() != baseBytes {
		t.Fatalf("live allocs mutated after rejected Alloc: count=%d bytes=%d", LiveAllocCount(), LiveAllocBytes())
	}

	// Allocate two 32 MiB chunks to saturate the 64 MiB budget, then verify next Alloc returns 0.
	half := uint32(MaxLiveAllocBytes / 2)
	p1 := Alloc(half)
	if p1 == 0 {
		t.Fatalf("first Alloc(%d) returned 0", half)
	}
	defer Free(p1)

	p2 := Alloc(half)
	if p2 == 0 {
		t.Fatalf("second Alloc(%d) returned 0", half)
	}
	defer Free(p2)

	if p3 := Alloc(1); p3 != 0 {
		Free(p3)
		t.Fatalf("Alloc(1) when budget exhausted = 0x%x, want 0", p3)
	}

	// WriteOutput > ScratchBufferSize must also respect the budget and return 0.
	oversized := make([]byte, ScratchBufferSize+1)
	if packed := WriteOutput(oversized); packed != 0 {
		outPtr, _ := UnpackPtrLen(packed)
		Free(outPtr)
		t.Fatalf("WriteOutput when budget exhausted = 0x%x, want 0", packed)
	}

	// Freeing p2 reclaims budget so a smaller allocation succeeds.
	Free(p2)
	p4 := Alloc(1024)
	if p4 == 0 {
		t.Fatal("Alloc(1024) after Free returned 0, want non-zero")
	}
	Free(p4)
}
