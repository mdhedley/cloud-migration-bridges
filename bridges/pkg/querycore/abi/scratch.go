package abi

import (
	"errors"
	"fmt"
	"math"
	"sync"
)

const (
	// ScratchBufferSize is the static 64 KiB linear-memory scratch buffer size
	// used by the 1-crossing Wasm ABI (Speedup #3).
	ScratchBufferSize = 65536

	// MaxLiveAllocBytes caps the total byte size of concurrently pinned Alloc
	// and WriteOutput buffers to prevent unbounded linear-memory growth / OOM traps.
	MaxLiveAllocBytes uint64 = 64 << 20 // 64 MiB
)

var (
	// ErrInvalidInputPtr is returned when ReadInput receives a pointer that is
	// neither 0/scratchPtr nor a live pinned Alloc pointer.
	ErrInvalidInputPtr = errors.New("abi: unknown or freed input pointer")

	// ErrInputOutOfBounds is returned when length exceeds the scratch buffer or
	// pinned allocation capacity.
	ErrInputOutOfBounds = errors.New("abi: input length exceeds buffer bounds")
)

var (
	scratchBuf [ScratchBufferSize]byte
	scratchPtr = initScratchPtr()

	allocMu        sync.Mutex
	pinnedAllocs   = make(map[uint32][]byte)
	liveAllocBytes uint64
)

// GetScratchBuf returns the linear-memory pointer to the static 64 KiB scratch buffer.
func GetScratchBuf() uint32 {
	return scratchPtr
}

// ScratchSlice returns a direct view of the static 64 KiB scratch buffer for
// in-process Go callers and unit tests.
func ScratchSlice() []byte {
	return scratchBuf[:]
}

// Alloc allocates a size-byte buffer in Go heap and pins it until Free is called.
// Returns 0 when size == 0 or when the allocation would exceed MaxLiveAllocBytes.
func Alloc(size uint32) uint32 {
	if size == 0 || uint64(size) > MaxLiveAllocBytes {
		return 0
	}
	allocMu.Lock()
	if liveAllocBytes > MaxLiveAllocBytes || uint64(size) > MaxLiveAllocBytes-liveAllocBytes {
		allocMu.Unlock()
		return 0
	}
	liveAllocBytes += uint64(size)
	allocMu.Unlock()

	committed := false
	defer func() {
		if !committed {
			allocMu.Lock()
			liveAllocBytes -= uint64(size)
			allocMu.Unlock()
		}
	}()

	buf := make([]byte, size)
	ptr := nextBufPtr(buf)
	allocMu.Lock()
	for ptr == 0 || ptr == scratchPtr || pinnedAllocs[ptr] != nil {
		// On 64-bit test hosts nextBufPtr increments monotonically; on Wasm32
		// heap addresses are unique, so this loop only guards hypothetical collisions.
		ptr = nextFallbackPtr(ptr)
	}
	pinnedAllocs[ptr] = buf
	committed = true
	allocMu.Unlock()
	return ptr
}

// Free unpins an allocation previously returned by Alloc.
// Free(0) and Free(GetScratchBuf()) are safe no-ops.
func Free(ptr uint32) {
	if ptr == 0 || ptr == scratchPtr {
		return
	}
	allocMu.Lock()
	if buf, ok := pinnedAllocs[ptr]; ok {
		delete(pinnedAllocs, ptr)
		liveAllocBytes -= uint64(len(buf))
	}
	allocMu.Unlock()
}

// LiveAllocCount returns the number of currently pinned Alloc buffers.
func LiveAllocCount() uint32 {
	allocMu.Lock()
	n := uint32(len(pinnedAllocs))
	allocMu.Unlock()
	return n
}

// LiveAllocBytes returns the total byte size of currently pinned Alloc buffers.
func LiveAllocBytes() uint64 {
	allocMu.Lock()
	b := liveAllocBytes
	allocMu.Unlock()
	return b
}

// PinnedSlice returns the slice backing ptr (either the static scratch buffer
// for 0 / GetScratchBuf(), or the pinned Alloc slice). Intended for unit tests
// and in-process Go hosts.
func PinnedSlice(ptr uint32) ([]byte, bool) {
	if ptr == 0 || ptr == scratchPtr {
		return scratchBuf[:], true
	}
	allocMu.Lock()
	buf, ok := pinnedAllocs[ptr]
	allocMu.Unlock()
	return buf, ok
}

// ReadInput returns a slice covering length bytes from the static scratch buffer
// (when ptr == 0 or ptr == GetScratchBuf()) or from a live pinned Alloc buffer.
func ReadInput(ptr, length uint32) ([]byte, error) {
	if ptr == 0 || ptr == scratchPtr {
		if uint64(length) > ScratchBufferSize {
			return nil, fmt.Errorf("%w: length %d > scratch size %d", ErrInputOutOfBounds, length, ScratchBufferSize)
		}
		return scratchBuf[:length], nil
	}
	allocMu.Lock()
	buf, ok := pinnedAllocs[ptr]
	allocMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: 0x%x", ErrInvalidInputPtr, ptr)
	}
	if uint64(length) > uint64(len(buf)) {
		return nil, fmt.Errorf("%w: length %d > alloc size %d", ErrInputOutOfBounds, length, len(buf))
	}
	return buf[:length], nil
}

// WriteOutput writes payload into the static scratch buffer when
// len(payload) <= ScratchBufferSize (no Free needed by host), or into a newly
// pinned Alloc buffer when len(payload) > ScratchBufferSize (host sees
// outPtr != GetScratchBuf() and must call Free(outPtr)).
// Returns packed uint64(outPtr)<<32 | uint64(outLen).
func WriteOutput(payload []byte) uint64 {
	n := len(payload)
	if n <= ScratchBufferSize {
		copy(scratchBuf[:n], payload)
		return PackPtrLen(scratchPtr, uint32(n))
	}
	if uint64(n) > math.MaxUint32 || uint64(n) > MaxLiveAllocBytes {
		return 0
	}
	allocMu.Lock()
	if liveAllocBytes > MaxLiveAllocBytes || uint64(n) > MaxLiveAllocBytes-liveAllocBytes {
		allocMu.Unlock()
		return 0
	}
	liveAllocBytes += uint64(n)
	allocMu.Unlock()

	committed := false
	defer func() {
		if !committed {
			allocMu.Lock()
			liveAllocBytes -= uint64(n)
			allocMu.Unlock()
		}
	}()

	buf := make([]byte, n)
	copy(buf, payload)
	ptr := nextBufPtr(buf)
	allocMu.Lock()
	for ptr == 0 || ptr == scratchPtr || pinnedAllocs[ptr] != nil {
		ptr = nextFallbackPtr(ptr)
	}
	pinnedAllocs[ptr] = buf
	committed = true
	allocMu.Unlock()
	return PackPtrLen(ptr, uint32(n))
}

// PackPtrLen packs a 32-bit pointer and 32-bit length into a single uint64
// for 1-crossing Wasm ABI return values.
func PackPtrLen(ptr, length uint32) uint64 {
	return (uint64(ptr) << 32) | uint64(length)
}

// UnpackPtrLen unpacks a uint64 return value into (outPtr, outLen).
func UnpackPtrLen(packed uint64) (uint32, uint32) {
	return uint32(packed >> 32), uint32(packed)
}

// ReadPackedOutput is a helper for Go unit tests that unpacks packed, reads
// the response bytes from scratch or pinned memory, and reports whether the
// caller must call Free(outPtr).
func ReadPackedOutput(packed uint64) (data []byte, needsFree bool, outPtr uint32, err error) {
	ptr, length := UnpackPtrLen(packed)
	raw, err := ReadInput(ptr, length)
	if err != nil {
		return nil, false, ptr, err
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	needsFree = ptr != 0 && ptr != scratchPtr
	return cp, needsFree, ptr, nil
}
