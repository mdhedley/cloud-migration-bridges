package gcpclient

import (
	"io"
	"sync"
)

const (
	// BufSize64KiB is the standard 64 KiB streaming I/O buffer size (e.g. aws-chunked / small blobs).
	BufSize64KiB = 64 * 1024
	// BufSize256KiB is the 256 KiB streaming I/O buffer size (e.g. large GCS / Blob transfers).
	BufSize256KiB = 256 * 1024
)

var (
	defaultPool64KiB  = NewBufferPool(BufSize64KiB, false)
	defaultPool256KiB = NewBufferPool(BufSize256KiB, false)
)

// BufferPool manages reusable fixed-size byte slices backed by sync.Pool using
// pointer-to-slice (*[]byte) storage for zero-allocation steady-state reuse.
type BufferPool struct {
	size          int
	zeroOnRelease bool
	pool          sync.Pool
}

// NewBufferPool creates a BufferPool vending slices of exact length and capacity size.
// When zeroOnRelease is true, buffers are wiped with clear() before returning to the pool.
func NewBufferPool(size int, zeroOnRelease bool) *BufferPool {
	if size <= 0 {
		size = BufSize64KiB
	}
	bp := &BufferPool{
		size:          size,
		zeroOnRelease: zeroOnRelease,
	}
	bp.pool.New = func() any {
		b := make([]byte, size)
		return &b
	}
	return bp
}

// PooledBuffer is a leased fixed-size byte buffer with idempotent, race-free Release semantics.
type PooledBuffer struct {
	mu   sync.Mutex
	pool *BufferPool
	buf  *[]byte
}

// Get leases a PooledBuffer from p. Callers MUST invoke Release() when finished.
func (p *BufferPool) Get() *PooledBuffer {
	bp := p.pool.Get().(*[]byte)
	if cap(*bp) != p.size {
		b := make([]byte, p.size)
		bp = &b
	} else {
		*bp = (*bp)[:p.size]
	}
	return &PooledBuffer{
		pool: p,
		buf:  bp,
	}
}

// Size returns the configured buffer size in bytes.
func (p *BufferPool) Size() int {
	return p.size
}

// Get64KiB leases a 64 KiB PooledBuffer from the shared 64 KiB pool.
func Get64KiB() *PooledBuffer {
	return defaultPool64KiB.Get()
}

// Get256KiB leases a 256 KiB PooledBuffer from the shared 256 KiB pool.
func Get256KiB() *PooledBuffer {
	return defaultPool256KiB.Get()
}

// Bytes returns the underlying fixed-size byte slice, or nil if already released.
func (b *PooledBuffer) Bytes() []byte {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf == nil {
		return nil
	}
	return *b.buf
}

// Release returns the buffer to its BufferPool. Calling Release multiple times
// is safe and idempotent to prevent pool aliasing and data races.
func (b *PooledBuffer) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	bp := b.buf
	b.buf = nil
	pool := b.pool
	b.mu.Unlock()

	if bp == nil || pool == nil {
		return
	}
	// Never return capacity-mismatched slices back into the pool.
	if cap(*bp) != pool.size {
		return
	}
	full := (*bp)[:pool.size]
	if pool.zeroOnRelease {
		clear(full)
	}
	if len(*bp) != pool.size {
		*bp = full
	}
	pool.pool.Put(bp)
}

// CopyBuffered copies from src to dst using a pooled 64 KiB or 256 KiB buffer
// (selecting 256 KiB when bufSize >= BufSize256KiB, else 64 KiB) with guaranteed
// buffer release.
func CopyBuffered(dst io.Writer, src io.Reader, bufSize int) (int64, error) {
	var pb *PooledBuffer
	if bufSize >= BufSize256KiB {
		pb = Get256KiB()
	} else {
		pb = Get64KiB()
	}
	defer pb.Release()
	return io.CopyBuffer(dst, src, pb.Bytes())
}
