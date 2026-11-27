package cache

import (
	"bytes"
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

// PanicError wraps a recovered panic value from a singleflight leader so that
// all coalesced waiters unblock cleanly instead of deadlocking.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("cache: singleflight panic: %v", e.Value)
}

type flightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
	dups int
}

// FlightGroup is a zero-dependency, generic, panic-safe, context-aware
// singleflight coalescing group reusable across bridgecore packages (cache, auth).
//
// Leader execution runs with context.WithoutCancel(ctx) (optionally bounded by
// Timeout) so that a single caller disconnecting never aborts other coalesced
// waiters sharing the same in-flight upstream RPC. Each waiter still honors
// its own ctx.Done() promptly.
type FlightGroup[V any] struct {
	// Timeout optionally bounds the detached leader execution context.
	Timeout time.Duration

	mu    sync.Mutex
	calls map[string]*flightCall[V]
}

// Do executes fn at most once concurrently for a given key, coalescing all
// concurrent callers. shared is true if the result was shared with another
// concurrent caller.
func (g *FlightGroup[V]) Do(ctx context.Context, key string, fn func(context.Context) (V, error)) (V, error, bool) {
	val, err, isLeader, dups := g.do(ctx, key, fn)
	return val, err, !isLeader || dups > 0
}

// DoWithLeader behaves like Do and additionally reports whether this caller
// initiated the flight (isLeader == true) or joined an existing flight as a
// coalesced follower (isLeader == false).
func (g *FlightGroup[V]) DoWithLeader(ctx context.Context, key string, fn func(context.Context) (V, error)) (val V, err error, isLeader bool) {
	val, err, isLeader, _ = g.do(ctx, key, fn)
	return val, err, isLeader
}

func (g *FlightGroup[V]) do(ctx context.Context, key string, fn func(context.Context) (V, error)) (V, error, bool, int) {
	var zero V
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err, false, 0
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall[V])
	}
	if c, ok := g.calls[key]; ok {
		c.dups++
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err, false, c.dups
		case <-ctx.Done():
			return zero, ctx.Err(), false, 0
		}
	}

	c := &flightCall[V]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	loadCtx := context.WithoutCancel(ctx)
	var cancel context.CancelFunc
	if g.Timeout > 0 {
		loadCtx, cancel = context.WithTimeout(loadCtx, g.Timeout)
	}

	go func() {
		if cancel != nil {
			defer cancel()
		}
		var (
			res V
			err error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = &PanicError{Value: r, Stack: debug.Stack()}
				}
			}()
			res, err = fn(loadCtx)
		}()

		g.mu.Lock()
		c.val = res
		c.err = err
		if g.calls[key] == c {
			delete(g.calls, key)
		}
		close(c.done)
		g.mu.Unlock()
	}()

	select {
	case <-c.done:
		g.mu.Lock()
		dups := c.dups
		g.mu.Unlock()
		return c.val, c.err, true, dups
	case <-ctx.Done():
		return zero, ctx.Err(), true, 0
	}
}

// Forget removes an in-flight key from the group so future callers start a new flight.
func (g *FlightGroup[V]) Forget(key string) {
	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()
}

// bytesFlightCall is a reference-counted singleflight call specifically for
// secret []byte payloads so that the transient slice is zero-wiped with clear()
// immediately once all active waiters have cloned their independent copy.
type bytesFlightCall struct {
	done      chan struct{}
	val       []byte
	expiresAt time.Time
	fromCache bool
	err       error
	waiters   int
	finished  bool
}

type bytesFlightGroup struct {
	mu    sync.Mutex
	calls map[string]*bytesFlightCall
}

func (g *bytesFlightGroup) do(
	ctx context.Context,
	key string,
	timeout time.Duration,
	fn func(context.Context) (val []byte, expiresAt time.Time, fromCache bool, err error),
) (out []byte, expiresAt time.Time, isLeader bool, fromCache bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, time.Time{}, false, false, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*bytesFlightCall)
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return g.await(ctx, c, false)
	}

	c := &bytesFlightCall{
		done:    make(chan struct{}),
		waiters: 1,
	}
	g.calls[key] = c
	g.mu.Unlock()

	loadCtx := context.WithoutCancel(ctx)
	var cancel context.CancelFunc
	if timeout > 0 {
		loadCtx, cancel = context.WithTimeout(loadCtx, timeout)
	}

	go func() {
		if cancel != nil {
			defer cancel()
		}
		var (
			raw    []byte
			exp    time.Time
			cached bool
			lerr   error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					lerr = &PanicError{Value: r, Stack: debug.Stack()}
				}
			}()
			raw, exp, cached, lerr = fn(loadCtx)
		}()

		g.mu.Lock()
		c.val = raw
		c.expiresAt = exp
		c.fromCache = cached
		c.err = lerr
		c.finished = true
		if g.calls[key] == c {
			delete(g.calls, key)
		}
		// If every waiter already cancelled before completion, zero-wipe now.
		if c.waiters == 0 && c.val != nil {
			clear(c.val)
			c.val = nil
		}
		close(c.done)
		g.mu.Unlock()
	}()

	return g.await(ctx, c, true)
}

func (g *bytesFlightGroup) await(
	ctx context.Context,
	c *bytesFlightCall,
	isLeader bool,
) ([]byte, time.Time, bool, bool, error) {
	select {
	case <-c.done:
		// c.val is immutable while c.waiters > 0; clone outside lock then release ref.
		var cloned []byte
		if c.err == nil && c.val != nil {
			cloned = bytes.Clone(c.val)
		}
		exp := c.expiresAt
		cached := c.fromCache
		err := c.err

		g.mu.Lock()
		c.waiters--
		if c.waiters == 0 && c.val != nil {
			clear(c.val)
			c.val = nil
		}
		g.mu.Unlock()

		return cloned, exp, isLeader, cached, err

	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		if c.finished && c.waiters == 0 && c.val != nil {
			clear(c.val)
			c.val = nil
		}
		g.mu.Unlock()
		return nil, time.Time{}, isLeader, false, ctx.Err()
	}
}
