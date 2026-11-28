// Package cache provides a principal-partitioned, zero-wiping, bounded LRU
// cache with configurable TTL jitter and singleflight request coalescing.
//
// Security and operational invariants:
//   - Principal isolation: every cache key is prefixed with
//     HMAC-SHA256(boot_key, principal) followed by length-prefixed namespace,
//     resource, and alias segments. Distinct principals can never collide or
//     observe each other's cached secret/parameter/token bytes, and empty
//     principal or resource fields fail closed with ErrInvalidKey.
//   - Zero-wiping: cached byte buffers are defensively cloned on write and read,
//     and explicitly wiped via clear(buf) across all 6 removal paths: LRU
//     eviction, expiration, overwrite, Delete, InvalidatePrincipal, and Close
//     (which also wipes bootKey).
//   - Thundering-herd protection: GetOrLoad coalesces concurrent identical
//     requests into a single upstream load via a panic-safe, waiter-cancel-safe
//     singleflight group, wiping transient buffers once all waiters finish.
//   - Audit visibility: OnHit fires outside internal locks on warm hits and
//     coalesced follower hits so callers can emit Layer 4 DATA_READ audit
//     records even when GCP is not called.
package cache
