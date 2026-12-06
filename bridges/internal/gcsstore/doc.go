// Package gcsstore provides the shared Google Cloud Storage abstraction
// (Backend) consumed by the azblob and s3adv bridges, with implementations for
// live/emulated GCS JSON APIs (HTTPEmulatorBackend) and local MemoryBackend.
//
// Key capabilities:
//   - Bucket lifecycle, tagging, versioning, and WORM object lock/retention
//   - Streaming object CRUD with multi-algorithm checksum verification (MD5,
//     CRC32, CRC32C, CRC64-NVME, CRC64-LE Azure, SHA-1, SHA-256)
//   - RFC 9110 conditional preconditions (CheckPreconditions), byte-range
//     reads (RangeError), server-side copy, and 32-ary DAG composition
//     (ComposeTree)
package gcsstore
