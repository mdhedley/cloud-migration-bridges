// Package s3adv provides a pure-Go Stage 2 source-compatible AWS S3 advanced
// checksum, aws-chunked decoding, and multipart validation wrapper around
// Google Cloud Storage (*storage.Client).
//
// It wraps *storage.Client via *core.BridgeClient[*storage.Client] and provides:
//   - Client and NewClient supporting PutObject (computing CRC64NVMES3Base64
//     and attaching GCS audit metadata) and ValidateMultipartParts (validating
//     CompletedPart ordering and MinMPUPartSize)
//   - S3 checksum and aws-chunked stream helpers (CRC32Base64, CRC32CBase64,
//     CRC64NVMES3Base64 using CRC64NVMEPoly, StripAWSChunkedEncoding,
//     DecodeAWSChunked)
//   - MapError and typed error sentinels (ErrNoSuchBucket, ErrNoSuchKey,
//     ErrInvalidPartOrder, ErrEntityTooSmall, ErrSlowDown, ErrAccessDenied)
//   - Native() Stage 3 escape hatch returning *storage.Client and ForAuditActor
//     audit actor binding.
package s3adv
