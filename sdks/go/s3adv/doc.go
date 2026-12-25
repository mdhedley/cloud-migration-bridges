// Package s3adv provides a pure-Go Stage 2 GA source-compatible AWS S3 advanced
// wrapper around Google Cloud Storage (*storage.Client).
//
// It wraps *storage.Client via *core.BridgeClient[*storage.Client] and provides:
//   - Client and NewClient supporting PutObject, GetObject, GetObjectRange
//     (bytes=start-end, bytes=start-, bytes=-suffix), DeleteObject (idempotent
//     on 404), DeleteObjects, ListObjectsV2 (filtering _bridge_staging/),
//     GetBucketTagging, and multipart upload execution (CreateMultipartUpload,
//     UploadPart, CompleteMultipartUpload with 32-ary balanced GCS compose)
//   - ValidateMultipartParts (CompletedPart ordering and MinMPUPartSize)
//   - S3 checksum and aws-chunked stream helpers (CRC32Base64, CRC32CBase64,
//     CRC64NVMES3Base64 using CRC64NVMEPoly, StripAWSChunkedEncoding,
//     DecodeAWSChunked)
//   - MapError and typed error sentinels (ErrNoSuchBucket, ErrNoSuchKey,
//     ErrNoSuchUpload, ErrInvalidPartOrder, ErrInvalidPart, ErrEntityTooSmall,
//     ErrMalformedXML, ErrInvalidRange, ErrPreconditionFailed, ErrSlowDown,
//     ErrAccessDenied)
//   - Native() Stage 3 escape hatch returning *storage.Client and ForAuditActor
//     audit actor binding.
package s3adv
