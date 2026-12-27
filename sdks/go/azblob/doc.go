// Package azblob provides a pure-Go Stage 2 GA source-compatible Azure Blob
// Storage wrapper around Google Cloud Storage (*storage.Client).
//
// It wraps *storage.Client via *core.BridgeClient[*storage.Client] and provides:
//   - Client and NewClient supporting UploadBlockBlob, DownloadBlob,
//     DownloadBlobRange, DeleteBlob, ListBlobs, ListContainers, StageBlock,
//     CommitBlockList, UploadPages, SetStandardBlobTier, ValidatePageRange
//     (512-byte alignment), and 32-ary balanced ComposeTree (MaxComposeSources,
//     StagingPrefix)
//   - Digest helpers (CRC64NVMEAzureBase64 using CRC64NVMEPoly, MD5Base64) and
//     lease tracking (LeaseHandle, NewLeaseHandle, AcquireLease, Acquire,
//     Renew, Change, Release)
//   - MapError and typed error sentinels (ErrContainerNotFound, ErrBlobNotFound,
//     ErrInvalidPageRange, ErrInvalidRangeCRC64, ErrInvalidBlockList,
//     ErrConditionNotMet, ErrBlobAlreadyExists, ErrInvalidTier,
//     ErrLeaseConflict, ErrAccessDenied, ErrServiceBusy)
//   - Native() Stage 3 escape hatch returning *storage.Client and ForAuditActor
//     with GCS custom audit header injection.
package azblob
