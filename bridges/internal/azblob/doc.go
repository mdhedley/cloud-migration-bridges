// Package azblob implements the Azure Blob Storage REST protocol bridge backed
// by Google Cloud Storage via gcsstore.Backend.
//
// Supported protocols and features:
//   - Azure Blob Storage REST API versions 2024-11-04 through 2026-10-06
//   - Container and account operations, Block Blobs (PutBlock, PutBlockList,
//     GetBlockList), Append Blobs, and optional Page Blobs
//     (ENABLE_PAGEBLOB_PROFILE)
//   - Blob leases, metadata and tags, access tiers, snapshots, RFC 9110
//     conditional headers with Azure ETag normalization, and copy-source URL
//     validation
//
// Key exports: Handler, HandlerOptions, NewHandler, PageBlobModeFromEnv,
// ExtractAuditTarget, ValidateCopySourceURL.
package azblob
