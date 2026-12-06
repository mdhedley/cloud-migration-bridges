// Package s3adv implements the AWS S3 REST-XML object storage bridge backed by
// Google Cloud Storage via gcsstore.Backend.
//
// Supported operations and features:
//   - Bucket and object CRUD, DeleteObjects batch delete, and ListObjects /
//     ListObjectsV2 / ListObjectVersions
//   - Streaming aws-chunked uploads, multipart uploads with 32-ary DAG compose,
//     and S3 pre-signed URL verification
//   - Versioning, Object Lock WORM retention and legal hold, object/bucket
//     tagging, lifecycle XML, storage class mapping, and multi-checksum
//     validation (CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256)
package s3adv
