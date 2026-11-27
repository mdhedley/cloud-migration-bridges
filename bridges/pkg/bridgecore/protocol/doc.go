// Package protocol implements deterministic multi-protocol HTTP/AMQP request
// classification and wire-level framing/codecs for Stage 1 AWS and Azure
// migration bridges.
//
// Supported wire protocols and codecs:
//   - AWS JSON 1.0 / 1.1 (with optional IEEE CRC32 x-amz-crc32 response signing)
//   - Smithy rpc-v2-cbor (application/cbor) & AWS CBOR 1.1 (application/x-amz-cbor-1.1)
//   - AWS Query / XML (STS, SNS, legacy SQS, CloudWatch)
//   - AWS S3 REST-XML & O(1)-memory streaming aws-chunked decoding
//   - AWS HTTP/2 Binary EventStream (application/vnd.amazon.eventstream)
//   - Azure Versioned REST (dynamic YYYY-MM-DD x-ms-version echo, OData JSON, Storage XML, CRC64-LE)
//   - AMQP 1.0 protocol/frame framing, AMQPWSB10 WebSocket upgrade detection,
//     $cbs/$management envelopes, 0x80013700 batched messages, and mixed-endian .NET Guid LockTokens
package protocol
