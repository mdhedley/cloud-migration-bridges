// Package batchcodec provides zero-reflection binary framing and reflection-free
// JSON passthrough encoding/decoding for crossing the WebAssembly ABI and
// batching query payloads.
//
// Key components:
//   - Tagged Value / ValueKind model (KindNull through KindObject, plus
//     KindRawJSON to preserve integers larger than 2^53)
//   - Binary frame codecs (EncodeBatch, AppendBatch, EncodeMatchedIndices,
//     AppendMatchedIndices, EncodeCompileResult, DecodeCompileResult,
//     EncodeValue, AppendValue)
//   - JSON helpers (DecodeJSONValue, MaterializeValue, EncodeJSONValue,
//     AppendJSONValue)
package batchcodec
