// Package amqp implements the AMQP 1.0 wire engine, type codec, CBS ($cbs)
// authentication, $management RPC, AMQPWSB10 WebSocket upgrade, mixed-endian
// .NET Guid LockToken encoding, and batched 0x80013700 message framing
// tailored for Azure Service Bus via BridgeAdapter.
//
// Key components:
//   - Server, NewServer, BridgeAdapter, InboundMessage, Delivery,
//     ManagementResp, and UpgradeWebSocket
//   - AMQP type and frame codecs (EncodeFrame, DecodePerformative, EncodeValue,
//     DecodeValue, EncodeMessageSections, DecodeMessageSections)
package amqp
