// Package amqp implements the AMQP 1.0 wire engine, type codec, CBS ($cbs)
// authentication, $management RPC, AMQPWSB10 WebSocket upgrade, and batched
// 0x80013700 message framing tailored for Azure Event Hubs via BridgeAdapter.
//
// Key components:
//   - Server, NewServer, BridgeAdapter, InboundMessage, Delivery, ManagementReq,
//     ManagementResp, and UpgradeWebSocket
//   - AMQP type and frame codecs (EncodeFrame, DecodePerformative, EncodeValue,
//     DecodeValue, EncodeMessageSections, DecodeMessageSections)
package amqp
