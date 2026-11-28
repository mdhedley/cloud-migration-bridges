// Package auth implements the 3-mode identity, authentication, credential
// brokering, and per-RPC principal propagation boundary for all Stage 1 bridges:
//
//   - FEDERATED_PRINCIPAL (default): local JWKS verification (RS256/PS256/ES256
//     with 15m refresh, 24h stale-while-revalidate, 1 req/10s unknown-kid rate
//     limiter), RFC 8693 GCP STS token exchange backed by a 64-shard AES-256-GCM
//     encrypted singleflight cache with 80% TTL proactive refresh, built-in AWS
//     STS Broker minting ASIA... + AEAD-sealed X-Amz-Security-Token, full AWS
//     SigV4 header/presigned/streaming aws-chunked verification, verified
//     X-Bridge-Actor-Token assertion, and Azure User-Delegation SAS minting &
//     verification.
//   - VERIFIED_HMAC_MAPPING: cryptographically verifies legacy static AWS SigV4
//     (AKIA...), Azure SharedKey/SharedKeyLite, Service Bus SharedAccessSignature,
//     Account/Service SAS, Cosmos Master Key, and API keys against a pluggable
//     SecretVerifierProvider, then impersonates mapped GCP service accounts via
//     iamcredentials GenerateAccessToken.
//   - WORKLOAD_PASSTHROUGH: loopback-only sidecar passthrough guarded by a fatal
//     startup check refusing non-loopback listen addresses unless
//     BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true is explicitly set.
package auth
