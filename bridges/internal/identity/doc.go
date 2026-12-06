// Package identity multiplexes AWS Cognito Identity Provider JSON 1.1 and
// Microsoft Entra / OIDC discovery, JWKS, and OAuth2 token APIs onto Google
// Cloud Identity Platform, optional Cloud Firestore overflow claims storage, or
// MemoryBackend.
//
// Key components:
//   - Cognito IDP and OIDC/OAuth2 handlers (Handler, NewHandler, Backend,
//     IdentityToolkitBackend, MemoryBackend, OverflowStore)
//   - Identity Platform beforeSignIn/beforeCreate blocking claims handler
//     (BlockingClaimsHandler) and lazy user migration hooks (MigrationHook)
//   - RS256/HS256 JWT minting (TokenSigner) and environment config loading
package identity
