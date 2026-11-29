package dev.gcpbridges.identity.cognitoentra;

import java.util.List;
import java.util.Map;

public interface IdentityTransport {
    record UserAttribute(String name, String value) {}

    record UserRecord(
            String localId,
            String email,
            String username,
            String userStatus,
            boolean enabled,
            boolean emailVerified,
            long validSince,
            List<UserAttribute> attributes,
            Map<String, Object> customAttributes,
            List<String> groups,
            boolean mfaEnabled) {}

    record AuthTokens(
            String idToken,
            String accessToken,
            String refreshToken,
            int expiresIn,
            String tokenType,
            String challengeName,
            String session) {}

    record OpenIdConfiguration(
            String issuer,
            String jwksUri,
            String authorizationEndpoint,
            String tokenEndpoint,
            String userinfoEndpoint,
            List<String> idTokenSigningAlgValuesSupported) {}

    record JwkKey(String kty, String kid, String use, String alg, String n, String e) {}

    record JwkSet(List<JwkKey> keys) {}

    record SignUpResult(String localId, boolean confirmed) {}

    record RecordedCall(String op, String target, Map<String, String> headers) {}

    SignUpResult signUp(
            String username, String password, List<UserAttribute> attributes, Map<String, String> headers);

    void confirmSignUp(String username, String code, Map<String, String> headers);

    AuthTokens signInWithPassword(
            String username, String password, String clientId, Map<String, String> headers);

    AuthTokens refreshToken(String refreshToken, String clientId, Map<String, String> headers);

    AuthTokens respondToAuthChallenge(
            String challengeName, String session, Map<String, String> responses, Map<String, String> headers);

    String forgotPassword(String username, Map<String, String> headers);

    void confirmForgotPassword(
            String username, String code, String newPassword, Map<String, String> headers);

    UserRecord lookupUser(String identifier, Map<String, String> headers);

    void updateUserAttributes(String uid, List<UserAttribute> attributes, Map<String, String> headers);

    void revokeRefreshTokens(String uid, Map<String, String> headers);

    UserRecord adminCreateUser(
            String username, String tempPassword, List<UserAttribute> attributes, Map<String, String> headers);

    void adminSetUserPassword(
            String username, String password, boolean permanent, Map<String, String> headers);

    void adminSetUserEnabled(String username, boolean enabled, Map<String, String> headers);

    void adminDeleteUser(String username, Map<String, String> headers);

    List<UserRecord> listUsers(String filter, int limit, Map<String, String> headers);

    void adminAddUserToGroup(String username, String groupName, Map<String, String> headers);

    void adminRemoveUserFromGroup(String username, String groupName, Map<String, String> headers);

    List<UserRecord> listUsersInGroup(String groupName, Map<String, String> headers);

    Map<String, Object> describeUserPool(String poolId, Map<String, String> headers);

    Map<String, Object> createUserPool(String poolName, Map<String, String> headers);

    OpenIdConfiguration getOpenIdConfiguration(
            String issuerBase, String tenant, String policy, Map<String, String> headers);

    JwkSet getJwks(String poolId, Map<String, String> headers);

    Map<String, Object> verifyToken(String token, String expectedUse, Map<String, String> headers);

    void putOverflowClaims(String uid, Map<String, Object> fullClaims, Map<String, String> headers);

    Map<String, Object> getOverflowClaims(String uid, Map<String, String> headers);
}
