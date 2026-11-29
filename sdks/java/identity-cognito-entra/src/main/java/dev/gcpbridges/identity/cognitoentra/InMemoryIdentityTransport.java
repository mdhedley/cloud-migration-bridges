package dev.gcpbridges.identity.cognitoentra;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.CodeMismatchException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.InvalidParameterException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.NotAuthorizedException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.UserNotFoundException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.UsernameExistsException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class InMemoryIdentityTransport implements IdentityTransport {
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();
    private static final Base64.Encoder B64URL_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64URL_DEC = Base64.getUrlDecoder();

    private static final class StoredUser {
        String localId;
        String email;
        String username;
        String userStatus;
        boolean enabled;
        boolean emailVerified;
        long validSince;
        String password;
        List<UserAttribute> attributes = new ArrayList<>();
        Map<String, Object> customAttributes = new LinkedHashMap<>();
        List<String> groups = new ArrayList<>();
        boolean mfaEnabled;

        UserRecord toRecord() {
            return new UserRecord(
                    localId,
                    email,
                    username,
                    userStatus,
                    enabled,
                    emailVerified,
                    validSince,
                    List.copyOf(attributes),
                    ClaimsOverflowEngine.deepCopyMap(customAttributes),
                    List.copyOf(groups),
                    mfaEnabled);
        }
    }

    private final KeyPair keyPair;
    private final String kid = "bridge-key-1";
    private final String issuerBase;
    private final List<RecordedCall> calls = new ArrayList<>();
    private final Map<String, StoredUser> usersById = new LinkedHashMap<>();
    private final Map<String, String> idByEmail = new LinkedHashMap<>();
    private final Set<String> deletedUsers = new LinkedHashSet<>();
    private final Map<String, String> confirmCodes = new LinkedHashMap<>();
    private final Map<String, String> resetCodes = new LinkedHashMap<>();
    private final Map<String, String> refreshTokens = new LinkedHashMap<>();
    private final Map<String, String> mfaSessions = new LinkedHashMap<>();
    private final Map<String, Set<String>> groups = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> pools = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> overflow = new LinkedHashMap<>();
    private long tokenSeq = 0L;
    private final Map<String, Long> issuedSeqByJti = new LinkedHashMap<>();
    private final Map<String, String> ownerByJti = new LinkedHashMap<>();
    private final Map<String, Long> revokedSeqByUser = new LinkedHashMap<>();
    private RuntimeException nextError;

    private long nextSeqLocked() {
        return ++tokenSeq;
    }

    public InMemoryIdentityTransport() {
        this("http://127.0.0.1:8094");
    }

    public InMemoryIdentityTransport(String issuerBase) {
        this.issuerBase = (issuerBase == null || issuerBase.isBlank()
                ? "http://127.0.0.1:8094"
                : issuerBase.replaceAll("/+$", ""));
        try {
            KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
            kpg.initialize(2048);
            this.keyPair = kpg.generateKeyPair();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to generate RSA-2048 keypair", e);
        }
    }

    public synchronized void setNextError(RuntimeException nextError) {
        this.nextError = nextError;
    }

    public synchronized List<RecordedCall> calls() {
        return List.copyOf(calls);
    }

    public synchronized UserRecord seedUser(
            String uid, String email, String password, boolean confirmed, List<String> userGroups) {
        String id = (uid == null || uid.isBlank()) ? UUID.randomUUID().toString() : uid;
        StoredUser u = new StoredUser();
        u.localId = id;
        u.email = email;
        u.username = email;
        u.userStatus = confirmed ? "CONFIRMED" : "UNCONFIRMED";
        u.enabled = true;
        u.emailVerified = confirmed;
        u.validSince = Instant.now().getEpochSecond() - 1;
        u.password = password;
        if (userGroups != null) {
            u.groups.addAll(userGroups);
            u.customAttributes.put("cognito:groups", new ArrayList<>(userGroups));
            for (String g : userGroups) {
                groups.computeIfAbsent(g, ignored -> new LinkedHashSet<>()).add(id);
            }
        }
        deletedUsers.remove(id);
        usersById.put(id, u);
        idByEmail.put(email.toLowerCase(Locale.ROOT), id);
        return u.toRecord();
    }

    public synchronized void setCustomAttributes(String uid, Map<String, Object> customAttributes) {
        StoredUser u = usersById.get(uid);
        if (u != null) {
            u.customAttributes.clear();
            if (customAttributes != null) {
                u.customAttributes.putAll(ClaimsOverflowEngine.deepCopyMap(customAttributes));
            }
            if (!u.groups.isEmpty()) {
                u.customAttributes.put("cognito:groups", new ArrayList<>(u.groups));
            }
        }
    }

    public synchronized String mintTestToken(Map<String, Object> claims) {
        long now = Instant.now().getEpochSecond();
        Map<String, Object> payload = ClaimsOverflowEngine.deepCopyMap(claims);
        boolean hasExplicitIat = payload.containsKey("iat");
        payload.putIfAbsent("iat", now);
        payload.putIfAbsent("exp", now + 3600);
        payload.putIfAbsent("iss", issuerBase);
        if (!hasExplicitIat) {
            String jti = payload.get("jti") instanceof String s && !s.isEmpty()
                    ? s
                    : UUID.randomUUID().toString();
            payload.put("jti", jti);
            issuedSeqByJti.put(jti, nextSeqLocked());
            if (payload.get("sub") instanceof String sub && !sub.isEmpty()) {
                ownerByJti.put(jti, sub);
            }
        }
        return signJwt(payload);
    }

    private void recordLocked(String op, String target, Map<String, String> headers) {
        calls.add(new RecordedCall(op, target, headers == null ? Map.of() : Map.copyOf(headers)));
        if (nextError != null) {
            RuntimeException err = nextError;
            nextError = null;
            throw err;
        }
    }

    private StoredUser findUserLocked(String identifier) {
        if (identifier == null) {
            return null;
        }
        StoredUser direct = usersById.get(identifier);
        if (direct != null) {
            return direct;
        }
        String mapped = idByEmail.get(identifier.trim().toLowerCase(Locale.ROOT));
        return mapped == null ? null : usersById.get(mapped);
    }

    private String signJwt(Map<String, Object> payload) {
        try {
            String hdr = B64URL_ENC.encodeToString(
                    MAPPER.writeValueAsBytes(Map.of("alg", "RS256", "typ", "JWT", "kid", kid)));
            String pay = B64URL_ENC.encodeToString(MAPPER.writeValueAsBytes(payload));
            String signingInput = hdr + "." + pay;
            Signature sig = Signature.getInstance("SHA256withRSA");
            sig.initSign(keyPair.getPrivate());
            sig.update(signingInput.getBytes(StandardCharsets.US_ASCII));
            return signingInput + "." + B64URL_ENC.encodeToString(sig.sign());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign JWT", e);
        }
    }

    private AuthTokens mintTokensLocked(StoredUser u, String clientId) {
        long now = Instant.now().getEpochSecond();
        Map<String, Object> base = new LinkedHashMap<>();
        base.put("sub", u.localId);
        base.put("oid", u.localId);
        base.put("email", u.email);
        base.put("cognito:username", u.username);
        base.put("iss", issuerBase);
        base.put("aud", clientId == null ? "" : clientId);
        base.put("iat", now);
        base.put("exp", now + 3600);
        base.putAll(u.customAttributes);
        if (!u.groups.isEmpty()) {
            base.put("cognito:groups", new ArrayList<>(u.groups));
        }
        var budget = ClaimsOverflowEngine.enforceClaimsBudget(
                u.localId, base, ClaimsOverflowEngine.CLAIMS_OVERFLOW_MAX_BYTES);
        if (budget.overflow()) {
            overflow.put(u.localId, budget.fullClaims());
        }
        long seq = nextSeqLocked();
        String idJti = UUID.randomUUID().toString();
        String accJti = UUID.randomUUID().toString();
        Map<String, Object> idClaims = ClaimsOverflowEngine.deepCopyMap(budget.trimmedClaims());
        idClaims.put("token_use", "id");
        idClaims.put("jti", idJti);
        Map<String, Object> accClaims = ClaimsOverflowEngine.deepCopyMap(budget.trimmedClaims());
        accClaims.put("token_use", "access");
        accClaims.put("jti", accJti);
        issuedSeqByJti.put(idJti, seq);
        issuedSeqByJti.put(accJti, seq);
        ownerByJti.put(idJti, u.localId);
        ownerByJti.put(accJti, u.localId);

        String rt = "rt-" + UUID.randomUUID();
        refreshTokens.put(rt, u.localId);
        return new AuthTokens(signJwt(idClaims), signJwt(accClaims), rt, 3600, "Bearer", null, null);
    }

    private static String toUnsignedB64Url(BigInteger val) {
        byte[] raw = val.toByteArray();
        if (raw.length > 1 && raw[0] == 0) {
            raw = Arrays.copyOfRange(raw, 1, raw.length);
        }
        return B64URL_ENC.encodeToString(raw);
    }

    @Override
    public synchronized SignUpResult signUp(
            String username, String password, List<UserAttribute> attributes, Map<String, String> headers) {
        recordLocked("signUp", username, headers);
        if (findUserLocked(username) != null) {
            throw new UsernameExistsException("An account with the given email already exists.");
        }
        String uid = UUID.randomUUID().toString();
        String email = username;
        if (attributes != null) {
            for (UserAttribute a : attributes) {
                if ("email".equals(a.name()) && a.value() != null && !a.value().isEmpty()) {
                    email = a.value();
                }
            }
        }
        StoredUser u = new StoredUser();
        u.localId = uid;
        u.email = email;
        u.username = username;
        u.userStatus = "UNCONFIRMED";
        u.enabled = true;
        u.emailVerified = false;
        u.validSince = Instant.now().getEpochSecond() - 1;
        u.password = password;
        if (attributes != null) {
            u.attributes.addAll(attributes);
        }
        usersById.put(uid, u);
        idByEmail.put(username.toLowerCase(Locale.ROOT), uid);
        idByEmail.put(email.toLowerCase(Locale.ROOT), uid);
        confirmCodes.put(username.toLowerCase(Locale.ROOT), "123456");
        return new SignUpResult(uid, false);
    }

    @Override
    public synchronized void confirmSignUp(String username, String code, Map<String, String> headers) {
        recordLocked("confirmSignUp", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        String expected = confirmCodes.get(username.toLowerCase(Locale.ROOT));
        if (expected != null && !expected.equals(code)) {
            throw new CodeMismatchException("Invalid verification code provided.");
        }
        u.userStatus = "CONFIRMED";
        u.emailVerified = true;
        confirmCodes.remove(username.toLowerCase(Locale.ROOT));
    }

    @Override
    public synchronized AuthTokens signInWithPassword(
            String username, String password, String clientId, Map<String, String> headers) {
        recordLocked("signInWithPassword", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null || !u.password.equals(password)) {
            throw new NotAuthorizedException("Incorrect username or password.");
        }
        if (!u.enabled) {
            throw new NotAuthorizedException("User is disabled.");
        }
        if ("FORCE_CHANGE_PASSWORD".equals(u.userStatus)) {
            String sess = "mfa-sess-" + UUID.randomUUID();
            mfaSessions.put(sess, u.localId);
            return new AuthTokens(null, null, null, 0, null, "NEW_PASSWORD_REQUIRED", sess);
        }
        if (u.mfaEnabled) {
            String sess = "mfa-sess-" + UUID.randomUUID();
            mfaSessions.put(sess, u.localId);
            return new AuthTokens(null, null, null, 0, null, "SOFTWARE_TOKEN_MFA", sess);
        }
        return mintTokensLocked(u, clientId);
    }

    @Override
    public synchronized AuthTokens refreshToken(
            String refreshToken, String clientId, Map<String, String> headers) {
        recordLocked("refreshToken", refreshToken, headers);
        String uid = refreshTokens.get(refreshToken);
        if (uid == null) {
            throw new NotAuthorizedException("Invalid Refresh Token");
        }
        StoredUser u = usersById.get(uid);
        if (u == null || !u.enabled) {
            throw new NotAuthorizedException("User revoked or disabled");
        }
        return mintTokensLocked(u, clientId);
    }

    @Override
    public synchronized AuthTokens respondToAuthChallenge(
            String challengeName, String session, Map<String, String> responses, Map<String, String> headers) {
        recordLocked("respondToAuthChallenge", challengeName, headers);
        String uid = mfaSessions.get(session);
        if (uid == null) {
            throw new NotAuthorizedException("Invalid challenge session");
        }
        StoredUser u = usersById.get(uid);
        if ("NEW_PASSWORD_REQUIRED".equals(challengeName)) {
            String np = responses == null ? null : responses.get("NEW_PASSWORD");
            if (np == null || np.isEmpty()) {
                throw new InvalidParameterException("NEW_PASSWORD is required");
            }
            u.password = np;
            u.userStatus = "CONFIRMED";
        } else if ("SOFTWARE_TOKEN_MFA".equals(challengeName) || "SMS_MFA".equals(challengeName)) {
            String code = responses == null
                    ? ""
                    : responses.getOrDefault(
                            "SOFTWARE_TOKEN_MFA_CODE", responses.getOrDefault("SMS_MFA_CODE", ""));
            if (code.isEmpty() || "000000".equals(code)) {
                throw new CodeMismatchException("Invalid MFA code");
            }
        } else {
            throw new InvalidParameterException("Unsupported challenge: " + challengeName);
        }
        mfaSessions.remove(session);
        return mintTokensLocked(u, "challenge-client");
    }

    @Override
    public synchronized String forgotPassword(String username, Map<String, String> headers) {
        recordLocked("forgotPassword", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        resetCodes.put(u.email.toLowerCase(Locale.ROOT), "654321");
        return u.email;
    }

    @Override
    public synchronized void confirmForgotPassword(
            String username, String code, String newPassword, Map<String, String> headers) {
        recordLocked("confirmForgotPassword", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        String expected = resetCodes.get(u.email.toLowerCase(Locale.ROOT));
        if (expected == null || !expected.equals(code)) {
            throw new CodeMismatchException("Invalid verification code provided.");
        }
        u.password = newPassword;
        resetCodes.remove(u.email.toLowerCase(Locale.ROOT));
    }

    @Override
    public synchronized UserRecord lookupUser(String identifier, Map<String, String> headers) {
        recordLocked("lookupUser", identifier, headers);
        StoredUser u = findUserLocked(identifier);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        return u.toRecord();
    }

    @Override
    public synchronized void updateUserAttributes(
            String uid, List<UserAttribute> attributes, Map<String, String> headers) {
        recordLocked("updateUserAttributes", uid, headers);
        StoredUser u = findUserLocked(uid);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        Map<String, String> merged = new LinkedHashMap<>();
        for (UserAttribute a : u.attributes) {
            merged.put(a.name(), a.value());
        }
        if (attributes != null) {
            for (UserAttribute a : attributes) {
                merged.put(a.name(), a.value());
                if ("email".equals(a.name()) && a.value() != null && !a.value().isEmpty()) {
                    u.email = a.value();
                    idByEmail.put(a.value().toLowerCase(Locale.ROOT), u.localId);
                }
            }
        }
        List<String> keys = new ArrayList<>(merged.keySet());
        Collections.sort(keys);
        u.attributes.clear();
        for (String k : keys) {
            u.attributes.add(new UserAttribute(k, merged.get(k)));
        }
    }

    @Override
    public synchronized void revokeRefreshTokens(String uid, Map<String, String> headers) {
        recordLocked("revokeRefreshTokens", uid, headers);
        StoredUser u = findUserLocked(uid);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        u.validSince = Instant.now().getEpochSecond() + 1;
        revokedSeqByUser.put(u.localId, nextSeqLocked());
        refreshTokens.entrySet().removeIf(e -> u.localId.equals(e.getValue()));
    }

    @Override
    public synchronized UserRecord adminCreateUser(
            String username, String tempPassword, List<UserAttribute> attributes, Map<String, String> headers) {
        recordLocked("adminCreateUser", username, headers);
        if (findUserLocked(username) != null) {
            throw new UsernameExistsException("User account already exists.");
        }
        String uid = UUID.randomUUID().toString();
        String email = username;
        if (attributes != null) {
            for (UserAttribute a : attributes) {
                if ("email".equals(a.name()) && a.value() != null && !a.value().isEmpty()) {
                    email = a.value();
                }
            }
        }
        StoredUser u = new StoredUser();
        u.localId = uid;
        u.email = email;
        u.username = username;
        u.userStatus = (tempPassword != null && !tempPassword.isEmpty()) ? "FORCE_CHANGE_PASSWORD" : "CONFIRMED";
        u.enabled = true;
        u.emailVerified = true;
        u.validSince = Instant.now().getEpochSecond() - 1;
        u.password = tempPassword == null ? "" : tempPassword;
        if (attributes != null) {
            u.attributes.addAll(attributes);
        }
        usersById.put(uid, u);
        idByEmail.put(username.toLowerCase(Locale.ROOT), uid);
        idByEmail.put(email.toLowerCase(Locale.ROOT), uid);
        return u.toRecord();
    }

    @Override
    public synchronized void adminSetUserPassword(
            String username, String password, boolean permanent, Map<String, String> headers) {
        recordLocked("adminSetUserPassword", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        u.password = password;
        u.userStatus = permanent ? "CONFIRMED" : "FORCE_CHANGE_PASSWORD";
    }

    @Override
    public synchronized void adminSetUserEnabled(
            String username, boolean enabled, Map<String, String> headers) {
        recordLocked("adminSetUserEnabled", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        u.enabled = enabled;
    }

    @Override
    public synchronized void adminDeleteUser(String username, Map<String, String> headers) {
        recordLocked("adminDeleteUser", username, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        String uid = u.localId;
        deletedUsers.add(uid);
        idByEmail.remove(u.email.toLowerCase(Locale.ROOT));
        idByEmail.remove(u.username.toLowerCase(Locale.ROOT));
        usersById.remove(uid);
        overflow.remove(uid);
        revokedSeqByUser.remove(uid);
        confirmCodes.remove(u.username.toLowerCase(Locale.ROOT));
        confirmCodes.remove(u.email.toLowerCase(Locale.ROOT));
        resetCodes.remove(u.username.toLowerCase(Locale.ROOT));
        resetCodes.remove(u.email.toLowerCase(Locale.ROOT));
        refreshTokens.entrySet().removeIf(e -> uid.equals(e.getValue()));
        mfaSessions.entrySet().removeIf(e -> uid.equals(e.getValue()));
        var jtiIt = ownerByJti.entrySet().iterator();
        while (jtiIt.hasNext()) {
            var entry = jtiIt.next();
            if (uid.equals(entry.getValue())) {
                issuedSeqByJti.remove(entry.getKey());
                jtiIt.remove();
            }
        }
        for (Set<String> members : groups.values()) {
            members.remove(uid);
        }
    }

    @Override
    public synchronized List<UserRecord> listUsers(String filter, int limit, Map<String, String> headers) {
        recordLocked("listUsers", filter, headers);
        String q = filter == null ? "" : filter.toLowerCase(Locale.ROOT);
        List<UserRecord> out = new ArrayList<>();
        for (StoredUser u : usersById.values()) {
            if (q.isEmpty()
                    || u.email.toLowerCase(Locale.ROOT).contains(q)
                    || u.username.toLowerCase(Locale.ROOT).contains(q)) {
                out.add(u.toRecord());
            }
        }
        out.sort(Comparator.comparing(UserRecord::email));
        if (limit > 0 && out.size() > limit) {
            return new ArrayList<>(out.subList(0, limit));
        }
        return out;
    }

    @Override
    public synchronized void adminAddUserToGroup(
            String username, String groupName, Map<String, String> headers) {
        recordLocked("adminAddUserToGroup", username + "/" + groupName, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        if (!u.groups.contains(groupName)) {
            u.groups.add(groupName);
        }
        u.customAttributes.put("cognito:groups", new ArrayList<>(u.groups));
        groups.computeIfAbsent(groupName, ignored -> new LinkedHashSet<>()).add(u.localId);
    }

    @Override
    public synchronized void adminRemoveUserFromGroup(
            String username, String groupName, Map<String, String> headers) {
        recordLocked("adminRemoveUserFromGroup", username + "/" + groupName, headers);
        StoredUser u = findUserLocked(username);
        if (u == null) {
            throw new UserNotFoundException("User does not exist.");
        }
        u.groups.remove(groupName);
        u.customAttributes.put("cognito:groups", new ArrayList<>(u.groups));
        Set<String> members = groups.get(groupName);
        if (members != null) {
            members.remove(u.localId);
        }
    }

    @Override
    public synchronized List<UserRecord> listUsersInGroup(String groupName, Map<String, String> headers) {
        recordLocked("listUsersInGroup", groupName, headers);
        Set<String> members = groups.getOrDefault(groupName, Set.of());
        List<UserRecord> out = new ArrayList<>();
        for (String id : members) {
            StoredUser u = usersById.get(id);
            if (u != null) {
                out.add(u.toRecord());
            }
        }
        out.sort(Comparator.comparing(UserRecord::email));
        return out;
    }

    @Override
    public synchronized Map<String, Object> describeUserPool(String poolId, Map<String, String> headers) {
        recordLocked("describeUserPool", poolId, headers);
        if (pools.containsKey(poolId)) {
            return ClaimsOverflowEngine.deepCopyMap(pools.get(poolId));
        }
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("Id", poolId);
        meta.put("Name", poolId);
        meta.put("Status", "Enabled");
        meta.put("EstimatedNumberOfUsers", usersById.size());
        meta.put("MfaConfiguration", "OPTIONAL");
        return meta;
    }

    @Override
    public synchronized Map<String, Object> createUserPool(String poolName, Map<String, String> headers) {
        recordLocked("createUserPool", poolName, headers);
        String id = "us-east-1_" + UUID.randomUUID().toString().replace("-", "").substring(0, 9);
        Map<String, Object> pool = new LinkedHashMap<>();
        pool.put("Id", id);
        pool.put("Name", poolName);
        pool.put("Status", "Enabled");
        pools.put(id, pool);
        return ClaimsOverflowEngine.deepCopyMap(pool);
    }

    @Override
    public synchronized OpenIdConfiguration getOpenIdConfiguration(
            String issuerBaseArg, String tenant, String policy, Map<String, String> headers) {
        recordLocked("getOpenIdConfiguration", policy != null ? tenant + "/" + policy : (tenant != null ? tenant : "root"), headers);
        String base = (issuerBaseArg == null || issuerBaseArg.isBlank() ? issuerBase : issuerBaseArg).replaceAll("/+$", "");
        if (tenant != null && !tenant.isEmpty() && policy != null && !policy.isEmpty()) {
            return new OpenIdConfiguration(
                    base + "/" + tenant + "/" + policy + "/v2.0",
                    base + "/jwks.json",
                    base + "/" + tenant + "/" + policy + "/oauth2/v2.0/authorize",
                    base + "/" + tenant + "/" + policy + "/oauth2/v2.0/token",
                    base + "/oauth2/userInfo",
                    List.of("RS256"));
        }
        if (tenant != null && !tenant.isEmpty()) {
            return new OpenIdConfiguration(
                    base + "/" + tenant,
                    base + "/" + tenant + "/.well-known/jwks.json",
                    base + "/oauth2/authorize",
                    base + "/oauth2/token",
                    base + "/oauth2/userInfo",
                    List.of("RS256"));
        }
        return new OpenIdConfiguration(
                base,
                base + "/jwks.json",
                base + "/oauth2/authorize",
                base + "/oauth2/token",
                base + "/oauth2/userInfo",
                List.of("RS256"));
    }

    @Override
    public synchronized JwkSet getJwks(String poolId, Map<String, String> headers) {
        recordLocked("getJwks", poolId, headers);
        RSAPublicKey pub = (RSAPublicKey) keyPair.getPublic();
        return new JwkSet(List.of(new JwkKey(
                "RSA",
                kid,
                "sig",
                "RS256",
                toUnsignedB64Url(pub.getModulus()),
                toUnsignedB64Url(pub.getPublicExponent()))));
    }

    @Override
    public synchronized Map<String, Object> verifyToken(
            String token, String expectedUse, Map<String, String> headers) {
        recordLocked("verifyToken", expectedUse == null ? "any" : expectedUse, headers);
        String[] parts = (token == null ? "" : token.trim()).split("\\.", -1);
        if (parts.length != 3) {
            throw new NotAuthorizedException("Invalid Access Token");
        }
        Map<String, Object> hdr;
        Map<String, Object> claims;
        byte[] sigBytes;
        try {
            hdr = MAPPER.readValue(B64URL_DEC.decode(parts[0]), new TypeReference<>() {});
            claims = MAPPER.readValue(B64URL_DEC.decode(parts[1]), new TypeReference<>() {});
            sigBytes = B64URL_DEC.decode(parts[2]);
        } catch (Exception e) {
            throw new NotAuthorizedException("Malformed JWT");
        }
        if (hdr == null || claims == null) {
            throw new NotAuthorizedException("Malformed JWT");
        }
        if (!"RS256".equals(hdr.get("alg"))) {
            throw new NotAuthorizedException("Unsupported JWT algorithm");
        }
        try {
            Signature sig = Signature.getInstance("SHA256withRSA");
            sig.initVerify(keyPair.getPublic());
            sig.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
            if (!sig.verify(sigBytes)) {
                throw new NotAuthorizedException("Invalid JWT signature");
            }
        } catch (GeneralSecurityException e) {
            throw new NotAuthorizedException("JWT signature verification failed");
        }
        long now = Instant.now().getEpochSecond();
        Object expObj = claims.get("exp");
        long exp = expObj instanceof Number n ? n.longValue() : 0L;
        if (exp <= now) {
            throw new NotAuthorizedException("Token expired");
        }
        if (expectedUse != null && claims.get("token_use") instanceof String tu && !tu.equals(expectedUse)) {
            throw new NotAuthorizedException("Unexpected token_use");
        }
        if (claims.get("sub") instanceof String sub && !sub.isEmpty()) {
            if (deletedUsers.contains(sub)) {
                throw new NotAuthorizedException("User has been deleted");
            }
            if (usersById.containsKey(sub)) {
                StoredUser u = usersById.get(sub);
                if (!u.enabled) {
                    throw new NotAuthorizedException("User disabled");
                }
                Long revSeq = revokedSeqByUser.get(sub);
                Long issuedSeq = claims.get("jti") instanceof String jti ? issuedSeqByJti.get(jti) : null;
                if (revSeq != null && revSeq > 0L && issuedSeq != null) {
                    if (issuedSeq <= revSeq) {
                        throw new NotAuthorizedException("Access Token has been revoked");
                    }
                } else {
                    long iat = claims.get("iat") instanceof Number n ? n.longValue() : 0L;
                    if (iat < u.validSince) {
                        throw new NotAuthorizedException("Access Token has been revoked");
                    }
                }
            }
        }
        return ClaimsOverflowEngine.deepCopyMap(claims);
    }

    @Override
    public synchronized void putOverflowClaims(
            String uid, Map<String, Object> fullClaims, Map<String, String> headers) {
        recordLocked("putOverflowClaims", ClaimsOverflowEngine.CLAIMS_OVERFLOW_COLLECTION + "/" + uid, headers);
        overflow.put(uid, ClaimsOverflowEngine.deepCopyMap(fullClaims));
    }

    @Override
    public synchronized Map<String, Object> getOverflowClaims(String uid, Map<String, String> headers) {
        recordLocked("getOverflowClaims", ClaimsOverflowEngine.CLAIMS_OVERFLOW_COLLECTION + "/" + uid, headers);
        Map<String, Object> doc = overflow.get(uid);
        return doc == null ? null : ClaimsOverflowEngine.deepCopyMap(doc);
    }
}
