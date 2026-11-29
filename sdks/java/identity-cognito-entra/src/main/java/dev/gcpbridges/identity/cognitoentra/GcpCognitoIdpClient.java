package dev.gcpbridges.identity.cognitoentra;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.auth.FirebaseAuth;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.AccessDeniedException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.InvalidParameterException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.UnauthorizedException;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.JwkSet;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.OpenIdConfiguration;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.UserAttribute;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.UserRecord;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class GcpCognitoIdpClient extends BridgeClient<FirebaseAuth> implements AutoCloseable {
    private final String projectId;
    private final String issuerBase;
    private final String userPoolId;
    private final boolean autoProvisionDev;
    private final boolean allowSrpChallenge;
    private final int claimsOverflowMaxBytes;
    private final IdentityTransport transport;
    private final FirebaseApp ownedApp;

    public static final class Builder {
        private String projectId = "e2e-project";
        private String issuerBase = "http://127.0.0.1:8094";
        private String userPoolId = "us-east-1_E2EPool01";
        private boolean autoProvisionDev = false;
        private boolean allowSrpChallenge = false;
        private int claimsOverflowMaxBytes = ClaimsOverflowEngine.CLAIMS_OVERFLOW_MAX_BYTES;
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private FirebaseAuth firebaseAuth;
        private IdentityTransport transport;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            return this;
        }

        public Builder issuerBase(String issuerBase) {
            this.issuerBase = Objects.requireNonNull(issuerBase);
            return this;
        }

        public Builder userPoolId(String userPoolId) {
            this.userPoolId = Objects.requireNonNull(userPoolId);
            return this;
        }

        public Builder autoProvisionDev(boolean autoProvisionDev) {
            this.autoProvisionDev = autoProvisionDev;
            return this;
        }

        public Builder allowSrpChallenge(boolean allowSrpChallenge) {
            this.allowSrpChallenge = allowSrpChallenge;
            return this;
        }

        public Builder claimsOverflowMaxBytes(int claimsOverflowMaxBytes) {
            this.claimsOverflowMaxBytes = claimsOverflowMaxBytes;
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = Objects.requireNonNull(schemaMode);
            return this;
        }

        public Builder boundAuditActor(AuditActor boundAuditActor) {
            this.boundAuditActor = boundAuditActor;
            return this;
        }

        public Builder firebaseAuth(FirebaseAuth firebaseAuth) {
            this.firebaseAuth = Objects.requireNonNull(firebaseAuth);
            return this;
        }

        public Builder transport(IdentityTransport transport) {
            this.transport = Objects.requireNonNull(transport);
            return this;
        }

        public GcpCognitoIdpClient build() {
            if (claimsOverflowMaxBytes <= 0 || claimsOverflowMaxBytes > ClaimsOverflowEngine.HARD_CLAIMS_CEILING_BYTES) {
                throw new InvalidParameterException("claimsOverflowMaxBytes must be in [1, 1000]");
            }
            FirebaseApp app = null;
            FirebaseAuth auth = this.firebaseAuth;
            if (auth == null) {
                FirebaseOptions options = FirebaseOptions.builder()
                        .setProjectId(projectId)
                        .setCredentials(GoogleCredentials.create(
                                new AccessToken("offline", Date.from(Instant.now().plusSeconds(3600)))))
                        .build();
                app = FirebaseApp.initializeApp(options, "bridge-offline-" + UUID.randomUUID());
                auth = FirebaseAuth.getInstance(app);
            }
            IdentityTransport tr = this.transport != null
                    ? this.transport
                    : new InMemoryIdentityTransport(issuerBase);
            return new GcpCognitoIdpClient(
                    auth,
                    schemaMode,
                    boundAuditActor,
                    projectId,
                    issuerBase,
                    userPoolId,
                    autoProvisionDev,
                    allowSrpChallenge,
                    claimsOverflowMaxBytes,
                    tr,
                    app);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    private GcpCognitoIdpClient(
            FirebaseAuth nativeClient,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            String projectId,
            String issuerBase,
            String userPoolId,
            boolean autoProvisionDev,
            boolean allowSrpChallenge,
            int claimsOverflowMaxBytes,
            IdentityTransport transport,
            FirebaseApp ownedApp) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.projectId = projectId;
        this.issuerBase = issuerBase.replaceAll("/+$", "");
        this.userPoolId = userPoolId;
        this.autoProvisionDev = autoProvisionDev;
        this.allowSrpChallenge = allowSrpChallenge;
        this.claimsOverflowMaxBytes = claimsOverflowMaxBytes;
        this.transport = transport;
        this.ownedApp = ownedApp;
    }

    @Override
    public GcpCognitoIdpClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpCognitoIdpClient(
                nativeClient(),
                schemaMode(),
                actor,
                projectId,
                issuerBase,
                userPoolId,
                autoProvisionDev,
                allowSrpChallenge,
                claimsOverflowMaxBytes,
                transport,
                null);
    }

    @Override
    public void close() {
        if (ownedApp != null) {
            ownedApp.delete();
        }
    }

    private Map<String, String> outgoingHeaders(String srcOp) {
        AuditHeaders audit = buildAuditHeaders(AuditHeaderOptions.builder().srcOp(srcOp).build());
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Bridge-Schema-Mode", schemaMode().wireValue());
        if (!audit.requestReason().isEmpty()) {
            headers.put("X-Goog-Request-Reason", audit.requestReason());
        }
        effectiveAuditActor().ifPresent(actor -> {
            if (!actor.oidcToken().isEmpty()) {
                headers.put("Authorization", "Bearer " + actor.oidcToken());
            }
        });
        return headers;
    }

    public Map<String, Object> initiateAuth(
            String authFlow, String clientId, Map<String, String> authParameters) {
        String flow = authFlow == null ? "" : authFlow.trim();
        if ("USER_SRP_AUTH".equals(flow) && !allowSrpChallenge) {
            throw new InvalidParameterException(
                    "USER_SRP_AUTH cannot validate against Identity Platform SCRYPT hashes (LIM-T203-01); use USER_PASSWORD_AUTH.");
        }
        Map<String, String> params = authParameters == null ? Map.of() : authParameters;
        Map<String, String> headers = outgoingHeaders("cognito-idp.InitiateAuth");
        IdentityTransport.AuthTokens tokens;
        if ("USER_PASSWORD_AUTH".equals(flow)
                || "ADMIN_USER_PASSWORD_AUTH".equals(flow)
                || "USER_SRP_AUTH".equals(flow)) {
            tokens = transport.signInWithPassword(
                    params.getOrDefault("USERNAME", ""),
                    params.getOrDefault("PASSWORD", ""),
                    clientId,
                    headers);
        } else if ("REFRESH_TOKEN_AUTH".equals(flow) || "REFRESH_TOKEN".equals(flow)) {
            tokens = transport.refreshToken(params.getOrDefault("REFRESH_TOKEN", ""), clientId, headers);
        } else {
            throw new InvalidParameterException("Unsupported AuthFlow: " + flow);
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("ChallengeParameters", Map.of());
        if (tokens.challengeName() != null) {
            out.put("ChallengeName", tokens.challengeName());
            out.put("Session", tokens.session());
        } else {
            Map<String, Object> res = new LinkedHashMap<>();
            res.put("IdToken", tokens.idToken());
            res.put("AccessToken", tokens.accessToken());
            res.put("RefreshToken", tokens.refreshToken());
            res.put("ExpiresIn", tokens.expiresIn());
            res.put("TokenType", tokens.tokenType());
            out.put("AuthenticationResult", res);
        }
        if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            out.put("_bridgeMeta", Map.of(
                    "gcpTarget", "identitytoolkit.googleapis.com/v1",
                    "schemaMode", schemaMode().wireValue()));
        }
        return out;
    }

    public Map<String, Object> respondToAuthChallenge(
            String challengeName, String session, Map<String, String> responses) {
        var tokens = transport.respondToAuthChallenge(
                challengeName, session, responses, outgoingHeaders("cognito-idp.RespondToAuthChallenge"));
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("IdToken", tokens.idToken());
        res.put("AccessToken", tokens.accessToken());
        res.put("RefreshToken", tokens.refreshToken());
        res.put("ExpiresIn", tokens.expiresIn());
        res.put("TokenType", tokens.tokenType());
        return Map.of("AuthenticationResult", res);
    }

    public Map<String, Object> signUp(
            String username, String password, List<UserAttribute> attributes) {
        var res = transport.signUp(
                username, password, attributes == null ? List.of() : attributes, outgoingHeaders("cognito-idp.SignUp"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("UserConfirmed", res.confirmed());
        out.put("UserSub", res.localId());
        return out;
    }

    public Map<String, Object> confirmSignUp(String username, String confirmationCode) {
        transport.confirmSignUp(username, confirmationCode, outgoingHeaders("cognito-idp.ConfirmSignUp"));
        return Map.of();
    }

    public Map<String, Object> forgotPassword(String username) {
        String dest = transport.forgotPassword(username, outgoingHeaders("cognito-idp.ForgotPassword"));
        return Map.of("CodeDeliveryDetails", Map.of(
                "AttributeName", "email",
                "DeliveryMedium", "EMAIL",
                "Destination", dest));
    }

    public Map<String, Object> confirmForgotPassword(
            String username, String confirmationCode, String newPassword) {
        transport.confirmForgotPassword(
                username, confirmationCode, newPassword, outgoingHeaders("cognito-idp.ConfirmForgotPassword"));
        return Map.of();
    }

    public Map<String, Object> getUser(String accessToken) {
        Map<String, String> headers = outgoingHeaders("cognito-idp.GetUser");
        Map<String, Object> claims = transport.verifyToken(accessToken, "access", headers);
        String id = claims.get("sub") instanceof String s ? s : String.valueOf(claims.getOrDefault("email", ""));
        UserRecord rec = transport.lookupUser(id, headers);
        List<UserAttribute> attrs = new ArrayList<>();
        attrs.add(new UserAttribute("sub", rec.localId()));
        attrs.add(new UserAttribute("email", rec.email()));
        attrs.add(new UserAttribute("email_verified", String.valueOf(rec.emailVerified())));
        attrs.addAll(rec.attributes());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("Username", rec.username());
        out.put("UserAttributes", attrs);
        out.put("Claims", rehydrateClaims(claims, rec.localId()));
        return out;
    }

    public Map<String, Object> updateUserAttributes(String accessToken, List<UserAttribute> attributes) {
        Map<String, String> headers = outgoingHeaders("cognito-idp.UpdateUserAttributes");
        Map<String, Object> claims = transport.verifyToken(accessToken, "access", headers);
        transport.updateUserAttributes(String.valueOf(claims.getOrDefault("sub", "")), attributes, headers);
        return Map.of();
    }

    public Map<String, Object> globalSignOut(String accessToken) {
        Map<String, String> headers = outgoingHeaders("cognito-idp.GlobalSignOut");
        Map<String, Object> claims = transport.verifyToken(accessToken, "access", headers);
        transport.revokeRefreshTokens(String.valueOf(claims.getOrDefault("sub", "")), headers);
        return Map.of();
    }

    public Map<String, Object> adminGetUser(String userPoolIdArg, String username) {
        UserRecord rec = transport.lookupUser(username, outgoingHeaders("cognito-idp.AdminGetUser"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("Username", rec.username());
        out.put("UserStatus", rec.userStatus());
        out.put("Enabled", rec.enabled());
        out.put("UserAttributes", List.of(
                new UserAttribute("sub", rec.localId()),
                new UserAttribute("email", rec.email()),
                new UserAttribute("email_verified", String.valueOf(rec.emailVerified()))));
        out.put("Groups", rec.groups());
        return out;
    }

    public Map<String, Object> adminCreateUser(
            String userPoolIdArg, String username, String tempPassword, List<UserAttribute> attrs) {
        UserRecord rec = transport.adminCreateUser(
                username, tempPassword, attrs == null ? List.of() : attrs, outgoingHeaders("cognito-idp.AdminCreateUser"));
        return Map.of("User", Map.of(
                "Username", rec.username(),
                "UserStatus", rec.userStatus(),
                "Enabled", rec.enabled(),
                "Attributes", List.of(
                        new UserAttribute("sub", rec.localId()),
                        new UserAttribute("email", rec.email()))));
    }

    public Map<String, Object> adminSetUserPassword(
            String userPoolIdArg, String username, String password, boolean permanent) {
        transport.adminSetUserPassword(
                username, password, permanent, outgoingHeaders("cognito-idp.AdminSetUserPassword"));
        return Map.of();
    }

    public Map<String, Object> adminDisableUser(String userPoolIdArg, String username) {
        transport.adminSetUserEnabled(username, false, outgoingHeaders("cognito-idp.AdminDisableUser"));
        return Map.of();
    }

    public Map<String, Object> adminEnableUser(String userPoolIdArg, String username) {
        transport.adminSetUserEnabled(username, true, outgoingHeaders("cognito-idp.AdminEnableUser"));
        return Map.of();
    }

    public Map<String, Object> adminDeleteUser(String userPoolIdArg, String username) {
        transport.adminDeleteUser(username, outgoingHeaders("cognito-idp.AdminDeleteUser"));
        return Map.of();
    }

    public Map<String, Object> listUsers(String userPoolIdArg, String filter, int limit) {
        List<UserRecord> recs = transport.listUsers(filter, limit, outgoingHeaders("cognito-idp.ListUsers"));
        List<Map<String, Object>> users = new ArrayList<>(recs.size());
        for (UserRecord r : recs) {
            users.add(Map.of(
                    "Username", r.username(),
                    "UserStatus", r.userStatus(),
                    "Enabled", r.enabled(),
                    "Attributes", List.of(
                            new UserAttribute("sub", r.localId()),
                            new UserAttribute("email", r.email()))));
        }
        return Map.of("Users", users);
    }

    public Map<String, Object> adminAddUserToGroup(
            String userPoolIdArg, String username, String groupName) {
        Map<String, String> headers = outgoingHeaders("cognito-idp.AdminAddUserToGroup");
        transport.adminAddUserToGroup(username, groupName, headers);
        UserRecord rec = transport.lookupUser(username, headers);
        Map<String, Object> claims = ClaimsOverflowEngine.deepCopyMap(rec.customAttributes());
        claims.put("sub", rec.localId());
        claims.put("oid", rec.localId());
        claims.put("cognito:username", rec.username());
        claims.put("cognito:groups", rec.groups());
        var budget = ClaimsOverflowEngine.enforceClaimsBudget(rec.localId(), claims, claimsOverflowMaxBytes);
        if (budget.overflow()) {
            transport.putOverflowClaims(rec.localId(), budget.fullClaims(), headers);
        }
        return Map.of();
    }

    public Map<String, Object> adminRemoveUserFromGroup(
            String userPoolIdArg, String username, String groupName) {
        transport.adminRemoveUserFromGroup(
                username, groupName, outgoingHeaders("cognito-idp.AdminRemoveUserFromGroup"));
        return Map.of();
    }

    public Map<String, Object> listUsersInGroup(String userPoolIdArg, String groupName) {
        List<UserRecord> recs = transport.listUsersInGroup(
                groupName, outgoingHeaders("cognito-idp.ListUsersInGroup"));
        List<Map<String, Object>> users = new ArrayList<>(recs.size());
        for (UserRecord r : recs) {
            users.add(Map.of(
                    "Username", r.username(),
                    "UserStatus", r.userStatus(),
                    "Enabled", r.enabled(),
                    "Attributes", List.of(
                            new UserAttribute("sub", r.localId()),
                            new UserAttribute("email", r.email()))));
        }
        return Map.of("Users", users);
    }

    public Map<String, Object> describeUserPool(String poolId) {
        return Map.of("UserPool", transport.describeUserPool(poolId, outgoingHeaders("cognito-idp.DescribeUserPool")));
    }

    public Map<String, Object> createUserPool(String poolName) {
        if (!autoProvisionDev) {
            throw new AccessDeniedException(
                    "CreateUserPool is blocked when AUTO_PROVISION_DEV=false; provision via //terraform/modules/identity-cognito-entra",
                    "bridge-cpguard");
        }
        return Map.of("UserPool", transport.createUserPool(poolName, outgoingHeaders("cognito-idp.CreateUserPool")));
    }

    public OpenIdConfiguration getOpenIdConfiguration(String tenant, String policy) {
        return transport.getOpenIdConfiguration(
                issuerBase, tenant, policy, outgoingHeaders("oidc.GetOpenIdConfiguration"));
    }

    public JwkSet getJwks(String poolId) {
        return transport.getJwks(poolId == null ? userPoolId : poolId, outgoingHeaders("oidc.GetJwks"));
    }

    public Map<String, Object> verifyBearerToken(String token) {
        try {
            Map<String, Object> claims = transport.verifyToken(
                    token, null, outgoingHeaders("entra.VerifyBearerToken"));
            String uid = claims.get("sub") instanceof String s ? s : null;
            return rehydrateClaims(claims, uid);
        } catch (IdentityBridgeException e) {
            throw new UnauthorizedException(e.getMessage());
        }
    }

    public Map<String, Object> getUserInfo(String accessToken) {
        try {
            Map<String, Object> claims = transport.verifyToken(
                    accessToken, "access", outgoingHeaders("oidc.GetUserInfo"));
            String uid = claims.get("sub") instanceof String s ? s : null;
            return rehydrateClaims(claims, uid);
        } catch (IdentityBridgeException e) {
            throw new UnauthorizedException("Invalid Bearer token");
        }
    }

    public Map<String, Object> beforeSignIn(
            String uid, Map<String, Object> customClaims, String tid) {
        Map<String, Object> candidate = ClaimsOverflowEngine.deepCopyMap(customClaims);
        if (tid != null && !tid.isEmpty() && !candidate.containsKey("tid")) {
            candidate.put("tid", tid);
        }
        var budget = ClaimsOverflowEngine.enforceClaimsBudget(uid, candidate, claimsOverflowMaxBytes);
        if (budget.overflow()) {
            String ref = budget.claimsRef() != null ? budget.claimsRef() : uid;
            transport.putOverflowClaims(ref, budget.fullClaims(), outgoingHeaders("blocking.BeforeSignIn"));
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("sessionClaims", budget.trimmedClaims());
        out.put("customClaims", ClaimsOverflowEngine.deepCopyMap(budget.trimmedClaims()));
        out.put("overflow", budget.overflow());
        return out;
    }

    public Map<String, Object> rehydrateClaims(Map<String, Object> claims, String uid) {
        Map<String, Object> out = ClaimsOverflowEngine.deepCopyMap(claims);
        if (!Boolean.TRUE.equals(out.get("claims_overflow"))) {
            return out;
        }
        String ref = out.get("claims_ref") instanceof String r && !r.isEmpty()
                ? r
                : (uid != null && !uid.isEmpty()
                        ? uid
                        : (out.get("sub") instanceof String s && !s.isEmpty()
                                ? s
                                : (out.get("oid") instanceof String o ? o : null)));
        if (ref == null || ref.isEmpty()) {
            return out;
        }
        Map<String, Object> stored = transport.getOverflowClaims(ref, outgoingHeaders("claims.RehydrateClaims"));
        if (stored != null) {
            Map<String, Object> merged = ClaimsOverflowEngine.deepCopyMap(stored);
            for (String k : List.of(
                    "sub", "email", "oid", "tid", "claims_overflow", "claims_ref", "iss", "aud", "iat", "exp", "token_use")) {
                if (out.containsKey(k)) {
                    merged.put(k, out.get(k));
                }
            }
            out = merged;
        }
        if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            out.put("_bridgeMeta", Map.of(
                    "schemaMode", schemaMode().wireValue(),
                    "overflowStore", ClaimsOverflowEngine.CLAIMS_OVERFLOW_COLLECTION + "/" + ref,
                    "rehydrated", stored != null));
        }
        return out;
    }
}
