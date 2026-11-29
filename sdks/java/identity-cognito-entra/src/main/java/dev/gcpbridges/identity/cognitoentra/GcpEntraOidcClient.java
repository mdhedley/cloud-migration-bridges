package dev.gcpbridges.identity.cognitoentra;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.auth.FirebaseAuth;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.JwkSet;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.OpenIdConfiguration;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class GcpEntraOidcClient extends BridgeClient<FirebaseAuth> implements AutoCloseable {
    private final GcpCognitoIdpClient delegate;
    private final FirebaseApp ownedApp;

    public static final class Builder {
        private final GcpCognitoIdpClient.Builder inner = GcpCognitoIdpClient.builder();
        private FirebaseAuth firebaseAuth;
        private String projectId = "e2e-project";

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            inner.projectId(projectId);
            return this;
        }

        public Builder issuerBase(String issuerBase) {
            inner.issuerBase(issuerBase);
            return this;
        }

        public Builder claimsOverflowMaxBytes(int maxBytes) {
            inner.claimsOverflowMaxBytes(maxBytes);
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            inner.schemaMode(schemaMode);
            return this;
        }

        public Builder boundAuditActor(AuditActor actor) {
            inner.boundAuditActor(actor);
            return this;
        }

        public Builder firebaseAuth(FirebaseAuth firebaseAuth) {
            this.firebaseAuth = Objects.requireNonNull(firebaseAuth);
            inner.firebaseAuth(firebaseAuth);
            return this;
        }

        public Builder transport(IdentityTransport transport) {
            inner.transport(transport);
            return this;
        }

        public GcpEntraOidcClient build() {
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
                inner.firebaseAuth(auth);
            }
            return new GcpEntraOidcClient(inner.build(), app);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    private GcpEntraOidcClient(GcpCognitoIdpClient delegate, FirebaseApp ownedApp) {
        super(delegate.nativeClient(), delegate.schemaMode(), delegate.boundAuditActor().orElse(null));
        this.delegate = delegate;
        this.ownedApp = ownedApp;
    }

    @Override
    public GcpEntraOidcClient forAuditActor(AuditActor actor) {
        return new GcpEntraOidcClient(delegate.forAuditActor(actor), null);
    }

    @Override
    public void close() {
        delegate.close();
        if (ownedApp != null) {
            ownedApp.delete();
        }
    }

    public OpenIdConfiguration getOpenIdConfiguration(String tenant, String policy) {
        return delegate.getOpenIdConfiguration(tenant, policy);
    }

    public JwkSet getJwks(String poolId) {
        return delegate.getJwks(poolId);
    }

    public Map<String, Object> verifyBearerToken(String token) {
        return delegate.verifyBearerToken(token);
    }

    public Map<String, Object> getUserInfo(String accessToken) {
        return delegate.getUserInfo(accessToken);
    }

    public Map<String, Object> beforeSignIn(String uid, Map<String, Object> customClaims, String tid) {
        return delegate.beforeSignIn(uid, customClaims, tid);
    }

    public Map<String, Object> rehydrateClaims(Map<String, Object> claims, String uid) {
        return delegate.rehydrateClaims(claims, uid);
    }
}
