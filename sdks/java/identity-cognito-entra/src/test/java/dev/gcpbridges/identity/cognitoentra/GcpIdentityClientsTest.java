package dev.gcpbridges.identity.cognitoentra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.firebase.auth.FirebaseAuth;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.AccessDeniedException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.InvalidParameterException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.NotAuthorizedException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.UnauthorizedException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.UserNotFoundException;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.OpenIdConfiguration;
import dev.gcpbridges.identity.cognitoentra.IdentityTransport.UserAttribute;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class GcpIdentityClientsTest {
    @Test
    @SuppressWarnings("unchecked")
    void offlineNativeClientZeroSevereLogsAuditActorAndCognitoEntraFlows() {
        List<LogRecord> severeLogs = new CopyOnWriteArrayList<>();
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null && record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);

        try {
            InMemoryIdentityTransport tr = new InMemoryIdentityTransport("http://127.0.0.1:8094");
            tr.seedUser("uid-alice-java", "alice@corp.com", "E2e-Pass-1234!", true, List.of("engineering", "admins"));

            try (GcpCognitoIdpClient client = GcpCognitoIdpClient.builder()
                    .projectId("demo-ciam-java")
                    .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                    .transport(tr)
                    .build()) {
                assertInstanceOf(FirebaseAuth.class, client.nativeClient());

                AuditActor actor = AuditActor.builder()
                        .actor("admin@corp.com")
                        .oidcToken("eyJ.java-secret-oidc")
                        .reason("ciam-audit")
                        .build();
                assertFalse(actor.toString().contains("java-secret-oidc"));

                try (var scope = client.withAuditActor(actor)) {
                    assertTrue(scope != null);
                    assertThrows(InvalidParameterException.class, () -> client.initiateAuth(
                            "USER_SRP_AUTH", "e2e-client", Map.of("USERNAME", "alice@corp.com")));
                    assertThrows(NotAuthorizedException.class, () -> client.initiateAuth(
                            "USER_PASSWORD_AUTH",
                            "e2e-client",
                            Map.of("USERNAME", "alice@corp.com", "PASSWORD", "WrongPassword!")));

                    Map<String, Object> auth = client.initiateAuth(
                            "USER_PASSWORD_AUTH",
                            "e2e-client",
                            Map.of("USERNAME", "alice@corp.com", "PASSWORD", "E2e-Pass-1234!"));
                    Map<String, Object> res = (Map<String, Object>) auth.get("AuthenticationResult");
                    String accessToken = String.valueOf(res.get("AccessToken"));
                    String refreshToken = String.valueOf(res.get("RefreshToken"));
                    assertEquals(3, accessToken.split("\\.").length);

                    var jwks = client.getJwks(null);
                    assertEquals("RS256", jwks.keys().get(0).alg());

                    Map<String, Object> user = client.getUser(accessToken);
                    assertEquals("alice@corp.com", user.get("Username"));

                    assertThrows(NotAuthorizedException.class, () -> client.getUser("bad.jwt.sig"));
                    assertThrows(UnauthorizedException.class, () -> client.getUserInfo("bad.jwt.sig"));

                    Map<String, Object> userInfo = client.getUserInfo(accessToken);
                    assertEquals("alice@corp.com", userInfo.get("email"));

                    Map<String, Object> refreshed = client.initiateAuth(
                            "REFRESH_TOKEN_AUTH", "e2e-client", Map.of("REFRESH_TOKEN", refreshToken));
                    assertTrue(((Map<String, Object>) refreshed.get("AuthenticationResult")).get("AccessToken") != null);

                    Map<String, Object> su = client.signUp(
                            "bob@corp.com", "InitPass-1!", List.of(new UserAttribute("email", "bob@corp.com")));
                    assertEquals(false, su.get("UserConfirmed"));
                    client.confirmSignUp("bob@corp.com", "123456");
                    client.forgotPassword("bob@corp.com");
                    client.confirmForgotPassword("bob@corp.com", "654321", "NewPass-2!");

                    assertThrows(UserNotFoundException.class, () -> client.adminGetUser("pool", "missing@corp.com"));
                    client.adminCreateUser("pool", "carol@corp.com", "Temp-1!", List.of());
                    client.adminAddUserToGroup("pool", "carol@corp.com", "finance");
                    Map<String, Object> grp = client.listUsersInGroup("pool", "finance");
                    assertEquals(1, ((List<?>) grp.get("Users")).size());

                    Map<String, Object> chal = client.initiateAuth(
                            "USER_PASSWORD_AUTH",
                            "e2e-client",
                            Map.of("USERNAME", "carol@corp.com", "PASSWORD", "Temp-1!"));
                    assertEquals("NEW_PASSWORD_REQUIRED", chal.get("ChallengeName"));
                    Map<String, Object> fin = client.respondToAuthChallenge(
                            "NEW_PASSWORD_REQUIRED",
                            String.valueOf(chal.get("Session")),
                            Map.of("NEW_PASSWORD", "Carol-New-Pass-9!"));
                    assertTrue(fin.containsKey("AuthenticationResult"));

                    client.globalSignOut(accessToken);
                    assertThrows(NotAuthorizedException.class, () -> client.getUser(accessToken));

                    AccessDeniedException denied = assertThrows(
                            AccessDeniedException.class, () -> client.createUserPool("blocked"));
                    assertEquals("bridge-cpguard", denied.errorOrigin());
                }

                var signInCall = tr.calls().stream()
                        .filter(c -> "signInWithPassword".equals(c.op()))
                        .findFirst()
                        .orElseThrow();
                assertTrue(signInCall.headers().get("X-Goog-Request-Reason").contains("admin@corp.com"));
                assertEquals("Bearer eyJ.java-secret-oidc", signInCall.headers().get("Authorization"));
            }
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Expected 0 SEVERE logs, got: " + severeLogs);
    }

    @Test
    @SuppressWarnings("unchecked")
    void claimsOverflowSpillRehydrateAndCustomTransport() {
        InMemoryIdentityTransport customTr = new InMemoryIdentityTransport("http://127.0.0.1:8094") {
            @Override
            public OpenIdConfiguration getOpenIdConfiguration(
                    String issuerBase, String tenant, String policy, Map<String, String> headers) {
                return new OpenIdConfiguration(
                        "https://custom-entra.example.com/v2.0",
                        "https://custom-entra.example.com/jwks.json",
                        "https://custom-entra.example.com/authorize",
                        "https://custom-entra.example.com/token",
                        "https://custom-entra.example.com/userinfo",
                        List.of("RS256"));
            }

            @Override
            public Map<String, Object> describeUserPool(String poolId, Map<String, String> headers) {
                return Map.of("Id", poolId, "CustomTag", "parsed-from-java-transport");
            }
        };

        try (GcpEntraOidcClient entra = GcpEntraOidcClient.builder()
                        .projectId("demo-ciam-java")
                        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                        .transport(customTr)
                        .build();
                GcpCognitoIdpClient cognitoStrict = GcpCognitoIdpClient.builder()
                        .projectId("demo-ciam-java")
                        .schemaMode(SchemaMode.STRICT_ENVELOPE)
                        .autoProvisionDev(true)
                        .transport(customTr)
                        .build()) {
            OpenIdConfiguration disc = entra.getOpenIdConfiguration("contoso.onmicrosoft.com", "B2C_1_susi");
            assertEquals("https://custom-entra.example.com/v2.0", disc.issuer());

            Map<String, Object> pool = cognitoStrict.describeUserPool("pool-java");
            assertEquals("parsed-from-java-transport", ((Map<String, Object>) pool.get("UserPool")).get("CustomTag"));

            Map<String, Object> created = cognitoStrict.createUserPool("dev-pool-java");
            assertEquals("dev-pool-java", ((Map<String, Object>) created.get("UserPool")).get("Name"));

            Map<String, Object> small = entra.beforeSignIn(
                    "uid-small", Map.of("cognito:groups", List.of("readers")), "tid-1");
            assertEquals(false, small.get("overflow"));
            assertFalse(((Map<String, Object>) small.get("customClaims")).containsKey("claims_overflow"));

            List<String> groups = new ArrayList<>();
            for (int i = 0; i < 45; i++) {
                groups.add(String.format("enterprise-role-permission-group-日本語-%03d", i));
            }
            Map<String, Object> bigInput = new LinkedHashMap<>();
            bigInput.put("cognito:username", "alice@corp.com");
            bigInput.put("cognito:groups", groups);
            bigInput.put("roles", List.of("Org.Admin", "Billing.Reader"));
            bigInput.put("dept", "平台工程-Platform");

            Map<String, Object> big = entra.beforeSignIn("uid-big-java", bigInput, "tid-contoso");
            assertEquals(true, big.get("overflow"));
            Map<String, Object> trimmed = (Map<String, Object>) big.get("customClaims");
            assertTrue(ClaimsOverflowEngine.compactJsonByteLength(trimmed) <= 950);
            assertEquals(true, trimmed.get("claims_overflow"));
            assertEquals("uid-big-java", trimmed.get("claims_ref"));

            Map<String, Object> rehydratedBi = entra.rehydrateClaims(trimmed, null);
            assertFalse(rehydratedBi.containsKey("_bridgeMeta"));
            assertEquals(45, ((List<?>) rehydratedBi.get("cognito:groups")).size());

            Map<String, Object> rehydratedStrict = cognitoStrict.rehydrateClaims(trimmed, null);
            Map<String, Object> meta = (Map<String, Object>) rehydratedStrict.get("_bridgeMeta");
            assertEquals("STRICT_ENVELOPE", meta.get("schemaMode"));
            assertEquals("_bridge_idp_claims/uid-big-java", meta.get("overflowStore"));

            String tok = customTr.mintTestToken(trimmed);
            Map<String, Object> verified = entra.verifyBearerToken(tok);
            assertEquals(45, ((List<?>) verified.get("cognito:groups")).size());
        }
    }

    @Test
    void utf8EmojiAndHtmlUnescapedClaimsOverflowParity() {
        assertEquals(32, ClaimsOverflowEngine.compactJsonByteLength(Map.of("bio", "日本語テスト🚀")));

        var htmlInput = new LinkedHashMap<String, Object>();
        htmlInput.put("sub", "u1");
        htmlInput.put("cognito:username", "u1");
        htmlInput.put("expr", "<tag>&".repeat(145));
        var htmlRes = ClaimsOverflowEngine.enforceClaimsBudget("u1", htmlInput, 950);
        assertFalse(htmlRes.overflow());
        assertEquals(927, ClaimsOverflowEngine.compactJsonByteLength(htmlRes.trimmedClaims()));

        String bioVal = "日本語テスト🚀".repeat(38);
        var bioInput = new LinkedHashMap<String, Object>();
        bioInput.put("sub", "u1");
        bioInput.put("cognito:username", "u1");
        bioInput.put("bio", bioVal);
        var bioRes = ClaimsOverflowEngine.enforceClaimsBudget("u1", bioInput, 950);
        assertFalse(bioRes.overflow());
        assertEquals(bioVal, bioRes.trimmedClaims().get("bio"));

        List<String> groups = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            groups.add(String.format("権限🚀グループ-%02d", i));
        }
        var arrInput = new LinkedHashMap<String, Object>();
        arrInput.put("sub", "u1");
        arrInput.put("cognito:username", "u1");
        arrInput.put("cognito:groups", groups);
        var arrRes = ClaimsOverflowEngine.enforceClaimsBudget("u1", arrInput, 950);
        assertTrue(arrRes.overflow());
        assertEquals(947, ClaimsOverflowEngine.compactJsonByteLength(arrRes.trimmedClaims()));
        assertEquals(30, ((List<?>) arrRes.trimmedClaims().get("cognito:groups")).size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void globalSignOutAllowsImmediateSameSecondReLogin() {
        InMemoryIdentityTransport tr = new InMemoryIdentityTransport("http://127.0.0.1:8094");
        tr.seedUser("uid-relogin-java", "relogin@corp.com", "E2e-Pass-1234!", true, List.of("readers"));

        try (GcpCognitoIdpClient client = GcpCognitoIdpClient.builder()
                .projectId("demo-ciam-java")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .transport(tr)
                .build()) {
            Map<String, Object> auth1 = client.initiateAuth(
                    "USER_PASSWORD_AUTH",
                    "e2e-client",
                    Map.of("USERNAME", "relogin@corp.com", "PASSWORD", "E2e-Pass-1234!"));
            Map<String, Object> res1 = (Map<String, Object>) auth1.get("AuthenticationResult");
            String tok1 = String.valueOf(res1.get("AccessToken"));
            String rt1 = String.valueOf(res1.get("RefreshToken"));

            client.globalSignOut(tok1);
            assertThrows(NotAuthorizedException.class, () -> client.getUser(tok1));
            assertThrows(UnauthorizedException.class, () -> client.getUserInfo(tok1));
            assertThrows(NotAuthorizedException.class, () -> client.initiateAuth(
                    "REFRESH_TOKEN_AUTH", "e2e-client", Map.of("REFRESH_TOKEN", rt1)));

            // Immediate same-second re-login (no sleep!)
            Map<String, Object> auth2 = client.initiateAuth(
                    "USER_PASSWORD_AUTH",
                    "e2e-client",
                    Map.of("USERNAME", "relogin@corp.com", "PASSWORD", "E2e-Pass-1234!"));
            Map<String, Object> res2 = (Map<String, Object>) auth2.get("AuthenticationResult");
            String tok2 = String.valueOf(res2.get("AccessToken"));
            String id2 = String.valueOf(res2.get("IdToken"));
            String rt2 = String.valueOf(res2.get("RefreshToken"));

            assertEquals("relogin@corp.com", client.getUser(tok2).get("Username"));
            assertEquals("relogin@corp.com", client.getUserInfo(tok2).get("email"));
            assertEquals("relogin@corp.com", client.verifyBearerToken(id2).get("email"));

            Map<String, Object> ref2 = client.initiateAuth(
                    "REFRESH_TOKEN_AUTH", "e2e-client", Map.of("REFRESH_TOKEN", rt2));
            assertTrue(((Map<String, Object>) ref2.get("AuthenticationResult")).get("AccessToken") != null);
            assertThrows(NotAuthorizedException.class, () -> client.getUser(tok1));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void adversarialDeleteCustomAttributesAndWhitespaceTrim() {
        InMemoryIdentityTransport tr = new InMemoryIdentityTransport("http://127.0.0.1:8094");
        tr.seedUser("uid-tenant-java", "tenant@corp.com", "E2e-Pass-1234!", true, List.of());
        tr.setCustomAttributes("uid-tenant-java", Map.of("tenant", "acme-corp", "scp", List.of("read")));
        tr.seedUser("uid-del-java", "del@corp.com", "E2e-Pass-1234!", true, List.of("readers"));

        try (GcpCognitoIdpClient client = GcpCognitoIdpClient.builder()
                .projectId("demo-ciam-java")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .transport(tr)
                .build()) {
            for (int i = 0; i < 45; i++) {
                client.adminAddUserToGroup(
                        "pool", "tenant@corp.com", String.format("enterprise-role-permission-group-%03d", i));
            }
            Map<String, Object> ov = tr.getOverflowClaims("uid-tenant-java", Map.of());
            assertTrue(ov != null && "acme-corp".equals(ov.get("tenant")));

            Map<String, Object> auth = client.initiateAuth(
                    "USER_PASSWORD_AUTH",
                    "e2e-client",
                    Map.of("USERNAME", "del@corp.com", "PASSWORD", "E2e-Pass-1234!"));
            Map<String, Object> res = (Map<String, Object>) auth.get("AuthenticationResult");
            String delAcc = String.valueOf(res.get("AccessToken"));
            String delId = String.valueOf(res.get("IdToken"));
            String delRt = String.valueOf(res.get("RefreshToken"));

            client.adminDeleteUser("pool", "del@corp.com");
            assertThrows(NotAuthorizedException.class, () -> client.getUser(delAcc));
            assertThrows(UnauthorizedException.class, () -> client.getUserInfo(delAcc));
            assertThrows(UnauthorizedException.class, () -> client.verifyBearerToken(delId));
            assertThrows(NotAuthorizedException.class, () -> client.initiateAuth(
                    "REFRESH_TOKEN_AUTH", "e2e-client", Map.of("REFRESH_TOKEN", delRt)));

            var wsOid = ClaimsOverflowEngine.enforceClaimsBudget(
                    "",
                    Map.of("sub", "   ", "oid", "  oid-1  ", "pad", "A".repeat(1000)),
                    950);
            assertTrue(wsOid.overflow());
            assertEquals("oid-1", wsOid.claimsRef());
            assertEquals("oid-1", wsOid.trimmedClaims().get("claims_ref"));

            var wsSub = ClaimsOverflowEngine.enforceClaimsBudget(
                    "   ",
                    Map.of("sub", "  sub-1  ", "oid", "oid-2", "pad", "A".repeat(1000)),
                    950);
            assertTrue(wsSub.overflow());
            assertEquals("sub-1", wsSub.claimsRef());
            assertEquals("sub-1", wsSub.trimmedClaims().get("claims_ref"));

            // Null / non-object JSON JWT header & payload must throw NotAuthorizedException / UnauthorizedException
            for (String badJwt : List.of(
                    "bnVsbA.bnVsbA.c2ln",
                    "bnVsbA.e30.c2ln",
                    "e30.bnVsbA.c2ln",
                    "W10.W10.c2ln")) {
                assertThrows(NotAuthorizedException.class, () -> tr.verifyToken(badJwt, null, Map.of()));
                assertThrows(NotAuthorizedException.class, () -> client.getUser(badJwt));
                assertThrows(UnauthorizedException.class, () -> client.getUserInfo(badJwt));
                assertThrows(UnauthorizedException.class, () -> client.verifyBearerToken(badJwt));
            }
        }
    }
}
