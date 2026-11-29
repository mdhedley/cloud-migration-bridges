import { describe, expect, it } from "vitest";
import { createAuditActor, SchemaMode } from "@gcp-migration-bridges/core";
import {
  AccessDeniedException,
  CognitoIdentityProviderBridgeClient,
  compactJsonByteLength,
  enforceClaimsBudget,
  EntraOidcBridgeClient,
  InMemoryIdentityTransport,
  InvalidParameterException,
  NotAuthorizedException,
  UnauthorizedException,
  UserNotFoundException,
} from "../src/index.js";

describe("@gcp-migration-bridges/identity-cognito-entra", () => {
  it("supports offline Auth escape hatch, audit actor redaction, and Cognito/Entra flows", async () => {
    const transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
    transport.seedUser("uid-alice-ts", "alice@corp.com", "E2e-Pass-1234!", true, ["engineering", "admins"]);

    const client = new CognitoIdentityProviderBridgeClient(undefined, {
      projectId: "demo-ciam-ts",
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
      transport,
    });

    try {
      expect(client.native).toBeDefined();
      expect(typeof client.native.createUser).toBe("function");
      expect(client.firestore).toBeDefined();

      const actor = createAuditActor({
        actor: "admin@corp.com",
        oidcToken: "eyJ.ts-secret-oidc",
        reason: "ciam-audit",
      });
      expect(JSON.stringify(actor)).not.toContain("ts-secret-oidc");
      expect(String(actor)).not.toContain("ts-secret-oidc");

      await expect(
        client.withAuditActor(actor, () =>
          client.initiateAuth({
            AuthFlow: "USER_SRP_AUTH",
            ClientId: "e2e-client",
            AuthParameters: { USERNAME: "alice@corp.com" },
          }),
        ),
      ).rejects.toBeInstanceOf(InvalidParameterException);

      await expect(
        client.initiateAuth({
          AuthFlow: "USER_PASSWORD_AUTH",
          ClientId: "e2e-client",
          AuthParameters: { USERNAME: "alice@corp.com", PASSWORD: "WrongPassword!" },
        }),
      ).rejects.toBeInstanceOf(NotAuthorizedException);

      const auth = await client.withAuditActor(actor, () =>
        client.initiateAuth({
          AuthFlow: "USER_PASSWORD_AUTH",
          ClientId: "e2e-client",
          AuthParameters: { USERNAME: "alice@corp.com", PASSWORD: "E2e-Pass-1234!" },
        }),
      );
      const result = auth["AuthenticationResult"] as Record<string, unknown>;
      const accessToken = String(result["AccessToken"]);
      const refreshToken = String(result["RefreshToken"]);
      expect(accessToken.split(".")).toHaveLength(3);

      const jwks = await client.getJwks();
      expect(jwks.keys).toHaveLength(1);
      expect(jwks.keys[0]?.alg).toBe("RS256");

      const user = await client.getUser({ AccessToken: accessToken });
      expect(user["Username"]).toBe("alice@corp.com");

      await expect(client.getUser({ AccessToken: "bad.jwt.sig" })).rejects.toBeInstanceOf(NotAuthorizedException);
      await expect(client.getUserInfo("bad.jwt.sig")).rejects.toBeInstanceOf(UnauthorizedException);

      const userInfo = await client.getUserInfo(accessToken);
      expect(userInfo["email"]).toBe("alice@corp.com");

      const refreshed = await client.initiateAuth({
        AuthFlow: "REFRESH_TOKEN_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { REFRESH_TOKEN: refreshToken },
      });
      expect((refreshed["AuthenticationResult"] as Record<string, unknown>)["AccessToken"]).toBeTruthy();

      const su = await client.signUp({
        Username: "bob@corp.com",
        Password: "InitPass-1!",
        UserAttributes: [{ Name: "email", Value: "bob@corp.com" }],
      });
      expect(su.UserConfirmed).toBe(false);
      await client.confirmSignUp({ Username: "bob@corp.com", ConfirmationCode: "123456" });
      await client.forgotPassword({ Username: "bob@corp.com" });
      await client.confirmForgotPassword({
        Username: "bob@corp.com",
        ConfirmationCode: "654321",
        Password: "NewPass-2!",
      });

      await expect(client.adminGetUser({ Username: "missing@corp.com" })).rejects.toBeInstanceOf(UserNotFoundException);
      await client.adminCreateUser({ Username: "carol@corp.com", TemporaryPassword: "Temp-1!" });
      await client.adminAddUserToGroup({ Username: "carol@corp.com", GroupName: "finance" });
      const grp = await client.listUsersInGroup({ GroupName: "finance" });
      expect(grp["Users"] as unknown[]).toHaveLength(1);

      const chal = await client.initiateAuth({
        AuthFlow: "USER_PASSWORD_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { USERNAME: "carol@corp.com", PASSWORD: "Temp-1!" },
      });
      expect(chal["ChallengeName"]).toBe("NEW_PASSWORD_REQUIRED");
      const fin = await client.respondToAuthChallenge({
        ChallengeName: "NEW_PASSWORD_REQUIRED",
        Session: String(chal["Session"]),
        ChallengeResponses: { NEW_PASSWORD: "Carol-New-Pass-9!" },
      });
      expect(fin["AuthenticationResult"]).toBeDefined();

      await client.globalSignOut({ AccessToken: accessToken });
      await expect(client.getUser({ AccessToken: accessToken })).rejects.toBeInstanceOf(NotAuthorizedException);

      await expect(client.createUserPool({ PoolName: "blocked" })).rejects.toBeInstanceOf(AccessDeniedException);

      const signInCalls = transport.calls.filter((c) => c.op === "signInWithPassword");
      expect(signInCalls.some((c) =>
        (c.headers["X-Goog-Request-Reason"] ?? "").includes("admin@corp.com") &&
        c.headers["Authorization"] === "Bearer eyJ.ts-secret-oidc",
      )).toBe(true);
    } finally {
      await client.close();
    }
  });

  it("enforces <=950B UTF-8 claims_overflow, rehydrates in BILINGUAL_NATIVE vs STRICT_ENVELOPE, and parses custom transport", async () => {
    const base = new InMemoryIdentityTransport("http://127.0.0.1:8094");
    const customTransport: typeof base = Object.assign(Object.create(Object.getPrototypeOf(base)), base, {
      async getOpenIdConfiguration() {
        return {
          issuer: "https://custom-entra.example.com/v2.0",
          jwks_uri: "https://custom-entra.example.com/jwks.json",
          authorization_endpoint: "https://custom-entra.example.com/authorize",
          token_endpoint: "https://custom-entra.example.com/token",
          userinfo_endpoint: "https://custom-entra.example.com/userinfo",
          id_token_signing_alg_values_supported: ["RS256"],
        };
      },
      async describeUserPool(poolId: string) {
        return { Id: poolId, CustomTag: "parsed-from-ts-transport" };
      },
    });

    const entra = new EntraOidcBridgeClient(undefined, {
      projectId: "demo-ciam-ts",
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
      transport: customTransport,
    });
    const cognitoStrict = new CognitoIdentityProviderBridgeClient(undefined, {
      projectId: "demo-ciam-ts",
      schemaMode: SchemaMode.STRICT_ENVELOPE,
      autoProvisionDev: true,
      transport: customTransport,
    });

    try {
      const disc = await entra.getOpenIdConfiguration("contoso.onmicrosoft.com", "B2C_1_susi");
      expect(disc.issuer).toBe("https://custom-entra.example.com/v2.0");

      const pool = await cognitoStrict.describeUserPool({ UserPoolId: "pool-ts" });
      expect(pool.UserPool["CustomTag"]).toBe("parsed-from-ts-transport");

      const created = await cognitoStrict.createUserPool({ PoolName: "dev-pool-ts" });
      expect(created.UserPool["Name"]).toBe("dev-pool-ts");

      const small = await entra.beforeSignIn("uid-small", { "cognito:groups": ["readers"] }, "tid-1");
      expect(small.overflow).toBe(false);
      expect(small.customClaims["claims_overflow"]).toBeUndefined();

      const groups = Array.from({ length: 45 }, (_, i) => `enterprise-role-permission-group-日本語-${String(i).padStart(3, "0")}`);
      const big = await entra.beforeSignIn(
        "uid-big-ts",
        {
          "cognito:username": "alice@corp.com",
          "cognito:groups": groups,
          roles: ["Org.Admin", "Billing.Reader"],
          dept: "平台工程-Platform",
        },
        "tid-contoso",
      );
      expect(big.overflow).toBe(true);
      expect(compactJsonByteLength(big.customClaims)).toBeLessThanOrEqual(950);
      expect(big.customClaims["claims_overflow"]).toBe(true);
      expect(big.customClaims["claims_ref"]).toBe("uid-big-ts");

      const rehydratedBilingual = await entra.rehydrateClaims(big.customClaims);
      expect(rehydratedBilingual["_bridgeMeta"]).toBeUndefined();
      expect(rehydratedBilingual["cognito:groups"]).toHaveLength(45);

      const rehydratedStrict = await cognitoStrict.rehydrateClaims(big.customClaims);
      expect((rehydratedStrict["_bridgeMeta"] as Record<string, unknown>)["schemaMode"]).toBe("STRICT_ENVELOPE");
      expect((rehydratedStrict["_bridgeMeta"] as Record<string, unknown>)["overflowStore"]).toBe("_bridge_idp_claims/uid-big-ts");

      const tok = base.mintTestToken(big.customClaims);
      const verified = await entra.verifyBearerToken(tok);
      expect(verified["cognito:groups"]).toHaveLength(45);
    } finally {
      await entra.close();
      await cognitoStrict.close();
    }
  });

  it("matches UTF-8 emoji and HTML unescaped claims_overflow parity", () => {
    expect(compactJsonByteLength({ bio: "日本語テスト🚀" })).toBe(32);

    const htmlRes = enforceClaimsBudget(
      "u1",
      { sub: "u1", "cognito:username": "u1", expr: "<tag>&".repeat(145) },
      950,
    );
    expect(htmlRes.overflow).toBe(false);
    expect(compactJsonByteLength(htmlRes.trimmedClaims)).toBe(927);

    const bioVal = "日本語テスト🚀".repeat(38);
    const bioRes = enforceClaimsBudget(
      "u1",
      { sub: "u1", "cognito:username": "u1", bio: bioVal },
      950,
    );
    expect(bioRes.overflow).toBe(false);
    expect(bioRes.trimmedClaims["bio"]).toBe(bioVal);

    const arrGroups = Array.from({ length: 40 }, (_, i) => `権限🚀グループ-${String(i).padStart(2, "0")}`);
    const arrRes = enforceClaimsBudget(
      "u1",
      { sub: "u1", "cognito:username": "u1", "cognito:groups": arrGroups },
      950,
    );
    expect(arrRes.overflow).toBe(true);
    expect(compactJsonByteLength(arrRes.trimmedClaims)).toBe(947);
    expect(arrRes.trimmedClaims["cognito:groups"] as unknown[]).toHaveLength(30);
  });

  it("allows immediate same-second re-login after globalSignOut", async () => {
    const transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
    transport.seedUser("uid-relogin-ts", "relogin@corp.com", "E2e-Pass-1234!", true, ["readers"]);

    const client = new CognitoIdentityProviderBridgeClient(undefined, {
      projectId: "demo-ciam-ts",
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
      transport,
    });

    try {
      const auth1 = await client.initiateAuth({
        AuthFlow: "USER_PASSWORD_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { USERNAME: "relogin@corp.com", PASSWORD: "E2e-Pass-1234!" },
      });
      const res1 = auth1["AuthenticationResult"] as Record<string, unknown>;
      const tok1 = String(res1["AccessToken"]);
      const rt1 = String(res1["RefreshToken"]);

      await client.globalSignOut({ AccessToken: tok1 });
      await expect(client.getUser({ AccessToken: tok1 })).rejects.toBeInstanceOf(NotAuthorizedException);
      await expect(client.getUserInfo(tok1)).rejects.toBeInstanceOf(UnauthorizedException);
      await expect(
        client.initiateAuth({
          AuthFlow: "REFRESH_TOKEN_AUTH",
          ClientId: "e2e-client",
          AuthParameters: { REFRESH_TOKEN: rt1 },
        }),
      ).rejects.toBeInstanceOf(NotAuthorizedException);

      // Immediate same-second re-login (no delay!)
      const auth2 = await client.initiateAuth({
        AuthFlow: "USER_PASSWORD_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { USERNAME: "relogin@corp.com", PASSWORD: "E2e-Pass-1234!" },
      });
      const res2 = auth2["AuthenticationResult"] as Record<string, unknown>;
      const tok2 = String(res2["AccessToken"]);
      const id2 = String(res2["IdToken"]);
      const rt2 = String(res2["RefreshToken"]);

      const user = await client.getUser({ AccessToken: tok2 });
      expect(user["Username"]).toBe("relogin@corp.com");
      const info = await client.getUserInfo(tok2);
      expect(info["email"]).toBe("relogin@corp.com");
      const verified = await client.verifyBearerToken(id2);
      expect(verified["email"]).toBe("relogin@corp.com");

      const ref2 = await client.initiateAuth({
        AuthFlow: "REFRESH_TOKEN_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { REFRESH_TOKEN: rt2 },
      });
      expect((ref2["AuthenticationResult"] as Record<string, unknown>)["AccessToken"]).toBeTruthy();
      await expect(client.getUser({ AccessToken: tok1 })).rejects.toBeInstanceOf(NotAuthorizedException);
    } finally {
      await client.close();
    }
  });

  it("rejects deleted-user tokens, preserves CustomAttributes in adminAddUserToGroup, and trims whitespace claims_ref", async () => {
    const transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
    transport.seedUser("uid-tenant-ts", "tenant@corp.com", "E2e-Pass-1234!", true);
    transport.setCustomAttributes("uid-tenant-ts", { tenant: "acme-corp", scp: ["read"] });
    transport.seedUser("uid-del-ts", "del@corp.com", "E2e-Pass-1234!", true, ["readers"]);

    const client = new CognitoIdentityProviderBridgeClient(undefined, {
      projectId: "demo-ciam-ts",
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
      transport,
    });

    try {
      for (let i = 0; i < 45; i += 1) {
        await client.adminAddUserToGroup({
          Username: "tenant@corp.com",
          GroupName: `enterprise-role-permission-group-${String(i).padStart(3, "0")}`,
        });
      }
      const ov = await transport.getOverflowClaims("uid-tenant-ts", {});
      expect(ov?.["tenant"]).toBe("acme-corp");

      const auth = await client.initiateAuth({
        AuthFlow: "USER_PASSWORD_AUTH",
        ClientId: "e2e-client",
        AuthParameters: { USERNAME: "del@corp.com", PASSWORD: "E2e-Pass-1234!" },
      });
      const res = auth["AuthenticationResult"] as Record<string, unknown>;
      const delAcc = String(res["AccessToken"]);
      const delId = String(res["IdToken"]);
      const delRt = String(res["RefreshToken"]);

      await client.adminDeleteUser({ Username: "del@corp.com" });
      await expect(client.getUser({ AccessToken: delAcc })).rejects.toBeInstanceOf(NotAuthorizedException);
      await expect(client.getUserInfo(delAcc)).rejects.toBeInstanceOf(UnauthorizedException);
      await expect(client.verifyBearerToken(delId)).rejects.toBeInstanceOf(UnauthorizedException);
      await expect(
        client.initiateAuth({
          AuthFlow: "REFRESH_TOKEN_AUTH",
          ClientId: "e2e-client",
          AuthParameters: { REFRESH_TOKEN: delRt },
        }),
      ).rejects.toBeInstanceOf(NotAuthorizedException);

      const wsOid = enforceClaimsBudget("", { sub: "   ", oid: "  oid-1  ", pad: "A".repeat(1000) }, 950);
      expect(wsOid.overflow).toBe(true);
      expect(wsOid.claimsRef).toBe("oid-1");
      expect(wsOid.trimmedClaims["claims_ref"]).toBe("oid-1");

      const wsSub = enforceClaimsBudget("   ", { sub: "  sub-1  ", oid: "oid-2", pad: "A".repeat(1000) }, 950);
      expect(wsSub.overflow).toBe(true);
      expect(wsSub.claimsRef).toBe("sub-1");
      expect(wsSub.trimmedClaims["claims_ref"]).toBe("sub-1");

      // Null / non-object JSON JWT header & payload must raise NotAuthorizedException / UnauthorizedException (never TypeError)
      for (const badJwt of [
        "bnVsbA.bnVsbA.c2ln",
        "bnVsbA.e30.c2ln",
        "e30.bnVsbA.c2ln",
        "W10.W10.c2ln",
      ]) {
        await expect(transport.verifyToken(badJwt, undefined, {})).rejects.toBeInstanceOf(NotAuthorizedException);
        await expect(client.getUser({ AccessToken: badJwt })).rejects.toBeInstanceOf(NotAuthorizedException);
        await expect(client.getUserInfo(badJwt)).rejects.toBeInstanceOf(UnauthorizedException);
        await expect(client.verifyBearerToken(badJwt)).rejects.toBeInstanceOf(UnauthorizedException);
      }
    } finally {
      await client.close();
    }
  });
});
