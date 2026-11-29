using FirebaseAdmin.Auth;
using GcpMigrationBridges.Core;
using GcpMigrationBridges.Identity.Cognito.Entra;
using Xunit;

namespace GcpMigrationBridges.Identity.Cognito.Entra.Tests;

public sealed class IdentityBridgeTests
{
    private sealed class CustomIdentityTransport(string issuerBase = "http://127.0.0.1:8094")
        : InMemoryIdentityTransport(issuerBase)
    {
        public override Task<OpenIdConfiguration> GetOpenIdConfigurationAsync(
            string issuerBaseArg,
            string? tenant,
            string? policy,
            IReadOnlyDictionary<string, string> headers,
            CancellationToken ct = default) =>
            Task.FromResult(new OpenIdConfiguration(
                "https://custom-entra.example.com/v2.0",
                "https://custom-entra.example.com/jwks.json",
                "https://custom-entra.example.com/authorize",
                "https://custom-entra.example.com/token",
                "https://custom-entra.example.com/userinfo",
                ["RS256"]));

        public override Task<Dictionary<string, object?>> DescribeUserPoolAsync(
            string poolId,
            IReadOnlyDictionary<string, string> headers,
            CancellationToken ct = default) =>
            Task.FromResult(new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Id"] = poolId,
                ["CustomTag"] = "parsed-from-dotnet-transport",
            });
    }

    [Fact]
    public async Task OfflineNativeEscapeHatchAuditActorAndCognitoEntraFlows()
    {
        using var transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
        transport.SeedUser("uid-alice-cs", "alice@corp.com", "E2e-Pass-1234!", confirmed: true, ["engineering", "admins"]);

        using var client = new CognitoIdentityProviderBridgeClient(new IdentityBridgeClientOptions
        {
            ProjectId = "demo-ciam-cs",
            SchemaMode = SchemaMode.BilingualNative,
            Transport = transport,
        });

        Assert.IsType<FirebaseAuth>(client.NativeClient);

        var actor = new AuditActor
        {
            Actor = "admin@corp.com",
            OidcToken = "eyJ.cs-secret-oidc",
            Reason = "ciam-audit",
        };
        Assert.DoesNotContain("cs-secret-oidc", actor.ToString());

        using (client.WithAuditActor(actor))
        {
            await Assert.ThrowsAsync<InvalidParameterException>(() =>
                client.InitiateAuthAsync("USER_SRP_AUTH", "e2e-client", new Dictionary<string, string> { ["USERNAME"] = "alice@corp.com" }));

            await Assert.ThrowsAsync<NotAuthorizedException>(() =>
                client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
                {
                    ["USERNAME"] = "alice@corp.com",
                    ["PASSWORD"] = "WrongPassword!",
                }));

            var auth = await client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
            {
                ["USERNAME"] = "alice@corp.com",
                ["PASSWORD"] = "E2e-Pass-1234!",
            });
            var res = (Dictionary<string, object?>)auth["AuthenticationResult"]!;
            var accessToken = res["AccessToken"]!.ToString()!;
            var refreshToken = res["RefreshToken"]!.ToString()!;
            Assert.Equal(3, accessToken.Split('.').Length);

            var jwks = await client.GetJwksAsync();
            Assert.Equal("RS256", jwks.Keys[0].Alg);

            var user = await client.GetUserAsync(accessToken);
            Assert.Equal("alice@corp.com", user["Username"]);

            await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync("bad.jwt.sig"));
            await Assert.ThrowsAsync<UnauthorizedException>(() => client.GetUserInfoAsync("bad.jwt.sig"));

            var userInfo = await client.GetUserInfoAsync(accessToken);
            Assert.Equal("alice@corp.com", userInfo["email"]);

            var refreshed = await client.InitiateAuthAsync("REFRESH_TOKEN_AUTH", "e2e-client", new Dictionary<string, string>
            {
                ["REFRESH_TOKEN"] = refreshToken,
            });
            Assert.NotNull(((Dictionary<string, object?>)refreshed["AuthenticationResult"]!)["AccessToken"]);

            var su = await client.SignUpAsync("bob@corp.com", "InitPass-1!", [new("email", "bob@corp.com")]);
            Assert.Equal(false, su["UserConfirmed"]);
            await client.ConfirmSignUpAsync("bob@corp.com", "123456");
            await client.ForgotPasswordAsync("bob@corp.com");
            await client.ConfirmForgotPasswordAsync("bob@corp.com", "654321", "NewPass-2!");

            await Assert.ThrowsAsync<UserNotFoundException>(() => client.AdminGetUserAsync("pool", "missing@corp.com"));
            await client.AdminCreateUserAsync("pool", "carol@corp.com", "Temp-1!");
            await client.AdminAddUserToGroupAsync("pool", "carol@corp.com", "finance");
            var grp = await client.ListUsersInGroupAsync("pool", "finance");
            Assert.Single((List<Dictionary<string, object?>>)grp["Users"]!);

            var chal = await client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
            {
                ["USERNAME"] = "carol@corp.com",
                ["PASSWORD"] = "Temp-1!",
            });
            Assert.Equal("NEW_PASSWORD_REQUIRED", chal["ChallengeName"]);
            var fin = await client.RespondToAuthChallengeAsync(
                "NEW_PASSWORD_REQUIRED",
                chal["Session"]!.ToString()!,
                new Dictionary<string, string> { ["NEW_PASSWORD"] = "Carol-New-Pass-9!" });
            Assert.True(fin.ContainsKey("AuthenticationResult"));

            await client.GlobalSignOutAsync(accessToken);
            await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync(accessToken));

            var denied = await Assert.ThrowsAsync<AccessDeniedException>(() => client.CreateUserPoolAsync("blocked"));
            Assert.Equal("bridge-cpguard", denied.ErrorOrigin);
        }

        var signInCall = transport.Calls.First(c => c.Op == "signInWithPassword");
        Assert.Contains("admin@corp.com", signInCall.Headers["X-Goog-Request-Reason"]);
        Assert.Equal("Bearer eyJ.cs-secret-oidc", signInCall.Headers["Authorization"]);
    }

    [Fact]
    public async Task ClaimsOverflowSpillRehydrateAndCustomTransport()
    {
        using var transport = new CustomIdentityTransport("http://127.0.0.1:8094");
        using var entra = new EntraOidcBridgeClient(new IdentityBridgeClientOptions
        {
            ProjectId = "demo-ciam-cs",
            SchemaMode = SchemaMode.BilingualNative,
            Transport = transport,
        });
        using var cognitoStrict = new CognitoIdentityProviderBridgeClient(new IdentityBridgeClientOptions
        {
            ProjectId = "demo-ciam-cs",
            SchemaMode = SchemaMode.StrictEnvelope,
            AutoProvisionDev = true,
            Transport = transport,
        });

        var disc = await entra.GetOpenIdConfigurationAsync("contoso.onmicrosoft.com", "B2C_1_susi");
        Assert.Equal("https://custom-entra.example.com/v2.0", disc.Issuer);

        var pool = await cognitoStrict.DescribeUserPoolAsync("pool-cs");
        Assert.Equal("parsed-from-dotnet-transport", ((Dictionary<string, object?>)pool["UserPool"]!)["CustomTag"]);

        var created = await cognitoStrict.CreateUserPoolAsync("dev-pool-cs");
        Assert.Equal("dev-pool-cs", ((Dictionary<string, object?>)created["UserPool"]!)["Name"]);

        var small = await entra.BeforeSignInAsync(
            "uid-small",
            new Dictionary<string, object?> { ["cognito:groups"] = new List<object?> { "readers" } },
            "tid-1");
        Assert.Equal(false, small["overflow"]);
        Assert.False(((Dictionary<string, object?>)small["customClaims"]!).ContainsKey("claims_overflow"));

        var groups = Enumerable.Range(0, 45)
            .Select(i => (object?)$"enterprise-role-permission-group-日本語-{i:D3}")
            .ToList();
        var big = await entra.BeforeSignInAsync(
            "uid-big-cs",
            new Dictionary<string, object?>
            {
                ["cognito:username"] = "alice@corp.com",
                ["cognito:groups"] = groups,
                ["roles"] = new List<object?> { "Org.Admin", "Billing.Reader" },
                ["dept"] = "平台工程-Platform",
            },
            "tid-contoso");
        Assert.Equal(true, big["overflow"]);
        var trimmed = (Dictionary<string, object?>)big["customClaims"]!;
        Assert.True(ClaimsOverflowEngine.CompactJsonByteLength(trimmed) <= 950);
        Assert.Equal(true, trimmed["claims_overflow"]);
        Assert.Equal("uid-big-cs", trimmed["claims_ref"]);

        var rehydratedBi = await entra.RehydrateClaimsAsync(trimmed);
        Assert.False(rehydratedBi.ContainsKey("_bridgeMeta"));
        Assert.Equal(45, ((List<object?>)rehydratedBi["cognito:groups"]!).Count);

        var rehydratedStrict = await cognitoStrict.RehydrateClaimsAsync(trimmed);
        var meta = (Dictionary<string, object?>)rehydratedStrict["_bridgeMeta"]!;
        Assert.Equal("STRICT_ENVELOPE", meta["schemaMode"]);
        Assert.Equal("_bridge_idp_claims/uid-big-cs", meta["overflowStore"]);

        var tok = transport.MintTestToken(trimmed);
        var verified = await entra.VerifyBearerTokenAsync(tok);
        Assert.Equal(45, ((List<object?>)verified["cognito:groups"]!).Count);
    }

    [Fact]
    public void Utf8EmojiAndHtmlUnescapedClaimsOverflowParity()
    {
        Assert.Equal(32, ClaimsOverflowEngine.CompactJsonByteLength(new Dictionary<string, object?> { ["bio"] = "日本語テスト🚀" }));

        var htmlInput = new Dictionary<string, object?>
        {
            ["sub"] = "u1",
            ["cognito:username"] = "u1",
            ["expr"] = string.Concat(Enumerable.Repeat("<tag>&", 145)),
        };
        var htmlRes = ClaimsOverflowEngine.EnforceClaimsBudget("u1", htmlInput, 950);
        Assert.False(htmlRes.Overflow);
        Assert.Equal(927, ClaimsOverflowEngine.CompactJsonByteLength(htmlRes.TrimmedClaims));

        var bioVal = string.Concat(Enumerable.Repeat("日本語テスト🚀", 38));
        var bioInput = new Dictionary<string, object?>
        {
            ["sub"] = "u1",
            ["cognito:username"] = "u1",
            ["bio"] = bioVal,
        };
        var bioRes = ClaimsOverflowEngine.EnforceClaimsBudget("u1", bioInput, 950);
        Assert.False(bioRes.Overflow);
        Assert.Equal(bioVal, bioRes.TrimmedClaims["bio"]);

        var arrGroups = Enumerable.Range(0, 40)
            .Select(i => (object?)$"権限🚀グループ-{i:D2}")
            .ToList();
        var arrInput = new Dictionary<string, object?>
        {
            ["sub"] = "u1",
            ["cognito:username"] = "u1",
            ["cognito:groups"] = arrGroups,
        };
        var arrRes = ClaimsOverflowEngine.EnforceClaimsBudget("u1", arrInput, 950);
        Assert.True(arrRes.Overflow);
        Assert.Equal(947, ClaimsOverflowEngine.CompactJsonByteLength(arrRes.TrimmedClaims));
        Assert.Equal(30, ((List<object?>)arrRes.TrimmedClaims["cognito:groups"]!).Count);
    }

    [Fact]
    public async Task GlobalSignOutAllowsImmediateSameSecondReLogin()
    {
        using var transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
        transport.SeedUser("uid-relogin-cs", "relogin@corp.com", "E2e-Pass-1234!", confirmed: true, ["readers"]);

        using var client = new CognitoIdentityProviderBridgeClient(new IdentityBridgeClientOptions
        {
            ProjectId = "demo-ciam-cs",
            SchemaMode = SchemaMode.BilingualNative,
            Transport = transport,
        });

        var auth1 = await client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["USERNAME"] = "relogin@corp.com",
            ["PASSWORD"] = "E2e-Pass-1234!",
        });
        var res1 = (Dictionary<string, object?>)auth1["AuthenticationResult"]!;
        var tok1 = res1["AccessToken"]!.ToString()!;
        var rt1 = res1["RefreshToken"]!.ToString()!;

        await client.GlobalSignOutAsync(tok1);
        await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync(tok1));
        await Assert.ThrowsAsync<UnauthorizedException>(() => client.GetUserInfoAsync(tok1));
        await Assert.ThrowsAsync<NotAuthorizedException>(() => client.InitiateAuthAsync("REFRESH_TOKEN_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["REFRESH_TOKEN"] = rt1,
        }));

        // Immediate same-second re-login (no delay!)
        var auth2 = await client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["USERNAME"] = "relogin@corp.com",
            ["PASSWORD"] = "E2e-Pass-1234!",
        });
        var res2 = (Dictionary<string, object?>)auth2["AuthenticationResult"]!;
        var tok2 = res2["AccessToken"]!.ToString()!;
        var id2 = res2["IdToken"]!.ToString()!;
        var rt2 = res2["RefreshToken"]!.ToString()!;

        var user = await client.GetUserAsync(tok2);
        Assert.Equal("relogin@corp.com", user["Username"]);
        var info = await client.GetUserInfoAsync(tok2);
        Assert.Equal("relogin@corp.com", info["email"]);
        var verified = await client.VerifyBearerTokenAsync(id2);
        Assert.Equal("relogin@corp.com", verified["email"]);

        var ref2 = await client.InitiateAuthAsync("REFRESH_TOKEN_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["REFRESH_TOKEN"] = rt2,
        });
        Assert.NotNull(((Dictionary<string, object?>)ref2["AuthenticationResult"]!)["AccessToken"]);
        await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync(tok1));
    }

    [Fact]
    public async Task AdversarialDeleteCustomAttributesAndWhitespaceTrim()
    {
        using var transport = new InMemoryIdentityTransport("http://127.0.0.1:8094");
        transport.SeedUser("uid-tenant-cs", "tenant@corp.com", "E2e-Pass-1234!", confirmed: true);
        transport.SetCustomAttributes("uid-tenant-cs", new Dictionary<string, object?>
        {
            ["tenant"] = "acme-corp",
            ["scp"] = new List<object?> { "read" },
        });
        transport.SeedUser("uid-del-cs", "del@corp.com", "E2e-Pass-1234!", confirmed: true, ["readers"]);

        using var client = new CognitoIdentityProviderBridgeClient(new IdentityBridgeClientOptions
        {
            ProjectId = "demo-ciam-cs",
            SchemaMode = SchemaMode.BilingualNative,
            Transport = transport,
        });

        for (int i = 0; i < 45; i++)
        {
            await client.AdminAddUserToGroupAsync("pool", "tenant@corp.com", $"enterprise-role-permission-group-{i:D3}");
        }
        var ov = await transport.GetOverflowClaimsAsync("uid-tenant-cs", new Dictionary<string, string>());
        Assert.NotNull(ov);
        Assert.Equal("acme-corp", ov["tenant"]);

        var auth = await client.InitiateAuthAsync("USER_PASSWORD_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["USERNAME"] = "del@corp.com",
            ["PASSWORD"] = "E2e-Pass-1234!",
        });
        var res = (Dictionary<string, object?>)auth["AuthenticationResult"]!;
        var delAcc = res["AccessToken"]!.ToString()!;
        var delId = res["IdToken"]!.ToString()!;
        var delRt = res["RefreshToken"]!.ToString()!;

        await client.AdminDeleteUserAsync("pool", "del@corp.com");
        await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync(delAcc));
        await Assert.ThrowsAsync<UnauthorizedException>(() => client.GetUserInfoAsync(delAcc));
        await Assert.ThrowsAsync<UnauthorizedException>(() => client.VerifyBearerTokenAsync(delId));
        await Assert.ThrowsAsync<NotAuthorizedException>(() => client.InitiateAuthAsync("REFRESH_TOKEN_AUTH", "e2e-client", new Dictionary<string, string>
        {
            ["REFRESH_TOKEN"] = delRt,
        }));

        var wsOid = ClaimsOverflowEngine.EnforceClaimsBudget(
            string.Empty,
            new Dictionary<string, object?>
            {
                ["sub"] = "   ",
                ["oid"] = "  oid-1  ",
                ["pad"] = new string('A', 1000),
            },
            950);
        Assert.True(wsOid.Overflow);
        Assert.Equal("oid-1", wsOid.ClaimsRef);
        Assert.Equal("oid-1", wsOid.TrimmedClaims["claims_ref"]);

        var wsSub = ClaimsOverflowEngine.EnforceClaimsBudget(
            "   ",
            new Dictionary<string, object?>
            {
                ["sub"] = "  sub-1  ",
                ["oid"] = "oid-2",
                ["pad"] = new string('A', 1000),
            },
            950);
        Assert.True(wsSub.Overflow);
        Assert.Equal("sub-1", wsSub.ClaimsRef);
        Assert.Equal("sub-1", wsSub.TrimmedClaims["claims_ref"]);

        // Null / non-object JSON JWT header & payload must throw NotAuthorizedException / UnauthorizedException
        foreach (var badJwt in new[]
                 {
                     "bnVsbA.bnVsbA.c2ln",
                     "bnVsbA.e30.c2ln",
                     "e30.bnVsbA.c2ln",
                     "W10.W10.c2ln",
                 })
        {
            await Assert.ThrowsAsync<NotAuthorizedException>(() =>
                transport.VerifyTokenAsync(badJwt, null, new Dictionary<string, string>()));
            await Assert.ThrowsAsync<NotAuthorizedException>(() => client.GetUserAsync(badJwt));
            await Assert.ThrowsAsync<UnauthorizedException>(() => client.GetUserInfoAsync(badJwt));
            await Assert.ThrowsAsync<UnauthorizedException>(() => client.VerifyBearerTokenAsync(badJwt));
        }
    }
}
