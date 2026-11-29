using FirebaseAdmin;
using FirebaseAdmin.Auth;
using GcpMigrationBridges.Core;
using Google.Apis.Auth.OAuth2;

namespace GcpMigrationBridges.Identity.Cognito.Entra;

public sealed record IdentityBridgeClientOptions
{
    public string ProjectId { get; init; } = "e2e-project";
    public string IssuerBase { get; init; } = "http://127.0.0.1:8094";
    public string UserPoolId { get; init; } = "us-east-1_E2EPool01";
    public bool AutoProvisionDev { get; init; }
    public bool AllowSrpChallenge { get; init; }
    public int ClaimsOverflowMaxBytes { get; init; } = ClaimsOverflowEngine.ClaimsOverflowMaxBytes;
    public SchemaMode? SchemaMode { get; init; }
    public AuditActor? BoundAuditActor { get; init; }
    public FirebaseAuth? NativeClient { get; init; }
    public IIdentityTransport? Transport { get; init; }
}

internal static class OfflineFirebaseFactory
{
    public static (FirebaseApp? OwnedApp, FirebaseAuth Auth) Create(string projectId, FirebaseAuth? supplied)
    {
        if (supplied is not null)
        {
            return (null, supplied);
        }
        var app = FirebaseApp.Create(
            new AppOptions
            {
                ProjectId = projectId,
                Credential = GoogleCredential.FromAccessToken("offline"),
            },
            $"bridge-offline-{Guid.NewGuid():N}");
        return (app, FirebaseAuth.GetAuth(app));
    }
}

public sealed class CognitoIdentityProviderBridgeClient : BridgeClient<FirebaseAuth>, IDisposable
{
    private readonly string _projectId;
    private readonly string _issuerBase;
    private readonly string _userPoolId;
    private readonly bool _autoProvisionDev;
    private readonly bool _allowSrpChallenge;
    private readonly int _claimsOverflowMaxBytes;
    private readonly IIdentityTransport _transport;
    private readonly FirebaseApp? _ownedApp;
    private int _disposed;

    public CognitoIdentityProviderBridgeClient(IdentityBridgeClientOptions? options = null)
        : this(options ?? new IdentityBridgeClientOptions(), OfflineFirebaseFactory.Create((options ?? new IdentityBridgeClientOptions()).ProjectId, options?.NativeClient))
    {
    }

    private CognitoIdentityProviderBridgeClient(
        IdentityBridgeClientOptions options,
        (FirebaseApp? OwnedApp, FirebaseAuth Auth) authPair)
        : base(
            authPair.Auth,
            options.SchemaMode ?? SchemaModeExtensions.FromEnvironment(),
            options.BoundAuditActor)
    {
        if (options.ClaimsOverflowMaxBytes <= 0 || options.ClaimsOverflowMaxBytes > ClaimsOverflowEngine.HardClaimsCeilingBytes)
        {
            throw new InvalidParameterException("ClaimsOverflowMaxBytes must be in [1, 1000]");
        }
        _projectId = string.IsNullOrWhiteSpace(options.ProjectId) ? "e2e-project" : options.ProjectId;
        _issuerBase = (string.IsNullOrWhiteSpace(options.IssuerBase) ? "http://127.0.0.1:8094" : options.IssuerBase).TrimEnd('/');
        _userPoolId = string.IsNullOrWhiteSpace(options.UserPoolId) ? "us-east-1_E2EPool01" : options.UserPoolId;
        _autoProvisionDev = options.AutoProvisionDev;
        _allowSrpChallenge = options.AllowSrpChallenge;
        _claimsOverflowMaxBytes = options.ClaimsOverflowMaxBytes;
        _transport = options.Transport ?? new InMemoryIdentityTransport(_issuerBase);
        _ownedApp = authPair.OwnedApp;
    }

    public new CognitoIdentityProviderBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new CognitoIdentityProviderBridgeClient(
            new IdentityBridgeClientOptions
            {
                ProjectId = _projectId,
                IssuerBase = _issuerBase,
                UserPoolId = _userPoolId,
                AutoProvisionDev = _autoProvisionDev,
                AllowSrpChallenge = _allowSrpChallenge,
                ClaimsOverflowMaxBytes = _claimsOverflowMaxBytes,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                NativeClient = NativeClient,
                Transport = _transport,
            },
            (null, NativeClient));
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownedApp is not null)
        {
            _ownedApp.Delete();
        }
    }

    private Dictionary<string, string> OutgoingHeaders(string srcOp)
    {
        var audit = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = srcOp });
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["X-Bridge-Schema-Mode"] = SchemaMode.ToWireValue(),
        };
        if (!string.IsNullOrEmpty(audit.RequestReason))
        {
            headers["X-Goog-Request-Reason"] = audit.RequestReason;
        }
        if (EffectiveAuditActor is { OidcToken.Length: > 0 } actor)
        {
            headers["Authorization"] = $"Bearer {actor.OidcToken}";
        }
        return headers;
    }

    public async Task<Dictionary<string, object?>> InitiateAuthAsync(
        string authFlow,
        string clientId,
        IReadOnlyDictionary<string, string>? authParameters = null,
        CancellationToken ct = default)
    {
        var flow = (authFlow ?? string.Empty).Trim();
        if (flow == "USER_SRP_AUTH" && !_allowSrpChallenge)
        {
            throw new InvalidParameterException(
                "USER_SRP_AUTH cannot validate against Identity Platform SCRYPT hashes (LIM-T203-01); use USER_PASSWORD_AUTH.");
        }
        var parms = authParameters ?? new Dictionary<string, string>(StringComparer.Ordinal);
        var headers = OutgoingHeaders("cognito-idp.InitiateAuth");
        AuthTokens tokens = flow switch
        {
            "USER_PASSWORD_AUTH" or "ADMIN_USER_PASSWORD_AUTH" or "USER_SRP_AUTH" =>
                await _transport.SignInWithPasswordAsync(
                    parms.GetValueOrDefault("USERNAME", string.Empty),
                    parms.GetValueOrDefault("PASSWORD", string.Empty),
                    clientId,
                    headers,
                    ct).ConfigureAwait(false),
            "REFRESH_TOKEN_AUTH" or "REFRESH_TOKEN" =>
                await _transport.RefreshTokenAsync(
                    parms.GetValueOrDefault("REFRESH_TOKEN", string.Empty),
                    clientId,
                    headers,
                    ct).ConfigureAwait(false),
            _ => throw new InvalidParameterException($"Unsupported AuthFlow: {flow}"),
        };

        var outMap = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["ChallengeParameters"] = new Dictionary<string, string>(StringComparer.Ordinal),
        };
        if (!string.IsNullOrEmpty(tokens.ChallengeName))
        {
            outMap["ChallengeName"] = tokens.ChallengeName;
            outMap["Session"] = tokens.Session;
        }
        else
        {
            outMap["AuthenticationResult"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["IdToken"] = tokens.IdToken,
                ["AccessToken"] = tokens.AccessToken,
                ["RefreshToken"] = tokens.RefreshToken,
                ["ExpiresIn"] = tokens.ExpiresIn,
                ["TokenType"] = tokens.TokenType,
            };
        }
        if (SchemaMode == SchemaMode.StrictEnvelope)
        {
            outMap["_bridgeMeta"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["gcpTarget"] = "identitytoolkit.googleapis.com/v1",
                ["schemaMode"] = SchemaMode.ToWireValue(),
            };
        }
        return outMap;
    }

    public async Task<Dictionary<string, object?>> RespondToAuthChallengeAsync(
        string challengeName,
        string session,
        IReadOnlyDictionary<string, string> challengeResponses,
        CancellationToken ct = default)
    {
        var tokens = await _transport.RespondToAuthChallengeAsync(
            challengeName, session, challengeResponses, OutgoingHeaders("cognito-idp.RespondToAuthChallenge"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["AuthenticationResult"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["IdToken"] = tokens.IdToken,
                ["AccessToken"] = tokens.AccessToken,
                ["RefreshToken"] = tokens.RefreshToken,
                ["ExpiresIn"] = tokens.ExpiresIn,
                ["TokenType"] = tokens.TokenType,
            },
        };
    }

    public async Task<Dictionary<string, object?>> SignUpAsync(
        string username,
        string password,
        IReadOnlyList<UserAttribute>? attributes = null,
        CancellationToken ct = default)
    {
        var res = await _transport.SignUpAsync(
            username, password, attributes ?? [], OutgoingHeaders("cognito-idp.SignUp"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["UserConfirmed"] = res.Confirmed,
            ["UserSub"] = res.LocalId,
        };
    }

    public Task ConfirmSignUpAsync(string username, string confirmationCode, CancellationToken ct = default) =>
        _transport.ConfirmSignUpAsync(username, confirmationCode, OutgoingHeaders("cognito-idp.ConfirmSignUp"), ct);

    public async Task<Dictionary<string, object?>> ForgotPasswordAsync(string username, CancellationToken ct = default)
    {
        var dest = await _transport.ForgotPasswordAsync(username, OutgoingHeaders("cognito-idp.ForgotPassword"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["CodeDeliveryDetails"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["AttributeName"] = "email",
                ["DeliveryMedium"] = "EMAIL",
                ["Destination"] = dest,
            },
        };
    }

    public Task ConfirmForgotPasswordAsync(string username, string confirmationCode, string newPassword, CancellationToken ct = default) =>
        _transport.ConfirmForgotPasswordAsync(username, confirmationCode, newPassword, OutgoingHeaders("cognito-idp.ConfirmForgotPassword"), ct);

    public async Task<Dictionary<string, object?>> GetUserAsync(string accessToken, CancellationToken ct = default)
    {
        var headers = OutgoingHeaders("cognito-idp.GetUser");
        var claims = await _transport.VerifyTokenAsync(accessToken, "access", headers, ct).ConfigureAwait(false);
        var id = claims.TryGetValue("sub", out var s) && s is string sub ? sub : (claims.GetValueOrDefault("email")?.ToString() ?? string.Empty);
        var rec = await _transport.LookupUserAsync(id, headers, ct).ConfigureAwait(false);
        var attrs = new List<UserAttribute>
        {
            new("sub", rec.LocalId),
            new("email", rec.Email),
            new("email_verified", rec.EmailVerified.ToString().ToLowerInvariant()),
        };
        attrs.AddRange(rec.Attributes);
        var rehydrated = await RehydrateClaimsAsync(claims, rec.LocalId, ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["Username"] = rec.Username,
            ["UserAttributes"] = attrs,
            ["Claims"] = rehydrated,
        };
    }

    public async Task UpdateUserAttributesAsync(string accessToken, IReadOnlyList<UserAttribute> attributes, CancellationToken ct = default)
    {
        var headers = OutgoingHeaders("cognito-idp.UpdateUserAttributes");
        var claims = await _transport.VerifyTokenAsync(accessToken, "access", headers, ct).ConfigureAwait(false);
        await _transport.UpdateUserAttributesAsync(claims.GetValueOrDefault("sub")?.ToString() ?? string.Empty, attributes, headers, ct).ConfigureAwait(false);
    }

    public async Task GlobalSignOutAsync(string accessToken, CancellationToken ct = default)
    {
        var headers = OutgoingHeaders("cognito-idp.GlobalSignOut");
        var claims = await _transport.VerifyTokenAsync(accessToken, "access", headers, ct).ConfigureAwait(false);
        await _transport.RevokeRefreshTokensAsync(claims.GetValueOrDefault("sub")?.ToString() ?? string.Empty, headers, ct).ConfigureAwait(false);
    }

    public async Task<Dictionary<string, object?>> AdminGetUserAsync(string userPoolId, string username, CancellationToken ct = default)
    {
        var rec = await _transport.LookupUserAsync(username, OutgoingHeaders("cognito-idp.AdminGetUser"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["Username"] = rec.Username,
            ["UserStatus"] = rec.UserStatus,
            ["Enabled"] = rec.Enabled,
            ["UserAttributes"] = new List<UserAttribute>
            {
                new("sub", rec.LocalId),
                new("email", rec.Email),
                new("email_verified", rec.EmailVerified.ToString().ToLowerInvariant()),
            },
            ["Groups"] = rec.Groups,
        };
    }

    public async Task<Dictionary<string, object?>> AdminCreateUserAsync(
        string userPoolId,
        string username,
        string? temporaryPassword = null,
        IReadOnlyList<UserAttribute>? attributes = null,
        CancellationToken ct = default)
    {
        var rec = await _transport.AdminCreateUserAsync(
            username, temporaryPassword, attributes ?? [], OutgoingHeaders("cognito-idp.AdminCreateUser"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["User"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Username"] = rec.Username,
                ["UserStatus"] = rec.UserStatus,
                ["Enabled"] = rec.Enabled,
                ["Attributes"] = new List<UserAttribute> { new("sub", rec.LocalId), new("email", rec.Email) },
            },
        };
    }

    public Task AdminSetUserPasswordAsync(string userPoolId, string username, string password, bool permanent = true, CancellationToken ct = default) =>
        _transport.AdminSetUserPasswordAsync(username, password, permanent, OutgoingHeaders("cognito-idp.AdminSetUserPassword"), ct);

    public Task AdminDisableUserAsync(string userPoolId, string username, CancellationToken ct = default) =>
        _transport.AdminSetUserEnabledAsync(username, false, OutgoingHeaders("cognito-idp.AdminDisableUser"), ct);

    public Task AdminEnableUserAsync(string userPoolId, string username, CancellationToken ct = default) =>
        _transport.AdminSetUserEnabledAsync(username, true, OutgoingHeaders("cognito-idp.AdminEnableUser"), ct);

    public Task AdminDeleteUserAsync(string userPoolId, string username, CancellationToken ct = default) =>
        _transport.AdminDeleteUserAsync(username, OutgoingHeaders("cognito-idp.AdminDeleteUser"), ct);

    public async Task<Dictionary<string, object?>> ListUsersAsync(string userPoolId, string filter = "", int limit = 0, CancellationToken ct = default)
    {
        var recs = await _transport.ListUsersAsync(filter, limit, OutgoingHeaders("cognito-idp.ListUsers"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["Users"] = recs.Select(r => new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Username"] = r.Username,
                ["UserStatus"] = r.UserStatus,
                ["Enabled"] = r.Enabled,
                ["Attributes"] = new List<UserAttribute> { new("sub", r.LocalId), new("email", r.Email) },
            }).ToList(),
        };
    }

    public async Task AdminAddUserToGroupAsync(string userPoolId, string username, string groupName, CancellationToken ct = default)
    {
        var headers = OutgoingHeaders("cognito-idp.AdminAddUserToGroup");
        await _transport.AdminAddUserToGroupAsync(username, groupName, headers, ct).ConfigureAwait(false);
        var rec = await _transport.LookupUserAsync(username, headers, ct).ConfigureAwait(false);
        var budget = ClaimsOverflowEngine.EnforceClaimsBudget(
            rec.LocalId,
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["sub"] = rec.LocalId,
                ["oid"] = rec.LocalId,
                ["cognito:username"] = rec.Username,
                ["cognito:groups"] = rec.Groups.Cast<object?>().ToList(),
            },
            _claimsOverflowMaxBytes);
        if (budget.Overflow)
        {
            await _transport.PutOverflowClaimsAsync(rec.LocalId, budget.FullClaims, headers, ct).ConfigureAwait(false);
        }
    }

    public Task AdminRemoveUserFromGroupAsync(string userPoolId, string username, string groupName, CancellationToken ct = default) =>
        _transport.AdminRemoveUserFromGroupAsync(username, groupName, OutgoingHeaders("cognito-idp.AdminRemoveUserFromGroup"), ct);

    public async Task<Dictionary<string, object?>> ListUsersInGroupAsync(string userPoolId, string groupName, CancellationToken ct = default)
    {
        var recs = await _transport.ListUsersInGroupAsync(groupName, OutgoingHeaders("cognito-idp.ListUsersInGroup"), ct).ConfigureAwait(false);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["Users"] = recs.Select(r => new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Username"] = r.Username,
                ["UserStatus"] = r.UserStatus,
                ["Enabled"] = r.Enabled,
                ["Attributes"] = new List<UserAttribute> { new("sub", r.LocalId), new("email", r.Email) },
            }).ToList(),
        };
    }

    public async Task<Dictionary<string, object?>> DescribeUserPoolAsync(string userPoolId, CancellationToken ct = default) =>
        new(StringComparer.Ordinal)
        {
            ["UserPool"] = await _transport.DescribeUserPoolAsync(userPoolId, OutgoingHeaders("cognito-idp.DescribeUserPool"), ct).ConfigureAwait(false),
        };

    public async Task<Dictionary<string, object?>> CreateUserPoolAsync(string poolName, CancellationToken ct = default)
    {
        if (!_autoProvisionDev)
        {
            throw new AccessDeniedException();
        }
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["UserPool"] = await _transport.CreateUserPoolAsync(poolName, OutgoingHeaders("cognito-idp.CreateUserPool"), ct).ConfigureAwait(false),
        };
    }

    public Task<OpenIdConfiguration> GetOpenIdConfigurationAsync(string? tenant = null, string? policy = null, CancellationToken ct = default) =>
        _transport.GetOpenIdConfigurationAsync(_issuerBase, tenant, policy, OutgoingHeaders("oidc.GetOpenIdConfiguration"), ct);

    public Task<JwkSet> GetJwksAsync(string? poolId = null, CancellationToken ct = default) =>
        _transport.GetJwksAsync(poolId ?? _userPoolId, OutgoingHeaders("oidc.GetJwks"), ct);

    public async Task<Dictionary<string, object?>> VerifyBearerTokenAsync(string token, CancellationToken ct = default)
    {
        Dictionary<string, object?> claims;
        try
        {
            claims = await _transport.VerifyTokenAsync(token, null, OutgoingHeaders("entra.VerifyBearerToken"), ct).ConfigureAwait(false);
        }
        catch (IdentityBridgeException ex)
        {
            throw new UnauthorizedException(ex.Message);
        }
        var uid = claims.TryGetValue("sub", out var s) ? s as string : null;
        return await RehydrateClaimsAsync(claims, uid, ct).ConfigureAwait(false);
    }

    public async Task<Dictionary<string, object?>> GetUserInfoAsync(string accessToken, CancellationToken ct = default)
    {
        Dictionary<string, object?> claims;
        try
        {
            claims = await _transport.VerifyTokenAsync(accessToken, "access", OutgoingHeaders("oidc.GetUserInfo"), ct).ConfigureAwait(false);
        }
        catch (IdentityBridgeException)
        {
            throw new UnauthorizedException("Invalid Bearer token");
        }
        var uid = claims.TryGetValue("sub", out var s) ? s as string : null;
        return await RehydrateClaimsAsync(claims, uid, ct).ConfigureAwait(false);
    }

    public async Task<Dictionary<string, object?>> BeforeSignInAsync(
        string uid,
        IReadOnlyDictionary<string, object?> customClaims,
        string? tid = null,
        CancellationToken ct = default)
    {
        var candidate = ClaimsOverflowEngine.DeepCopyMap(customClaims);
        if (!string.IsNullOrEmpty(tid) && !candidate.ContainsKey("tid"))
        {
            candidate["tid"] = tid;
        }
        var budget = ClaimsOverflowEngine.EnforceClaimsBudget(uid, candidate, _claimsOverflowMaxBytes);
        if (budget.Overflow)
        {
            await _transport.PutOverflowClaimsAsync(
                budget.ClaimsRef ?? uid,
                budget.FullClaims,
                OutgoingHeaders("blocking.BeforeSignIn"),
                ct).ConfigureAwait(false);
        }
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["sessionClaims"] = budget.TrimmedClaims,
            ["customClaims"] = ClaimsOverflowEngine.DeepCopyMap(budget.TrimmedClaims),
            ["overflow"] = budget.Overflow,
        };
    }

    public async Task<Dictionary<string, object?>> RehydrateClaimsAsync(
        IReadOnlyDictionary<string, object?> claims,
        string? uid = null,
        CancellationToken ct = default)
    {
        var outMap = ClaimsOverflowEngine.DeepCopyMap(claims);
        if (!outMap.TryGetValue("claims_overflow", out var ovObj) || ovObj is not true)
        {
            return outMap;
        }
        var claimsRef =
            (outMap.TryGetValue("claims_ref", out var cr) && cr is string crStr && !string.IsNullOrEmpty(crStr) ? crStr : null)
            ?? uid
            ?? (outMap.TryGetValue("sub", out var sub) && sub is string subStr && !string.IsNullOrEmpty(subStr) ? subStr : null)
            ?? (outMap.TryGetValue("oid", out var oid) && oid is string oidStr && !string.IsNullOrEmpty(oidStr) ? oidStr : null);
        if (string.IsNullOrEmpty(claimsRef))
        {
            return outMap;
        }

        var stored = await _transport.GetOverflowClaimsAsync(claimsRef, OutgoingHeaders("claims.RehydrateClaims"), ct).ConfigureAwait(false);
        if (stored is not null)
        {
            var merged = ClaimsOverflowEngine.DeepCopyMap(stored);
            foreach (var k in new[] { "sub", "email", "oid", "tid", "claims_overflow", "claims_ref", "iss", "aud", "iat", "exp", "token_use" })
            {
                if (outMap.TryGetValue(k, out var val))
                {
                    merged[k] = val;
                }
            }
            outMap = merged;
        }
        if (SchemaMode == SchemaMode.StrictEnvelope)
        {
            outMap["_bridgeMeta"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["schemaMode"] = SchemaMode.ToWireValue(),
                ["overflowStore"] = $"{ClaimsOverflowEngine.ClaimsOverflowCollection}/{claimsRef}",
                ["rehydrated"] = stored is not null,
            };
        }
        return outMap;
    }
}

public sealed class EntraOidcBridgeClient : BridgeClient<FirebaseAuth>, IDisposable
{
    private readonly CognitoIdentityProviderBridgeClient _delegate;
    private readonly FirebaseApp? _ownedApp;
    private int _disposed;

    public EntraOidcBridgeClient(IdentityBridgeClientOptions? options = null)
        : this(options ?? new IdentityBridgeClientOptions(), OfflineFirebaseFactory.Create((options ?? new IdentityBridgeClientOptions()).ProjectId, options?.NativeClient))
    {
    }

    private EntraOidcBridgeClient(
        IdentityBridgeClientOptions options,
        (FirebaseApp? OwnedApp, FirebaseAuth Auth) authPair)
        : base(
            authPair.Auth,
            options.SchemaMode ?? SchemaModeExtensions.FromEnvironment(),
            options.BoundAuditActor)
    {
        _ownedApp = authPair.OwnedApp;
        _delegate = new CognitoIdentityProviderBridgeClient(options with { NativeClient = authPair.Auth });
    }

    private EntraOidcBridgeClient(CognitoIdentityProviderBridgeClient @delegate, AuditActor actor)
        : base(@delegate.NativeClient, @delegate.SchemaMode, actor)
    {
        _delegate = @delegate;
    }

    public new EntraOidcBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new EntraOidcBridgeClient(_delegate.ForAuditActor(actor), actor);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _delegate.Dispose();
            _ownedApp?.Delete();
        }
    }

    public Task<OpenIdConfiguration> GetOpenIdConfigurationAsync(string? tenant = null, string? policy = null, CancellationToken ct = default) =>
        _delegate.GetOpenIdConfigurationAsync(tenant, policy, ct);

    public Task<JwkSet> GetJwksAsync(string? poolId = null, CancellationToken ct = default) =>
        _delegate.GetJwksAsync(poolId, ct);

    public Task<Dictionary<string, object?>> VerifyBearerTokenAsync(string token, CancellationToken ct = default) =>
        _delegate.VerifyBearerTokenAsync(token, ct);

    public Task<Dictionary<string, object?>> GetUserInfoAsync(string accessToken, CancellationToken ct = default) =>
        _delegate.GetUserInfoAsync(accessToken, ct);

    public Task<Dictionary<string, object?>> BeforeSignInAsync(
        string uid,
        IReadOnlyDictionary<string, object?> customClaims,
        string? tid = null,
        CancellationToken ct = default) =>
        _delegate.BeforeSignInAsync(uid, customClaims, tid, ct);

    public Task<Dictionary<string, object?>> RehydrateClaimsAsync(
        IReadOnlyDictionary<string, object?> claims,
        string? uid = null,
        CancellationToken ct = default) =>
        _delegate.RehydrateClaimsAsync(claims, uid, ct);
}
