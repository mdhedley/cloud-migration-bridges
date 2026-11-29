using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace GcpMigrationBridges.Identity.Cognito.Entra;

public sealed record UserAttribute(string Name, string Value);

public sealed record UserRecord(
    string LocalId,
    string Email,
    string Username,
    string UserStatus,
    bool Enabled,
    bool EmailVerified,
    long ValidSince,
    IReadOnlyList<UserAttribute> Attributes,
    IReadOnlyDictionary<string, object?> CustomAttributes,
    IReadOnlyList<string> Groups,
    bool MfaEnabled = false);

public sealed record AuthTokens(
    string? IdToken,
    string? AccessToken,
    string? RefreshToken,
    int ExpiresIn,
    string? TokenType,
    string? ChallengeName = null,
    string? Session = null);

public sealed record OpenIdConfiguration(
    string Issuer,
    string JwksUri,
    string AuthorizationEndpoint,
    string TokenEndpoint,
    string UserInfoEndpoint,
    IReadOnlyList<string> IdTokenSigningAlgValuesSupported);

public sealed record JwkKey(string Kty, string Kid, string Use, string Alg, string N, string E);

public sealed record JwkSet(IReadOnlyList<JwkKey> Keys);

public sealed record SignUpResult(string LocalId, bool Confirmed);

public sealed record RecordedCall(string Op, string Target, IReadOnlyDictionary<string, string> Headers);

public interface IIdentityTransport
{
    Task<SignUpResult> SignUpAsync(string username, string password, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task ConfirmSignUpAsync(string username, string code, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<AuthTokens> SignInWithPasswordAsync(string username, string password, string clientId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<AuthTokens> RefreshTokenAsync(string refreshToken, string clientId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<AuthTokens> RespondToAuthChallengeAsync(string challengeName, string session, IReadOnlyDictionary<string, string> responses, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<string> ForgotPasswordAsync(string username, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task ConfirmForgotPasswordAsync(string username, string code, string newPassword, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<UserRecord> LookupUserAsync(string identifier, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task UpdateUserAttributesAsync(string uid, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task RevokeRefreshTokensAsync(string uid, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<UserRecord> AdminCreateUserAsync(string username, string? tempPassword, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task AdminSetUserPasswordAsync(string username, string password, bool permanent, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task AdminSetUserEnabledAsync(string username, bool enabled, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task AdminDeleteUserAsync(string username, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<IReadOnlyList<UserRecord>> ListUsersAsync(string filter, int limit, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task AdminAddUserToGroupAsync(string username, string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task AdminRemoveUserFromGroupAsync(string username, string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<IReadOnlyList<UserRecord>> ListUsersInGroupAsync(string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<Dictionary<string, object?>> DescribeUserPoolAsync(string poolId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<Dictionary<string, object?>> CreateUserPoolAsync(string poolName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<OpenIdConfiguration> GetOpenIdConfigurationAsync(string issuerBase, string? tenant, string? policy, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<JwkSet> GetJwksAsync(string poolId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<Dictionary<string, object?>> VerifyTokenAsync(string token, string? expectedUse, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task PutOverflowClaimsAsync(string uid, IReadOnlyDictionary<string, object?> fullClaims, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
    Task<Dictionary<string, object?>?> GetOverflowClaimsAsync(string uid, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default);
}

public class InMemoryIdentityTransport : IIdentityTransport, IDisposable
{
    private sealed class StoredUser
    {
        public string LocalId { get; init; } = string.Empty;
        public string Email { get; set; } = string.Empty;
        public string Username { get; init; } = string.Empty;
        public string UserStatus { get; set; } = "CONFIRMED";
        public bool Enabled { get; set; } = true;
        public bool EmailVerified { get; set; } = true;
        public long ValidSince { get; set; }
        public string Password { get; set; } = string.Empty;
        public List<UserAttribute> Attributes { get; } = [];
        public Dictionary<string, object?> CustomAttributes { get; } = new(StringComparer.Ordinal);
        public List<string> Groups { get; } = [];
        public bool MfaEnabled { get; set; }

        public UserRecord ToRecord() => new(
            LocalId,
            Email,
            Username,
            UserStatus,
            Enabled,
            EmailVerified,
            ValidSince,
            Attributes.ToList(),
            ClaimsOverflowEngine.DeepCopyMap(CustomAttributes),
            Groups.ToList(),
            MfaEnabled);
    }

    private readonly object _lock = new();
    private readonly RSA _rsa;
    private readonly RSAParameters _pubParams;
    private readonly string _kid = "bridge-key-1";
    private readonly string _issuerBase;
    private readonly List<RecordedCall> _calls = [];
    private readonly Dictionary<string, StoredUser> _usersById = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _idByEmail = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> _deletedUsers = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _confirmCodes = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, string> _resetCodes = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, string> _refreshTokens = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _mfaSessions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> _groups = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, object?>> _pools = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, object?>> _overflow = new(StringComparer.Ordinal);
    private long _tokenSeq;
    private readonly Dictionary<string, long> _issuedSeqByJti = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _ownerByJti = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _revokedSeqByUser = new(StringComparer.Ordinal);

    private long NextSeqLocked() => ++_tokenSeq;

    public Exception? NextError { get; set; }

    public IReadOnlyList<RecordedCall> Calls
    {
        get
        {
            lock (_lock)
            {
                return _calls.ToList();
            }
        }
    }

    public InMemoryIdentityTransport(string issuerBase = "http://127.0.0.1:8094")
    {
        _issuerBase = issuerBase.TrimEnd('/');
        _rsa = RSA.Create(2048);
        _pubParams = _rsa.ExportParameters(false);
    }

    public void Dispose()
    {
        _rsa.Dispose();
        GC.SuppressFinalize(this);
    }

    private static string B64UrlEncode(byte[] bytes) =>
        Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static byte[] B64UrlDecode(string s)
    {
        var std = s.Replace('-', '+').Replace('_', '/');
        var pad = (4 - std.Length % 4) % 4;
        return Convert.FromBase64String(std + new string('=', pad));
    }

    public UserRecord SeedUser(
        string uid,
        string email,
        string password,
        bool confirmed = true,
        IEnumerable<string>? userGroups = null)
    {
        lock (_lock)
        {
            var id = string.IsNullOrWhiteSpace(uid) ? Guid.NewGuid().ToString("D") : uid;
            var u = new StoredUser
            {
                LocalId = id,
                Email = email,
                Username = email,
                UserStatus = confirmed ? "CONFIRMED" : "UNCONFIRMED",
                Enabled = true,
                EmailVerified = confirmed,
                ValidSince = DateTimeOffset.UtcNow.ToUnixTimeSeconds() - 1,
                Password = password,
            };
            if (userGroups is not null)
            {
                u.Groups.AddRange(userGroups);
                if (u.Groups.Count > 0)
                {
                    u.CustomAttributes["cognito:groups"] = u.Groups.ToList();
                    foreach (var g in u.Groups)
                    {
                        if (!_groups.TryGetValue(g, out var set))
                        {
                            set = new HashSet<string>(StringComparer.Ordinal);
                            _groups[g] = set;
                        }
                        set.Add(id);
                    }
                }
            }
            _deletedUsers.Remove(id);
            _usersById[id] = u;
            _idByEmail[email] = id;
            return u.ToRecord();
        }
    }

    public void SetCustomAttributes(string uid, IReadOnlyDictionary<string, object?> customAttributes)
    {
        lock (_lock)
        {
            if (!_usersById.TryGetValue(uid, out var u))
            {
                return;
            }
            u.CustomAttributes.Clear();
            foreach (var kv in ClaimsOverflowEngine.DeepCopyMap(customAttributes))
            {
                u.CustomAttributes[kv.Key] = kv.Value;
            }
            if (u.Groups.Count > 0)
            {
                u.CustomAttributes["cognito:groups"] = u.Groups.ToList();
            }
        }
    }

    public string MintTestToken(IReadOnlyDictionary<string, object?> claims)
    {
        lock (_lock)
        {
            var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            var payload = ClaimsOverflowEngine.DeepCopyMap(claims);
            var hasExplicitIat = payload.ContainsKey("iat");
            payload.TryAdd("iat", now);
            payload.TryAdd("exp", now + 3600);
            payload.TryAdd("iss", _issuerBase);
            if (!hasExplicitIat)
            {
                var jti = payload.TryGetValue("jti", out var jtiObj) && jtiObj is string s && !string.IsNullOrEmpty(s)
                    ? s
                    : Guid.NewGuid().ToString("D");
                payload["jti"] = jti;
                _issuedSeqByJti[jti] = NextSeqLocked();
                if (payload.TryGetValue("sub", out var subObj) && subObj is string sub && !string.IsNullOrEmpty(sub))
                {
                    _ownerByJti[jti] = sub;
                }
            }
            return SignJwt(payload);
        }
    }

    private void RecordLocked(string op, string target, IReadOnlyDictionary<string, string> headers)
    {
        _calls.Add(new RecordedCall(op, target, new Dictionary<string, string>(headers, StringComparer.Ordinal)));
        if (NextError is not null)
        {
            var err = NextError;
            NextError = null;
            throw err;
        }
    }

    private StoredUser? FindUserLocked(string identifier)
    {
        if (string.IsNullOrEmpty(identifier))
        {
            return null;
        }
        if (_usersById.TryGetValue(identifier, out var direct))
        {
            return direct;
        }
        return _idByEmail.TryGetValue(identifier.Trim(), out var id) && _usersById.TryGetValue(id, out var mapped)
            ? mapped
            : null;
    }

    private string SignJwt(Dictionary<string, object?> payload)
    {
        var hdr = B64UrlEncode(JsonSerializer.SerializeToUtf8Bytes(new Dictionary<string, object?>
        {
            ["alg"] = "RS256",
            ["typ"] = "JWT",
            ["kid"] = _kid,
        }));
        var pay = B64UrlEncode(JsonSerializer.SerializeToUtf8Bytes(payload));
        var signingInput = $"{hdr}.{pay}";
        var sig = _rsa.SignData(Encoding.ASCII.GetBytes(signingInput), HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return $"{signingInput}.{B64UrlEncode(sig)}";
    }

    private AuthTokens MintTokensLocked(StoredUser u, string clientId)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var baseClaims = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["sub"] = u.LocalId,
            ["oid"] = u.LocalId,
            ["email"] = u.Email,
            ["cognito:username"] = u.Username,
            ["iss"] = _issuerBase,
            ["aud"] = clientId,
            ["iat"] = now,
            ["exp"] = now + 3600,
        };
        foreach (var kv in u.CustomAttributes)
        {
            baseClaims[kv.Key] = kv.Value;
        }
        if (u.Groups.Count > 0)
        {
            baseClaims["cognito:groups"] = u.Groups.ToList();
        }

        var budget = ClaimsOverflowEngine.EnforceClaimsBudget(u.LocalId, baseClaims, ClaimsOverflowEngine.ClaimsOverflowMaxBytes);
        if (budget.Overflow)
        {
            _overflow[u.LocalId] = budget.FullClaims;
        }

        var seq = NextSeqLocked();
        var idJti = Guid.NewGuid().ToString("D");
        var accJti = Guid.NewGuid().ToString("D");
        var idClaims = ClaimsOverflowEngine.DeepCopyMap(budget.TrimmedClaims);
        idClaims["token_use"] = "id";
        idClaims["jti"] = idJti;
        var accClaims = ClaimsOverflowEngine.DeepCopyMap(budget.TrimmedClaims);
        accClaims["token_use"] = "access";
        accClaims["jti"] = accJti;
        _issuedSeqByJti[idJti] = seq;
        _issuedSeqByJti[accJti] = seq;
        _ownerByJti[idJti] = u.LocalId;
        _ownerByJti[accJti] = u.LocalId;

        var rt = $"rt-{Guid.NewGuid():D}";
        _refreshTokens[rt] = u.LocalId;
        return new AuthTokens(SignJwt(idClaims), SignJwt(accClaims), rt, 3600, "Bearer");
    }

    public Task<SignUpResult> SignUpAsync(
        string username, string password, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("signUp", username, headers);
            if (FindUserLocked(username) is not null)
            {
                throw new UsernameExistsException();
            }
            var uid = Guid.NewGuid().ToString("D");
            var email = attributes.FirstOrDefault(a => a.Name == "email" && !string.IsNullOrEmpty(a.Value))?.Value ?? username;
            var u = new StoredUser
            {
                LocalId = uid,
                Email = email,
                Username = username,
                UserStatus = "UNCONFIRMED",
                Enabled = true,
                EmailVerified = false,
                ValidSince = DateTimeOffset.UtcNow.ToUnixTimeSeconds() - 1,
                Password = password,
            };
            u.Attributes.AddRange(attributes);
            _usersById[uid] = u;
            _idByEmail[username] = uid;
            _idByEmail[email] = uid;
            _confirmCodes[username] = "123456";
            return Task.FromResult(new SignUpResult(uid, false));
        }
    }

    public Task ConfirmSignUpAsync(string username, string code, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("confirmSignUp", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            if (_confirmCodes.TryGetValue(username, out var expected) && expected != code)
            {
                throw new CodeMismatchException();
            }
            u.UserStatus = "CONFIRMED";
            u.EmailVerified = true;
            _confirmCodes.Remove(username);
            return Task.CompletedTask;
        }
    }

    public Task<AuthTokens> SignInWithPasswordAsync(string username, string password, string clientId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("signInWithPassword", username, headers);
            var u = FindUserLocked(username);
            if (u is null || u.Password != password)
            {
                throw new NotAuthorizedException("Incorrect username or password.");
            }
            if (!u.Enabled)
            {
                throw new NotAuthorizedException("User is disabled.");
            }
            if (u.UserStatus == "FORCE_CHANGE_PASSWORD")
            {
                var sess = $"mfa-sess-{Guid.NewGuid():D}";
                _mfaSessions[sess] = u.LocalId;
                return Task.FromResult(new AuthTokens(null, null, null, 0, null, "NEW_PASSWORD_REQUIRED", sess));
            }
            if (u.MfaEnabled)
            {
                var sess = $"mfa-sess-{Guid.NewGuid():D}";
                _mfaSessions[sess] = u.LocalId;
                return Task.FromResult(new AuthTokens(null, null, null, 0, null, "SOFTWARE_TOKEN_MFA", sess));
            }
            return Task.FromResult(MintTokensLocked(u, clientId));
        }
    }

    public Task<AuthTokens> RefreshTokenAsync(string refreshToken, string clientId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("refreshToken", refreshToken, headers);
            if (!_refreshTokens.TryGetValue(refreshToken, out var uid) || !_usersById.TryGetValue(uid, out var u) || !u.Enabled)
            {
                throw new NotAuthorizedException("Invalid Refresh Token");
            }
            return Task.FromResult(MintTokensLocked(u, clientId));
        }
    }

    public Task<AuthTokens> RespondToAuthChallengeAsync(string challengeName, string session, IReadOnlyDictionary<string, string> responses, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("respondToAuthChallenge", challengeName, headers);
            if (!_mfaSessions.TryGetValue(session, out var uid))
            {
                throw new NotAuthorizedException("Invalid challenge session");
            }
            var u = _usersById[uid];
            if (challengeName == "NEW_PASSWORD_REQUIRED")
            {
                if (!responses.TryGetValue("NEW_PASSWORD", out var np) || string.IsNullOrEmpty(np))
                {
                    throw new InvalidParameterException("NEW_PASSWORD is required");
                }
                u.Password = np;
                u.UserStatus = "CONFIRMED";
            }
            else if (challengeName is "SOFTWARE_TOKEN_MFA" or "SMS_MFA")
            {
                responses.TryGetValue("SOFTWARE_TOKEN_MFA_CODE", out var code);
                if (string.IsNullOrEmpty(code))
                {
                    responses.TryGetValue("SMS_MFA_CODE", out code);
                }
                if (string.IsNullOrEmpty(code) || code == "000000")
                {
                    throw new CodeMismatchException("Invalid MFA code");
                }
            }
            else
            {
                throw new InvalidParameterException($"Unsupported challenge: {challengeName}");
            }
            _mfaSessions.Remove(session);
            return Task.FromResult(MintTokensLocked(u, "challenge-client"));
        }
    }

    public Task<string> ForgotPasswordAsync(string username, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("forgotPassword", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            _resetCodes[u.Email] = "654321";
            return Task.FromResult(u.Email);
        }
    }

    public Task ConfirmForgotPasswordAsync(string username, string code, string newPassword, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("confirmForgotPassword", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            if (!_resetCodes.TryGetValue(u.Email, out var expected) || expected != code)
            {
                throw new CodeMismatchException();
            }
            u.Password = newPassword;
            _resetCodes.Remove(u.Email);
            return Task.CompletedTask;
        }
    }

    public Task<UserRecord> LookupUserAsync(string identifier, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("lookupUser", identifier, headers);
            var u = FindUserLocked(identifier) ?? throw new UserNotFoundException();
            return Task.FromResult(u.ToRecord());
        }
    }

    public Task UpdateUserAttributesAsync(string uid, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("updateUserAttributes", uid, headers);
            var u = FindUserLocked(uid) ?? throw new UserNotFoundException();
            var merged = u.Attributes.ToDictionary(a => a.Name, a => a.Value, StringComparer.Ordinal);
            foreach (var a in attributes)
            {
                merged[a.Name] = a.Value;
                if (a.Name == "email" && !string.IsNullOrEmpty(a.Value))
                {
                    u.Email = a.Value;
                    _idByEmail[a.Value] = u.LocalId;
                }
            }
            u.Attributes.Clear();
            u.Attributes.AddRange(merged.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => new UserAttribute(kv.Key, kv.Value)));
            return Task.CompletedTask;
        }
    }

    public Task RevokeRefreshTokensAsync(string uid, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("revokeRefreshTokens", uid, headers);
            var u = FindUserLocked(uid) ?? throw new UserNotFoundException();
            u.ValidSince = DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 1;
            _revokedSeqByUser[u.LocalId] = NextSeqLocked();
            foreach (var rt in _refreshTokens.Where(kv => kv.Value == u.LocalId).Select(kv => kv.Key).ToList())
            {
                _refreshTokens.Remove(rt);
            }
            return Task.CompletedTask;
        }
    }

    public Task<UserRecord> AdminCreateUserAsync(string username, string? tempPassword, IReadOnlyList<UserAttribute> attributes, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminCreateUser", username, headers);
            if (FindUserLocked(username) is not null)
            {
                throw new UsernameExistsException();
            }
            var uid = Guid.NewGuid().ToString("D");
            var email = attributes.FirstOrDefault(a => a.Name == "email" && !string.IsNullOrEmpty(a.Value))?.Value ?? username;
            var u = new StoredUser
            {
                LocalId = uid,
                Email = email,
                Username = username,
                UserStatus = !string.IsNullOrEmpty(tempPassword) ? "FORCE_CHANGE_PASSWORD" : "CONFIRMED",
                Enabled = true,
                EmailVerified = true,
                ValidSince = DateTimeOffset.UtcNow.ToUnixTimeSeconds() - 1,
                Password = tempPassword ?? string.Empty,
            };
            u.Attributes.AddRange(attributes);
            _usersById[uid] = u;
            _idByEmail[username] = uid;
            _idByEmail[email] = uid;
            return Task.FromResult(u.ToRecord());
        }
    }

    public Task AdminSetUserPasswordAsync(string username, string password, bool permanent, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminSetUserPassword", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            u.Password = password;
            u.UserStatus = permanent ? "CONFIRMED" : "FORCE_CHANGE_PASSWORD";
            return Task.CompletedTask;
        }
    }

    public Task AdminSetUserEnabledAsync(string username, bool enabled, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminSetUserEnabled", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            u.Enabled = enabled;
            return Task.CompletedTask;
        }
    }

    public Task AdminDeleteUserAsync(string username, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminDeleteUser", username, headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            var uid = u.LocalId;
            _deletedUsers.Add(uid);
            _idByEmail.Remove(u.Email);
            _idByEmail.Remove(u.Username);
            _usersById.Remove(uid);
            _overflow.Remove(uid);
            _revokedSeqByUser.Remove(uid);
            _confirmCodes.Remove(u.Username);
            _confirmCodes.Remove(u.Email);
            _resetCodes.Remove(u.Username);
            _resetCodes.Remove(u.Email);
            foreach (var rt in _refreshTokens.Where(kv => kv.Value == uid).Select(kv => kv.Key).ToList())
            {
                _refreshTokens.Remove(rt);
            }
            foreach (var sess in _mfaSessions.Where(kv => kv.Value == uid).Select(kv => kv.Key).ToList())
            {
                _mfaSessions.Remove(sess);
            }
            foreach (var jti in _ownerByJti.Where(kv => kv.Value == uid).Select(kv => kv.Key).ToList())
            {
                _ownerByJti.Remove(jti);
                _issuedSeqByJti.Remove(jti);
            }
            foreach (var set in _groups.Values)
            {
                set.Remove(uid);
            }
            return Task.CompletedTask;
        }
    }

    public Task<IReadOnlyList<UserRecord>> ListUsersAsync(string filter, int limit, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("listUsers", filter, headers);
            var list = _usersById.Values
                .Where(u => string.IsNullOrEmpty(filter)
                    || u.Email.Contains(filter, StringComparison.OrdinalIgnoreCase)
                    || u.Username.Contains(filter, StringComparison.OrdinalIgnoreCase))
                .OrderBy(u => u.Email, StringComparer.Ordinal)
                .Select(u => u.ToRecord());
            if (limit > 0)
            {
                list = list.Take(limit);
            }
            return Task.FromResult<IReadOnlyList<UserRecord>>(list.ToList());
        }
    }

    public Task AdminAddUserToGroupAsync(string username, string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminAddUserToGroup", $"{username}/{groupName}", headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            if (!u.Groups.Contains(groupName, StringComparer.Ordinal))
            {
                u.Groups.Add(groupName);
            }
            u.CustomAttributes["cognito:groups"] = u.Groups.ToList();
            if (!_groups.TryGetValue(groupName, out var set))
            {
                set = new HashSet<string>(StringComparer.Ordinal);
                _groups[groupName] = set;
            }
            set.Add(u.LocalId);
            return Task.CompletedTask;
        }
    }

    public Task AdminRemoveUserFromGroupAsync(string username, string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("adminRemoveUserFromGroup", $"{username}/{groupName}", headers);
            var u = FindUserLocked(username) ?? throw new UserNotFoundException();
            u.Groups.RemoveAll(g => g == groupName);
            u.CustomAttributes["cognito:groups"] = u.Groups.ToList();
            if (_groups.TryGetValue(groupName, out var set))
            {
                set.Remove(u.LocalId);
            }
            return Task.CompletedTask;
        }
    }

    public Task<IReadOnlyList<UserRecord>> ListUsersInGroupAsync(string groupName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("listUsersInGroup", groupName, headers);
            var set = _groups.TryGetValue(groupName, out var found) ? found : [];
            var outList = set
                .Where(id => _usersById.ContainsKey(id))
                .Select(id => _usersById[id].ToRecord())
                .OrderBy(r => r.Email, StringComparer.Ordinal)
                .ToList();
            return Task.FromResult<IReadOnlyList<UserRecord>>(outList);
        }
    }

    public virtual Task<Dictionary<string, object?>> DescribeUserPoolAsync(string poolId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("describeUserPool", poolId, headers);
            if (_pools.TryGetValue(poolId, out var existing))
            {
                return Task.FromResult(ClaimsOverflowEngine.DeepCopyMap(existing));
            }
            return Task.FromResult(new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Id"] = poolId,
                ["Name"] = poolId,
                ["Status"] = "Enabled",
                ["EstimatedNumberOfUsers"] = _usersById.Count,
                ["MfaConfiguration"] = "OPTIONAL",
            });
        }
    }

    public Task<Dictionary<string, object?>> CreateUserPoolAsync(string poolName, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("createUserPool", poolName, headers);
            var id = $"us-east-1_{Guid.NewGuid():N}"[..19];
            var pool = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["Id"] = id,
                ["Name"] = poolName,
                ["Status"] = "Enabled",
            };
            _pools[id] = pool;
            return Task.FromResult(ClaimsOverflowEngine.DeepCopyMap(pool));
        }
    }

    public virtual Task<OpenIdConfiguration> GetOpenIdConfigurationAsync(string issuerBase, string? tenant, string? policy, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("getOpenIdConfiguration", policy is not null ? $"{tenant}/{policy}" : (tenant ?? "root"), headers);
            var baseUrl = (string.IsNullOrWhiteSpace(issuerBase) ? _issuerBase : issuerBase).TrimEnd('/');
            if (!string.IsNullOrEmpty(tenant) && !string.IsNullOrEmpty(policy))
            {
                return Task.FromResult(new OpenIdConfiguration(
                    $"{baseUrl}/{tenant}/{policy}/v2.0",
                    $"{baseUrl}/jwks.json",
                    $"{baseUrl}/{tenant}/{policy}/oauth2/v2.0/authorize",
                    $"{baseUrl}/{tenant}/{policy}/oauth2/v2.0/token",
                    $"{baseUrl}/oauth2/userInfo",
                    ["RS256"]));
            }
            if (!string.IsNullOrEmpty(tenant))
            {
                return Task.FromResult(new OpenIdConfiguration(
                    $"{baseUrl}/{tenant}",
                    $"{baseUrl}/{tenant}/.well-known/jwks.json",
                    $"{baseUrl}/oauth2/authorize",
                    $"{baseUrl}/oauth2/token",
                    $"{baseUrl}/oauth2/userInfo",
                    ["RS256"]));
            }
            return Task.FromResult(new OpenIdConfiguration(
                baseUrl,
                $"{baseUrl}/jwks.json",
                $"{baseUrl}/oauth2/authorize",
                $"{baseUrl}/oauth2/token",
                $"{baseUrl}/oauth2/userInfo",
                ["RS256"]));
        }
    }

    public Task<JwkSet> GetJwksAsync(string poolId, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("getJwks", poolId, headers);
            return Task.FromResult(new JwkSet([
                new JwkKey(
                    "RSA",
                    _kid,
                    "sig",
                    "RS256",
                    B64UrlEncode(_pubParams.Modulus!),
                    B64UrlEncode(_pubParams.Exponent!))
            ]));
        }
    }

    public Task<Dictionary<string, object?>> VerifyTokenAsync(string token, string? expectedUse, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("verifyToken", expectedUse ?? "any", headers);
            var parts = (token ?? string.Empty).Trim().Split('.');
            if (parts.Length != 3)
            {
                throw new NotAuthorizedException("Invalid Access Token");
            }
            Dictionary<string, object?> hdr;
            Dictionary<string, object?> claims;
            byte[] sigBytes;
            try
            {
                using var hdrDoc = JsonDocument.Parse(B64UrlDecode(parts[0]));
                using var payDoc = JsonDocument.Parse(B64UrlDecode(parts[1]));
                if (hdrDoc.RootElement.ValueKind != JsonValueKind.Object
                    || payDoc.RootElement.ValueKind != JsonValueKind.Object)
                {
                    throw new NotAuthorizedException("Malformed JWT");
                }
                hdr = (Dictionary<string, object?>)ClaimsOverflowEngine.ConvertJsonElement(hdrDoc.RootElement)!;
                claims = (Dictionary<string, object?>)ClaimsOverflowEngine.ConvertJsonElement(payDoc.RootElement)!;
                sigBytes = B64UrlDecode(parts[2]);
            }
            catch (NotAuthorizedException)
            {
                throw;
            }
            catch (Exception)
            {
                throw new NotAuthorizedException("Malformed JWT");
            }
            if (!hdr.TryGetValue("alg", out var alg) || alg as string != "RS256")
            {
                throw new NotAuthorizedException("Unsupported JWT algorithm");
            }
            var data = Encoding.ASCII.GetBytes($"{parts[0]}.{parts[1]}");
            if (!_rsa.VerifyData(data, sigBytes, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1))
            {
                throw new NotAuthorizedException("Invalid JWT signature");
            }
            var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            var exp = claims.TryGetValue("exp", out var expObj) ? Convert.ToInt64(expObj) : 0L;
            if (exp <= now)
            {
                throw new NotAuthorizedException("Token expired");
            }
            if (!string.IsNullOrEmpty(expectedUse)
                && claims.TryGetValue("token_use", out var tuObj)
                && tuObj is string tu
                && tu != expectedUse)
            {
                throw new NotAuthorizedException("Unexpected token_use");
            }
            if (claims.TryGetValue("sub", out var subObj)
                && subObj is string sub
                && !string.IsNullOrEmpty(sub))
            {
                if (_deletedUsers.Contains(sub))
                {
                    throw new NotAuthorizedException("User has been deleted");
                }
                if (_usersById.TryGetValue(sub, out var u))
                {
                    if (!u.Enabled)
                    {
                        throw new NotAuthorizedException("User disabled");
                    }
                    var revSeq = _revokedSeqByUser.TryGetValue(sub, out var rs) ? rs : 0L;
                    if (revSeq > 0
                        && claims.TryGetValue("jti", out var jtiObj)
                        && jtiObj is string jti
                        && _issuedSeqByJti.TryGetValue(jti, out var issuedSeq))
                    {
                        if (issuedSeq <= revSeq)
                        {
                            throw new NotAuthorizedException("Access Token has been revoked");
                        }
                    }
                    else
                    {
                        var iat = claims.TryGetValue("iat", out var iatObj) ? Convert.ToInt64(iatObj) : 0L;
                        if (iat < u.ValidSince)
                        {
                            throw new NotAuthorizedException("Access Token has been revoked");
                        }
                    }
                }
            }
            return Task.FromResult(ClaimsOverflowEngine.DeepCopyMap(claims));
        }
    }

    public Task PutOverflowClaimsAsync(string uid, IReadOnlyDictionary<string, object?> fullClaims, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("putOverflowClaims", $"{ClaimsOverflowEngine.ClaimsOverflowCollection}/{uid}", headers);
            _overflow[uid] = ClaimsOverflowEngine.DeepCopyMap(fullClaims);
            return Task.CompletedTask;
        }
    }

    public Task<Dictionary<string, object?>?> GetOverflowClaimsAsync(string uid, IReadOnlyDictionary<string, string> headers, CancellationToken ct = default)
    {
        lock (_lock)
        {
            RecordLocked("getOverflowClaims", $"{ClaimsOverflowEngine.ClaimsOverflowCollection}/{uid}", headers);
            return Task.FromResult(_overflow.TryGetValue(uid, out var doc) ? ClaimsOverflowEngine.DeepCopyMap(doc) : null);
        }
    }
}
