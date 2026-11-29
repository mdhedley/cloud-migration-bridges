import { createSign, createVerify, generateKeyPairSync, type KeyObject, randomUUID } from "node:crypto";
import {
  CLAIMS_OVERFLOW_COLLECTION,
  CLAIMS_OVERFLOW_MAX_BYTES,
  deepCopyClaims,
  enforceClaimsBudget,
} from "./claimsOverflow.js";
import {
  CodeMismatchException,
  InvalidParameterException,
  NotAuthorizedException,
  UsernameExistsException,
  UserNotFoundException,
} from "./errors.js";

export interface UserAttribute {
  readonly Name: string;
  readonly Value: string;
}

export interface UserRecord {
  readonly localId: string;
  email: string;
  username: string;
  userStatus: string;
  enabled: boolean;
  emailVerified: boolean;
  validSince: number;
  attributes: UserAttribute[];
  customAttributes: Record<string, unknown>;
  groups: string[];
  mfaEnabled?: boolean;
}

export interface AuthTokens {
  readonly IdToken?: string;
  readonly AccessToken?: string;
  readonly RefreshToken?: string;
  readonly ExpiresIn?: number;
  readonly TokenType?: string;
  readonly ChallengeName?: string;
  readonly Session?: string;
}

export interface OpenIdConfiguration {
  readonly issuer: string;
  readonly jwks_uri: string;
  readonly authorization_endpoint: string;
  readonly token_endpoint: string;
  readonly userinfo_endpoint: string;
  readonly id_token_signing_alg_values_supported: string[];
}

export interface JwkKey {
  readonly kty: string;
  readonly kid: string;
  readonly use: string;
  readonly alg: string;
  readonly n: string;
  readonly e: string;
}

export interface JwkSet {
  readonly keys: JwkKey[];
}

export interface RecordedCall {
  readonly op: string;
  readonly target: string;
  readonly headers: Record<string, string>;
}

export interface IdentityTransport {
  signUp(
    username: string,
    password: string,
    attrs: UserAttribute[],
    headers: Record<string, string>,
  ): Promise<{ localId: string; confirmed: boolean }>;
  confirmSignUp(username: string, code: string, headers: Record<string, string>): Promise<void>;
  signInWithPassword(
    username: string,
    password: string,
    clientId: string,
    headers: Record<string, string>,
  ): Promise<AuthTokens>;
  refreshToken(refreshToken: string, clientId: string, headers: Record<string, string>): Promise<AuthTokens>;
  respondToAuthChallenge(
    challengeName: string,
    session: string,
    responses: Record<string, string>,
    headers: Record<string, string>,
  ): Promise<AuthTokens>;
  forgotPassword(username: string, headers: Record<string, string>): Promise<string>;
  confirmForgotPassword(
    username: string,
    code: string,
    newPassword: string,
    headers: Record<string, string>,
  ): Promise<void>;
  lookupUser(identifier: string, headers: Record<string, string>): Promise<UserRecord>;
  updateUserAttributes(uid: string, attrs: UserAttribute[], headers: Record<string, string>): Promise<void>;
  revokeRefreshTokens(uid: string, headers: Record<string, string>): Promise<void>;
  adminCreateUser(
    username: string,
    tempPassword: string | undefined,
    attrs: UserAttribute[],
    headers: Record<string, string>,
  ): Promise<UserRecord>;
  adminSetUserPassword(
    username: string,
    password: string,
    permanent: boolean,
    headers: Record<string, string>,
  ): Promise<void>;
  adminSetUserEnabled(username: string, enabled: boolean, headers: Record<string, string>): Promise<void>;
  adminDeleteUser(username: string, headers: Record<string, string>): Promise<void>;
  listUsers(filter: string, limit: number, headers: Record<string, string>): Promise<UserRecord[]>;
  adminAddUserToGroup(username: string, groupName: string, headers: Record<string, string>): Promise<void>;
  adminRemoveUserFromGroup(username: string, groupName: string, headers: Record<string, string>): Promise<void>;
  listUsersInGroup(groupName: string, headers: Record<string, string>): Promise<UserRecord[]>;
  describeUserPool(poolId: string, headers: Record<string, string>): Promise<Record<string, unknown>>;
  createUserPool(poolName: string, headers: Record<string, string>): Promise<Record<string, unknown>>;
  getOpenIdConfiguration(
    issuerBase: string,
    tenant: string | undefined,
    policy: string | undefined,
    headers: Record<string, string>,
  ): Promise<OpenIdConfiguration>;
  getJwks(poolId: string, headers: Record<string, string>): Promise<JwkSet>;
  verifyToken(
    token: string,
    expectedUse: string | undefined,
    headers: Record<string, string>,
  ): Promise<Record<string, unknown>>;
  putOverflowClaims(uid: string, fullClaims: Record<string, unknown>, headers: Record<string, string>): Promise<void>;
  getOverflowClaims(uid: string, headers: Record<string, string>): Promise<Record<string, unknown> | undefined>;
}

interface StoredUser {
  rec: UserRecord;
  password: string;
}

export class InMemoryIdentityTransport implements IdentityTransport {
  readonly calls: RecordedCall[] = [];
  nextError?: Error;

  private readonly privateKey: KeyObject;
  private readonly publicKey: KeyObject;
  private readonly jwkPublic: JsonWebKey;
  private readonly kid = "bridge-key-1";
  private readonly issuerBase: string;
  private readonly usersById = new Map<string, StoredUser>();
  private readonly idByEmail = new Map<string, string>();
  private readonly deletedUsers = new Set<string>();
  private readonly confirmCodes = new Map<string, string>();
  private readonly resetCodes = new Map<string, string>();
  private readonly refreshTokens = new Map<string, string>();
  private readonly mfaSessions = new Map<string, string>();
  private readonly groups = new Map<string, Set<string>>();
  private readonly pools = new Map<string, Record<string, unknown>>();
  private readonly overflow = new Map<string, Record<string, unknown>>();
  private tokenSeq = 0;
  private readonly issuedSeqByJti = new Map<string, number>();
  private readonly ownerByJti = new Map<string, string>();
  private readonly revokedSeqByUser = new Map<string, number>();

  private nextSeq(): number {
    this.tokenSeq += 1;
    return this.tokenSeq;
  }

  constructor(issuerBase = "http://127.0.0.1:8094") {
    this.issuerBase = issuerBase.replace(/\/+$/, "");
    const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
    this.privateKey = privateKey;
    this.publicKey = publicKey;
    this.jwkPublic = publicKey.export({ format: "jwk" }) as JsonWebKey;
  }

  seedUser(uid: string, email: string, password: string, confirmed = true, groups: string[] = []): UserRecord {
    const id = uid || randomUUID();
    const rec: UserRecord = {
      localId: id,
      email,
      username: email,
      userStatus: confirmed ? "CONFIRMED" : "UNCONFIRMED",
      enabled: true,
      emailVerified: confirmed,
      validSince: Math.floor(Date.now() / 1000) - 1,
      attributes: [],
      customAttributes: groups.length > 0 ? { "cognito:groups": [...groups] } : {},
      groups: [...groups],
    };
    this.deletedUsers.delete(id);
    this.usersById.set(id, { rec, password });
    this.idByEmail.set(email.toLowerCase(), id);
    for (const g of groups) {
      let set = this.groups.get(g);
      if (!set) {
        set = new Set<string>();
        this.groups.set(g, set);
      }
      set.add(id);
    }
    return deepCopyClaims(rec);
  }

  setCustomAttributes(uid: string, customAttributes: Record<string, unknown>): void {
    const u = this.usersById.get(uid);
    if (!u) return;
    u.rec.customAttributes = deepCopyClaims(customAttributes);
    if (u.rec.groups.length > 0) {
      u.rec.customAttributes["cognito:groups"] = [...u.rec.groups];
    }
  }

  mintTestToken(claims: Record<string, unknown>): string {
    const now = Math.floor(Date.now() / 1000);
    const payload = deepCopyClaims(claims);
    const hasExplicitIat = payload["iat"] !== undefined;
    if (!hasExplicitIat) payload["iat"] = now;
    if (payload["exp"] === undefined) payload["exp"] = now + 3600;
    if (payload["iss"] === undefined) payload["iss"] = this.issuerBase;
    if (!hasExplicitIat) {
      const jti = typeof payload["jti"] === "string" && payload["jti"] ? payload["jti"] : randomUUID();
      payload["jti"] = jti;
      this.issuedSeqByJti.set(jti, this.nextSeq());
      if (typeof payload["sub"] === "string" && payload["sub"]) {
        this.ownerByJti.set(jti, payload["sub"]);
      }
    }
    return this.signJwt(payload);
  }

  private record(op: string, target: string, headers: Record<string, string>): void {
    this.calls.push({ op, target, headers: { ...headers } });
    if (this.nextError) {
      const err = this.nextError;
      this.nextError = undefined;
      throw err;
    }
  }

  private findUser(identifier: string): StoredUser | undefined {
    const byId = this.usersById.get(identifier);
    if (byId) return byId;
    const mapped = this.idByEmail.get(identifier.trim().toLowerCase());
    return mapped ? this.usersById.get(mapped) : undefined;
  }

  private signJwt(payload: Record<string, unknown>): string {
    const hdr = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT", kid: this.kid }), "utf8").toString(
      "base64url",
    );
    const pay = Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
    const signingInput = `${hdr}.${pay}`;
    const signer = createSign("RSA-SHA256");
    signer.update(signingInput);
    signer.end();
    const sig = signer.sign(this.privateKey).toString("base64url");
    return `${signingInput}.${sig}`;
  }

  private mintTokens(u: StoredUser, clientId: string): AuthTokens {
    const now = Math.floor(Date.now() / 1000);
    const base: Record<string, unknown> = {
      sub: u.rec.localId,
      oid: u.rec.localId,
      email: u.rec.email,
      "cognito:username": u.rec.username,
      iss: this.issuerBase,
      aud: clientId,
      iat: now,
      exp: now + 3600,
      ...u.rec.customAttributes,
    };
    if (u.rec.groups.length > 0) {
      base["cognito:groups"] = [...u.rec.groups];
    }
    const { trimmedClaims, fullClaims, overflow } = enforceClaimsBudget(
      u.rec.localId,
      base,
      CLAIMS_OVERFLOW_MAX_BYTES,
    );
    if (overflow) {
      this.overflow.set(u.rec.localId, fullClaims);
    }
    const seq = this.nextSeq();
    const idJti = randomUUID();
    const accJti = randomUUID();
    const idToken = this.signJwt({ ...trimmedClaims, token_use: "id", jti: idJti });
    const accessToken = this.signJwt({ ...trimmedClaims, token_use: "access", jti: accJti });
    this.issuedSeqByJti.set(idJti, seq);
    this.issuedSeqByJti.set(accJti, seq);
    this.ownerByJti.set(idJti, u.rec.localId);
    this.ownerByJti.set(accJti, u.rec.localId);
    const refreshToken = `rt-${randomUUID()}`;
    this.refreshTokens.set(refreshToken, u.rec.localId);
    return {
      IdToken: idToken,
      AccessToken: accessToken,
      RefreshToken: refreshToken,
      ExpiresIn: 3600,
      TokenType: "Bearer",
    };
  }

  async signUp(
    username: string,
    password: string,
    attrs: UserAttribute[],
    headers: Record<string, string>,
  ): Promise<{ localId: string; confirmed: boolean }> {
    this.record("signUp", username, headers);
    if (this.findUser(username)) {
      throw new UsernameExistsException();
    }
    const uid = randomUUID();
    const emailAttr = attrs.find((a) => a.Name === "email")?.Value;
    const email = emailAttr || username;
    const rec: UserRecord = {
      localId: uid,
      email,
      username,
      userStatus: "UNCONFIRMED",
      enabled: true,
      emailVerified: false,
      validSince: Math.floor(Date.now() / 1000) - 1,
      attributes: [...attrs],
      customAttributes: {},
      groups: [],
    };
    this.usersById.set(uid, { rec, password });
    this.idByEmail.set(username.toLowerCase(), uid);
    this.idByEmail.set(email.toLowerCase(), uid);
    this.confirmCodes.set(username.toLowerCase(), "123456");
    return { localId: uid, confirmed: false };
  }

  async confirmSignUp(username: string, code: string, headers: Record<string, string>): Promise<void> {
    this.record("confirmSignUp", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    const expected = this.confirmCodes.get(username.toLowerCase());
    if (expected && code !== expected) {
      throw new CodeMismatchException();
    }
    u.rec.userStatus = "CONFIRMED";
    u.rec.emailVerified = true;
    this.confirmCodes.delete(username.toLowerCase());
  }

  async signInWithPassword(
    username: string,
    password: string,
    clientId: string,
    headers: Record<string, string>,
  ): Promise<AuthTokens> {
    this.record("signInWithPassword", username, headers);
    const u = this.findUser(username);
    if (!u || u.password !== password) {
      throw new NotAuthorizedException("Incorrect username or password.");
    }
    if (!u.rec.enabled) {
      throw new NotAuthorizedException("User is disabled.");
    }
    if (u.rec.userStatus === "FORCE_CHANGE_PASSWORD") {
      const sess = `mfa-sess-${randomUUID()}`;
      this.mfaSessions.set(sess, u.rec.localId);
      return { ChallengeName: "NEW_PASSWORD_REQUIRED", Session: sess };
    }
    if (u.rec.mfaEnabled) {
      const sess = `mfa-sess-${randomUUID()}`;
      this.mfaSessions.set(sess, u.rec.localId);
      return { ChallengeName: "SOFTWARE_TOKEN_MFA", Session: sess };
    }
    return this.mintTokens(u, clientId);
  }

  async refreshToken(refreshToken: string, clientId: string, headers: Record<string, string>): Promise<AuthTokens> {
    this.record("refreshToken", refreshToken, headers);
    const uid = this.refreshTokens.get(refreshToken);
    if (!uid) throw new NotAuthorizedException("Invalid Refresh Token");
    const u = this.usersById.get(uid);
    if (!u || !u.rec.enabled) throw new NotAuthorizedException("User revoked or disabled");
    return this.mintTokens(u, clientId);
  }

  async respondToAuthChallenge(
    challengeName: string,
    session: string,
    responses: Record<string, string>,
    headers: Record<string, string>,
  ): Promise<AuthTokens> {
    this.record("respondToAuthChallenge", challengeName, headers);
    const uid = this.mfaSessions.get(session);
    if (!uid) throw new NotAuthorizedException("Invalid challenge session");
    const u = this.usersById.get(uid)!;
    if (challengeName === "NEW_PASSWORD_REQUIRED") {
      const np = responses["NEW_PASSWORD"];
      if (!np) throw new InvalidParameterException("NEW_PASSWORD is required");
      u.password = np;
      u.rec.userStatus = "CONFIRMED";
    } else if (challengeName === "SOFTWARE_TOKEN_MFA" || challengeName === "SMS_MFA") {
      const code = responses["SOFTWARE_TOKEN_MFA_CODE"] || responses["SMS_MFA_CODE"];
      if (!code || code === "000000") throw new CodeMismatchException("Invalid MFA code");
    } else {
      throw new InvalidParameterException(`Unsupported challenge: ${challengeName}`);
    }
    this.mfaSessions.delete(session);
    return this.mintTokens(u, "challenge-client");
  }

  async forgotPassword(username: string, headers: Record<string, string>): Promise<string> {
    this.record("forgotPassword", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    this.resetCodes.set(u.rec.email.toLowerCase(), "654321");
    return u.rec.email;
  }

  async confirmForgotPassword(
    username: string,
    code: string,
    newPassword: string,
    headers: Record<string, string>,
  ): Promise<void> {
    this.record("confirmForgotPassword", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    const expected = this.resetCodes.get(u.rec.email.toLowerCase());
    if (!expected || code !== expected) throw new CodeMismatchException();
    u.password = newPassword;
    this.resetCodes.delete(u.rec.email.toLowerCase());
  }

  async lookupUser(identifier: string, headers: Record<string, string>): Promise<UserRecord> {
    this.record("lookupUser", identifier, headers);
    const u = this.findUser(identifier);
    if (!u) throw new UserNotFoundException();
    return deepCopyClaims(u.rec);
  }

  async updateUserAttributes(uid: string, attrs: UserAttribute[], headers: Record<string, string>): Promise<void> {
    this.record("updateUserAttributes", uid, headers);
    const u = this.findUser(uid);
    if (!u) throw new UserNotFoundException();
    const merged = new Map(u.rec.attributes.map((a) => [a.Name, a.Value]));
    for (const a of attrs) {
      merged.set(a.Name, a.Value);
      if (a.Name === "email" && a.Value) {
        u.rec.email = a.Value;
        this.idByEmail.set(a.Value.toLowerCase(), u.rec.localId);
      }
    }
    u.rec.attributes = [...merged.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([Name, Value]) => ({ Name, Value }));
  }

  async revokeRefreshTokens(uid: string, headers: Record<string, string>): Promise<void> {
    this.record("revokeRefreshTokens", uid, headers);
    const u = this.findUser(uid);
    if (!u) throw new UserNotFoundException();
    u.rec.validSince = Math.floor(Date.now() / 1000) + 1;
    this.revokedSeqByUser.set(u.rec.localId, this.nextSeq());
    for (const [rt, owner] of this.refreshTokens.entries()) {
      if (owner === u.rec.localId) this.refreshTokens.delete(rt);
    }
  }

  async adminCreateUser(
    username: string,
    tempPassword: string | undefined,
    attrs: UserAttribute[],
    headers: Record<string, string>,
  ): Promise<UserRecord> {
    this.record("adminCreateUser", username, headers);
    if (this.findUser(username)) throw new UsernameExistsException();
    const uid = randomUUID();
    const email = attrs.find((a) => a.Name === "email")?.Value || username;
    const rec: UserRecord = {
      localId: uid,
      email,
      username,
      userStatus: tempPassword ? "FORCE_CHANGE_PASSWORD" : "CONFIRMED",
      enabled: true,
      emailVerified: true,
      validSince: Math.floor(Date.now() / 1000) - 1,
      attributes: [...attrs],
      customAttributes: {},
      groups: [],
    };
    this.usersById.set(uid, { rec, password: tempPassword ?? "" });
    this.idByEmail.set(username.toLowerCase(), uid);
    this.idByEmail.set(email.toLowerCase(), uid);
    return deepCopyClaims(rec);
  }

  async adminSetUserPassword(
    username: string,
    password: string,
    permanent: boolean,
    headers: Record<string, string>,
  ): Promise<void> {
    this.record("adminSetUserPassword", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    u.password = password;
    u.rec.userStatus = permanent ? "CONFIRMED" : "FORCE_CHANGE_PASSWORD";
  }

  async adminSetUserEnabled(username: string, enabled: boolean, headers: Record<string, string>): Promise<void> {
    this.record("adminSetUserEnabled", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    u.rec.enabled = enabled;
  }

  async adminDeleteUser(username: string, headers: Record<string, string>): Promise<void> {
    this.record("adminDeleteUser", username, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    const uid = u.rec.localId;
    this.deletedUsers.add(uid);
    this.idByEmail.delete(u.rec.email.toLowerCase());
    this.idByEmail.delete(u.rec.username.toLowerCase());
    this.usersById.delete(uid);
    this.overflow.delete(uid);
    this.revokedSeqByUser.delete(uid);
    this.confirmCodes.delete(u.rec.username.toLowerCase());
    this.confirmCodes.delete(u.rec.email.toLowerCase());
    this.resetCodes.delete(u.rec.username.toLowerCase());
    this.resetCodes.delete(u.rec.email.toLowerCase());
    for (const [rt, owner] of this.refreshTokens.entries()) {
      if (owner === uid) this.refreshTokens.delete(rt);
    }
    for (const [sess, owner] of this.mfaSessions.entries()) {
      if (owner === uid) this.mfaSessions.delete(sess);
    }
    for (const [jti, owner] of this.ownerByJti.entries()) {
      if (owner === uid) {
        this.ownerByJti.delete(jti);
        this.issuedSeqByJti.delete(jti);
      }
    }
    for (const set of this.groups.values()) set.delete(uid);
  }

  async listUsers(filter: string, limit: number, headers: Record<string, string>): Promise<UserRecord[]> {
    this.record("listUsers", filter, headers);
    const q = filter.toLowerCase();
    const out = [...this.usersById.values()]
      .map((u) => u.rec)
      .filter((r) => !q || r.email.toLowerCase().includes(q) || r.username.toLowerCase().includes(q))
      .sort((a, b) => a.email.localeCompare(b.email));
    return (limit > 0 ? out.slice(0, limit) : out).map((r) => deepCopyClaims(r));
  }

  async adminAddUserToGroup(username: string, groupName: string, headers: Record<string, string>): Promise<void> {
    this.record("adminAddUserToGroup", `${username}/${groupName}`, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    if (!u.rec.groups.includes(groupName)) u.rec.groups.push(groupName);
    u.rec.customAttributes["cognito:groups"] = [...u.rec.groups];
    let set = this.groups.get(groupName);
    if (!set) {
      set = new Set();
      this.groups.set(groupName, set);
    }
    set.add(u.rec.localId);
  }

  async adminRemoveUserFromGroup(username: string, groupName: string, headers: Record<string, string>): Promise<void> {
    this.record("adminRemoveUserFromGroup", `${username}/${groupName}`, headers);
    const u = this.findUser(username);
    if (!u) throw new UserNotFoundException();
    u.rec.groups = u.rec.groups.filter((g) => g !== groupName);
    u.rec.customAttributes["cognito:groups"] = [...u.rec.groups];
    this.groups.get(groupName)?.delete(u.rec.localId);
  }

  async listUsersInGroup(groupName: string, headers: Record<string, string>): Promise<UserRecord[]> {
    this.record("listUsersInGroup", groupName, headers);
    const ids = this.groups.get(groupName) ?? new Set<string>();
    return [...ids]
      .map((id) => this.usersById.get(id)?.rec)
      .filter((r): r is UserRecord => Boolean(r))
      .sort((a, b) => a.email.localeCompare(b.email))
      .map((r) => deepCopyClaims(r));
  }

  async describeUserPool(poolId: string, headers: Record<string, string>): Promise<Record<string, unknown>> {
    this.record("describeUserPool", poolId, headers);
    const existing = this.pools.get(poolId);
    if (existing) return deepCopyClaims(existing);
    return {
      Id: poolId,
      Name: poolId,
      Status: "Enabled",
      EstimatedNumberOfUsers: this.usersById.size,
      MfaConfiguration: "OPTIONAL",
    };
  }

  async createUserPool(poolName: string, headers: Record<string, string>): Promise<Record<string, unknown>> {
    this.record("createUserPool", poolName, headers);
    const id = `us-east-1_${randomUUID().replace(/-/g, "").slice(0, 9)}`;
    const pool = { Id: id, Name: poolName, Status: "Enabled" };
    this.pools.set(id, pool);
    return deepCopyClaims(pool);
  }

  async getOpenIdConfiguration(
    issuerBase: string,
    tenant: string | undefined,
    policy: string | undefined,
    headers: Record<string, string>,
  ): Promise<OpenIdConfiguration> {
    this.record("getOpenIdConfiguration", policy ? `${tenant}/${policy}` : tenant ?? "root", headers);
    const base = (issuerBase || this.issuerBase).replace(/\/+$/, "");
    if (tenant && policy) {
      return {
        issuer: `${base}/${tenant}/${policy}/v2.0`,
        jwks_uri: `${base}/jwks.json`,
        authorization_endpoint: `${base}/${tenant}/${policy}/oauth2/v2.0/authorize`,
        token_endpoint: `${base}/${tenant}/${policy}/oauth2/v2.0/token`,
        userinfo_endpoint: `${base}/oauth2/userInfo`,
        id_token_signing_alg_values_supported: ["RS256"],
      };
    }
    if (tenant) {
      return {
        issuer: `${base}/${tenant}`,
        jwks_uri: `${base}/${tenant}/.well-known/jwks.json`,
        authorization_endpoint: `${base}/oauth2/authorize`,
        token_endpoint: `${base}/oauth2/token`,
        userinfo_endpoint: `${base}/oauth2/userInfo`,
        id_token_signing_alg_values_supported: ["RS256"],
      };
    }
    return {
      issuer: base,
      jwks_uri: `${base}/jwks.json`,
      authorization_endpoint: `${base}/oauth2/authorize`,
      token_endpoint: `${base}/oauth2/token`,
      userinfo_endpoint: `${base}/oauth2/userInfo`,
      id_token_signing_alg_values_supported: ["RS256"],
    };
  }

  async getJwks(poolId: string, headers: Record<string, string>): Promise<JwkSet> {
    this.record("getJwks", poolId, headers);
    return {
      keys: [
        {
          kty: "RSA",
          kid: this.kid,
          use: "sig",
          alg: "RS256",
          n: this.jwkPublic.n ?? "",
          e: this.jwkPublic.e ?? "AQAB",
        },
      ],
    };
  }

  async verifyToken(
    token: string,
    expectedUse: string | undefined,
    headers: Record<string, string>,
  ): Promise<Record<string, unknown>> {
    this.record("verifyToken", expectedUse ?? "any", headers);
    const parts = (token ?? "").trim().split(".");
    if (parts.length !== 3) throw new NotAuthorizedException("Invalid Access Token");
    let hdr: Record<string, unknown>;
    let claims: Record<string, unknown>;
    try {
      const rawHdr: unknown = JSON.parse(Buffer.from(parts[0]!, "base64url").toString("utf8"));
      const rawClaims: unknown = JSON.parse(Buffer.from(parts[1]!, "base64url").toString("utf8"));
      if (
        !rawHdr ||
        typeof rawHdr !== "object" ||
        Array.isArray(rawHdr) ||
        !rawClaims ||
        typeof rawClaims !== "object" ||
        Array.isArray(rawClaims)
      ) {
        throw new NotAuthorizedException("Malformed JWT");
      }
      hdr = rawHdr as Record<string, unknown>;
      claims = rawClaims as Record<string, unknown>;
    } catch (err) {
      if (err instanceof NotAuthorizedException) throw err;
      throw new NotAuthorizedException("Malformed JWT");
    }
    if (hdr["alg"] !== "RS256") throw new NotAuthorizedException("Unsupported JWT alg");
    const verifier = createVerify("RSA-SHA256");
    verifier.update(`${parts[0]}.${parts[1]}`);
    verifier.end();
    const sigBuf = Buffer.from(parts[2]!, "base64url");
    if (!verifier.verify(this.publicKey, sigBuf)) {
      throw new NotAuthorizedException("Invalid JWT signature");
    }
    const now = Math.floor(Date.now() / 1000);
    const exp = typeof claims["exp"] === "number" ? claims["exp"] : 0;
    if (exp <= now) throw new NotAuthorizedException("Token expired");
    if (expectedUse && typeof claims["token_use"] === "string" && claims["token_use"] !== expectedUse) {
      throw new NotAuthorizedException("Unexpected token_use");
    }
    const sub = typeof claims["sub"] === "string" ? claims["sub"] : undefined;
    if (sub) {
      if (this.deletedUsers.has(sub)) {
        throw new NotAuthorizedException("User has been deleted");
      }
      const u = this.usersById.get(sub);
      if (u) {
        if (!u.rec.enabled) throw new NotAuthorizedException("User disabled");
        const revSeq = this.revokedSeqByUser.get(sub) ?? 0;
        const jti = typeof claims["jti"] === "string" ? claims["jti"] : undefined;
        const issuedSeq = jti ? this.issuedSeqByJti.get(jti) : undefined;
        if (revSeq > 0 && issuedSeq !== undefined) {
          if (issuedSeq <= revSeq) {
            throw new NotAuthorizedException("Access Token has been revoked");
          }
        } else {
          const iat = typeof claims["iat"] === "number" ? claims["iat"] : 0;
          if (iat < u.rec.validSince) throw new NotAuthorizedException("Access Token has been revoked");
        }
      }
    }
    return claims;
  }

  async putOverflowClaims(
    uid: string,
    fullClaims: Record<string, unknown>,
    headers: Record<string, string>,
  ): Promise<void> {
    this.record("putOverflowClaims", `${CLAIMS_OVERFLOW_COLLECTION}/${uid}`, headers);
    this.overflow.set(uid, deepCopyClaims(fullClaims));
  }

  async getOverflowClaims(
    uid: string,
    headers: Record<string, string>,
  ): Promise<Record<string, unknown> | undefined> {
    this.record("getOverflowClaims", `${CLAIMS_OVERFLOW_COLLECTION}/${uid}`, headers);
    const doc = this.overflow.get(uid);
    return doc ? deepCopyClaims(doc) : undefined;
  }
}
