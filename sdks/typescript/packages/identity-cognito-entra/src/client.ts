import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
} from "@gcp-migration-bridges/core";
import { Firestore } from "@google-cloud/firestore";
import { type App, deleteApp, initializeApp } from "firebase-admin/app";
import { type Auth, getAuth } from "firebase-admin/auth";
import {
  CLAIMS_OVERFLOW_COLLECTION,
  CLAIMS_OVERFLOW_MAX_BYTES,
  deepCopyClaims,
  enforceClaimsBudget,
} from "./claimsOverflow.js";
import {
  AccessDeniedException,
  IdentityBridgeError,
  InvalidParameterException,
  UnauthorizedException,
} from "./errors.js";
import {
  type AuthTokens,
  type IdentityTransport,
  InMemoryIdentityTransport,
  type JwkSet,
  type OpenIdConfiguration,
  type UserAttribute,
} from "./transport.js";

export interface IdentityBridgeClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly issuerBase?: string;
  readonly userPoolId?: string;
  readonly autoProvisionDev?: boolean;
  readonly allowSrpChallenge?: boolean;
  readonly claimsOverflowMaxBytes?: number;
  readonly transport?: IdentityTransport;
  readonly firestore?: Firestore;
}

function createOfflineFirebaseAuth(projectId: string): { app: App; auth: Auth } {
  const app = initializeApp(
    {
      projectId,
      credential: {
        getAccessToken: async () => ({ access_token: "offline", expires_in: 3600 }),
      },
    },
    `bridge-offline-${randomUUID()}`,
  );
  return { app, auth: getAuth(app) };
}

class IdentityBaseClient extends BridgeClient<Auth> {
  readonly projectId: string;
  readonly issuerBase: string;
  readonly userPoolId: string;
  readonly autoProvisionDev: boolean;
  readonly allowSrpChallenge: boolean;
  readonly claimsOverflowMaxBytes: number;
  readonly firestore: Firestore;
  protected readonly transport: IdentityTransport;
  private readonly ownedApp?: App;
  private readonly ownedFirestore: boolean;

  protected constructor(
    nativeAuth: Auth | undefined,
    options: IdentityBridgeClientOptions = {},
  ) {
    let appToOwn: App | undefined;
    let authToUse = nativeAuth;
    if (!authToUse) {
      const created = createOfflineFirebaseAuth(options.projectId ?? "e2e-project");
      authToUse = created.auth;
      appToOwn = created.app;
    }
    super(authToUse, options);

    const maxBytes = options.claimsOverflowMaxBytes ?? CLAIMS_OVERFLOW_MAX_BYTES;
    if (!Number.isInteger(maxBytes) || maxBytes <= 0 || maxBytes > 1000) {
      throw new InvalidParameterException("claimsOverflowMaxBytes must be in [1, 1000]");
    }
    this.projectId = options.projectId ?? "e2e-project";
    this.issuerBase = options.issuerBase ?? "http://127.0.0.1:8094";
    this.userPoolId = options.userPoolId ?? "us-east-1_E2EPool01";
    this.autoProvisionDev = options.autoProvisionDev ?? false;
    this.allowSrpChallenge = options.allowSrpChallenge ?? false;
    this.claimsOverflowMaxBytes = maxBytes;
    this.transport = options.transport ?? new InMemoryIdentityTransport(this.issuerBase);
    this.ownedApp = appToOwn;

    if (options.firestore) {
      this.firestore = options.firestore;
      this.ownedFirestore = false;
    } else {
      this.firestore = new Firestore({ projectId: this.projectId, ignoreUndefinedProperties: true });
      this.ownedFirestore = true;
    }
  }

  protected outgoingHeaders(srcOp: string): Record<string, string> {
    const audit = this.buildAuditHeaders({ srcOp });
    const headers: Record<string, string> = {
      "X-Bridge-Schema-Mode": this.schemaMode,
    };
    if (audit.requestReason) {
      headers["X-Goog-Request-Reason"] = audit.requestReason;
    }
    const actor = this.effectiveAuditActor();
    if (actor?.oidcToken) {
      headers["Authorization"] = `Bearer ${actor.oidcToken}`;
    }
    return headers;
  }

  async close(): Promise<void> {
    if (this.ownedApp) {
      await deleteApp(this.ownedApp);
    }
    if (this.ownedFirestore) {
      await this.firestore.terminate();
    }
  }

  async getOpenIdConfiguration(tenant?: string, policy?: string): Promise<OpenIdConfiguration> {
    return this.transport.getOpenIdConfiguration(
      this.issuerBase,
      tenant,
      policy,
      this.outgoingHeaders("oidc.GetOpenIdConfiguration"),
    );
  }

  async getJwks(poolId = this.userPoolId): Promise<JwkSet> {
    return this.transport.getJwks(poolId, this.outgoingHeaders("oidc.GetJwks"));
  }

  async verifyBearerToken(token: string): Promise<Record<string, unknown>> {
    const headers = this.outgoingHeaders("entra.VerifyBearerToken");
    let claims: Record<string, unknown>;
    try {
      claims = await this.transport.verifyToken(token, undefined, headers);
    } catch (err) {
      if (err instanceof IdentityBridgeError) {
        throw new UnauthorizedException(err.message);
      }
      throw err;
    }
    const uid = typeof claims["sub"] === "string" ? claims["sub"] : undefined;
    return this.rehydrateClaims(claims, uid);
  }

  async getUserInfo(accessToken: string): Promise<Record<string, unknown>> {
    const headers = this.outgoingHeaders("oidc.GetUserInfo");
    let claims: Record<string, unknown>;
    try {
      claims = await this.transport.verifyToken(accessToken, "access", headers);
    } catch (err) {
      if (err instanceof IdentityBridgeError) {
        throw new UnauthorizedException("Invalid Bearer token");
      }
      throw err;
    }
    const uid = typeof claims["sub"] === "string" ? claims["sub"] : undefined;
    return this.rehydrateClaims(claims, uid);
  }

  async beforeSignIn(
    uid: string,
    customClaims: Record<string, unknown>,
    tid?: string,
  ): Promise<{ sessionClaims: Record<string, unknown>; customClaims: Record<string, unknown>; overflow: boolean }> {
    const candidate = deepCopyClaims(customClaims ?? {});
    if (tid && candidate["tid"] === undefined) {
      candidate["tid"] = tid;
    }
    const { trimmedClaims, fullClaims, overflow, claimsRef } = enforceClaimsBudget(
      uid,
      candidate,
      this.claimsOverflowMaxBytes,
    );
    if (overflow) {
      await this.transport.putOverflowClaims(
        claimsRef ?? uid,
        fullClaims,
        this.outgoingHeaders("blocking.BeforeSignIn"),
      );
    }
    return {
      sessionClaims: trimmedClaims,
      customClaims: deepCopyClaims(trimmedClaims),
      overflow,
    };
  }

  async rehydrateClaims(
    claims: Record<string, unknown>,
    uid?: string,
  ): Promise<Record<string, unknown>> {
    let out = deepCopyClaims(claims ?? {});
    if (out["claims_overflow"] !== true) {
      return out;
    }
    const ref =
      (typeof out["claims_ref"] === "string" ? out["claims_ref"] : undefined) ||
      uid ||
      (typeof out["sub"] === "string" ? out["sub"] : undefined) ||
      (typeof out["oid"] === "string" ? out["oid"] : undefined);
    if (!ref) return out;

    const stored = await this.transport.getOverflowClaims(ref, this.outgoingHeaders("claims.RehydrateClaims"));
    if (stored) {
      const merged = deepCopyClaims(stored);
      for (const k of ["sub", "email", "oid", "tid", "claims_overflow", "claims_ref", "iss", "aud", "iat", "exp", "token_use"]) {
        if (out[k] !== undefined) merged[k] = out[k];
      }
      out = merged;
    }
    if (this.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      out["_bridgeMeta"] = {
        schemaMode: this.schemaMode,
        overflowStore: `${CLAIMS_OVERFLOW_COLLECTION}/${ref}`,
        rehydrated: Boolean(stored),
      };
    }
    return out;
  }
}

export class CognitoIdentityProviderBridgeClient extends IdentityBaseClient {
  constructor(nativeClient?: Auth, options: IdentityBridgeClientOptions = {}) {
    super(nativeClient, options);
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new CognitoIdentityProviderBridgeClient(this.native, {
      projectId: this.projectId,
      issuerBase: this.issuerBase,
      userPoolId: this.userPoolId,
      autoProvisionDev: this.autoProvisionDev,
      allowSrpChallenge: this.allowSrpChallenge,
      claimsOverflowMaxBytes: this.claimsOverflowMaxBytes,
      transport: this.transport,
      firestore: this.firestore,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  async initiateAuth(input: {
    AuthFlow: string;
    ClientId: string;
    AuthParameters?: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    const flow = (input.AuthFlow ?? "").trim();
    if (flow === "USER_SRP_AUTH" && !this.allowSrpChallenge) {
      throw new InvalidParameterException(
        "USER_SRP_AUTH cannot validate against Identity Platform SCRYPT hashes (LIM-T203-01); use USER_PASSWORD_AUTH.",
      );
    }
    const params = input.AuthParameters ?? {};
    const headers = this.outgoingHeaders("cognito-idp.InitiateAuth");
    let tokens: AuthTokens;
    if (flow === "USER_PASSWORD_AUTH" || flow === "ADMIN_USER_PASSWORD_AUTH" || flow === "USER_SRP_AUTH") {
      tokens = await this.transport.signInWithPassword(
        params["USERNAME"] ?? "",
        params["PASSWORD"] ?? "",
        input.ClientId,
        headers,
      );
    } else if (flow === "REFRESH_TOKEN_AUTH" || flow === "REFRESH_TOKEN") {
      tokens = await this.transport.refreshToken(params["REFRESH_TOKEN"] ?? "", input.ClientId, headers);
    } else {
      throw new InvalidParameterException(`Unsupported AuthFlow: ${flow}`);
    }

    const out: Record<string, unknown> = { ChallengeParameters: {} };
    if (tokens.ChallengeName) {
      out["ChallengeName"] = tokens.ChallengeName;
      out["Session"] = tokens.Session;
    } else {
      out["AuthenticationResult"] = {
        IdToken: tokens.IdToken,
        AccessToken: tokens.AccessToken,
        RefreshToken: tokens.RefreshToken,
        ExpiresIn: tokens.ExpiresIn ?? 3600,
        TokenType: tokens.TokenType ?? "Bearer",
      };
    }
    if (this.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      out["_bridgeMeta"] = {
        gcpTarget: "identitytoolkit.googleapis.com/v1",
        schemaMode: this.schemaMode,
      };
    }
    return out;
  }

  async respondToAuthChallenge(input: {
    ChallengeName: string;
    Session: string;
    ChallengeResponses?: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    const tokens = await this.transport.respondToAuthChallenge(
      input.ChallengeName,
      input.Session,
      input.ChallengeResponses ?? {},
      this.outgoingHeaders("cognito-idp.RespondToAuthChallenge"),
    );
    return {
      AuthenticationResult: {
        IdToken: tokens.IdToken,
        AccessToken: tokens.AccessToken,
        RefreshToken: tokens.RefreshToken,
        ExpiresIn: tokens.ExpiresIn ?? 3600,
        TokenType: tokens.TokenType ?? "Bearer",
      },
    };
  }

  async signUp(input: {
    Username: string;
    Password: string;
    UserAttributes?: UserAttribute[];
  }): Promise<{ UserConfirmed: boolean; UserSub: string }> {
    const res = await this.transport.signUp(
      input.Username,
      input.Password,
      input.UserAttributes ?? [],
      this.outgoingHeaders("cognito-idp.SignUp"),
    );
    return { UserConfirmed: res.confirmed, UserSub: res.localId };
  }

  async confirmSignUp(input: { Username: string; ConfirmationCode: string }): Promise<Record<string, never>> {
    await this.transport.confirmSignUp(
      input.Username,
      input.ConfirmationCode,
      this.outgoingHeaders("cognito-idp.ConfirmSignUp"),
    );
    return {};
  }

  async forgotPassword(input: { Username: string }): Promise<Record<string, unknown>> {
    const dest = await this.transport.forgotPassword(
      input.Username,
      this.outgoingHeaders("cognito-idp.ForgotPassword"),
    );
    return {
      CodeDeliveryDetails: {
        AttributeName: "email",
        DeliveryMedium: "EMAIL",
        Destination: dest,
      },
    };
  }

  async confirmForgotPassword(input: {
    Username: string;
    ConfirmationCode: string;
    Password: string;
  }): Promise<Record<string, never>> {
    await this.transport.confirmForgotPassword(
      input.Username,
      input.ConfirmationCode,
      input.Password,
      this.outgoingHeaders("cognito-idp.ConfirmForgotPassword"),
    );
    return {};
  }

  async getUser(input: { AccessToken: string }): Promise<Record<string, unknown>> {
    const headers = this.outgoingHeaders("cognito-idp.GetUser");
    const claims = await this.transport.verifyToken(input.AccessToken, "access", headers);
    const id = String(claims["sub"] ?? claims["email"] ?? "");
    const rec = await this.transport.lookupUser(id, headers);
    const rehydrated = await this.rehydrateClaims(claims, rec.localId);
    return {
      Username: rec.username,
      UserAttributes: [
        { Name: "sub", Value: rec.localId },
        { Name: "email", Value: rec.email },
        { Name: "email_verified", Value: String(rec.emailVerified) },
        ...rec.attributes,
      ],
      Claims: rehydrated,
    };
  }

  async updateUserAttributes(input: { AccessToken: string; UserAttributes: UserAttribute[] }): Promise<Record<string, never>> {
    const headers = this.outgoingHeaders("cognito-idp.UpdateUserAttributes");
    const claims = await this.transport.verifyToken(input.AccessToken, "access", headers);
    await this.transport.updateUserAttributes(String(claims["sub"] ?? ""), input.UserAttributes, headers);
    return {};
  }

  async globalSignOut(input: { AccessToken: string }): Promise<Record<string, never>> {
    const headers = this.outgoingHeaders("cognito-idp.GlobalSignOut");
    const claims = await this.transport.verifyToken(input.AccessToken, "access", headers);
    await this.transport.revokeRefreshTokens(String(claims["sub"] ?? ""), headers);
    return {};
  }

  async adminGetUser(input: { UserPoolId?: string; Username: string }): Promise<Record<string, unknown>> {
    const rec = await this.transport.lookupUser(input.Username, this.outgoingHeaders("cognito-idp.AdminGetUser"));
    return {
      Username: rec.username,
      UserStatus: rec.userStatus,
      Enabled: rec.enabled,
      UserAttributes: [
        { Name: "sub", Value: rec.localId },
        { Name: "email", Value: rec.email },
        { Name: "email_verified", Value: String(rec.emailVerified) },
      ],
      Groups: rec.groups,
    };
  }

  async adminCreateUser(input: {
    UserPoolId?: string;
    Username: string;
    TemporaryPassword?: string;
    UserAttributes?: UserAttribute[];
  }): Promise<Record<string, unknown>> {
    const rec = await this.transport.adminCreateUser(
      input.Username,
      input.TemporaryPassword,
      input.UserAttributes ?? [],
      this.outgoingHeaders("cognito-idp.AdminCreateUser"),
    );
    return {
      User: {
        Username: rec.username,
        UserStatus: rec.userStatus,
        Enabled: rec.enabled,
        Attributes: [
          { Name: "sub", Value: rec.localId },
          { Name: "email", Value: rec.email },
        ],
      },
    };
  }

  async adminSetUserPassword(input: {
    UserPoolId?: string;
    Username: string;
    Password: string;
    Permanent?: boolean;
  }): Promise<Record<string, never>> {
    await this.transport.adminSetUserPassword(
      input.Username,
      input.Password,
      input.Permanent ?? true,
      this.outgoingHeaders("cognito-idp.AdminSetUserPassword"),
    );
    return {};
  }

  async adminDisableUser(input: { UserPoolId?: string; Username: string }): Promise<Record<string, never>> {
    await this.transport.adminSetUserEnabled(input.Username, false, this.outgoingHeaders("cognito-idp.AdminDisableUser"));
    return {};
  }

  async adminEnableUser(input: { UserPoolId?: string; Username: string }): Promise<Record<string, never>> {
    await this.transport.adminSetUserEnabled(input.Username, true, this.outgoingHeaders("cognito-idp.AdminEnableUser"));
    return {};
  }

  async adminDeleteUser(input: { UserPoolId?: string; Username: string }): Promise<Record<string, never>> {
    await this.transport.adminDeleteUser(input.Username, this.outgoingHeaders("cognito-idp.AdminDeleteUser"));
    return {};
  }

  async listUsers(input: { UserPoolId?: string; Filter?: string; Limit?: number } = {}): Promise<Record<string, unknown>> {
    const recs = await this.transport.listUsers(
      input.Filter ?? "",
      input.Limit ?? 0,
      this.outgoingHeaders("cognito-idp.ListUsers"),
    );
    return {
      Users: recs.map((r) => ({
        Username: r.username,
        UserStatus: r.userStatus,
        Enabled: r.enabled,
        Attributes: [
          { Name: "sub", Value: r.localId },
          { Name: "email", Value: r.email },
        ],
      })),
    };
  }

  async adminAddUserToGroup(input: { UserPoolId?: string; Username: string; GroupName: string }): Promise<Record<string, never>> {
    const headers = this.outgoingHeaders("cognito-idp.AdminAddUserToGroup");
    await this.transport.adminAddUserToGroup(input.Username, input.GroupName, headers);
    const rec = await this.transport.lookupUser(input.Username, headers);
    const claims: Record<string, unknown> = {
      ...deepCopyClaims(rec.customAttributes ?? {}),
      sub: rec.localId,
      oid: rec.localId,
      "cognito:username": rec.username,
      "cognito:groups": rec.groups,
    };
    const { fullClaims, overflow } = enforceClaimsBudget(
      rec.localId,
      claims,
      this.claimsOverflowMaxBytes,
    );
    if (overflow) {
      await this.transport.putOverflowClaims(rec.localId, fullClaims, headers);
    }
    return {};
  }

  async adminRemoveUserFromGroup(input: { UserPoolId?: string; Username: string; GroupName: string }): Promise<Record<string, never>> {
    await this.transport.adminRemoveUserFromGroup(
      input.Username,
      input.GroupName,
      this.outgoingHeaders("cognito-idp.AdminRemoveUserFromGroup"),
    );
    return {};
  }

  async listUsersInGroup(input: { UserPoolId?: string; GroupName: string }): Promise<Record<string, unknown>> {
    const recs = await this.transport.listUsersInGroup(
      input.GroupName,
      this.outgoingHeaders("cognito-idp.ListUsersInGroup"),
    );
    return {
      Users: recs.map((r) => ({
        Username: r.username,
        UserStatus: r.userStatus,
        Enabled: r.enabled,
        Attributes: [
          { Name: "sub", Value: r.localId },
          { Name: "email", Value: r.email },
        ],
      })),
    };
  }

  async describeUserPool(input: { UserPoolId: string }): Promise<{ UserPool: Record<string, unknown> }> {
    const pool = await this.transport.describeUserPool(
      input.UserPoolId,
      this.outgoingHeaders("cognito-idp.DescribeUserPool"),
    );
    return { UserPool: pool };
  }

  async createUserPool(input: { PoolName: string }): Promise<{ UserPool: Record<string, unknown> }> {
    if (!this.autoProvisionDev) {
      throw new AccessDeniedException();
    }
    const pool = await this.transport.createUserPool(
      input.PoolName,
      this.outgoingHeaders("cognito-idp.CreateUserPool"),
    );
    return { UserPool: pool };
  }
}

export class EntraOidcBridgeClient extends IdentityBaseClient {
  constructor(nativeClient?: Auth, options: IdentityBridgeClientOptions = {}) {
    super(nativeClient, options);
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EntraOidcBridgeClient(this.native, {
      projectId: this.projectId,
      issuerBase: this.issuerBase,
      userPoolId: this.userPoolId,
      autoProvisionDev: this.autoProvisionDev,
      allowSrpChallenge: this.allowSrpChallenge,
      claimsOverflowMaxBytes: this.claimsOverflowMaxBytes,
      transport: this.transport,
      firestore: this.firestore,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }
}
