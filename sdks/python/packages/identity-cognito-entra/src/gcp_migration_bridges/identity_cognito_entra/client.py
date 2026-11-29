"""Stage 2 CognitoIdpBridgeClient & EntraOidcBridgeClient backed by firebase-admin & Firestore."""

from __future__ import annotations

import copy
import uuid
from typing import Any

import firebase_admin
import firebase_admin.auth
import firebase_admin.credentials
import google.auth.credentials
from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.cloud import firestore

from .claims_overflow import (
    CLAIMS_OVERFLOW_COLLECTION,
    CLAIMS_OVERFLOW_MAX_BYTES,
    HARD_CLAIMS_CEILING_BYTES,
    enforce_claims_budget,
)
from .exceptions import (
    AccessDeniedException,
    IdentityBridgeError,
    InvalidParameterException,
    UnauthorizedException,
)
from .transport import IdentityTransport, InMemoryIdentityTransport


class _OfflineCredential(firebase_admin.credentials.Base):
    """Offline-safe Firebase credential returning AnonymousCredentials with zero ADC/network calls."""

    def get_credential(self) -> google.auth.credentials.Credentials:
        return google.auth.credentials.AnonymousCredentials()


def _make_offline_firebase_auth(project_id: str) -> tuple[firebase_admin.App, firebase_admin.auth.Client]:
    app = firebase_admin.initialize_app(
        _OfflineCredential(),
        options={"projectId": project_id},
        name=f"bridge-offline-{uuid.uuid4().hex}",
    )
    return app, firebase_admin.auth.Client(app)


def _make_offline_firestore(project_id: str) -> firestore.Client:
    return firestore.Client(
        project=project_id,
        credentials=google.auth.credentials.AnonymousCredentials(),
    )


class _IdentityBaseClient(BridgeClient[firebase_admin.auth.Client]):
    """Shared base providing `.native` -> `firebase_admin.auth.Client`, `.firestore`, OIDC & claims overflow."""

    def __init__(
        self,
        native_client: firebase_admin.auth.Client | None = None,
        *,
        project_id: str = "e2e-project",
        issuer_base: str = "http://127.0.0.1:8094",
        user_pool_id: str = "us-east-1_E2EPool01",
        auto_provision_dev: bool = False,
        allow_srp_challenge: bool = False,
        claims_overflow_max_bytes: int = CLAIMS_OVERFLOW_MAX_BYTES,
        transport: IdentityTransport | None = None,
        firestore_client: firestore.Client | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _owned_app: firebase_admin.App | None = None,
    ) -> None:
        if claims_overflow_max_bytes <= 0 or claims_overflow_max_bytes > HARD_CLAIMS_CEILING_BYTES:
            raise InvalidParameterException("claims_overflow_max_bytes must be in [1, 1000]")

        owned_app = _owned_app
        if native_client is None:
            owned_app, native_client = _make_offline_firebase_auth(project_id)

        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._issuer_base = issuer_base.rstrip("/")
        self._user_pool_id = user_pool_id
        self._auto_provision_dev = auto_provision_dev
        self._allow_srp_challenge = allow_srp_challenge
        self._claims_overflow_max_bytes = claims_overflow_max_bytes
        self._transport: IdentityTransport = (
            transport if transport is not None else InMemoryIdentityTransport(self._issuer_base)
        )
        self._firestore = (
            firestore_client if firestore_client is not None else _make_offline_firestore(project_id)
        )
        self._owned_app = owned_app

    @property
    def firestore(self) -> firestore.Client:
        return self._firestore

    def close(self) -> None:
        if self._owned_app is not None:
            try:
                firebase_admin.delete_app(self._owned_app)
            except ValueError:
                pass
            self._owned_app = None

    def _clone_with_actor(self, actor: AuditActor) -> Any:
        return type(self)(
            self._native,
            project_id=self._project_id,
            issuer_base=self._issuer_base,
            user_pool_id=self._user_pool_id,
            auto_provision_dev=self._auto_provision_dev,
            allow_srp_challenge=self._allow_srp_challenge,
            claims_overflow_max_bytes=self._claims_overflow_max_bytes,
            transport=self._transport,
            firestore_client=self._firestore,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _owned_app=None,
        )

    def _outgoing_headers(self, src_op: str) -> dict[str, str]:
        audit = self.build_audit_headers(src_op=src_op)
        headers: dict[str, str] = {
            "X-Bridge-Schema-Mode": self.schema_mode.value,
        }
        if audit.request_reason:
            headers["X-Goog-Request-Reason"] = audit.request_reason
        actor = self.effective_audit_actor()
        if actor is not None and actor.oidc_token:
            headers["Authorization"] = f"Bearer {actor.oidc_token}"
        return headers

    def get_openid_configuration(
        self, *, tenant: str | None = None, policy: str | None = None
    ) -> dict[str, Any]:
        return self._transport.get_openid_configuration(
            issuer_base=self._issuer_base,
            tenant=tenant,
            policy=policy,
            headers=self._outgoing_headers("oidc.GetOpenIdConfiguration"),
        )

    def get_jwks(self, *, pool_id: str | None = None) -> dict[str, Any]:
        return self._transport.get_jwks(
            pool_id=pool_id or self._user_pool_id,
            headers=self._outgoing_headers("oidc.GetJwks"),
        )

    def verify_bearer_token(self, token: str) -> dict[str, Any]:
        headers = self._outgoing_headers("entra.VerifyBearerToken")
        try:
            claims = self._transport.verify_token(token=token, expected_use=None, headers=headers)
        except IdentityBridgeError as exc:
            raise UnauthorizedException(exc.message) from exc
        uid = claims.get("sub") if isinstance(claims.get("sub"), str) else None
        return self.rehydrate_claims(claims, uid=uid)

    def get_user_info(self, access_token: str) -> dict[str, Any]:
        headers = self._outgoing_headers("oidc.GetUserInfo")
        try:
            claims = self._transport.verify_token(
                token=access_token, expected_use="access", headers=headers
            )
        except IdentityBridgeError as exc:
            raise UnauthorizedException("Invalid Bearer token") from exc
        uid = claims.get("sub") if isinstance(claims.get("sub"), str) else None
        return self.rehydrate_claims(claims, uid=uid)

    def before_sign_in(
        self,
        *,
        uid: str,
        custom_claims: dict[str, Any],
        tid: str | None = None,
    ) -> dict[str, Any]:
        candidate = copy.deepcopy(custom_claims or {})
        if tid and "tid" not in candidate:
            candidate["tid"] = tid
        trimmed, full_claims, overflow, claims_ref = enforce_claims_budget(
            uid, candidate, max_bytes=self._claims_overflow_max_bytes
        )
        if overflow:
            self._transport.put_overflow_claims(
                uid=claims_ref or uid,
                full_claims=full_claims,
                headers=self._outgoing_headers("blocking.BeforeSignIn"),
            )
        return {
            "sessionClaims": trimmed,
            "customClaims": copy.deepcopy(trimmed),
            "overflow": overflow,
        }

    def rehydrate_claims(
        self, claims: dict[str, Any], *, uid: str | None = None
    ) -> dict[str, Any]:
        out = copy.deepcopy(claims or {})
        if out.get("claims_overflow") is not True:
            return out
        ref = (
            (out.get("claims_ref") if isinstance(out.get("claims_ref"), str) else None)
            or uid
            or (out.get("sub") if isinstance(out.get("sub"), str) else None)
            or (out.get("oid") if isinstance(out.get("oid"), str) else None)
        )
        if not ref:
            return out

        stored = self._transport.get_overflow_claims(
            uid=ref, headers=self._outgoing_headers("claims.RehydrateClaims")
        )
        if stored is not None:
            merged = copy.deepcopy(stored)
            for k in (
                "sub",
                "email",
                "oid",
                "tid",
                "claims_overflow",
                "claims_ref",
                "iss",
                "aud",
                "iat",
                "exp",
                "token_use",
            ):
                if k in out:
                    merged[k] = out[k]
            out = merged

        if self.schema_mode == SchemaMode.STRICT_ENVELOPE:
            out["_bridgeMeta"] = {
                "schemaMode": self.schema_mode.value,
                "overflowStore": f"{CLAIMS_OVERFLOW_COLLECTION}/{ref}",
                "rehydrated": stored is not None,
            }
        return out


class CognitoIdpBridgeClient(_IdentityBaseClient):
    """Stage 2 boto3 cognito-idp wrapper exposing `.native` -> `firebase_admin.auth.Client`."""

    def initiate_auth(
        self,
        *,
        AuthFlow: str,
        ClientId: str,
        AuthParameters: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        flow = (AuthFlow or "").strip()
        if flow == "USER_SRP_AUTH" and not self._allow_srp_challenge:
            raise InvalidParameterException(
                "USER_SRP_AUTH cannot validate against Identity Platform SCRYPT hashes (LIM-T203-01); use USER_PASSWORD_AUTH."
            )
        params = AuthParameters or {}
        headers = self._outgoing_headers("cognito-idp.InitiateAuth")
        if flow in ("USER_PASSWORD_AUTH", "ADMIN_USER_PASSWORD_AUTH", "USER_SRP_AUTH"):
            tokens = self._transport.sign_in_with_password(
                username=params.get("USERNAME", ""),
                password=params.get("PASSWORD", ""),
                client_id=ClientId,
                headers=headers,
            )
        elif flow in ("REFRESH_TOKEN_AUTH", "REFRESH_TOKEN"):
            tokens = self._transport.refresh_token(
                refresh_token=params.get("REFRESH_TOKEN", ""),
                client_id=ClientId,
                headers=headers,
            )
        else:
            raise InvalidParameterException(f"Unsupported AuthFlow: {flow}")

        out: dict[str, Any] = {"ChallengeParameters": {}}
        if "ChallengeName" in tokens:
            out["ChallengeName"] = tokens["ChallengeName"]
            out["Session"] = tokens["Session"]
        else:
            out["AuthenticationResult"] = {
                "IdToken": tokens.get("IdToken"),
                "AccessToken": tokens.get("AccessToken"),
                "RefreshToken": tokens.get("RefreshToken"),
                "ExpiresIn": tokens.get("ExpiresIn", 3600),
                "TokenType": tokens.get("TokenType", "Bearer"),
            }
        if self.schema_mode == SchemaMode.STRICT_ENVELOPE:
            out["_bridgeMeta"] = {
                "gcpTarget": "identitytoolkit.googleapis.com/v1",
                "schemaMode": self.schema_mode.value,
            }
        return out

    def respond_to_auth_challenge(
        self,
        *,
        ChallengeName: str,
        Session: str,
        ChallengeResponses: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        tokens = self._transport.respond_to_auth_challenge(
            challenge_name=ChallengeName,
            session=Session,
            responses=ChallengeResponses or {},
            headers=self._outgoing_headers("cognito-idp.RespondToAuthChallenge"),
        )
        return {
            "AuthenticationResult": {
                "IdToken": tokens.get("IdToken"),
                "AccessToken": tokens.get("AccessToken"),
                "RefreshToken": tokens.get("RefreshToken"),
                "ExpiresIn": tokens.get("ExpiresIn", 3600),
                "TokenType": tokens.get("TokenType", "Bearer"),
            }
        }

    def sign_up(
        self,
        *,
        Username: str,
        Password: str,
        UserAttributes: list[dict[str, str]] | None = None,
        ClientId: str | None = None,
    ) -> dict[str, Any]:
        del ClientId
        uid, confirmed = self._transport.sign_up(
            username=Username,
            password=Password,
            attributes=UserAttributes or [],
            headers=self._outgoing_headers("cognito-idp.SignUp"),
        )
        return {"UserConfirmed": confirmed, "UserSub": uid}

    def confirm_sign_up(
        self, *, Username: str, ConfirmationCode: str, ClientId: str | None = None
    ) -> dict[str, Any]:
        del ClientId
        self._transport.confirm_sign_up(
            username=Username,
            code=ConfirmationCode,
            headers=self._outgoing_headers("cognito-idp.ConfirmSignUp"),
        )
        return {}

    def forgot_password(self, *, Username: str, ClientId: str | None = None) -> dict[str, Any]:
        del ClientId
        dest = self._transport.forgot_password(
            username=Username,
            headers=self._outgoing_headers("cognito-idp.ForgotPassword"),
        )
        return {
            "CodeDeliveryDetails": {
                "AttributeName": "email",
                "DeliveryMedium": "EMAIL",
                "Destination": dest,
            }
        }

    def confirm_forgot_password(
        self,
        *,
        Username: str,
        ConfirmationCode: str,
        Password: str,
        ClientId: str | None = None,
    ) -> dict[str, Any]:
        del ClientId
        self._transport.confirm_forgot_password(
            username=Username,
            code=ConfirmationCode,
            new_password=Password,
            headers=self._outgoing_headers("cognito-idp.ConfirmForgotPassword"),
        )
        return {}

    def get_user(self, *, AccessToken: str) -> dict[str, Any]:
        headers = self._outgoing_headers("cognito-idp.GetUser")
        claims = self._transport.verify_token(
            token=AccessToken, expected_use="access", headers=headers
        )
        identifier = str(claims.get("sub") or claims.get("email") or "")
        rec = self._transport.lookup_user(identifier=identifier, headers=headers)
        rehydrated = self.rehydrate_claims(claims, uid=str(rec["localId"]))
        return {
            "Username": rec["username"],
            "UserAttributes": [
                {"Name": "sub", "Value": str(rec["localId"])},
                {"Name": "email", "Value": str(rec["email"])},
                {"Name": "email_verified", "Value": str(bool(rec.get("emailVerified", True))).lower()},
                *rec.get("attributes", []),
            ],
            "Claims": rehydrated,
        }

    def update_user_attributes(
        self, *, AccessToken: str, UserAttributes: list[dict[str, str]]
    ) -> dict[str, Any]:
        headers = self._outgoing_headers("cognito-idp.UpdateUserAttributes")
        claims = self._transport.verify_token(
            token=AccessToken, expected_use="access", headers=headers
        )
        self._transport.update_user_attributes(
            uid=str(claims.get("sub") or ""),
            attributes=UserAttributes,
            headers=headers,
        )
        return {}

    def global_sign_out(self, *, AccessToken: str) -> dict[str, Any]:
        headers = self._outgoing_headers("cognito-idp.GlobalSignOut")
        claims = self._transport.verify_token(
            token=AccessToken, expected_use="access", headers=headers
        )
        self._transport.revoke_refresh_tokens(
            uid=str(claims.get("sub") or ""), headers=headers
        )
        return {}

    def admin_get_user(self, *, Username: str, UserPoolId: str | None = None) -> dict[str, Any]:
        del UserPoolId
        rec = self._transport.lookup_user(
            identifier=Username, headers=self._outgoing_headers("cognito-idp.AdminGetUser")
        )
        return {
            "Username": rec["username"],
            "UserStatus": rec["userStatus"],
            "Enabled": rec["enabled"],
            "UserAttributes": [
                {"Name": "sub", "Value": str(rec["localId"])},
                {"Name": "email", "Value": str(rec["email"])},
                {"Name": "email_verified", "Value": str(bool(rec.get("emailVerified", True))).lower()},
            ],
            "Groups": rec.get("groups", []),
        }

    def admin_create_user(
        self,
        *,
        Username: str,
        TemporaryPassword: str | None = None,
        UserAttributes: list[dict[str, str]] | None = None,
        UserPoolId: str | None = None,
    ) -> dict[str, Any]:
        del UserPoolId
        rec = self._transport.admin_create_user(
            username=Username,
            temp_password=TemporaryPassword,
            attributes=UserAttributes or [],
            headers=self._outgoing_headers("cognito-idp.AdminCreateUser"),
        )
        return {
            "User": {
                "Username": rec["username"],
                "UserStatus": rec["userStatus"],
                "Enabled": rec["enabled"],
                "Attributes": [
                    {"Name": "sub", "Value": str(rec["localId"])},
                    {"Name": "email", "Value": str(rec["email"])},
                ],
            }
        }

    def admin_set_user_password(
        self,
        *,
        Username: str,
        Password: str,
        Permanent: bool = True,
        UserPoolId: str | None = None,
    ) -> dict[str, Any]:
        del UserPoolId
        self._transport.admin_set_user_password(
            username=Username,
            password=Password,
            permanent=Permanent,
            headers=self._outgoing_headers("cognito-idp.AdminSetUserPassword"),
        )
        return {}

    def admin_disable_user(self, *, Username: str, UserPoolId: str | None = None) -> dict[str, Any]:
        del UserPoolId
        self._transport.admin_set_user_enabled(
            username=Username,
            enabled=False,
            headers=self._outgoing_headers("cognito-idp.AdminDisableUser"),
        )
        return {}

    def admin_enable_user(self, *, Username: str, UserPoolId: str | None = None) -> dict[str, Any]:
        del UserPoolId
        self._transport.admin_set_user_enabled(
            username=Username,
            enabled=True,
            headers=self._outgoing_headers("cognito-idp.AdminEnableUser"),
        )
        return {}

    def admin_delete_user(self, *, Username: str, UserPoolId: str | None = None) -> dict[str, Any]:
        del UserPoolId
        self._transport.admin_delete_user(
            username=Username,
            headers=self._outgoing_headers("cognito-idp.AdminDeleteUser"),
        )
        return {}

    def list_users(
        self, *, Filter: str = "", Limit: int = 0, UserPoolId: str | None = None
    ) -> dict[str, Any]:
        del UserPoolId
        recs = self._transport.list_users(
            filter_str=Filter,
            limit=Limit,
            headers=self._outgoing_headers("cognito-idp.ListUsers"),
        )
        return {
            "Users": [
                {
                    "Username": r["username"],
                    "UserStatus": r["userStatus"],
                    "Enabled": r["enabled"],
                    "Attributes": [
                        {"Name": "sub", "Value": str(r["localId"])},
                        {"Name": "email", "Value": str(r["email"])},
                    ],
                }
                for r in recs
            ]
        }

    def admin_add_user_to_group(
        self, *, Username: str, GroupName: str, UserPoolId: str | None = None
    ) -> dict[str, Any]:
        del UserPoolId
        headers = self._outgoing_headers("cognito-idp.AdminAddUserToGroup")
        self._transport.admin_add_user_to_group(
            username=Username, group_name=GroupName, headers=headers
        )
        rec = self._transport.lookup_user(identifier=Username, headers=headers)
        claims = copy.deepcopy(rec.get("customAttributes") or {})
        claims.update(
            {
                "sub": rec["localId"],
                "oid": rec["localId"],
                "cognito:username": rec["username"],
                "cognito:groups": list(rec.get("groups", [])),
            }
        )
        _, full_claims, overflow, _ = enforce_claims_budget(
            str(rec["localId"]),
            claims,
            max_bytes=self._claims_overflow_max_bytes,
        )
        if overflow:
            self._transport.put_overflow_claims(
                uid=str(rec["localId"]), full_claims=full_claims, headers=headers
            )
        return {}

    def admin_remove_user_from_group(
        self, *, Username: str, GroupName: str, UserPoolId: str | None = None
    ) -> dict[str, Any]:
        del UserPoolId
        self._transport.admin_remove_user_from_group(
            username=Username,
            group_name=GroupName,
            headers=self._outgoing_headers("cognito-idp.AdminRemoveUserFromGroup"),
        )
        return {}

    def list_users_in_group(
        self, *, GroupName: str, UserPoolId: str | None = None
    ) -> dict[str, Any]:
        del UserPoolId
        recs = self._transport.list_users_in_group(
            group_name=GroupName,
            headers=self._outgoing_headers("cognito-idp.ListUsersInGroup"),
        )
        return {
            "Users": [
                {
                    "Username": r["username"],
                    "UserStatus": r["userStatus"],
                    "Enabled": r["enabled"],
                    "Attributes": [
                        {"Name": "sub", "Value": str(r["localId"])},
                        {"Name": "email", "Value": str(r["email"])},
                    ],
                }
                for r in recs
            ]
        }

    def describe_user_pool(self, *, UserPoolId: str) -> dict[str, Any]:
        pool = self._transport.describe_user_pool(
            pool_id=UserPoolId,
            headers=self._outgoing_headers("cognito-idp.DescribeUserPool"),
        )
        return {"UserPool": pool}

    def create_user_pool(self, *, PoolName: str) -> dict[str, Any]:
        if not self._auto_provision_dev:
            raise AccessDeniedException()
        pool = self._transport.create_user_pool(
            pool_name=PoolName,
            headers=self._outgoing_headers("cognito-idp.CreateUserPool"),
        )
        return {"UserPool": pool}


class EntraOidcBridgeClient(_IdentityBaseClient):
    """Stage 2 Microsoft Entra External ID / B2C companion client sharing `.native` & claims overflow."""
