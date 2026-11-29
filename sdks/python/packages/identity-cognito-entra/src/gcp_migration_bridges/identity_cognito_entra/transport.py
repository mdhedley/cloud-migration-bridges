"""Pluggable IdentityTransport protocol and deterministic InMemoryIdentityTransport."""

from __future__ import annotations

import base64
import copy
import json
import threading
import time
import uuid
from typing import Any, Protocol

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from .claims_overflow import (
    CLAIMS_OVERFLOW_COLLECTION,
    CLAIMS_OVERFLOW_MAX_BYTES,
    enforce_claims_budget,
)
from .exceptions import (
    CodeMismatchException,
    InvalidParameterException,
    NotAuthorizedException,
    UsernameExistsException,
    UserNotFoundException,
)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(tok: str) -> bytes:
    padded = tok + "=" * (-len(tok) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii"))


def _int_to_b64url(val: int) -> str:
    byte_len = max(1, (val.bit_length() + 7) // 8)
    return _b64url_encode(val.to_bytes(byte_len, "big"))


class IdentityTransport(Protocol):
    def sign_up(
        self,
        *,
        username: str,
        password: str,
        attributes: list[dict[str, str]],
        headers: dict[str, str],
    ) -> tuple[str, bool]: ...

    def confirm_sign_up(self, *, username: str, code: str, headers: dict[str, str]) -> None: ...

    def sign_in_with_password(
        self, *, username: str, password: str, client_id: str, headers: dict[str, str]
    ) -> dict[str, Any]: ...

    def refresh_token(
        self, *, refresh_token: str, client_id: str, headers: dict[str, str]
    ) -> dict[str, Any]: ...

    def respond_to_auth_challenge(
        self,
        *,
        challenge_name: str,
        session: str,
        responses: dict[str, str],
        headers: dict[str, str],
    ) -> dict[str, Any]: ...

    def forgot_password(self, *, username: str, headers: dict[str, str]) -> str: ...

    def confirm_forgot_password(
        self, *, username: str, code: str, new_password: str, headers: dict[str, str]
    ) -> None: ...

    def lookup_user(self, *, identifier: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def update_user_attributes(
        self, *, uid: str, attributes: list[dict[str, str]], headers: dict[str, str]
    ) -> None: ...

    def revoke_refresh_tokens(self, *, uid: str, headers: dict[str, str]) -> None: ...

    def admin_create_user(
        self,
        *,
        username: str,
        temp_password: str | None,
        attributes: list[dict[str, str]],
        headers: dict[str, str],
    ) -> dict[str, Any]: ...

    def admin_set_user_password(
        self, *, username: str, password: str, permanent: bool, headers: dict[str, str]
    ) -> None: ...

    def admin_set_user_enabled(
        self, *, username: str, enabled: bool, headers: dict[str, str]
    ) -> None: ...

    def admin_delete_user(self, *, username: str, headers: dict[str, str]) -> None: ...

    def list_users(
        self, *, filter_str: str, limit: int, headers: dict[str, str]
    ) -> list[dict[str, Any]]: ...

    def admin_add_user_to_group(
        self, *, username: str, group_name: str, headers: dict[str, str]
    ) -> None: ...

    def admin_remove_user_from_group(
        self, *, username: str, group_name: str, headers: dict[str, str]
    ) -> None: ...

    def list_users_in_group(
        self, *, group_name: str, headers: dict[str, str]
    ) -> list[dict[str, Any]]: ...

    def describe_user_pool(self, *, pool_id: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def create_user_pool(self, *, pool_name: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def get_openid_configuration(
        self,
        *,
        issuer_base: str,
        tenant: str | None,
        policy: str | None,
        headers: dict[str, str],
    ) -> dict[str, Any]: ...

    def get_jwks(self, *, pool_id: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def verify_token(
        self, *, token: str, expected_use: str | None, headers: dict[str, str]
    ) -> dict[str, Any]: ...

    def put_overflow_claims(
        self, *, uid: str, full_claims: dict[str, Any], headers: dict[str, str]
    ) -> None: ...

    def get_overflow_claims(
        self, *, uid: str, headers: dict[str, str]
    ) -> dict[str, Any] | None: ...


class InMemoryIdentityTransport:
    """Thread-safe RSA-2048 JWT + Cognito/Entra + _bridge_idp_claims in-memory transport."""

    def __init__(self, issuer_base: str = "http://127.0.0.1:8094") -> None:
        self._lock = threading.Lock()
        self._issuer_base = issuer_base.rstrip("/")
        self._private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self._public_key = self._private_key.public_key()
        self._kid = "bridge-key-1"
        self.calls: list[dict[str, Any]] = []
        self.next_error: Exception | None = None
        self._users_by_id: dict[str, dict[str, Any]] = {}
        self._passwords: dict[str, str] = {}
        self._id_by_email: dict[str, str] = {}
        self._deleted_users: set[str] = set()
        self._confirm_codes: dict[str, str] = {}
        self._reset_codes: dict[str, str] = {}
        self._refresh_tokens: dict[str, str] = {}
        self._mfa_sessions: dict[str, str] = {}
        self._groups: dict[str, set[str]] = {}
        self._pools: dict[str, dict[str, Any]] = {}
        self._overflow: dict[str, dict[str, Any]] = {}
        self._token_seq = 0
        self._issued_seq_by_jti: dict[str, int] = {}
        self._owner_by_jti: dict[str, str] = {}
        self._revoked_seq_by_user: dict[str, int] = {}

    def _next_seq_locked(self) -> int:
        self._token_seq += 1
        return self._token_seq

    def seed_user(
        self,
        uid: str,
        email: str,
        password: str,
        *,
        confirmed: bool = True,
        groups: list[str] | None = None,
        mfa_enabled: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            local_id = uid or str(uuid.uuid4())
            grp_list = list(groups or [])
            rec: dict[str, Any] = {
                "localId": local_id,
                "email": email,
                "username": email,
                "userStatus": "CONFIRMED" if confirmed else "UNCONFIRMED",
                "enabled": True,
                "emailVerified": confirmed,
                "validSince": int(time.time()) - 1,
                "attributes": [],
                "customAttributes": {"cognito:groups": list(grp_list)} if grp_list else {},
                "groups": grp_list,
                "mfaEnabled": bool(mfa_enabled),
            }
            self._deleted_users.discard(local_id)
            self._users_by_id[local_id] = rec
            self._passwords[local_id] = password
            self._id_by_email[email.lower()] = local_id
            for g in grp_list:
                self._groups.setdefault(g, set()).add(local_id)
            return copy.deepcopy(rec)

    def set_custom_attributes(self, uid: str, custom_attributes: dict[str, Any]) -> None:
        with self._lock:
            u = self._users_by_id.get(uid)
            if u is not None:
                u["customAttributes"] = copy.deepcopy(custom_attributes)
                if u.get("groups"):
                    u["customAttributes"]["cognito:groups"] = list(u["groups"])

    def mint_test_token(self, claims: dict[str, Any]) -> str:
        with self._lock:
            now = int(time.time())
            payload = copy.deepcopy(claims)
            has_explicit_iat = "iat" in payload
            payload.setdefault("iat", now)
            payload.setdefault("exp", now + 3600)
            payload.setdefault("iss", self._issuer_base)
            if not has_explicit_iat:
                raw_jti = payload.get("jti")
                jti = raw_jti if isinstance(raw_jti, str) and raw_jti else str(uuid.uuid4())
                payload["jti"] = jti
                self._issued_seq_by_jti[jti] = self._next_seq_locked()
                if isinstance(payload.get("sub"), str) and payload["sub"]:
                    self._owner_by_jti[jti] = payload["sub"]
            return self._sign_jwt(payload)

    def _record_locked(self, op: str, target: str, headers: dict[str, str]) -> None:
        self.calls.append({"op": op, "target": target, "headers": dict(headers)})
        if self.next_error is not None:
            err = self.next_error
            self.next_error = None
            raise err

    def _find_user_locked(self, identifier: str) -> dict[str, Any] | None:
        if identifier in self._users_by_id:
            return self._users_by_id[identifier]
        mapped = self._id_by_email.get(identifier.strip().lower())
        if mapped:
            return self._users_by_id.get(mapped)
        return None

    def _sign_jwt(self, payload: dict[str, Any]) -> str:
        hdr = _b64url_encode(
            json.dumps({"alg": "RS256", "typ": "JWT", "kid": self._kid}, separators=(",", ":")).encode("utf-8")
        )
        pay = _b64url_encode(
            json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        )
        signing_input = f"{hdr}.{pay}".encode("ascii")
        sig = self._private_key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        return f"{hdr}.{pay}.{_b64url_encode(sig)}"

    def _mint_tokens_locked(self, u: dict[str, Any], client_id: str) -> dict[str, Any]:
        now = int(time.time())
        base: dict[str, Any] = {
            "sub": u["localId"],
            "oid": u["localId"],
            "email": u["email"],
            "cognito:username": u["username"],
            "iss": self._issuer_base,
            "aud": client_id,
            "iat": now,
            "exp": now + 3600,
        }
        base.update(u.get("customAttributes", {}))
        if u.get("groups"):
            base["cognito:groups"] = list(u["groups"])
        trimmed, full_claims, overflow, _ = enforce_claims_budget(
            u["localId"], base, max_bytes=CLAIMS_OVERFLOW_MAX_BYTES
        )
        if overflow:
            self._overflow[u["localId"]] = full_claims

        seq = self._next_seq_locked()
        id_jti = str(uuid.uuid4())
        acc_jti = str(uuid.uuid4())
        id_tok = self._sign_jwt({**trimmed, "token_use": "id", "jti": id_jti})
        acc_tok = self._sign_jwt({**trimmed, "token_use": "access", "jti": acc_jti})
        self._issued_seq_by_jti[id_jti] = seq
        self._issued_seq_by_jti[acc_jti] = seq
        self._owner_by_jti[id_jti] = u["localId"]
        self._owner_by_jti[acc_jti] = u["localId"]
        rt = f"rt-{uuid.uuid4()}"
        self._refresh_tokens[rt] = u["localId"]
        return {
            "IdToken": id_tok,
            "AccessToken": acc_tok,
            "RefreshToken": rt,
            "ExpiresIn": 3600,
            "TokenType": "Bearer",
        }

    def sign_up(
        self,
        *,
        username: str,
        password: str,
        attributes: list[dict[str, str]],
        headers: dict[str, str],
    ) -> tuple[str, bool]:
        with self._lock:
            self._record_locked("signUp", username, headers)
            if self._find_user_locked(username) is not None:
                raise UsernameExistsException()
            uid = str(uuid.uuid4())
            email = next((a["Value"] for a in attributes if a.get("Name") == "email" and a.get("Value")), username)
            rec: dict[str, Any] = {
                "localId": uid,
                "email": email,
                "username": username,
                "userStatus": "UNCONFIRMED",
                "enabled": True,
                "emailVerified": False,
                "validSince": int(time.time()) - 1,
                "attributes": list(attributes),
                "customAttributes": {},
                "groups": [],
                "mfaEnabled": False,
            }
            self._users_by_id[uid] = rec
            self._passwords[uid] = password
            self._id_by_email[username.lower()] = uid
            self._id_by_email[email.lower()] = uid
            self._confirm_codes[username.lower()] = "123456"
            return uid, False

    def confirm_sign_up(self, *, username: str, code: str, headers: dict[str, str]) -> None:
        with self._lock:
            self._record_locked("confirmSignUp", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            expected = self._confirm_codes.get(username.lower())
            if expected and code != expected:
                raise CodeMismatchException()
            u["userStatus"] = "CONFIRMED"
            u["emailVerified"] = True
            self._confirm_codes.pop(username.lower(), None)

    def sign_in_with_password(
        self, *, username: str, password: str, client_id: str, headers: dict[str, str]
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked("signInWithPassword", username, headers)
            u = self._find_user_locked(username)
            if u is None or self._passwords.get(u["localId"]) != password:
                raise NotAuthorizedException("Incorrect username or password.")
            if not u.get("enabled", True):
                raise NotAuthorizedException("User is disabled.")
            if u.get("userStatus") == "FORCE_CHANGE_PASSWORD":
                sess = f"mfa-sess-{uuid.uuid4()}"
                self._mfa_sessions[sess] = u["localId"]
                return {"ChallengeName": "NEW_PASSWORD_REQUIRED", "Session": sess}
            if u.get("mfaEnabled"):
                sess = f"mfa-sess-{uuid.uuid4()}"
                self._mfa_sessions[sess] = u["localId"]
                return {"ChallengeName": "SOFTWARE_TOKEN_MFA", "Session": sess}
            return self._mint_tokens_locked(u, client_id)

    def refresh_token(
        self, *, refresh_token: str, client_id: str, headers: dict[str, str]
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked("refreshToken", refresh_token, headers)
            uid = self._refresh_tokens.get(refresh_token)
            if uid is None:
                raise NotAuthorizedException("Invalid Refresh Token")
            u = self._users_by_id.get(uid)
            if u is None or not u.get("enabled", True):
                raise NotAuthorizedException("User revoked or disabled")
            return self._mint_tokens_locked(u, client_id)

    def respond_to_auth_challenge(
        self,
        *,
        challenge_name: str,
        session: str,
        responses: dict[str, str],
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked("respondToAuthChallenge", challenge_name, headers)
            uid = self._mfa_sessions.get(session)
            if uid is None:
                raise NotAuthorizedException("Invalid challenge session")
            u = self._users_by_id[uid]
            if challenge_name == "NEW_PASSWORD_REQUIRED":
                np = responses.get("NEW_PASSWORD", "")
                if not np:
                    raise InvalidParameterException("NEW_PASSWORD is required")
                self._passwords[uid] = np
                u["userStatus"] = "CONFIRMED"
            elif challenge_name in ("SOFTWARE_TOKEN_MFA", "SMS_MFA"):
                code = responses.get("SOFTWARE_TOKEN_MFA_CODE") or responses.get("SMS_MFA_CODE") or ""
                if not code or code == "000000":
                    raise CodeMismatchException("Invalid MFA code")
            else:
                raise InvalidParameterException(f"Unsupported challenge: {challenge_name}")
            self._mfa_sessions.pop(session, None)
            return self._mint_tokens_locked(u, "challenge-client")

    def forgot_password(self, *, username: str, headers: dict[str, str]) -> str:
        with self._lock:
            self._record_locked("forgotPassword", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            self._reset_codes[u["email"].lower()] = "654321"
            return str(u["email"])

    def confirm_forgot_password(
        self, *, username: str, code: str, new_password: str, headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("confirmForgotPassword", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            expected = self._reset_codes.get(u["email"].lower())
            if not expected or code != expected:
                raise CodeMismatchException()
            self._passwords[u["localId"]] = new_password
            self._reset_codes.pop(u["email"].lower(), None)

    def lookup_user(self, *, identifier: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self._record_locked("lookupUser", identifier, headers)
            u = self._find_user_locked(identifier)
            if u is None:
                raise UserNotFoundException()
            return copy.deepcopy(u)

    def update_user_attributes(
        self, *, uid: str, attributes: list[dict[str, str]], headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("updateUserAttributes", uid, headers)
            u = self._find_user_locked(uid)
            if u is None:
                raise UserNotFoundException()
            merged = {a["Name"]: a["Value"] for a in u.get("attributes", [])}
            for a in attributes:
                merged[a["Name"]] = a["Value"]
                if a["Name"] == "email" and a["Value"]:
                    u["email"] = a["Value"]
                    self._id_by_email[a["Value"].lower()] = u["localId"]
            u["attributes"] = [{"Name": k, "Value": merged[k]} for k in sorted(merged)]

    def revoke_refresh_tokens(self, *, uid: str, headers: dict[str, str]) -> None:
        with self._lock:
            self._record_locked("revokeRefreshTokens", uid, headers)
            u = self._find_user_locked(uid)
            if u is None:
                raise UserNotFoundException()
            u["validSince"] = int(time.time()) + 1
            self._revoked_seq_by_user[u["localId"]] = self._next_seq_locked()
            for rt in [k for k, v in self._refresh_tokens.items() if v == u["localId"]]:
                self._refresh_tokens.pop(rt, None)

    def admin_create_user(
        self,
        *,
        username: str,
        temp_password: str | None,
        attributes: list[dict[str, str]],
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked("adminCreateUser", username, headers)
            if self._find_user_locked(username) is not None:
                raise UsernameExistsException()
            uid = str(uuid.uuid4())
            email = next((a["Value"] for a in attributes if a.get("Name") == "email" and a.get("Value")), username)
            rec: dict[str, Any] = {
                "localId": uid,
                "email": email,
                "username": username,
                "userStatus": "FORCE_CHANGE_PASSWORD" if temp_password else "CONFIRMED",
                "enabled": True,
                "emailVerified": True,
                "validSince": int(time.time()) - 1,
                "attributes": list(attributes),
                "customAttributes": {},
                "groups": [],
                "mfaEnabled": False,
            }
            self._users_by_id[uid] = rec
            self._passwords[uid] = temp_password or ""
            self._id_by_email[username.lower()] = uid
            self._id_by_email[email.lower()] = uid
            return copy.deepcopy(rec)

    def admin_set_user_password(
        self, *, username: str, password: str, permanent: bool, headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("adminSetUserPassword", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            self._passwords[u["localId"]] = password
            u["userStatus"] = "CONFIRMED" if permanent else "FORCE_CHANGE_PASSWORD"

    def admin_set_user_enabled(
        self, *, username: str, enabled: bool, headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("adminSetUserEnabled", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            u["enabled"] = enabled

    def admin_delete_user(self, *, username: str, headers: dict[str, str]) -> None:
        with self._lock:
            self._record_locked("adminDeleteUser", username, headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            uid = u["localId"]
            self._deleted_users.add(uid)
            self._id_by_email.pop(u["email"].lower(), None)
            self._id_by_email.pop(u["username"].lower(), None)
            self._users_by_id.pop(uid, None)
            self._passwords.pop(uid, None)
            self._overflow.pop(uid, None)
            self._revoked_seq_by_user.pop(uid, None)
            self._confirm_codes.pop(u["username"].lower(), None)
            self._confirm_codes.pop(u["email"].lower(), None)
            self._reset_codes.pop(u["username"].lower(), None)
            self._reset_codes.pop(u["email"].lower(), None)
            for rt in [k for k, v in self._refresh_tokens.items() if v == uid]:
                self._refresh_tokens.pop(rt, None)
            for sess in [k for k, v in self._mfa_sessions.items() if v == uid]:
                self._mfa_sessions.pop(sess, None)
            for jti in [k for k, v in self._owner_by_jti.items() if v == uid]:
                self._owner_by_jti.pop(jti, None)
                self._issued_seq_by_jti.pop(jti, None)
            for members in self._groups.values():
                members.discard(uid)

    def list_users(
        self, *, filter_str: str, limit: int, headers: dict[str, str]
    ) -> list[dict[str, Any]]:
        with self._lock:
            self._record_locked("listUsers", filter_str, headers)
            q = filter_str.lower()
            out = [
                copy.deepcopy(u)
                for u in self._users_by_id.values()
                if not q or q in u["email"].lower() or q in u["username"].lower()
            ]
            out.sort(key=lambda r: str(r["email"]))
            return out[:limit] if limit > 0 else out

    def admin_add_user_to_group(
        self, *, username: str, group_name: str, headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("adminAddUserToGroup", f"{username}/{group_name}", headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            if group_name not in u["groups"]:
                u["groups"].append(group_name)
            u["customAttributes"]["cognito:groups"] = list(u["groups"])
            self._groups.setdefault(group_name, set()).add(u["localId"])

    def admin_remove_user_from_group(
        self, *, username: str, group_name: str, headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("adminRemoveUserFromGroup", f"{username}/{group_name}", headers)
            u = self._find_user_locked(username)
            if u is None:
                raise UserNotFoundException()
            u["groups"] = [g for g in u["groups"] if g != group_name]
            u["customAttributes"]["cognito:groups"] = list(u["groups"])
            if group_name in self._groups:
                self._groups[group_name].discard(u["localId"])

    def list_users_in_group(
        self, *, group_name: str, headers: dict[str, str]
    ) -> list[dict[str, Any]]:
        with self._lock:
            self._record_locked("listUsersInGroup", group_name, headers)
            ids = self._groups.get(group_name, set())
            out = [copy.deepcopy(self._users_by_id[i]) for i in ids if i in self._users_by_id]
            out.sort(key=lambda r: str(r["email"]))
            return out

    def describe_user_pool(self, *, pool_id: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self._record_locked("describeUserPool", pool_id, headers)
            if pool_id in self._pools:
                return copy.deepcopy(self._pools[pool_id])
            return {
                "Id": pool_id,
                "Name": pool_id,
                "Status": "Enabled",
                "EstimatedNumberOfUsers": len(self._users_by_id),
                "MfaConfiguration": "OPTIONAL",
            }

    def create_user_pool(self, *, pool_name: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self._record_locked("createUserPool", pool_name, headers)
            pool_id = f"us-east-1_{uuid.uuid4().hex[:9]}"
            pool = {"Id": pool_id, "Name": pool_name, "Status": "Enabled"}
            self._pools[pool_id] = pool
            return copy.deepcopy(pool)

    def get_openid_configuration(
        self,
        *,
        issuer_base: str,
        tenant: str | None,
        policy: str | None,
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked(
                "getOpenIdConfiguration", f"{tenant}/{policy}" if policy else (tenant or "root"), headers
            )
            base = (issuer_base or self._issuer_base).rstrip("/")
            if tenant and policy:
                return {
                    "issuer": f"{base}/{tenant}/{policy}/v2.0",
                    "jwks_uri": f"{base}/jwks.json",
                    "authorization_endpoint": f"{base}/{tenant}/{policy}/oauth2/v2.0/authorize",
                    "token_endpoint": f"{base}/{tenant}/{policy}/oauth2/v2.0/token",
                    "userinfo_endpoint": f"{base}/oauth2/userInfo",
                    "id_token_signing_alg_values_supported": ["RS256"],
                }
            if tenant:
                return {
                    "issuer": f"{base}/{tenant}",
                    "jwks_uri": f"{base}/{tenant}/.well-known/jwks.json",
                    "authorization_endpoint": f"{base}/oauth2/authorize",
                    "token_endpoint": f"{base}/oauth2/token",
                    "userinfo_endpoint": f"{base}/oauth2/userInfo",
                    "id_token_signing_alg_values_supported": ["RS256"],
                }
            return {
                "issuer": base,
                "jwks_uri": f"{base}/jwks.json",
                "authorization_endpoint": f"{base}/oauth2/authorize",
                "token_endpoint": f"{base}/oauth2/token",
                "userinfo_endpoint": f"{base}/oauth2/userInfo",
                "id_token_signing_alg_values_supported": ["RS256"],
            }

    def get_jwks(self, *, pool_id: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self._record_locked("getJwks", pool_id, headers)
            nums = self._public_key.public_numbers()
            return {
                "keys": [
                    {
                        "kty": "RSA",
                        "kid": self._kid,
                        "use": "sig",
                        "alg": "RS256",
                        "n": _int_to_b64url(nums.n),
                        "e": _int_to_b64url(nums.e),
                    }
                ]
            }

    def verify_token(
        self, *, token: str, expected_use: str | None, headers: dict[str, str]
    ) -> dict[str, Any]:
        with self._lock:
            self._record_locked("verifyToken", expected_use or "any", headers)
            parts = (token or "").strip().split(".")
            if len(parts) != 3:
                raise NotAuthorizedException("Invalid Access Token")
            try:
                hdr = json.loads(_b64url_decode(parts[0]).decode("utf-8"))
                claims = json.loads(_b64url_decode(parts[1]).decode("utf-8"))
                sig = _b64url_decode(parts[2])
            except Exception as exc:
                raise NotAuthorizedException("Malformed JWT") from exc
            if not isinstance(hdr, dict) or not isinstance(claims, dict):
                raise NotAuthorizedException("Malformed JWT")
            if hdr.get("alg") != "RS256":
                raise NotAuthorizedException("Unsupported JWT algorithm")
            try:
                self._public_key.verify(
                    sig,
                    f"{parts[0]}.{parts[1]}".encode("ascii"),
                    padding.PKCS1v15(),
                    hashes.SHA256(),
                )
            except InvalidSignature as exc:
                raise NotAuthorizedException("Invalid JWT signature") from exc

            now = int(time.time())
            exp = claims.get("exp", 0)
            if not isinstance(exp, (int, float)) or int(exp) <= now:
                raise NotAuthorizedException("Token expired")
            if expected_use and claims.get("token_use") and claims.get("token_use") != expected_use:
                raise NotAuthorizedException("Unexpected token_use")

            sub = claims.get("sub")
            if isinstance(sub, str) and sub:
                if sub in self._deleted_users:
                    raise NotAuthorizedException("User has been deleted")
                if sub in self._users_by_id:
                    u = self._users_by_id[sub]
                    if not u.get("enabled", True):
                        raise NotAuthorizedException("User disabled")
                    rev_seq = self._revoked_seq_by_user.get(sub, 0)
                    jti = claims.get("jti")
                    issued_seq = self._issued_seq_by_jti.get(jti) if isinstance(jti, str) else None
                    if rev_seq > 0 and issued_seq is not None:
                        if issued_seq <= rev_seq:
                            raise NotAuthorizedException("Access Token has been revoked")
                    else:
                        iat = claims.get("iat", 0)
                        if isinstance(iat, (int, float)) and int(iat) < int(u.get("validSince", 0)):
                            raise NotAuthorizedException("Access Token has been revoked")
            return claims

    def put_overflow_claims(
        self, *, uid: str, full_claims: dict[str, Any], headers: dict[str, str]
    ) -> None:
        with self._lock:
            self._record_locked("putOverflowClaims", f"{CLAIMS_OVERFLOW_COLLECTION}/{uid}", headers)
            self._overflow[uid] = copy.deepcopy(full_claims)

    def get_overflow_claims(
        self, *, uid: str, headers: dict[str, str]
    ) -> dict[str, Any] | None:
        with self._lock:
            self._record_locked("getOverflowClaims", f"{CLAIMS_OVERFLOW_COLLECTION}/{uid}", headers)
            doc = self._overflow.get(uid)
            return copy.deepcopy(doc) if doc is not None else None
