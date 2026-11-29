"""Tests for Stage 2 gcp-migration-bridges-identity-cognito-entra."""

from __future__ import annotations

from typing import Any

import firebase_admin.auth
import pytest
from gcp_migration_bridges.aws.cognito_idp import CognitoIdpBridgeClient as AwsAliasClient
from gcp_migration_bridges.azure.entra import EntraOidcBridgeClient as AzureAliasClient
from gcp_migration_bridges.core import AuditActor, SchemaMode
from gcp_migration_bridges.identity_cognito_entra import (
    AccessDeniedException,
    CognitoIdpBridgeClient,
    EntraOidcBridgeClient,
    InMemoryIdentityTransport,
    InvalidParameterException,
    NotAuthorizedException,
    UnauthorizedException,
    UserNotFoundException,
    compact_json_byte_len,
    enforce_claims_budget,
)


def test_offline_native_escape_hatch_audit_and_cognito_entra_flows() -> None:
    transport = InMemoryIdentityTransport("http://127.0.0.1:8094")
    transport.seed_user(
        "uid-alice-py",
        "alice@corp.com",
        "E2e-Pass-1234!",
        confirmed=True,
        groups=["engineering", "admins"],
    )

    assert AwsAliasClient is CognitoIdpBridgeClient
    assert AzureAliasClient is EntraOidcBridgeClient

    client = CognitoIdpBridgeClient(
        project_id="demo-ciam-py",
        schema_mode=SchemaMode.BILINGUAL_NATIVE,
        transport=transport,
    )
    try:
        assert isinstance(client.native, firebase_admin.auth.Client)
        assert client.firestore is not None

        actor = AuditActor(
            actor="admin@corp.com",
            oidc_token="eyJ.py-secret-oidc",
            reason="ciam-audit",
        )
        assert "py-secret-oidc" not in repr(actor)
        assert "py-secret-oidc" not in str(actor)

        with client.with_audit_actor(actor):
            with pytest.raises(InvalidParameterException):
                client.initiate_auth(
                    AuthFlow="USER_SRP_AUTH",
                    ClientId="e2e-client",
                    AuthParameters={"USERNAME": "alice@corp.com"},
                )

            with pytest.raises(NotAuthorizedException):
                client.initiate_auth(
                    AuthFlow="USER_PASSWORD_AUTH",
                    ClientId="e2e-client",
                    AuthParameters={"USERNAME": "alice@corp.com", "PASSWORD": "WrongPassword!"},
                )

            auth = client.initiate_auth(
                AuthFlow="USER_PASSWORD_AUTH",
                ClientId="e2e-client",
                AuthParameters={"USERNAME": "alice@corp.com", "PASSWORD": "E2e-Pass-1234!"},
            )
            res = auth["AuthenticationResult"]
            access_token = res["AccessToken"]
            refresh_token = res["RefreshToken"]
            assert len(access_token.split(".")) == 3

            jwks = client.get_jwks()
            assert jwks["keys"][0]["alg"] == "RS256"

            user = client.get_user(AccessToken=access_token)
            assert user["Username"] == "alice@corp.com"

            with pytest.raises(NotAuthorizedException):
                client.get_user(AccessToken="bad.jwt.sig")
            with pytest.raises(UnauthorizedException):
                client.get_user_info("bad.jwt.sig")

            user_info = client.get_user_info(access_token)
            assert user_info["email"] == "alice@corp.com"

            refreshed = client.initiate_auth(
                AuthFlow="REFRESH_TOKEN_AUTH",
                ClientId="e2e-client",
                AuthParameters={"REFRESH_TOKEN": refresh_token},
            )
            assert refreshed["AuthenticationResult"]["AccessToken"]

            su = client.sign_up(
                Username="bob@corp.com",
                Password="InitPass-1!",
                UserAttributes=[{"Name": "email", "Value": "bob@corp.com"}],
            )
            assert su["UserConfirmed"] is False
            client.confirm_sign_up(Username="bob@corp.com", ConfirmationCode="123456")
            client.forgot_password(Username="bob@corp.com")
            client.confirm_forgot_password(
                Username="bob@corp.com", ConfirmationCode="654321", Password="NewPass-2!"
            )

            with pytest.raises(UserNotFoundException):
                client.admin_get_user(Username="missing@corp.com")
            client.admin_create_user(Username="carol@corp.com", TemporaryPassword="Temp-1!")
            client.admin_add_user_to_group(Username="carol@corp.com", GroupName="finance")
            grp = client.list_users_in_group(GroupName="finance")
            assert len(grp["Users"]) == 1

            chal = client.initiate_auth(
                AuthFlow="USER_PASSWORD_AUTH",
                ClientId="e2e-client",
                AuthParameters={"USERNAME": "carol@corp.com", "PASSWORD": "Temp-1!"},
            )
            assert chal["ChallengeName"] == "NEW_PASSWORD_REQUIRED"
            fin = client.respond_to_auth_challenge(
                ChallengeName="NEW_PASSWORD_REQUIRED",
                Session=chal["Session"],
                ChallengeResponses={"NEW_PASSWORD": "Carol-New-Pass-9!"},
            )
            assert "AuthenticationResult" in fin

            client.global_sign_out(AccessToken=access_token)
            with pytest.raises(NotAuthorizedException):
                client.get_user(AccessToken=access_token)

            with pytest.raises(AccessDeniedException):
                client.create_user_pool(PoolName="blocked")

        signin_call = next(c for c in transport.calls if c["op"] == "signInWithPassword")
        assert "admin@corp.com" in signin_call["headers"]["X-Goog-Request-Reason"]
        assert signin_call["headers"]["Authorization"] == "Bearer eyJ.py-secret-oidc"
    finally:
        client.close()


def test_claims_overflow_spill_rehydrate_and_custom_transport() -> None:
    class CustomTransport(InMemoryIdentityTransport):
        def get_openid_configuration(
            self,
            *,
            issuer_base: str,
            tenant: str | None,
            policy: str | None,
            headers: dict[str, str],
        ) -> dict[str, Any]:
            del issuer_base, tenant, policy, headers
            return {
                "issuer": "https://custom-entra.example.com/v2.0",
                "jwks_uri": "https://custom-entra.example.com/jwks.json",
                "authorization_endpoint": "https://custom-entra.example.com/authorize",
                "token_endpoint": "https://custom-entra.example.com/token",
                "userinfo_endpoint": "https://custom-entra.example.com/userinfo",
                "id_token_signing_alg_values_supported": ["RS256"],
            }

        def describe_user_pool(self, *, pool_id: str, headers: dict[str, str]) -> dict[str, Any]:
            del headers
            return {"Id": pool_id, "CustomTag": "parsed-from-py-transport"}

    transport = CustomTransport("http://127.0.0.1:8094")
    entra = EntraOidcBridgeClient(
        project_id="demo-ciam-py",
        schema_mode=SchemaMode.BILINGUAL_NATIVE,
        transport=transport,
    )
    cognito_strict = CognitoIdpBridgeClient(
        project_id="demo-ciam-py",
        schema_mode=SchemaMode.STRICT_ENVELOPE,
        auto_provision_dev=True,
        transport=transport,
    )
    try:
        disc = entra.get_openid_configuration(tenant="contoso.onmicrosoft.com", policy="B2C_1_susi")
        assert disc["issuer"] == "https://custom-entra.example.com/v2.0"

        pool = cognito_strict.describe_user_pool(UserPoolId="pool-py")
        assert pool["UserPool"]["CustomTag"] == "parsed-from-py-transport"

        created = cognito_strict.create_user_pool(PoolName="dev-pool-py")
        assert created["UserPool"]["Name"] == "dev-pool-py"

        small = entra.before_sign_in(
            uid="uid-small", custom_claims={"cognito:groups": ["readers"]}, tid="tid-1"
        )
        assert small["overflow"] is False
        assert "claims_overflow" not in small["customClaims"]

        groups = [f"enterprise-role-permission-group-日本語-{i:03d}" for i in range(45)]
        big = entra.before_sign_in(
            uid="uid-big-py",
            custom_claims={
                "cognito:username": "alice@corp.com",
                "cognito:groups": groups,
                "roles": ["Org.Admin", "Billing.Reader"],
                "dept": "平台工程-Platform",
            },
            tid="tid-contoso",
        )
        assert big["overflow"] is True
        assert compact_json_byte_len(big["customClaims"]) <= 950
        assert big["customClaims"]["claims_overflow"] is True
        assert big["customClaims"]["claims_ref"] == "uid-big-py"

        rehydrated_bi = entra.rehydrate_claims(big["customClaims"])
        assert "_bridgeMeta" not in rehydrated_bi
        assert len(rehydrated_bi["cognito:groups"]) == 45

        rehydrated_strict = cognito_strict.rehydrate_claims(big["customClaims"])
        assert rehydrated_strict["_bridgeMeta"]["schemaMode"] == "STRICT_ENVELOPE"
        assert rehydrated_strict["_bridgeMeta"]["overflowStore"] == "_bridge_idp_claims/uid-big-py"

        tok = transport.mint_test_token(big["customClaims"])
        verified = entra.verify_bearer_token(tok)
        assert len(verified["cognito:groups"]) == 45
    finally:
        entra.close()
        cognito_strict.close()


def test_utf8_emoji_and_html_unescaped_claims_overflow_parity() -> None:
    assert compact_json_byte_len({"bio": "日本語テスト🚀"}) == 32

    trimmed_html, _, ov_html, _ = enforce_claims_budget(
        "u1",
        {"sub": "u1", "cognito:username": "u1", "expr": "<tag>&" * 145},
        max_bytes=950,
    )
    assert ov_html is False
    assert compact_json_byte_len(trimmed_html) == 927

    bio_val = "日本語テスト🚀" * 38
    trimmed_bio, _, ov_bio, _ = enforce_claims_budget(
        "u1",
        {"sub": "u1", "cognito:username": "u1", "bio": bio_val},
        max_bytes=950,
    )
    assert ov_bio is False
    assert trimmed_bio["bio"] == bio_val

    arr_groups = [f"権限🚀グループ-{i:02d}" for i in range(40)]
    trimmed_arr, _, ov_arr, _ = enforce_claims_budget(
        "u1",
        {"sub": "u1", "cognito:username": "u1", "cognito:groups": arr_groups},
        max_bytes=950,
    )
    assert ov_arr is True
    assert compact_json_byte_len(trimmed_arr) == 947
    assert len(trimmed_arr["cognito:groups"]) == 30


def test_global_sign_out_allows_immediate_same_second_relogin_and_mfa() -> None:
    transport = InMemoryIdentityTransport("http://127.0.0.1:8094")
    transport.seed_user(
        "uid-relogin-py",
        "relogin@corp.com",
        "E2e-Pass-1234!",
        confirmed=True,
        groups=["readers"],
    )
    transport.seed_user(
        "uid-mfa-py",
        "mfa@corp.com",
        "E2e-Pass-1234!",
        confirmed=True,
        mfa_enabled=True,
    )

    client = CognitoIdpBridgeClient(
        project_id="demo-ciam-py",
        schema_mode=SchemaMode.BILINGUAL_NATIVE,
        transport=transport,
    )
    try:
        auth1 = client.initiate_auth(
            AuthFlow="USER_PASSWORD_AUTH",
            ClientId="e2e-client",
            AuthParameters={"USERNAME": "relogin@corp.com", "PASSWORD": "E2e-Pass-1234!"},
        )
        res1 = auth1["AuthenticationResult"]
        tok1 = res1["AccessToken"]
        rt1 = res1["RefreshToken"]

        client.global_sign_out(AccessToken=tok1)
        with pytest.raises(NotAuthorizedException):
            client.get_user(AccessToken=tok1)
        with pytest.raises(UnauthorizedException):
            client.get_user_info(tok1)
        with pytest.raises(NotAuthorizedException):
            client.initiate_auth(
                AuthFlow="REFRESH_TOKEN_AUTH",
                ClientId="e2e-client",
                AuthParameters={"REFRESH_TOKEN": rt1},
            )

        # Immediate same-second re-login (no sleep!)
        auth2 = client.initiate_auth(
            AuthFlow="USER_PASSWORD_AUTH",
            ClientId="e2e-client",
            AuthParameters={"USERNAME": "relogin@corp.com", "PASSWORD": "E2e-Pass-1234!"},
        )
        res2 = auth2["AuthenticationResult"]
        tok2 = res2["AccessToken"]
        id2 = res2["IdToken"]
        rt2 = res2["RefreshToken"]

        assert client.get_user(AccessToken=tok2)["Username"] == "relogin@corp.com"
        assert client.get_user_info(tok2)["email"] == "relogin@corp.com"
        assert client.verify_bearer_token(id2)["email"] == "relogin@corp.com"
        ref2 = client.initiate_auth(
            AuthFlow="REFRESH_TOKEN_AUTH",
            ClientId="e2e-client",
            AuthParameters={"REFRESH_TOKEN": rt2},
        )
        assert ref2["AuthenticationResult"]["AccessToken"]
        with pytest.raises(NotAuthorizedException):
            client.get_user(AccessToken=tok1)

        # MFA challenge emission & resolution parity
        mfa_chal = client.initiate_auth(
            AuthFlow="USER_PASSWORD_AUTH",
            ClientId="e2e-client",
            AuthParameters={"USERNAME": "mfa@corp.com", "PASSWORD": "E2e-Pass-1234!"},
        )
        assert mfa_chal["ChallengeName"] == "SOFTWARE_TOKEN_MFA"
        mfa_fin = client.respond_to_auth_challenge(
            ChallengeName="SOFTWARE_TOKEN_MFA",
            Session=mfa_chal["Session"],
            ChallengeResponses={"SOFTWARE_TOKEN_MFA_CODE": "123456"},
        )
        mfa_tok = mfa_fin["AuthenticationResult"]["AccessToken"]
        assert client.get_user(AccessToken=mfa_tok)["Username"] == "mfa@corp.com"
    finally:
        client.close()


def test_adversarial_delete_custom_attributes_and_whitespace_trim() -> None:
    transport = InMemoryIdentityTransport("http://127.0.0.1:8094")
    transport.seed_user("uid-tenant-py", "tenant@corp.com", "E2e-Pass-1234!", confirmed=True)
    transport.set_custom_attributes("uid-tenant-py", {"tenant": "acme-corp", "scp": ["read"]})
    transport.seed_user("uid-del-py", "del@corp.com", "E2e-Pass-1234!", confirmed=True, groups=["readers"])

    client = CognitoIdpBridgeClient(
        project_id="demo-ciam-py",
        schema_mode=SchemaMode.BILINGUAL_NATIVE,
        transport=transport,
    )
    try:
        # 1. admin_add_user_to_group preserves pre-existing customAttributes on overflow
        for i in range(45):
            client.admin_add_user_to_group(
                Username="tenant@corp.com",
                GroupName=f"enterprise-role-permission-group-{i:03d}",
            )
        ov = transport.get_overflow_claims(uid="uid-tenant-py", headers={})
        assert ov is not None
        assert ov["tenant"] == "acme-corp"

        # 2. admin_delete_user invalidates prior AccessToken, IdToken, RefreshToken and purges state
        auth = client.initiate_auth(
            AuthFlow="USER_PASSWORD_AUTH",
            ClientId="e2e-client",
            AuthParameters={"USERNAME": "del@corp.com", "PASSWORD": "E2e-Pass-1234!"},
        )
        res = auth["AuthenticationResult"]
        del_acc = res["AccessToken"]
        del_id = res["IdToken"]
        del_rt = res["RefreshToken"]

        client.admin_delete_user(Username="del@corp.com")
        with pytest.raises(NotAuthorizedException):
            client.get_user(AccessToken=del_acc)
        with pytest.raises(UnauthorizedException):
            client.get_user_info(del_acc)
        with pytest.raises(UnauthorizedException):
            client.verify_bearer_token(del_id)
        with pytest.raises(NotAuthorizedException):
            client.initiate_auth(
                AuthFlow="REFRESH_TOKEN_AUTH",
                ClientId="e2e-client",
                AuthParameters={"REFRESH_TOKEN": del_rt},
            )
        assert "uid-del-py" not in transport._refresh_tokens.values()
        assert "uid-del-py" not in transport._owner_by_jti.values()
        assert len(transport._issued_seq_by_jti) == 0

        # 3. enforce_claims_budget trims whitespace sub/oid before assigning claims_ref
        ws_oid, _, ov_oid, ref_oid = enforce_claims_budget(
            "", {"sub": "   ", "oid": "  oid-1  ", "pad": "A" * 1000}, max_bytes=950
        )
        assert ov_oid is True
        assert ref_oid == "oid-1"
        assert ws_oid["claims_ref"] == "oid-1"

        ws_sub, _, ov_sub, ref_sub = enforce_claims_budget(
            "   ", {"sub": "  sub-1  ", "oid": "oid-2", "pad": "A" * 1000}, max_bytes=950
        )
        assert ov_sub is True
        assert ref_sub == "sub-1"
        assert ws_sub["claims_ref"] == "sub-1"

        # Null / non-object JSON JWT header & payload must raise NotAuthorizedException / UnauthorizedException
        for bad_jwt in (
            "bnVsbA.bnVsbA.c2ln",
            "bnVsbA.e30.c2ln",
            "e30.bnVsbA.c2ln",
            "W10.W10.c2ln",
        ):
            with pytest.raises(NotAuthorizedException):
                transport.verify_token(token=bad_jwt, expected_use=None, headers={})
            with pytest.raises(NotAuthorizedException):
                client.get_user(AccessToken=bad_jwt)
            with pytest.raises(UnauthorizedException):
                client.get_user_info(bad_jwt)
            with pytest.raises(UnauthorizedException):
                client.verify_bearer_token(bad_jwt)
    finally:
        client.close()
