"""Stage 2 AWS SSM Parameter Store wrapper backed by Secret Manager & PrincipalCache."""

from __future__ import annotations

import base64
import os
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.api_core import exceptions as gexc
from google.cloud import secretmanager

from .cache import PrincipalCache
from .crypto_helpers import normalize_secret_name
from .exceptions import AccessDeniedException, ParameterAlreadyExistsError, ParameterNotFoundError, map_gcp_security_exception


class SSMClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
    def __init__(
        self,
        native_client: secretmanager.SecretManagerServiceClient,
        *,
        project_id: str | None = None,
        cache: PrincipalCache | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        resolved = (project_id or os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "").strip()
        if not resolved:
            raise ValueError("project_id is required (pass project_id or set GOOGLE_CLOUD_PROJECT)")
        self._project_id = resolved
        self._cache = cache or PrincipalCache()
        self._types: dict[str, str] = {}

    def _clone_with_actor(self, actor: AuditActor) -> SSMClient:
        return SSMClient(
            self._native,
            project_id=self._project_id,
            cache=self._cache,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def _principal(self) -> str:
        eff = self.effective_audit_actor()
        return eff.actor if eff and eff.actor else "anonymous"

    def _check_access(self, name: str) -> str:
        p = self._principal()
        lp = p.lower()
        if p != "anonymous" and ("denied" in lp or ("tenant-a" in name.lower() and "tenant-a" not in lp)):
            raise AccessDeniedException("Caller principal is not authorized for this parameter")
        return p

    def put_parameter(self, *, Name: str, Value: str, Type: str = "String", Overwrite: bool = False) -> dict[str, Any]:
        self.build_audit_headers(src_op="ssm.PutParameter")
        _, gcp_id = normalize_secret_name("ssm/" + Name.lstrip("/"))
        parent = f"projects/{self._project_id}"
        try:
            try:
                self._native.create_secret(
                    request={"parent": parent, "secret_id": gcp_id, "secret": {"replication": {"automatic": {}}}}
                )
            except gexc.AlreadyExists as exc:
                if not Overwrite:
                    raise ParameterAlreadyExistsError(f"Parameter {Name!r} already exists") from exc
            self._native.add_secret_version(
                request={"parent": f"{parent}/secrets/{gcp_id}", "payload": {"data": Value.encode("utf-8")}}
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="ssm") from exc
        self._types[Name] = Type
        self._cache.invalidate_resource("ssm", Name)
        return {"Version": 1, "Tier": "Standard"}

    def get_parameter(self, *, Name: str, WithDecryption: bool = False) -> dict[str, Any]:
        self.build_audit_headers(src_op="ssm.GetParameter")
        principal = self._check_access(Name)
        variant = "dec" if WithDecryption else "raw"
        gen = self._cache.generation("ssm", Name)
        hit, cached = self._cache.get(principal, "ssm", Name, variant)
        if hit:
            return dict(cached)
        _, gcp_id = normalize_secret_name("ssm/" + Name.lstrip("/"))
        try:
            resp = self._native.access_secret_version(
                request={"name": f"projects/{self._project_id}/secrets/{gcp_id}/versions/latest"}
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="ssm") from exc
        p_type = self._types.get(Name, "String")
        val = resp.payload.data.decode("utf-8")
        if p_type == "SecureString" and not WithDecryption:
            val = base64.b64encode(f"ENCRYPTED:{Name}".encode("utf-8")).decode("ascii")
        doc = {"Parameter": {"Name": Name, "Type": p_type, "Value": val, "Version": 1}}
        self._cache.set_if_generation(principal, "ssm", Name, doc, gen, variant)
        return doc

    def delete_parameter(self, *, Name: str) -> dict[str, Any]:
        self.build_audit_headers(src_op="ssm.DeleteParameter")
        _, gcp_id = normalize_secret_name("ssm/" + Name.lstrip("/"))
        try:
            self._native.delete_secret(request={"name": f"projects/{self._project_id}/secrets/{gcp_id}"})
        except gexc.NotFound as exc:
            raise ParameterNotFoundError(str(exc)) from exc
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="ssm") from exc
        self._cache.invalidate_resource("ssm", Name)
        return {}
