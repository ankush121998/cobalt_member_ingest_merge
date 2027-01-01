from __future__ import annotations

import hmac
from dataclasses import dataclass
from typing import Optional, Tuple

from django.conf import settings
from rest_framework import exceptions, permissions
from rest_framework.authentication import BaseAuthentication
from rest_framework.request import Request

from ingest.models import Tenant


@dataclass(frozen=True)
class TenantPrincipal:
    tenant_id: str
    actor: str
    role: str  # "agent" | "admin"

    @property
    def is_authenticated(self) -> bool:
        return True


class TenantTokenAuthentication(BaseAuthentication):
    """
    Authenticates requests via `Authorization: Bearer <token>` and maps the token
    server-side to a tenant_id + role. Fails closed on missing or unknown tokens.
    Tokens in query strings are intentionally rejected so secrets never hit URLs/logs.
    """

    def authenticate(self, request: Request) -> Optional[Tuple[TenantPrincipal, str]]:
        auth_header = request.META.get("HTTP_AUTHORIZATION", "")
        if not auth_header:
            raise exceptions.AuthenticationFailed("Missing Authorization header.")
        parts = auth_header.split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
            raise exceptions.AuthenticationFailed("Authorization header must use Bearer scheme.")

        presented_token = parts[1].strip()
        key_map = settings.TENANT_API_KEYS or {}

        matched_entry = None
        for configured_token, entry in key_map.items():
            if hmac.compare_digest(presented_token, str(configured_token)):
                matched_entry = entry

        if not isinstance(matched_entry, dict):
            raise exceptions.AuthenticationFailed("Invalid credentials.")

        tenant_id = str(matched_entry.get("tenant_id", "")).strip()
        actor = str(matched_entry.get("actor", "api-client")).strip()
        role = str(matched_entry.get("role", "agent")).strip()
        if not tenant_id:
            raise exceptions.AuthenticationFailed("Token is missing tenant binding.")

        if Tenant.objects.filter(tenant_id=tenant_id, is_active=False).exists():
            raise exceptions.AuthenticationFailed("Tenant is inactive.")

        return TenantPrincipal(tenant_id=tenant_id, actor=actor, role=role), "bearer"

    def authenticate_header(self, request: Request) -> str:
        return 'Bearer realm="cobalt-member-ingest"'


class IsAdminRole(permissions.BasePermission):
    def has_permission(self, request: Request, view: object) -> bool:
        user = request.user
        return isinstance(user, TenantPrincipal) and user.role == "admin"
