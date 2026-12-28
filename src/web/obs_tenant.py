"""Tenant authorization for the unified observation HTTP read surface.

RLS in ``bench_obs`` enforces tenant isolation at the database boundary, but the
HTTP layer must also decide which tenant context a caller may select.  This
module is deliberately small and pure so the policy is easy to test and reuse:

* Administrators (``admin`` or ``*`` scope) may select any valid tenant.
* A trusted identity group named ``<BENCH_OBS_TENANT_GROUP_PREFIX><tenant>``
  (default prefix ``obs-tenant:``) explicitly binds the reader to those
  tenants; FACET forwards verified groups in ``x-forwarded-groups``.  When at
  least one such group is present, only those tenants are accessible.
* A reader with no explicit tenant group falls back to the default tenant
  (``BENCH_OBS_DEFAULT_TENANT``, falling back to ``finddata``) so existing
  single-tenant deployments keep working without a group rollout.
* Tenant ids are validated before they reach SQL or audit logs; malformed ids
  fail with ``ValueError`` and unauthorized selections with ``PermissionError``.

Multi-tenant deployments should grant explicit ``obs-tenant:<id>`` groups for
every tenant a reader needs (including the default one when appropriate), or
replace this policy with workspace membership in a later slice.
"""

from __future__ import annotations

import os
import re
from typing import Iterable

from src.bench.obs import store
from src.web.auth.deps import User

DEFAULT_TENANT_ENV = "BENCH_OBS_DEFAULT_TENANT"
TENANT_GROUP_PREFIX_ENV = "BENCH_OBS_TENANT_GROUP_PREFIX"
DEFAULT_TENANT_GROUP_PREFIX = "obs-tenant:"
_TENANT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def default_tenant() -> str:
    value = os.environ.get(DEFAULT_TENANT_ENV, "").strip().lower()
    return value or store.DEFAULT_TENANT


def group_prefix() -> str:
    return os.environ.get(TENANT_GROUP_PREFIX_ENV, "").strip() or DEFAULT_TENANT_GROUP_PREFIX


def validate_tenant_id(tenant: str) -> str:
    text = (tenant or "").strip().lower()
    if not _TENANT_RE.fullmatch(text):
        raise ValueError(
            "invalid tenant_id: expected lowercase letters, digits, '_' or '-' (max 64 chars)"
        )
    return text


def group_tenants(groups: Iterable[str]) -> set[str]:
    prefix = group_prefix().lower()
    tenants: set[str] = set()
    for group in groups or ():
        text = str(group).strip().lower()
        if not text.startswith(prefix):
            continue
        candidate = text[len(prefix):]
        if _TENANT_RE.fullmatch(candidate):
            tenants.add(candidate)
    return tenants


def is_admin(user: User) -> bool:
    scopes = user.scopes or []
    return "*" in scopes or "admin" in scopes


def allowed_tenants(user: User) -> set[str]:
    explicit = group_tenants(user.groups)
    if explicit:
        return explicit
    return {default_tenant()}


def resolve_tenant_for_user(user: User, requested: str | None = None) -> str:
    """Return the authorized tenant id or raise ValueError/PermissionError."""
    target = validate_tenant_id(requested if requested is not None else default_tenant())
    if is_admin(user) or target in allowed_tenants(user):
        return target
    raise PermissionError("tenant access denied")