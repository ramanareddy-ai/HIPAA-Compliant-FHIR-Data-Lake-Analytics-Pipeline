"""
Role-Based Access Control (RBAC) for HIPAA Data Lakehouse
===========================================================
HIPAA §164.312(a)(1) - Access Control
HIPAA §164.312(a)(2)(i) - Unique User Identification
HIPAA §164.312(a)(2)(ii) - Emergency Access Procedure

Integrates with:
  - AWS Cognito (OAuth 2.0 identity)
  - AWS Lake Formation (column-level access control)
  - IAM role assumption (data access authorization)

Roles:
  DataEngineer  - Full access to Bronze/Silver, read Gold
  DataAnalyst   - Read-only access to Gold (de-identified only)
  Clinician     - Read access to Silver PHI for assigned patients only
  Auditor       - Read-only access to audit logs and metadata
  Admin         - Full administrative access (break-glass)
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from enum import Enum
from functools import wraps
from typing import Callable, Optional, Set

import boto3
import jwt
from jwt import PyJWKClient

logger = logging.getLogger(__name__)


class DataRole(str, Enum):
    DATA_ENGINEER = "data_engineer"
    DATA_ANALYST  = "data_analyst"
    CLINICIAN     = "clinician"
    AUDITOR       = "auditor"
    ADMIN         = "admin"


@dataclass(frozen=True)
class DataPermission:
    layer: str          # bronze | silver | gold | audit
    resource_type: str  # Patient | Claim | Observation | * (wildcard)
    action: str         # read | write | delete | *
    phi_access: bool    # whether PHI columns are accessible


# Default permission matrix per role
ROLE_PERMISSIONS: dict[DataRole, list[DataPermission]] = {
    DataRole.DATA_ENGINEER: [
        DataPermission("bronze", "*", "read",   phi_access=True),
        DataPermission("bronze", "*", "write",  phi_access=True),
        DataPermission("silver", "*", "read",   phi_access=True),
        DataPermission("silver", "*", "write",  phi_access=True),
        DataPermission("gold",   "*", "read",   phi_access=False),
        DataPermission("audit",  "*", "read",   phi_access=False),
    ],
    DataRole.DATA_ANALYST: [
        DataPermission("gold", "*", "read", phi_access=False),  # de-identified only
    ],
    DataRole.CLINICIAN: [
        # Clinicians access Silver PHI for their assigned patients only
        # Patient-level filtering enforced by row-level security in Redshift
        DataPermission("silver", "Patient",     "read", phi_access=True),
        DataPermission("silver", "Claim",       "read", phi_access=True),
        DataPermission("silver", "Observation", "read", phi_access=True),
        DataPermission("silver", "MedicationRequest", "read", phi_access=True),
        DataPermission("gold",   "*",           "read", phi_access=False),
    ],
    DataRole.AUDITOR: [
        DataPermission("audit", "*", "read", phi_access=False),
        DataPermission("gold",  "*", "read", phi_access=False),
    ],
    DataRole.ADMIN: [
        DataPermission("*", "*", "*", phi_access=True),  # break-glass - full access
    ],
}


@dataclass
class UserIdentity:
    """Authenticated user identity from Cognito JWT."""
    user_id: str            # Cognito sub (UUID)
    email: Optional[str]
    roles: Set[DataRole]
    cognito_groups: list[str]
    iam_role_arn: Optional[str]
    token_exp: int

    @classmethod
    def from_jwt(cls, token: str, jwks_uri: str, audience: str) -> "UserIdentity":
        """Validate Cognito JWT and extract identity claims."""
        jwks_client = PyJWKClient(jwks_uri)
        signing_key = jwks_client.get_signing_key_from_jwt(token)

        payload = jwt.decode(
            token,
            signing_key.key,
            algorithms=["RS256"],
            audience=audience,
            options={"require": ["sub", "exp", "iss"]},
        )

        groups = payload.get("cognito:groups", [])
        roles = set()
        for group in groups:
            try:
                roles.add(DataRole(group.lower().replace("-", "_")))
            except ValueError:
                logger.debug("Unknown Cognito group: %s", group)

        return cls(
            user_id=payload["sub"],
            email=payload.get("email"),
            roles=roles,
            cognito_groups=groups,
            iam_role_arn=payload.get("custom:iam_role_arn"),
            token_exp=payload["exp"],
        )


class HIPAAAccessController:
    """
    HIPAA-compliant access control enforcer.

    Validates user permissions before any PHI data operation.
    Integrates with Lake Formation for column-level security.
    """

    def __init__(self, aws_region: str = "us-east-1"):
        self.aws_region = aws_region
        self._lakeformation = boto3.client("lakeformation", region_name=aws_region)
        self._iam = boto3.client("iam", region_name=aws_region)

        # Cognito JWKS for token validation
        self._user_pool_id = os.getenv("COGNITO_USER_POOL_ID", "")
        self._jwks_uri = (
            f"https://cognito-idp.{aws_region}.amazonaws.com/"
            f"{self._user_pool_id}/.well-known/jwks.json"
        )
        self._audience = os.getenv("COGNITO_CLIENT_ID", "")

    def authenticate(self, access_token: str) -> UserIdentity:
        """Validate OAuth 2.0 Bearer token and return user identity."""
        return UserIdentity.from_jwt(access_token, self._jwks_uri, self._audience)

    def authorize(
        self,
        identity: UserIdentity,
        layer: str,
        resource_type: str,
        action: str,
        requires_phi: bool = False,
    ) -> bool:
        """
        Check if the user has permission for the requested data operation.
        Returns True if authorized, raises PermissionError otherwise.
        """
        for role in identity.roles:
            permissions = ROLE_PERMISSIONS.get(role, [])
            for perm in permissions:
                layer_match   = perm.layer in ("*", layer)
                resource_match = perm.resource_type in ("*", resource_type)
                action_match  = perm.action in ("*", action)
                phi_ok        = not requires_phi or perm.phi_access

                if layer_match and resource_match and action_match and phi_ok:
                    logger.info(
                        "RBAC_AUTHORIZED user=%s role=%s layer=%s resource=%s action=%s phi=%s",
                        identity.user_id, role.value, layer, resource_type, action, requires_phi
                    )
                    return True

        logger.warning(
            "RBAC_DENIED user=%s roles=%s layer=%s resource=%s action=%s phi=%s",
            identity.user_id, [r.value for r in identity.roles],
            layer, resource_type, action, requires_phi
        )
        raise PermissionError(
            f"User {identity.user_id} (roles: {[r.value for r in identity.roles]}) "
            f"is not authorized to {action} {resource_type} in {layer} layer "
            f"(phi_required={requires_phi}). "
            f"HIPAA §164.312(a)(1) access control enforced."
        )

    def assume_data_role(self, identity: UserIdentity, layer: str) -> dict:
        """
        Return temporary AWS credentials for data access via role assumption.
        Returns STS credentials scoped to the appropriate IAM role for the layer.
        """
        sts = boto3.client("sts", region_name=self.aws_region)
        environment = os.getenv("ENVIRONMENT", "dev")

        role_map = {
            DataRole.DATA_ENGINEER: f"hipaa-glue-role-{environment}",
            DataRole.DATA_ANALYST:  f"hipaa-analyst-{environment}",
            DataRole.AUDITOR:       f"hipaa-auditor-role-{environment}",
        }

        # Find highest-privilege role mapping
        assumed_role = None
        for role in [DataRole.ADMIN, DataRole.DATA_ENGINEER, DataRole.DATA_ANALYST, DataRole.AUDITOR]:
            if role in identity.roles and role in role_map:
                assumed_role = role_map[role]
                break

        if not assumed_role:
            raise PermissionError(f"No data access role found for user {identity.user_id}")

        account_id = os.getenv("AWS_ACCOUNT_ID", "")
        role_arn = f"arn:aws:iam::{account_id}:role/{assumed_role}"

        response = sts.assume_role(
            RoleArn=role_arn,
            RoleSessionName=f"hipaa-{identity.user_id[:8]}-{layer}",
            DurationSeconds=3600,
            Tags=[
                {"Key": "UserId", "Value": identity.user_id},
                {"Key": "DataLayer", "Value": layer},
                {"Key": "HIPAAAccess", "Value": "true"},
            ]
        )

        return response["Credentials"]


def require_phi_authorization(
    layer: str,
    resource_type: str,
    action: str = "read",
    requires_phi: bool = False,
):
    """
    Decorator for functions that access PHI data.
    Expects the decorated function to have an `identity: UserIdentity` kwarg.

    Usage:
        @require_phi_authorization(layer="silver", resource_type="Patient", requires_phi=True)
        def get_patient(patient_id: str, identity: UserIdentity):
            ...
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, identity: UserIdentity, **kwargs):
            controller = HIPAAAccessController()
            controller.authorize(identity, layer, resource_type, action, requires_phi)
            return func(*args, identity=identity, **kwargs)
        return wrapper
    return decorator
