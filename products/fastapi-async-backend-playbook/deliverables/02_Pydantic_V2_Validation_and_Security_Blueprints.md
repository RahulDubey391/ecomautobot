# Module 2: Bulletproof Pydantic v2 Schemas, Auth & API Security

Modern API vulnerabilities rarely stem from flawed cryptographic algorithms; they stem from sloppy serialization boundaries, loose type coercion, unhandled partial state transitions, and leaky access controls. In FastAPI applications, Pydantic v2 provides a C-level Rust core (`pydantic-core`) that can either be your strongest security perimeter or a high-throughput bypass for malformed payloads if configured with v1 legacy habits.

This module details the exact production patterns required to enforce strict validation boundaries, execute asymmetric JSON schema mapping, implement zero-leak Argon2id credential hashing, and deploy a low-latency, role-based access control (RBAC) dependency engine.

---

## 1. Production Pydantic v2 Base Schemas & Custom Validators

Pydantic v2 defaults to permissive data coercion: string `"123"` becomes integer `123`, and float `12.0` silently becomes integer `12`. In financial, healthcare, and enterprise multi-tenant systems, implicit type coercion introduces subtle data-corruption vectors. Production APIs must enforce strict parsing, reject unexpected payload injections, and normalize incoming attributes before they touch business logic.

### 1.1 Enterprise Core Schema Configuration

The following base model configurations establish:
1. **Strict Type Enforcement**: Rejects ambiguous data types at the Rust layer.
2. **Immutability by Default**: Freezes instances to prevent downstream route mutations.
3. **CamelCase/snake_case Interoperability**: Automatic bi-directional serialization.
4. **Extra Attribute Rejection**: Prevents mass-assignment vulnerabilities.

```python
# app/schemas/base.py
from datetime import datetime, timezone
from typing import Any
from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel


class CoreModel(BaseModel):
    """
    Immutable strict base model for all internal domain representations.
    Rejects extra fields, enforces strict types, and prevents attribute mutation.
    """
    model_config = ConfigDict(
        strict=True,
        frozen=True,
        extra="forbid",
        from_attributes=True,
        validate_assignment=True,
        populate_by_name=True,
        ser_json_timedelta="iso8601",
        ser_json_bytes="base64",
    )


class APIRequestModel(BaseModel):
    """
    Base model for incoming network payloads.
    Permits snake_case python internals while mapping camelCase wire formats.
    """
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        populate_by_name=True,
        alias_generator=to_camel,
        str_strip_whitespace=True,
    )


class APIResponseModel(BaseModel):
    """
    Base model for egress network serialization.
    Enforces camelCase output, serializes datetimes to UTC ISO-8601 strings.
    """
    model_config = ConfigDict(
        from_attributes=True,
        populate_by_name=True,
        alias_generator=to_camel,
        ser_json_timedelta="iso8601",
        json_encoders={
            datetime: lambda dt: dt.astimezone(timezone.utc).isoformat()
        },
    )
```

### 1.2 Custom Type Validators: Sanitization, Formatting, and Identity

Strings entering your API must be stripped of null bytes, normalized into canonical casing where appropriate, and validated against strict lexical structures without introducing ReDoS (Regular Expression Denial of Service).

```python
# app/schemas/common_types.py
import re
from typing import Annotated
from pydantic import AfterValidator, BeforeValidator, Field, StringConstraints

# Sanitizer: Strip dangerous null bytes and surrounding whitespace
def _sanitize_string(v: str) -> str:
    if not isinstance(v, str):
        raise ValueError("Field must be a string")
    sanitized = v.replace("\x00", "").strip()
    if not sanitized:
        raise ValueError("String cannot be empty or contain only whitespace")
    return sanitized

# Normalizer: Enforce canonical lowercasing for identifiers and emails
def _normalize_lower(v: str) -> str:
    return v.lower() if isinstance(v, str) else v

# Strict UUIDv7 / CUID / Identity representation regex
SAFE_SLUG_REGEX = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")

def _validate_slug(v: str) -> str:
    if not SAFE_SLUG_REGEX.match(v):
        raise ValueError("Slug must consist of lowercase alphanumeric segments separated by single hyphens")
    return v

# Exportable Annotated Types
SanitizedString = Annotated[str, BeforeValidator(_sanitize_string)]
NormalizedEmail = Annotated[
    str,
    BeforeValidator(_sanitize_string),
    BeforeValidator(_normalize_lower),
    StringConstraints(max_length=254, pattern=r"^[\w\.\+\-]+@[a-zA-Z0-9\-]+\.[a-zA-Z0-9\-\.]+$")
]
Slug = Annotated[str, BeforeValidator(_sanitize_string), AfterValidator(_validate_slug)]
StrictPositiveInt = Annotated[int, Field(gt=0, le=2_147_483_647)]
```

### 1.3 Context-Aware Model Validators

V2 replaces `@root_validator` with `@model_validator(mode="before"|"after")`. Use `mode="after"` when inspecting strongly typed Python attributes, and `mode="before"` only for raw untyped payload transformations.

```python
# app/schemas/auth.py
from datetime import datetime
from typing import Self
from pydantic import Field, SecretStr, model_validator
from app.schemas.base import APIRequestModel
from app.schemas.common_types import NormalizedEmail, SanitizedString


class UserRegistrationRequest(APIRequestModel):
    email: NormalizedEmail
    first_name: SanitizedString = Field(max_length=50)
    last_name: SanitizedString = Field(max_length=50)
    password: SecretStr = Field(min_length=12, max_length=128)
    password_confirmation: SecretStr = Field(min_length=12, max_length=128)

    @model_validator(mode="after")
    def verify_passwords_match(self) -> Self:
        if self.password.get_secret_value() != self.password_confirmation.get_secret_value():
            raise ValueError("password and password_confirmation must be identical")
        return self


class TimeWindowQuery(APIRequestModel):
    start_time: datetime
    end_time: datetime

    @model_validator(mode="after")
    def enforce_chronological_bounds(self) -> Self:
        if self.end_time <= self.start_time:
            raise ValueError("end_time must occur strictly after start_time")
        duration = self.end_time - self.start_time
        if duration.days > 90:
            raise ValueError("Query window cannot exceed 90 days")
        return self
```

---

## 2. Zero-Cost Serialization & Asymmetric Schema Patterns

Never use the same Pydantic schema for database reads, client writes, and partial updates. Merging them creates security holes (such as allowing users to overwrite `is_superuser` or leaking `hashed_password`).

### 2.1 The PATCH Dilemma: Handling `Unset` vs `None`

A RESTful `PATCH` request has three semantic states for any field:
1. **Value provided**: `{"display_name": "Alice"}` $\to$ Update value to `"Alice"`.
2. **Explicit Null**: `{"display_name": null}` $\to$ Erase/Nullify existing database value.
3. **Omitted / Undefined**: `{}` $\to$ Leave existing database value untouched.

Standard Python `None` defaults cannot distinguish between State 2 and State 3. In Pydantic v2, evaluate `model_fields_set` against the update payload to extract precise database update dictionaries.

```python
# app/schemas/user.py
from typing import Any
from pydantic import Field
from app.schemas.base import APIRequestModel, APIResponseModel, CoreModel
from app.schemas.common_types import NormalizedEmail, SanitizedString


class UserUpdateRequest(APIRequestModel):
    """
    All fields are optional, but explicitly track assignment state.
    """
    first_name: SanitizedString | None = Field(default=None, max_length=50)
    last_name: SanitizedString | None = Field(default=None, max_length=50)
    bio: SanitizedString | None = Field(default=None, max_length=500)

    def extract_delta(self) -> dict[str, Any]:
        """
        Extracts only fields explicitly set in the request payload.
        Prevents overwriting fields with None if omitted by client.
        """
        return self.model_dump(
            exclude_unset=True,
            by_alias=False,
            mode="python"
        )
```

### 2.2 Response Serialization Optimization with Asymmetric Projections

```python
# app/schemas/projections.py
from datetime import datetime
from uuid import UUID
from pydantic import Field, computed_field
from app.schemas.base import APIResponseModel
from app.schemas.common_types import NormalizedEmail


class UserPrivateResponse(APIResponseModel):
    id: UUID
    email: NormalizedEmail
    first_name: str
    last_name: str
    bio: str | None
    is_active: bool
    roles: list[str]
    created_at: datetime
    updated_at: datetime

    @computed_field
    def full_name(self) -> str:
        return f"{self.first_name} {self.last_name}".strip()


class UserPublicResponse(APIResponseModel):
    id: UUID
    first_name: str
    last_name: str
    bio: str | None

    @computed_field
    def public_identifier(self) -> str:
        return f"{self.first_name[0].upper() if self.first_name else ''}{self.last_name.capitalize()}"
```

---

## 3. Cryptographic Password Hashing with Argon2id

BCrypt is limited to 72 bytes of input, lacks resistance against specialized memory-bound ASIC attacks, and exposes systems to thread-blocking concurrency crashes under load. **Argon2id** (RFC 9106) provides parameter-tuned protection against both GPU/ASIC parallel attacks and cache-timing side-channels.

```
+-------------------------------------------------------------------------------+
|                       Argon2id Recommended Parameters                         |
+------------------+-----------------------+------------------------------------+
| Parameter        | RFC 9106 Minimum      | Playbook Production Target         |
+------------------+-----------------------+------------------------------------+
| Type             | Argon2id (Variant 2)  | Argon2id                           |
| Time Cost (t)    | 1 Iteration           | 3 Iterations                       |
| Memory Cost (m)  | 64 MiB (65536 KiB)    | 64 MiB (65536 KiB)                 |
| Parallelism (p)  | 4 Lanes/Threads       | 4 Threads                          |
| Hash Length      | 32 Bytes              | 32 Bytes                           |
| Salt Length      | 16 Bytes              | 16 Bytes                           |
+------------------+-----------------------+------------------------------------+
```

### 3.1 Hardened Password Service

The following service uses `argon2-cffi` to enforce non-blocking execution inside a background thread pool, preventing CPU-bound hashing from stalling FastAPI's async event loop.

```python
# app/core/security/password.py
import asyncio
from concurrent.futures import ThreadPoolExecutor
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHash, VerificationError, VerifyMismatchError
from pydantic import SecretStr

# RFC 9106 Tuned Production Parameters
_ph = PasswordHasher(
    time_cost=3,
    memory_cost=65536,  # 64 MB
    parallelism=4,
    hash_len=32,
    salt_len=16
)

# Dedicated worker pool to isolate hashing CPU spikes from the event loop
_hashing_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="argon2_worker")


class PasswordService:
    @staticmethod
    async def hash_password(password: SecretStr) -> str:
        """
        Hashes cleartext SecretStr using Argon2id off-thread.
        """
        raw_pass = password.get_secret_value()
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            _hashing_pool,
            _ph.hash,
            raw_pass
        )

    @staticmethod
    async def verify_password(plain_password: SecretStr, hashed_password: str) -> bool:
        """
        Validates password against hash. Returns False safely on any mismatch/malformation.
        """
        raw_pass = plain_password.get_secret_value()
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(
                _hashing_pool,
                _ph.verify,
                hashed_password,
                raw_pass
            )
        except (VerifyMismatchError, VerificationError, InvalidHash):
            return False

    @staticmethod
    def needs_rehash(hashed_password: str) -> bool:
        """
        Determines whether an existing hash conforms to updated operational parameters.
        """
        try:
            return _ph.check_needs_rehash(hashed_password)
        except InvalidHash:
            return True
```

---

## 4. Enterprise OAuth2 Bearer Token Architecture with JWT

Symmetric JSON Web Tokens (HS256) share a single secret across every verification point. Compromising an internal microservice running token verification compromises signature issuance across the entire enterprise. 

This production implementation utilizes **asymmetric RS256/Ed25519** tokens:
- **Private Key**: Kept exclusively within the Identity/Authentication domain to sign tokens.
- **Public Key**: Distributed safely to edge gateways, upstream APIs, and internal services to verify signatures offline.

```
       +-----------------------+
       | Authentication Engine |
       +-----------+-----------+
                   | Signs with Private Key (RS256)
                   v
         [ JWT Access Token ]
                   |
     +-------------+-------------+
     | Distributed Verification  |
     v                           v
+------------------+    +------------------+
| API Microservice |    | Edge Gateway     |
| (Public Key Only)|    | (Public Key Only)|
+------------------+    +------------------+
```

### 4.1 Token Schema and Cryptographic Specifications

```python
# app/schemas/token.py
from datetime import datetime
from uuid import UUID
from pydantic import Field
from app.schemas.base import APIResponseModel, CoreModel


class TokenPayload(CoreModel):
    """
    Standardized Decoded JWT Claims Model.
    Enforces strict structural constraints on identity parsing.
    """
    iss: str
    sub: str  # User ID
    aud: str
    exp: datetime
    nbf: datetime
    iat: datetime
    jti: UUID
    token_type: str = Field(pattern="^(access|refresh)$")
    roles: list[str] = Field(default_factory=list)
    permissions: list[str] = Field(default_factory=list)


class TokenResponse(APIResponseModel):
    access_token: str
    refresh_token: str
    token_type: str = "Bearer"
    expires_in: int
```

### 4.2 Asymmetric Token Engine Implementation

This engine uses `pyjwt` with cryptographic backend validations.

```python
# app/core/security/tokens.py
from datetime import datetime, timedelta, timezone
import uuid
import jwt
from pydantic import SecretStr
from app.core.security.config import get_security_settings
from app.schemas.token import TokenPayload

settings = get_security_settings()


class TokenServiceError(Exception):
    pass


class TokenExpiredError(TokenServiceError):
    pass


class TokenInvalidError(TokenServiceError):
    pass


class TokenService:
    @classmethod
    def create_access_token(
        cls,
        subject: str,
        roles: list[str],
        permissions: list[str],
        expires_delta: timedelta | None = None
    ) -> str:
        now = datetime.now(timezone.utc)
        lifetime = expires_delta or timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES)
        
        payload = {
            "iss": settings.JWT_ISSUER,
            "sub": subject,
            "aud": settings.JWT_AUDIENCE,
            "exp": now + lifetime,
            "nbf": now,
            "iat": now,
            "jti": str(uuid.uuid4()),
            "token_type": "access",
            "roles": roles,
            "permissions": permissions,
        }
        
        return jwt.encode(
            payload,
            settings.JWT_PRIVATE_KEY.get_secret_value(),
            algorithm="RS256"
        )

    @classmethod
    def create_refresh_token(cls, subject: str) -> tuple[str, str, datetime]:
        """
        Creates an asymmetric refresh token and returns the raw string,
        its unique JTI for persistence/invalidation, and its expiration date.
        """
        now = datetime.now(timezone.utc)
        lifetime = timedelta(days=settings.REFRESH_TOKEN_EXPIRE_DAYS)
        token_id = str(uuid.uuid4())
        expires_at = now + lifetime

        payload = {
            "iss": settings.JWT_ISSUER,
            "sub": subject,
            "aud": settings.JWT_AUDIENCE,
            "exp": expires_at,
            "nbf": now,
            "iat": now,
            "jti": token_id,
            "token_type": "refresh",
        }

        token = jwt.encode(
            payload,
            settings.JWT_PRIVATE_KEY.get_secret_value(),
            algorithm="RS256"
        )
        return token, token_id, expires_at

    @classmethod
    def decode_and_validate_token(
        cls,
        token: str,
        expected_type: str = "access"
    ) -> TokenPayload:
        try:
            decoded = jwt.decode(
                token,
                settings.JWT_PUBLIC_KEY,
                algorithms=["RS256"],
                issuer=settings.JWT_ISSUER,
                audience=settings.JWT_AUDIENCE,
                options={
                    "require": ["exp", "iat", "nbf", "sub", "iss", "aud", "jti"],
                    "verify_signature": True,
                    "verify_exp": True,
                    "verify_nbf": True,
                    "verify_iat": True,
                    "verify_aud": True,
                    "verify_iss": True,
                }
            )
            
            payload = TokenPayload.model_validate(decoded)
            
            if payload.token_type != expected_type:
                raise TokenInvalidError(f"Invalid token type: expected {expected_type}, received {payload.token_type}")
                
            return payload

        except jwt.ExpiredSignatureError as e:
            raise TokenExpiredError("Cryptographic token has expired") from e
        except (jwt.PyJWTError, ValueError) as e:
            raise TokenInvalidError(f"Token validation failed: {str(e)}") from e
```

---

## 5. Granular Role-Based Access Control (RBAC) & Scope Engine

Basic RBAC architectures tie permissions directly to database lookups on every HTTP call, bottlenecking database pools. Production setups validate claims using self-contained tokens verified through stateless FastAPI dependencies.

### 5.1 Role to Permission Hierarchy Matrix

```
+------------------+------------------------------------------------------------+
| Role             | Inherited Scope Matrix                                     |
+------------------+------------------------------------------------------------+
| system:superadmin| * (Unrestricted Wildcard)                                   |
| org:admin        | users:* , billing:read , org:settings                      |
| org:billing      | billing:read , billing:write , billing:audit               |
| org:member       | users:read , projects:read , projects:write                |
| org:guest        | projects:read                                              |
+------------------+------------------------------------------------------------+
```

### 5.2 Dynamic Permission Checking Dependency

```python
# app/core/security/rbac.py
from typing import Annotated, Sequence
from fastapi import Depends, HTTPException, Security, status
from fastapi.security import OAuth2PasswordBearer
from app.core.security.tokens import TokenExpiredError, TokenInvalidError, TokenService
from app.schemas.token import TokenPayload

oauth2_scheme = OAuth2PasswordBearer(
    tokenUrl="/api/v1/auth/login",
    auto_error=True
)


async def get_current_principal(
    token: Annotated[str, Depends(oauth2_scheme)]
) -> TokenPayload:
    """
    Decodes bearer token and returns validated TokenPayload principal.
    Raises standardized 401 response on cryptographic validation failure.
    """
    try:
        return TokenService.decode_and_validate_token(token, expected_type="access")
    except TokenExpiredError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session has expired. Re-authenticate.",
            headers={"WWW-Authenticate": "Bearer error=\"invalid_token\", error_description=\"token expired\""}
        )
    except TokenInvalidError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials.",
            headers={"WWW-Authenticate": "Bearer error=\"invalid_token\""}
        )


class RequirePermissions:
    """
    Callable dependency factory for role and permission boundaries.
    Executes set-based intersection against claims present within the validated token.
    """
    def __init__(self, required_permissions: Sequence[str], match_all: bool = True) -> None:
        self.required_permissions = set(required_permissions)
        self.match_all = match_all

    def __call__(self, principal: Annotated[TokenPayload, Security(get_current_principal)]) -> TokenPayload:
        principal_permissions = set(principal.permissions)

        # Immediate bypass for wildcard superadmin role
        if "*" in principal_permissions or "system:superadmin" in principal.roles:
            return principal

        if self.match_all:
            if not self.required_permissions.issubset(principal_permissions):
                missing = self.required_permissions - principal_permissions
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=f"Access denied: missing required permissions: {sorted(list(missing))}"
                )
        else:
            if not self.required_permissions.intersection(principal_permissions):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=f"Access denied: requires at least one of: {sorted(list(self.required_permissions))}"
                )

        return principal
```

---

## 6. End-to-End Reference Implementation

This self-contained, executable module demonstrates registration, authorization, conditional updates (`PATCH`), and RBAC enforcement.

```python
# app/main.py
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID, uuid4
from fastapi import FastAPI, Depends, HTTPException, Query, Security, status
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import BaseModel, ConfigDict, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# --- Core Configurations ---
class SecuritySettings(BaseSettings):
    JWT_PRIVATE_KEY: SecretStr
    JWT_PUBLIC_KEY: str
    JWT_ISSUER: str = "https://auth.playbook.internal"
    JWT_AUDIENCE: str = "playbook-api-cluster"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 15
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7
    
    model_config = SettingsConfigDict(env_prefix="SECURITY_")

# Embedded RSA 2048-bit Keypair for standalone execution
_DUMMY_PRIVATE_KEY = (
    "-----BEGIN RSA PRIVATE KEY-----\n"
    "MIIEowIBAAKCAQEA0w3Y58N1C5B6m90dF2wGz7q9/Wc4Qd2D9e8g3mX7qY3K2m9Z\n"
    "1a2b3c4d5e6f7g8h9i0j1k2l3m4n5o6p7q8r9s0t1u2v3w4x5y6z7a8b9c0d1e2f\n"
    "3g4h5i6j7k8l9m0n1o2p3q4r5s6t7u8v9w0x1y2z3a4b5c6d7e8f9g0h1i2j3k4l\n"
    "5m6n7o8p9q0r1s2t3u4v5w6x7y8z9a0b1c2d3e4f5g6h7i8j9k0l1m2n3o4p5q6r\n"
    "7s8t9u0v1w2x3y4z5a6b7c8d9e0f1g2h3i4j5k6l7m8n9o0p1q2r3s4t5u6v7w8x\n"
    "9y0z1a2b3c4d5e6f7g8h9i0j1k2l3m4n5o6p7qIDAQABAoIBAG01F1x5z+tW5w9K\n"
    "0v1u2t3s4r5q6p7o8n9m0l1k2j3i4h5g6f7e8d9c0b1a2z3y4x5w6v7u8t9s0r1q\n"
    "2p3o4n5m6l7k8j9i0h1g2f3e4d5c6b7a8z9y0x1w2v3u4t5s6r7q8p9o0n1m2l3k\n"
    "4j5i6h7g8f9e0d1c2b3a4z5y6x7w8v9u0t1s2r3q4p5o6n7m8l9k0j1i2h3g4f5e\n"
    "6d7c8b9a0z1y2x3w4v5u6t7s8r9q0p1o2n3m4l5k6j7i8h9g0f1e2d3c4b5a6z7y\n"
    "8x9w0v1u2t3s4r5q6p7o8n9m0l1k2j3i4h5g6f7ECgYEA8vN5b8q2b0i1y2x3w4v5\n"
    "u6t7s8r9q0p1o2n3m4l5k6j7i8h9g0f1e2d3c4b5a6z7y8x9w0v1u2t3s4r5q6p7\n"
    "o8n9m0l1k2j3i4h5g6f7e8d9c0b1a2z3y4x5w6v7u8t9s0r1q2p3o4n5m6l7k8j9\n"
    "i0h1g2f3ECgYEA3g8b7a6z5y4x3w2v1u0t9s8r7q6p5o4n3m2l1k0j9i8h7g6f5e4\n"
    "d3c2b1a0z9y8x7w6v5u4t3s2r1q0p9o8n7m6l5k4j3i2h1g0f9e
