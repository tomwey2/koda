"""Single-owner authentication guard for Koda API and SSE routes."""

from __future__ import annotations

import hmac

from fastapi import Cookie, Header, HTTPException, Request, status

from koda.config import KodaSettings
from koda.domain.models import OwnerIdentity


def verify_owner_token(settings: KodaSettings, candidate: str | None) -> bool:
    """Constant-time token comparison against KODA_API_TOKEN."""
    expected = settings.api_token.get_secret_value()
    if not expected or not candidate:
        return False
    return hmac.compare_digest(candidate, expected)


async def require_owner(
    request: Request,
    authorization: str | None = Header(default=None),
    koda_session: str | None = Cookie(default=None),
) -> OwnerIdentity:
    """FastAPI dependency enforcing single-owner auth on all protected endpoints."""
    settings: KodaSettings = request.app.state.settings
    token: str | None = None
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    elif koda_session:
        token = koda_session.strip()

    if not verify_owner_token(settings, token):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Owner authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )

    return OwnerIdentity(owner_id=settings.owner_id, channel="web_ui", via="koda")
