"""Bearer-token verification for the Streamable HTTP transport."""

from __future__ import annotations

import hmac

from mcp.server.auth.provider import AccessToken

from rabbitmq_mcp.config import BearerToken


class StaticBearerVerifier:
    """Verify opaque bearer tokens from configuration using constant-time compare.

    Suitable for simple deployments behind TLS. For enterprise SSO, supply a
    different ``TokenVerifier`` (e.g. JWT/introspection) — see docs/security.
    """

    def __init__(self, tokens: list[BearerToken]) -> None:
        self._tokens = tokens

    async def verify_token(self, token: str) -> AccessToken | None:
        match: BearerToken | None = None
        for t in self._tokens:  # no early exit: avoid timing differences
            if hmac.compare_digest(t.token.get_secret_value(), token):
                match = t
        if match is None:
            return None
        return AccessToken(token=token, client_id=match.client_id, scopes=match.scopes)
