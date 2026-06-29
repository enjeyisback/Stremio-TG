"""
Access-token verification — NEUTRALISED.

This fork intentionally does NOT use the per-user token / subscription / usage-limit
access-control system from upstream. `verify_token` is therefore a permissive
pass-through: ANY token value in the URL is accepted (e.g. the fixed "public"
token used by this fork), no database lookup is performed, and streaming is never
gated by daily/monthly limits or subscription status.

The function signature and return shape are kept identical to upstream so the
route handlers that `Depends(verify_token)` continue to work unchanged.
"""

# Fixed, human-friendly token used in public stream/addon URLs.
PUBLIC_TOKEN = "public"


async def verify_token(token: str):
    """Permissive pass-through. Returns an 'open access' token_data dict that
    never trips any limit/subscription check downstream."""
    return {
        "token": token,
        "name": "Public",
        "user_id": None,
        "limits": {},
        "usage": {},
        "limit_exceeded": None,
        "limit_video": None,
        "subscription_expired": False,
    }
