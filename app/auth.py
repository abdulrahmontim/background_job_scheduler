import base64
import binascii
import secrets

from starlette.datastructures import Headers
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from app.config import get_settings

USERNAME = "admin"


def is_allowed(authorization: str) -> bool:
    """Check an HTTP Basic "Authorization" header."""
    scheme, _, encoded = authorization.partition(" ")
    if scheme.lower() != "basic":
        return False
    try:
        username, _, password = base64.b64decode(encoded).partition(b":")
    except binascii.Error:
        return False

    # compare_digest takes the same time however much of the guess is right.
    right_user = secrets.compare_digest(username, USERNAME.encode())
    right_password = secrets.compare_digest(password, get_settings().DASHBOARD_PASSWORD.encode())
    return right_user and right_password


class PasswordMiddleware:
    """Asks for the password on every request: dashboard, API and docs.

    The browser shows its own login window and then sends the password with
    each request, including the live metrics stream.
    """

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        if not get_settings().DASHBOARD_PASSWORD:
            # Forgetting the setting must not leave the dashboard open.
            response = PlainTextResponse("DASHBOARD_PASSWORD is not set on the server.", status_code=503)
        elif is_allowed(Headers(scope=scope).get("authorization", "")):
            response = self.app
        else:
            response = PlainTextResponse(
                "Password required.",
                status_code=401,
                headers={"WWW-Authenticate": 'Basic realm="Job Scheduler", charset="UTF-8"'},
            )
        await response(scope, receive, send)
