"""
Authentication, Session Management, Password Hashing (scrypt), Cookie Helpers,
and Sliding-Window Login Rate Limiting for GOLD BTC TERMINAL.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import threading
import time
import uuid
from typing import Any
from urllib.parse import quote, unquote

from db import AnalyticsRepository

SESSION_COOKIE_NAME = "gbt_session"
SESSION_TTL_MS = 7 * 24 * 60 * 60 * 1000  # 7 days

DEFAULT_ADMIN_EMAIL = (os.environ.get("TERMINAL_DEFAULT_USER") or "maswaeecom@gmail.com").strip().lower()
DEFAULT_ADMIN_PASSWORD = os.environ.get("TERMINAL_DEFAULT_PASSWORD") or "Admin@12345"


def hash_password(password: str, salt_hex: str | None = None) -> str:
    salt = salt_hex or secrets.token_hex(16)
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt.encode("utf-8"),
        n=16384,
        r=8,
        p=1,
        dklen=64,
    ).hex()
    return f"{salt}:{derived}"


def verify_password(password: str, stored_hash: str) -> bool:
    parts = stored_hash.split(":")
    if len(parts) != 2:
        return False
    salt, original_hex = parts
    if not salt or not original_hex:
        return False
    try:
        original_bytes = bytes.fromhex(original_hex)
    except ValueError:
        return False
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt.encode("utf-8"),
        n=16384,
        r=8,
        p=1,
        dklen=64,
    )
    if len(derived) != len(original_bytes):
        return False
    return hmac.compare_digest(derived, original_bytes)


def parse_cookie_header(cookie_header: str | None) -> dict[str, str]:
    out: dict[str, str] = {}
    if not cookie_header:
        return out
    for part in cookie_header.split(";"):
        idx = part.find("=")
        if idx <= 0:
            continue
        key = part[:idx].strip()
        val = part[idx + 1 :].strip()
        if key:
            try:
                out[key] = unquote(val)
            except Exception:
                out[key] = val
    return out


def extract_session_token(headers: Any) -> str | None:
    auth_header = headers.get("Authorization") or headers.get("authorization")
    if isinstance(auth_header, str) and auth_header.startswith("Bearer "):
        token = auth_header[7:].strip()
        if token:
            return token
    cookie_header = headers.get("Cookie") or headers.get("cookie")
    cookies = parse_cookie_header(cookie_header)
    tok = cookies.get(SESSION_COOKIE_NAME)
    return tok if tok else None


def build_session_cookie_string(token: str, max_age_sec: int, is_https: bool) -> str:
    parts = [
        f"{SESSION_COOKIE_NAME}={quote(token, safe='')}",
        "Path=/",
        "HttpOnly",
        f"Max-Age={max_age_sec}",
    ]
    if is_https:
        parts.extend(["SameSite=None", "Secure"])
    else:
        parts.append("SameSite=Lax")
    return "; ".join(parts)


class LoginRateLimiter:
    """Sliding-window rate limiter on login attempts per client IP."""

    def __init__(self, max_attempts: int = 25, window_sec: float = 60.0) -> None:
        self._max_attempts = max_attempts
        self._window_sec = window_sec
        self._lock = threading.Lock()
        self._attempts: dict[str, list[float]] = {}

    def allow(self, ip: str) -> bool:
        now = time.monotonic()
        cutoff = now - self._window_sec
        with self._lock:
            hist = [t for t in self._attempts.get(ip, []) if t > cutoff]
            if len(hist) >= self._max_attempts:
                self._attempts[ip] = hist
                return False
            hist.append(now)
            self._attempts[ip] = hist
            return True


class AuthManager:
    def __init__(self, repo: AnalyticsRepository) -> None:
        self.repo = repo
        self.rate_limiter = LoginRateLimiter()
        self._ensure_default_admin_user()

    def _ensure_default_admin_user(self) -> None:
        existing = self.repo.get_user_by_email(DEFAULT_ADMIN_EMAIL)
        if not existing:
            now = int(time.time() * 1000)
            self.repo.create_user(
                {
                    "id": f"usr:{uuid.uuid4()}",
                    "email": DEFAULT_ADMIN_EMAIL,
                    "role": "admin",
                    "passwordHash": hash_password(DEFAULT_ADMIN_PASSWORD),
                    "createdAt": now,
                    "lastLoginAt": None,
                }
            )

    def login(self, email_or_username: str, password: str) -> dict[str, Any] | None:
        normalized_email = email_or_username.strip().lower()
        if not normalized_email or not password:
            return None

        record = self.repo.get_user_by_email(normalized_email)
        now = int(time.time() * 1000)

        if not record or not verify_password(password, record["passwordHash"]):
            self.repo.log_audit(
                {
                    "id": f"audit:auth:{now}:{secrets.token_hex(3)}",
                    "category": "AUTH",
                    "action": "LOGIN_FAILED",
                    "actor": normalized_email or "anonymous",
                    "details": f"Failed login attempt for {normalized_email}",
                    "severity": "warning",
                    "timestamp": now,
                }
            )
            return None

        self.repo.delete_expired_sessions(now)
        token = secrets.token_hex(32)
        expires_at = now + SESSION_TTL_MS

        session = {
            "token": token,
            "userId": record["id"],
            "email": record["email"],
            "role": record["role"],
            "createdAt": now,
            "expiresAt": expires_at,
        }
        self.repo.create_session(session)
        self.repo.update_user_last_login(record["id"], now)
        self.repo.log_audit(
            {
                "id": f"audit:auth:{now}:{secrets.token_hex(3)}",
                "category": "AUTH",
                "action": "LOGIN_SUCCESS",
                "actor": record["email"],
                "details": f"Authenticated session created for {record['email']}",
                "severity": "info",
                "timestamp": now,
            }
        )

        return {
            "user": {
                "id": record["id"],
                "email": record["email"],
                "role": record["role"],
                "createdAt": record["createdAt"],
                "lastLoginAt": now,
            },
            "token": token,
            "expiresAt": expires_at,
        }

    def verify_session(self, token: str | None) -> dict[str, Any] | None:
        if not token or not isinstance(token, str):
            return None
        trimmed = token.strip()
        if not trimmed:
            return None
        session = self.repo.get_session_by_token(trimmed)
        if not session:
            return None

        now = int(time.time() * 1000)
        if session["expiresAt"] <= now:
            self.repo.delete_session(session["token"])
            return None

        user = self.repo.get_user_by_email(session["email"])
        if not user:
            return None

        return {
            "id": user["id"],
            "email": user["email"],
            "role": user["role"],
            "createdAt": user["createdAt"],
            "lastLoginAt": user["lastLoginAt"],
        }

    def logout(self, token: str | None) -> bool:
        if not token or not isinstance(token, str):
            return False
        trimmed = token.strip()
        if not trimmed:
            return False
        session = self.repo.get_session_by_token(trimmed)
        deleted = self.repo.delete_session(trimmed)
        if deleted:
            now = int(time.time() * 1000)
            self.repo.log_audit(
                {
                    "id": f"audit:auth:{now}:{secrets.token_hex(3)}",
                    "category": "AUTH",
                    "action": "LOGOUT",
                    "actor": (session or {}).get("email") or "session",
                    "details": f"Session revoked for {(session or {}).get('email') or 'user'}",
                    "severity": "info",
                    "timestamp": now,
                }
            )
        return deleted

    @staticmethod
    def is_authorized_mt5_token(headers: Any) -> tuple[bool, int, str]:
        api_token = os.environ.get("TERMINAL_API_TOKEN", "").strip()
        if not api_token:
            return (True, 200, "")
        auth_header = headers.get("Authorization") or headers.get("authorization")
        if not isinstance(auth_header, str) or not auth_header.startswith("Bearer "):
            return (False, 401, "Unauthorized: Bearer token required for sensitive endpoint")
        supplied = auth_header[7:]
        if not hmac.compare_digest(supplied, api_token):
            return (False, 403, "Forbidden: Invalid API token")
        return (True, 200, "")
