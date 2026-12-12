from __future__ import annotations

import hashlib
import os
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field, field_validator

from cairn.server import db

router = APIRouter(prefix="/api/auth", tags=["auth"])

# Sessions are process-local and do not survive server restarts.
_AUTH_LOCK = threading.Lock()
_SESSIONS: dict[str, dict] = {}
_CAPTCHAS: dict[str, tuple[str, float]] = {}
_CAPTCHA_TTL = 300
_MAX_CAPTCHAS = 1024
_SESSION_TTL = 6 * 86400  # 6 days
_DUMMY_SALT = "cairn-auth-timing-salt"


def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _hash_password(password: str, salt: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), 100000).hex()


def _ensure_users_table() -> None:
    with db.get_conn() as conn:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS web_users (
                id TEXT PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                password_salt TEXT NOT NULL,
                created_at TEXT NOT NULL
            )"""
        )


def _cleanup_locked(now: float) -> None:
    expired = [k for k, v in list(_SESSIONS.items()) if now - v["at"] > _SESSION_TTL]
    for k in expired:
        _SESSIONS.pop(k, None)
    expired_c = [k for k, (_, t) in list(_CAPTCHAS.items()) if now - t > _CAPTCHA_TTL]
    for k in expired_c:
        _CAPTCHAS.pop(k, None)


def _cleanup() -> None:
    with _AUTH_LOCK:
        _cleanup_locked(time.time())


def _consume_captcha(captcha_id: str, answer: str) -> bool:
    now = time.time()
    with _AUTH_LOCK:
        _cleanup_locked(now)
        expected = _CAPTCHAS.pop(captcha_id, None)
    if not expected:
        return False
    expected_answer, created_at = expected
    if now - created_at > _CAPTCHA_TTL:
        return False
    return secrets.compare_digest(answer.strip(), expected_answer)


def current_user(request: Request) -> dict | None:
    now = time.time()
    token = request.cookies.get("rabbit_session")
    with _AUTH_LOCK:
        _cleanup_locked(now)
        if not token or token not in _SESSIONS:
            return None
        return _SESSIONS[token]["user"]


class RegisterRequest(BaseModel):
    username: str = Field(min_length=2, max_length=64)
    password: str = Field(min_length=8, max_length=128)
    captcha_id: str = ""
    captcha_answer: str = ""

    @field_validator("username")
    @classmethod
    def clean_username(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 2:
            raise ValueError("username must contain at least 2 non-space characters")
        return cleaned


class LoginRequest(BaseModel):
    username: str
    password: str
    captcha_id: str = ""
    captcha_answer: str = ""


@router.get("/captcha")
def get_captcha():
    captcha_id = secrets.token_hex(16)
    a, b = secrets.randbelow(9) + 1, secrets.randbelow(9) + 1
    question = f"{a} + {b} = ?"
    now = time.time()
    with _AUTH_LOCK:
        _cleanup_locked(now)
        if len(_CAPTCHAS) >= _MAX_CAPTCHAS:
            oldest = min(_CAPTCHAS.items(), key=lambda item: item[1][1])[0]
            _CAPTCHAS.pop(oldest, None)
        _CAPTCHAS[captcha_id] = (str(a + b), now)
    return {"captcha_id": captcha_id, "question": question}


@router.post("/register")
def register(body: RegisterRequest, response: Response):
    allow_raw = os.environ.get("CAIRN_ALLOW_REGISTRATION")
    if allow_raw is not None and allow_raw.strip().lower() in {"0", "false", "no"}:
        raise HTTPException(403, "Registration is disabled")
    if not _consume_captcha(body.captcha_id, body.captcha_answer):
        raise HTTPException(400, "Invalid captcha")
    _ensure_users_table()
    salt = secrets.token_hex(16)
    password_hash = _hash_password(body.password, salt)
    user_id = f"user_{secrets.token_hex(8)}"
    try:
        with db.get_conn() as conn:
            conn.execute(
                "INSERT INTO web_users(id,username,password_hash,password_salt,created_at) VALUES(?,?,?,?,?)",
                (user_id, body.username, password_hash, salt, _utcnow()),
            )
    except sqlite3.IntegrityError:
        raise HTTPException(409, "Username already exists")
    token = secrets.token_hex(32)
    user_payload = {"id": user_id, "username": body.username}
    with _AUTH_LOCK:
        _SESSIONS[token] = {"user": user_payload, "at": time.time()}
    response.set_cookie("rabbit_session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL)
    return {"accepted": True, "user": user_payload}


@router.post("/login")
def login(body: LoginRequest, response: Response):
    if not _consume_captcha(body.captcha_id, body.captcha_answer):
        raise HTTPException(400, "Invalid captcha")
    _ensure_users_table()
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, username, password_hash, password_salt FROM web_users WHERE username=?",
            (body.username,),
        ).fetchone()
    if not row:
        _hash_password(body.password, _DUMMY_SALT)
        raise HTTPException(401, "Invalid credentials")
    if not secrets.compare_digest(_hash_password(body.password, row["password_salt"]), row["password_hash"]):
        raise HTTPException(401, "Invalid credentials")
    token = secrets.token_hex(32)
    user_payload = {"id": row["id"], "username": row["username"]}
    with _AUTH_LOCK:
        _SESSIONS[token] = {"user": user_payload, "at": time.time()}
    response.set_cookie("rabbit_session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL)
    return {"accepted": True, "user": user_payload}


@router.get("/me")
def me(request: Request):
    user = current_user(request)
    if not user:
        raise HTTPException(401, "Not authenticated")
    return user


@router.post("/logout")
def logout(request: Request, response: Response):
    token = request.cookies.get("rabbit_session")
    if token:
        with _AUTH_LOCK:
            _SESSIONS.pop(token, None)
    response.delete_cookie("rabbit_session")
    return {"accepted": True}
