from __future__ import annotations

import hashlib
import os
import secrets
import sqlite3
import time
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field

from cairn.server import db

router = APIRouter(prefix="/api/auth", tags=["auth"])

# Sessions are process-local and do not survive server restarts.
_SESSIONS: dict[str, dict] = {}
_CAPTCHAS: dict[str, tuple[str, float]] = {}
_CAPTCHA_TTL = 300
_SESSION_TTL = 6 * 86400  # 6 hours minimum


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


def _cleanup() -> None:
    now = time.time()
    expired = [k for k, v in _SESSIONS.items() if now - v["at"] > _SESSION_TTL]
    for k in expired:
        _SESSIONS.pop(k, None)
    expired_c = [k for k, (_, t) in _CAPTCHAS.items() if now - t > _CAPTCHA_TTL]
    for k in expired_c:
        _CAPTCHAS.pop(k, None)


def current_user(request: Request) -> dict | None:
    _cleanup()
    token = request.cookies.get("rabbit_session")
    if not token or token not in _SESSIONS:
        return None
    return _SESSIONS[token]["user"]


class RegisterRequest(BaseModel):
    username: str = Field(min_length=2, max_length=64)
    password: str = Field(min_length=8, max_length=128)
    captcha_id: str = ""
    captcha_answer: str = ""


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
    _CAPTCHAS[captcha_id] = (str(a + b), time.time())
    return {"captcha_id": captcha_id, "question": question}


@router.post("/register")
def register(body: RegisterRequest):
    _ensure_users_table()
    expected = _CAPTCHAS.get(body.captcha_id)
    if not expected or body.captcha_answer.strip() != expected[0]:
        raise HTTPException(400, "Invalid captcha")
    _CAPTCHAS.pop(body.captcha_id, None)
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
    return {"accepted": True, "user": {"id": user_id, "username": body.username}}


@router.post("/login")
def login(body: LoginRequest, response: Response):
    _cleanup()
    expected = _CAPTCHAS.get(body.captcha_id)
    if not expected or body.captcha_answer.strip() != expected[0]:
        raise HTTPException(400, "Invalid captcha")
    _CAPTCHAS.pop(body.captcha_id, None)
    _ensure_users_table()
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, username, password_hash, password_salt FROM web_users WHERE username=?",
            (body.username,),
        ).fetchone()
    if not row:
        raise HTTPException(401, "Invalid credentials")
    if _hash_password(body.password, row["password_salt"]) != row["password_hash"]:
        raise HTTPException(401, "Invalid credentials")
    token = secrets.token_hex(32)
    _SESSIONS[token] = {"user": {"id": row["id"], "username": row["username"]}, "at": time.time()}
    response.set_cookie("rabbit_session", token, httponly=True, samesite="lax", max_age=_SESSION_TTL)
    return {"accepted": True, "user": {"id": row["id"], "username": row["username"]}}


@router.get("/me")
def me(request: Request):
    user = current_user(request)
    if not user:
        raise HTTPException(401, "Not authenticated")
    return {"accepted": True, "user": user}


@router.post("/logout")
def logout(request: Request, response: Response):
    token = request.cookies.get("rabbit_session")
    if token:
        _SESSIONS.pop(token, None)
    response.delete_cookie("rabbit_session")
    return {"accepted": True}
