"""Small persistent account store shared by the local shop and admin demo.

Historical REES46 IDs are demo personas, not real identities. Never use this
module as a public authentication service without a production security review.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import time
from pathlib import Path

DB_PATH = Path(os.getenv("WEB_DB_PATH", "/app/state/web.sqlite3"))
DEMO_IDS = (512698113, 529147636, 518806322, 555502167, 551316488, 529365373)
PBKDF2_ROUNDS = 240_000
SESSION_SECONDS = 7 * 24 * 3600


def connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA foreign_keys=ON")
    return db


def password_hash(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ROUNDS)
    return f"pbkdf2_sha256${PBKDF2_ROUNDS}${salt.hex()}${digest.hex()}"


def password_matches(password: str, stored: str) -> bool:
    try:
        algo, rounds, salt, expected = stored.split("$")
        if algo != "pbkdf2_sha256":
            return False
        actual = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), int(rounds))
        return hmac.compare_digest(actual, bytes.fromhex(expected))
    except (ValueError, TypeError):
        return False


def init_db() -> None:
    with connect() as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS accounts (
              id INTEGER PRIMARY KEY, username TEXT NOT NULL UNIQUE COLLATE NOCASE,
              password_hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('customer','admin')),
              recsys_user_id INTEGER UNIQUE, created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
              token_hash TEXT PRIMARY KEY, account_id INTEGER NOT NULL REFERENCES accounts(id),
              csrf_token TEXT NOT NULL, expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS events (
              id INTEGER PRIMARY KEY, account_id INTEGER NOT NULL REFERENCES accounts(id),
              product_id INTEGER NOT NULL, event_type TEXT NOT NULL,
              event_time TEXT NOT NULL, created_at INTEGER NOT NULL,
              payload TEXT NOT NULL, published INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS cart (
              account_id INTEGER NOT NULL REFERENCES accounts(id), product_id INTEGER NOT NULL,
              added_at INTEGER NOT NULL, PRIMARY KEY(account_id, product_id)
            );
            CREATE TABLE IF NOT EXISTS orders (
              id INTEGER PRIMARY KEY, account_id INTEGER NOT NULL REFERENCES accounts(id),
              product_id INTEGER NOT NULL, created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS admin_tickets (
              token_hash TEXT PRIMARY KEY, account_id INTEGER NOT NULL REFERENCES accounts(id),
              expires_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_events_account ON events(account_id, id DESC);
            CREATE INDEX IF NOT EXISTS idx_orders_account ON orders(account_id, id DESC);
        """)
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM accounts LIMIT 1").fetchone() is None:
            now = int(time.time())
            demo_hash = password_hash("1")
            db.execute("INSERT INTO accounts(username,password_hash,role,created_at) VALUES(?,?,?,?)",
                       ("admin", demo_hash, "admin", now))
            for uid in DEMO_IDS:
                db.execute("INSERT INTO accounts(username,password_hash,role,recsys_user_id,created_at) "
                           "VALUES(?,?,?,?,?)", (f"demo_{uid}", demo_hash, "customer", uid, now))


def account_by_username(username: str):
    with connect() as db:
        row = db.execute("SELECT * FROM accounts WHERE username=?", (username.strip(),)).fetchone()
        return dict(row) if row else None


def authenticate(username: str, password: str):
    account = account_by_username(username)
    return account if account and password_matches(password, account["password_hash"]) else None


def register(username: str, password: str):
    username = username.strip()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{2,31}", username):
        raise ValueError("Username must be 3-32 characters: letters, digits or underscore.")
    if len(password) < 6:
        raise ValueError("New account password must have at least 6 characters.")
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        now = int(time.time())
        try:
            cur = db.execute("INSERT INTO accounts(username,password_hash,role,created_at) VALUES(?,?,?,?)",
                             (username, password_hash(password), "customer", now))
        except sqlite3.IntegrityError as exc:
            raise ValueError("Username already exists.") from exc
        # A reserved 32-bit range: Spark ALS requires signed 32-bit numeric IDs.
        recsys_id = 2_000_000_000 + cur.lastrowid
        if recsys_id > 2_147_483_647:
            raise ValueError("Demo user ID range exhausted.")
        db.execute("UPDATE accounts SET recsys_user_id=? WHERE id=?", (recsys_id, cur.lastrowid))
        row = db.execute("SELECT * FROM accounts WHERE id=?", (cur.lastrowid,)).fetchone()
        return dict(row)


def new_session(account_id: int) -> tuple[str, str]:
    token, csrf = secrets.token_urlsafe(32), secrets.token_urlsafe(24)
    with connect() as db:
        db.execute("INSERT INTO sessions VALUES(?,?,?,?)",
                   (hashlib.sha256(token.encode()).hexdigest(), account_id, csrf,
                    int(time.time()) + SESSION_SECONDS))
    return token, csrf


def account_from_token(token: str | None):
    if not token:
        return None
    with connect() as db:
        row = db.execute("SELECT a.*,s.csrf_token FROM sessions s JOIN accounts a ON a.id=s.account_id "
                         "WHERE s.token_hash=? AND s.expires_at>?",
                         (hashlib.sha256(token.encode()).hexdigest(), int(time.time()))).fetchone()
        return dict(row) if row else None


def end_session(token: str | None) -> None:
    if token:
        with connect() as db:
            db.execute("DELETE FROM sessions WHERE token_hash=?", (hashlib.sha256(token.encode()).hexdigest(),))


def new_admin_ticket(account_id: int) -> str:
    ticket = secrets.token_urlsafe(32)
    with connect() as db:
        db.execute("INSERT INTO admin_tickets VALUES(?,?,?)",
                   (hashlib.sha256(ticket.encode()).hexdigest(), account_id, int(time.time()) + 60))
    return ticket


def consume_admin_ticket(ticket: str):
    digest = hashlib.sha256(ticket.encode()).hexdigest()
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT a.id,a.username FROM admin_tickets t JOIN accounts a ON a.id=t.account_id "
                         "WHERE t.token_hash=? AND t.expires_at>? AND a.role='admin'",
                         (digest, int(time.time()))).fetchone()
        db.execute("DELETE FROM admin_tickets WHERE token_hash=?", (digest,))
        return dict(row) if row else None
