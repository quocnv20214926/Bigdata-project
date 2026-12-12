"""Local customer storefront backed by the existing recommendation pipeline."""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from common import local_accounts as accounts
from common.schemas import Event

router = APIRouter()
WEB_DIR = Path(__file__).resolve().parents[1] / "web"
COOKIE = "lambdarec_session"
ADMIN_UI_URL = os.getenv("ADMIN_UI_URL", "http://localhost:8501")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_EVENTS", "events")
_publish_lock = threading.Lock()
_producer = None


class Credentials(BaseModel):
    username: str
    password: str


class Interaction(BaseModel):
    product_id: int = Field(gt=0)
    event_type: str


def current_user(request: Request) -> dict:
    user = accounts.account_from_token(request.cookies.get(COOKIE))
    if not user:
        raise HTTPException(status_code=401, detail="Please log in.")
    return user


def check_csrf(request: Request, user: dict) -> None:
    if request.headers.get("x-csrf-token") != user["csrf_token"]:
        raise HTTPException(status_code=403, detail="Invalid request token.")


def public_user(user: dict) -> dict:
    return {"username": user["username"], "role": user["role"],
            "recsys_user_id": user["recsys_user_id"], "csrf_token": user["csrf_token"]}


def producer():
    global _producer
    if _producer is None:
        from confluent_kafka import Producer
        _producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP,
                              "client.id": "local-storefront", "message.timeout.ms": 5000,
                              "acks": "all"})
    return _producer


def publish_pending(event_id: int) -> bool:
    """Retry locally stored events; leave failures pending for the next request."""
    with _publish_lock, accounts.connect() as db:
        # The API has multiple workers. Only one may send the pending batch.
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute("SELECT id,payload FROM events WHERE published=0 ORDER BY id LIMIT 50").fetchall()
        delivered: set[int] = set()
        p = producer()
        for row in rows:
            pending_id = int(row["id"])
            payload = row["payload"]
            uid = json.loads(payload)["user_id"]
            p.produce(KAFKA_TOPIC, key=str(uid), value=payload,
                      on_delivery=lambda err, _msg, eid=pending_id: delivered.add(eid) if err is None else None)
        p.flush(8)
        if delivered:
            db.executemany("UPDATE events SET published=1 WHERE id=?", [(eid,) for eid in delivered])
        return bool(db.execute("SELECT published FROM events WHERE id=?", (event_id,)).fetchone()[0])


async def product_attributes(request: Request, product_id: int) -> dict:
    redis = request.app.state.repo.r
    # Match the feed's field-by-field fallback for incomplete product records.
    pipe = redis.pipeline(transaction=False)
    pipe.hgetall(f"rt:prod:{product_id}")
    pipe.hgetall(f"batch:prod:{product_id}")
    realtime, attrs = await pipe.execute()
    attrs.update({key: value for key, value in realtime.items() if value not in (None, "")})
    if not attrs:
        raise HTTPException(status_code=404, detail="Product not in the local demo catalogue.")
    return attrs


async def event_time(request: Request) -> datetime:
    # Historical replay is from 2019. Follow its event clock for this local demo.
    value = await request.app.state.repo.r.hget("rt:meta:stream", "events_max_event_time")
    if value:
        return Event.parse_time(value) + timedelta(seconds=1)
    return datetime.now(timezone.utc)


async def record_event(request: Request, user: dict, product_id: int, kind: str) -> dict:
    attrs = await product_attributes(request, product_id)
    stamp = await event_time(request)
    now = int(time.time())
    with accounts.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        previous = db.execute("SELECT event_time FROM events WHERE account_id=? ORDER BY id DESC LIMIT 1",
                              (user["id"],)).fetchone()
        if previous:
            last = datetime.fromisoformat(previous["event_time"].replace("Z", "+00:00"))
            stamp = max(stamp, last + timedelta(seconds=1))
        event = Event(
            event_time=stamp, event_type=kind, product_id=product_id,
            category_id=int(attrs.get("category_id") or 0),
            category_code=attrs.get("category_code") or None, brand=attrs.get("brand") or None,
            price=float(attrs.get("price") or 0), user_id=int(user["recsys_user_id"]),
            user_session=f"web-{user['id']}",
        )
        cur = db.execute("INSERT INTO events(account_id,product_id,event_type,event_time,created_at,payload) "
                         "VALUES(?,?,?,?,?,?)",
                         (user["id"], product_id, kind, stamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
                          now, event.to_json()))
        event_id = cur.lastrowid
        if kind == "cart":
            db.execute("INSERT OR IGNORE INTO cart VALUES(?,?,?)", (user["id"], product_id, now))
        elif kind in ("purchase", "remove_from_cart"):
            db.execute("DELETE FROM cart WHERE account_id=? AND product_id=?", (user["id"], product_id))
        if kind == "purchase":
            db.execute("INSERT INTO orders(account_id,product_id,created_at) VALUES(?,?,?)",
                       (user["id"], product_id, now))
    try:
        published = await run_in_threadpool(publish_pending, event_id)
    except Exception:
        published = False
    return {"id": event_id, "event_type": kind, "product_id": product_id,
            "event_time": stamp.strftime("%Y-%m-%dT%H:%M:%SZ"), "published": published}


@router.get("/shop", response_class=HTMLResponse)
def shop():
    # A cached script from an older build can render a different language.
    html = (WEB_DIR / "index.html").read_text(encoding="utf-8-sig")
    for asset in ("site.js", "site.css"):
        version = hashlib.sha256((WEB_DIR / asset).read_bytes()).hexdigest()[:16]
        url = f"/shop/{asset}"
        html = html.replace(f'"{url}"', f'"{url}?v={version}"')
    return HTMLResponse(html, headers={"Cache-Control": "no-cache"})


@router.get("/shop/site.css")
async def css():
    return FileResponse(WEB_DIR / "site.css", media_type="text/css",
                        headers={"Cache-Control": "no-cache"})


@router.get("/shop/site.js")
async def js():
    return FileResponse(WEB_DIR / "site.js", media_type="text/javascript",
                        headers={"Cache-Control": "no-cache"})


@router.post("/shop/api/login")
async def login(body: Credentials):
    user = accounts.authenticate(body.username, body.password)
    if not user:
        raise HTTPException(status_code=401, detail="Invalid username or password.")
    token, csrf = accounts.new_session(user["id"])
    response = JSONResponse({"username": user["username"], "role": user["role"],
                             "csrf_token": csrf,
                             "redirect": (f"{ADMIN_UI_URL}/?ticket={accounts.new_admin_ticket(user['id'])}"
                                          if user["role"] == "admin" else "/shop")})
    response.set_cookie(COOKIE, token, httponly=True, secure=False, samesite="lax",
                        max_age=accounts.SESSION_SECONDS, path="/")
    return response


@router.post("/shop/api/register")
async def register(body: Credentials):
    try:
        user = accounts.register(body.username, body.password)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    token, csrf = accounts.new_session(user["id"])
    response = JSONResponse({"username": user["username"], "role": "customer",
                             "recsys_user_id": user["recsys_user_id"], "csrf_token": csrf,
                             "redirect": "/shop"})
    response.set_cookie(COOKIE, token, httponly=True, secure=False, samesite="lax",
                        max_age=accounts.SESSION_SECONDS, path="/")
    return response


@router.post("/shop/api/logout")
async def logout(request: Request):
    user = current_user(request)
    check_csrf(request, user)
    accounts.end_session(request.cookies.get(COOKIE))
    response = JSONResponse({"ok": True})
    response.delete_cookie(COOKIE, path="/")
    return response


@router.get("/shop/api/me")
async def me(request: Request):
    return public_user(current_user(request))


@router.get("/shop/api/admin-ticket")
async def admin_ticket(request: Request):
    user = current_user(request)
    if user["role"] != "admin":
        raise HTTPException(status_code=403, detail="Admin account required.")
    return {"redirect": f"{ADMIN_UI_URL}/?ticket={accounts.new_admin_ticket(user['id'])}"}


@router.get("/shop/api/feed")
async def feed(request: Request):
    user = current_user(request)
    if user["role"] != "customer":
        raise HTTPException(status_code=403, detail="Customer account required.")
    repo = request.app.state.repo
    return {"recommendations": await repo.recommend(int(user["recsys_user_id"]), 12),
            "trending": await repo.trending(None, 12)}


@router.get("/shop/api/product/{product_id}")
async def product(request: Request, product_id: int):
    current_user(request)
    attrs = await product_attributes(request, product_id)
    similar = await request.app.state.repo.similar(product_id, 6)
    return {"product_id": product_id, "attributes": attrs, "similar": similar}


@router.post("/shop/api/events")
async def interaction(request: Request, body: Interaction):
    user = current_user(request)
    if user["role"] != "customer":
        raise HTTPException(status_code=403, detail="Customer account required.")
    check_csrf(request, user)
    if body.event_type not in ("view", "cart", "remove_from_cart", "purchase"):
        raise HTTPException(status_code=400, detail="Unsupported event type.")
    return await record_event(request, user, body.product_id, body.event_type)


@router.get("/shop/api/activity")
async def activity(request: Request):
    user = current_user(request)
    with accounts.connect() as db:
        events = db.execute("SELECT product_id,event_type,event_time,created_at,published,payload FROM events "
                            "WHERE account_id=? ORDER BY id DESC LIMIT 20", (user["id"],)).fetchall()
        cart = db.execute("""
            SELECT c.product_id, (
                SELECT e.payload FROM events e
                WHERE e.account_id=c.account_id AND e.product_id=c.product_id AND e.event_type='cart'
                ORDER BY e.id DESC LIMIT 1
            ) AS payload
            FROM cart c WHERE c.account_id=? ORDER BY c.added_at DESC
        """, (user["id"],)).fetchall()
        orders = db.execute("SELECT product_id,created_at FROM orders WHERE account_id=? ORDER BY id DESC LIMIT 10",
                            (user["id"],)).fetchall()
    # Older items may no longer be in the feed. Only expose product fields.
    products = {}
    for row in events + cart:
        product_id = row["product_id"]
        if product_id in products or not row["payload"]:
            continue
        payload = json.loads(row["payload"])
        products[product_id] = {"product_id": product_id, "brand": payload.get("brand"),
                                "category_code": payload.get("category_code")}
    return {"products": list(products.values()),
            "events": [{k: row[k] for k in row.keys() if k != "payload"} for row in events],
            "cart": [x["product_id"] for x in cart],
            "orders": [dict(x) for x in orders]}
