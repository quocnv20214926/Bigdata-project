"""Recommendation API (FastAPI).

Endpoints (contract: common/models.py):
  GET /recommend/{user_id}?k=10
  GET /similar/{product_id}?k=10
  GET /trending?k=10                (global)
  GET /trending/{category_id}?k=10
  GET /health
  GET /metrics                      (Prometheus, week 7; not part of the contract)

API_MODE=redis (week 5, default in Docker): RedisRepository, real batch and
               real-time data with fallback (serving/app/redis_repository.py).
API_MODE=mock  (week 2): fake data from MockRepository, no Redis needed.

Run locally from the repository root:
  uvicorn serving.app.main:app --reload --port 8000
then open http://localhost:8000/docs
"""

from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response
from redis.exceptions import RedisError

from common import CONTRACT_VERSION
from common.config import settings
from common.models import HealthResponse, RecommendResponse, SimilarResponse, TrendingResponse
from serving.app import metrics
from serving.app.redis_repository import RedisRepository
from serving.app.repository import MockRepository, Repository
from serving.app.storefront import router as storefront_router
from common.local_accounts import init_db

API_MODE = os.getenv("API_MODE", "mock").lower()
K_QUERY = Query(10, ge=1, le=50, description="number of items to return")


def build_repository(redis_client) -> Repository:
    if API_MODE == "mock":
        return MockRepository(redis_ping=redis_client.ping if redis_client else None)
    if API_MODE == "redis":
        return RedisRepository(redis_client)
    raise RuntimeError(f"unknown API_MODE={API_MODE!r} (use redis or mock)")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    redis_client = None
    try:
        import redis.asyncio as aioredis

        redis_client = aioredis.Redis(
            host=settings.redis_host, port=settings.redis_port, db=settings.redis_db,
            socket_connect_timeout=0.5, socket_timeout=0.5, decode_responses=True,
        )
    except ImportError:
        pass
    app.state.repo = build_repository(redis_client)
    yield
    if redis_client is not None:
        await redis_client.aclose()


app = FastAPI(
    title="E-commerce Recommendation API",
    version=CONTRACT_VERSION,
    description=f"Lambda Architecture recommender. Mode: **{API_MODE}**.",
    lifespan=lifespan,
)
app.include_router(storefront_router, tags=["local shop"])


@app.exception_handler(RedisError)
async def redis_unavailable(request: Request, exc: RedisError):
    # Redis down or too slow: a clear 503 instead of a 500 with a stack trace.
    return JSONResponse(status_code=503, content={"detail": f"Redis unavailable: {type(exc).__name__}"})


@app.middleware("http")
async def add_timing_headers(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    response.headers["X-Process-Time-Ms"] = f"{elapsed * 1000:.2f}"
    response.headers["X-API-Mode"] = API_MODE
    route = request.scope.get("route")
    path = getattr(route, "path", "unmatched")        # template, e.g. /recommend/{user_id}
    if path != "/metrics":
        metrics.observe(path, request.method, response.status_code, elapsed)
    return response


def repo(request: Request) -> Repository:
    return request.app.state.repo


@app.get("/recommend/{user_id}", response_model=RecommendResponse, tags=["recommendations"])
async def recommend(user_id: int, request: Request, k: int = K_QUERY):
    response = await repo(request).recommend(user_id, k)
    metrics.observe_recommendation(response)
    return response


@app.get("/similar/{product_id}", response_model=SimilarResponse, tags=["recommendations"])
async def similar(product_id: int, request: Request, k: int = K_QUERY):
    return await repo(request).similar(product_id, k)


@app.get("/trending", response_model=TrendingResponse, tags=["trending"])
async def trending_global(request: Request, k: int = K_QUERY):
    return await repo(request).trending(None, k)


@app.get("/trending/{category_id}", response_model=TrendingResponse, tags=["trending"])
async def trending_category(category_id: int, request: Request, k: int = K_QUERY):
    return await repo(request).trending(category_id, k)


@app.get("/health", response_model=HealthResponse, tags=["ops"])
async def health(request: Request):
    return await repo(request).health()


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics():
    body, content_type = metrics.render()
    return Response(content=body, media_type=content_type)
