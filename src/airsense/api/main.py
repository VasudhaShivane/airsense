"""FastAPI service: the 'serving layer'. Three identical copies of this run behind nginx."""
from __future__ import annotations

import os
import socket
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request, Response

from airsense.config import get_settings
from airsense.api.cache import Cache
from airsense.api.data_access import make_backend

HOSTNAME = os.getenv("HOSTNAME", socket.gethostname())


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = get_settings()
    app.state.cache = Cache(s.redis_url, s.cache_ttl_seconds)
    app.state.backend = make_backend(s)
    yield


app = FastAPI(title="AirSense API", version="1.0.0", lifespan=lifespan)


@app.middleware("http")
async def add_server_header(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Served-By"] = HOSTNAME  # shows load balancing at work
    return response


def _cached(request: Request, response: Response, key: str, loader):
    value, hit = request.app.state.cache.get_or_set(key, loader)
    response.headers["X-Cache"] = "HIT" if hit else "MISS"
    return value


@app.get("/health")
def health(request: Request):
    return {"status": "ok", "redis": request.app.state.cache.ping(), "backend": get_settings().data_backend}


@app.get("/aqi/latest")
def latest_all(request: Request, response: Response):
    return _cached(request, response, "latest:all", lambda: request.app.state.backend.latest())


@app.get("/aqi/latest/{city}")
def latest_city(city: str, request: Request, response: Response):
    rows = _cached(request, response, f"latest:{city.lower()}", lambda: request.app.state.backend.latest(city))
    if not rows:
        raise HTTPException(404, f"No data for city '{city}'")
    return rows[0]


@app.get("/aqi/{city}/trend")
def trend(city: str, request: Request, response: Response, hours: int = Query(24, ge=1, le=168)):
    return _cached(request, response, f"trend:{city.lower()}:{hours}",
                   lambda: request.app.state.backend.trend(city, hours))


@app.get("/alerts")
def alerts(request: Request, response: Response, limit: int = Query(20, ge=1, le=200)):
    return _cached(request, response, f"alerts:{limit}", lambda: request.app.state.backend.alerts(limit))
