"""Ask GeoPulse: natural-language questions mapped onto approved analytical functions."""

from __future__ import annotations

import threading
import time
from collections import deque

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from src.api.common import envelope, handle_errors
from src.db.conn import fetch_all
from src.nlq.engine import INTENTS, ask

router = APIRouter(prefix="/ask", tags=["ask geopulse"])
_hits: dict[str, deque] = {}
_lock = threading.Lock()
RATE = 30   # questions per minute per client


class AskRequest(BaseModel):
    question: str = Field(..., min_length=3, max_length=500,
                          examples=["Which five areas recorded the most incidents last month?"])
    use_llm: bool = Field(False, description="optional LLM intent classifier (needs ANTHROPIC_API_KEY); "
                                             "it can only pick an approved intent, never write SQL")


def _rate_limit(client: str) -> None:
    now = time.time()
    with _lock:
        q = _hits.setdefault(client, deque())
        while q and now - q[0] > 60:
            q.popleft()
        if len(q) >= RATE:
            raise HTTPException(429, detail={"code": "rate_limited", "message": f"max {RATE} questions per minute"})
        q.append(now)


@router.post("", summary="Ask a question in everyday English")
def ask_question(req: AskRequest, request: Request):
    _rate_limit(request.client.host if request.client else "unknown")
    with handle_errors():
        res = ask(req.question, req.use_llm)
    return envelope(res, origin=res.get("data_origin"), sources=res.get("sources", []))


@router.get("/intents", summary="Supported question types")
def intents():
    return envelope([{"intent": k, "description": v[0], "requires": v[2], "visualization": v[3]}
                     for k, v in INTENTS.items()], origin=None)


@router.get("/log", summary="Recent questions and how they were handled")
def log(limit: int = 50):
    with handle_errors():
        rows = fetch_all("SELECT * FROM nlq_log ORDER BY id DESC LIMIT %s", (min(limit, 500),))
    return envelope(rows, origin=None)
