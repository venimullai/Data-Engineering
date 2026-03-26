"""
Challenge 3 — The Intake: Flaky REST API Server
Simulates Fabrikam's e-commerce API with intentional flakiness:
  - 15% chance of 500 error per request
  - 10% chance of 429 rate limit per request  
  - 5% chance of truncated/partial JSON response
  - Cursor-based pagination over in-memory data
  
Run: uvicorn ingestion.rest_api_server:app --port 8765
"""

import os
import json
import random
import time
from typing import Optional

try:
    from fastapi import FastAPI, Query, Response
    from fastapi.responses import JSONResponse, PlainTextResponse
    import uvicorn
    _FASTAPI_AVAILABLE = True
except ImportError:
    _FASTAPI_AVAILABLE = False

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def load_ecommerce_data():
    src = os.path.join(BASE, "data", "sources", "ecommerce", "customers.json")
    if os.path.exists(src):
        with open(src, "r", encoding="utf-8") as f:
            return json.load(f)
    return []

if _FASTAPI_AVAILABLE:
    app = FastAPI(title="Fabrikam E-Commerce API (Simulated)")
    _DATA = []

    @app.on_event("startup")
    def load_data():
        global _DATA
        _DATA = load_ecommerce_data()
        print(f"[API] Loaded {len(_DATA)} e-commerce customer records")

    @app.get("/customers")
    def get_customers(
        cursor: Optional[str] = Query(None),
        limit: int = Query(100, le=500),
    ):
        # Simulate flakiness
        r = random.random()
        if r < 0.10:
            return Response(status_code=429, content="Rate limit exceeded. Retry after 5s",
                           headers={"Retry-After": "5"})
        if r < 0.25:
            return Response(status_code=500, content="Internal Server Error")
        
        # Pagination
        page_size = min(limit, 100)
        start = int(cursor) if cursor and cursor.isdigit() else 0
        page = _DATA[start:start + page_size]
        next_cursor = str(start + page_size) if start + page_size < len(_DATA) else None

        result = {"data": page, "next_cursor": next_cursor, "total": len(_DATA)}

        # 5% chance of partial/truncated JSON (simulates network cut)
        if random.random() < 0.05:
            full_json = json.dumps(result)
            truncated = full_json[:len(full_json) // 2]
            return PlainTextResponse(content=truncated, status_code=200,
                                     media_type="application/json")

        return JSONResponse(content=result)

    @app.get("/health")
    def health():
        return {"status": "ok", "records": len(_DATA)}


if __name__ == "__main__":
    if not _FASTAPI_AVAILABLE:
        print("FastAPI not installed. Run: pip install fastapi uvicorn")
    else:
        uvicorn.run("ingestion.rest_api_server:app", host="0.0.0.0", port=8765, reload=False)
