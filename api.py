

import csv
import json
import sqlite3
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles


# Project paths
ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "staged.sqlite"
RESULTS = ROOT / "output" / "results.json"
CELLS = ROOT / "data" / "cells.csv"

HANDOVER = "NOC-1473"


# Create FastAPI application
app = FastAPI(
    title="Network Monitoring API",
    docs_url=None,
    redoc_url=None,
    openapi_url=None
)


# 1. Handle HTTP errors
@app.exception_handler(HTTPException)
async def http_error_handler(request: Request, exc: HTTPException):
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "handover_ref": HANDOVER,
            "error": str(exc.detail)
        }
    )


# 2. Handle invalid request parameters
@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content={
            "handover_ref": HANDOVER,
            "error": "Invalid request parameters"
        }
    )


# 3. Handle unexpected errors
@app.exception_handler(Exception)
async def error_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=500,
        content={
            "handover_ref": HANDOVER,
            "error": "Internal server error"
        }
    )


# Common response format
def response(data):
    return {"handover_ref": HANDOVER, **data}


# Get pipeline results
def get_results():
    if not RESULTS.exists():
        raise HTTPException(
            status_code=503,
            detail="Run pipeline first"
        )

    return json.loads(
        RESULTS.read_text(encoding="utf-8")
    )


# Get database connection
def get_connection():
    if not DB.exists():
        raise HTTPException(
            status_code=503,
            detail="Pipeline database missing"
        )

    return sqlite3.connect(DB)


# 4. Summary API
@app.get("/api/summary")
def summary():
    data = get_results()

    keys = [
        "raw_rows",
        "clean_readings",
        "total_traffic_gb",
        "unplanned_incidents",
        "mean_prb_percent",
        "workers",
        "rows_per_second"
    ]

    return response({
        key: data.get(key) for key in keys
    })


# 5. Incidents API
@app.get("/api/incidents")
def incidents():
    data = get_results()
    items = data.get("incident_details", [])

    return response({
        "total": len(items),
        "unplanned": sum(not x["planned"] for x in items),
        "planned": sum(x["planned"] for x in items),
        "items": items
    })


# 6. Sleeping cells API
@app.get("/api/sleeping-cells")
def sleeping_cells():
    data = get_results()

    return response({
        "total": len(data.get("sleeping_cells", [])),
        "cells": data.get("sleeping_cells", [])
    })


# 7. Timestamps API
@app.get("/api/timestamps")
def timestamps():
    con = get_connection()

    try:
        rows = con.execute(
            "SELECT DISTINCT ts FROM readings ORDER BY ts"
        ).fetchall()

        return response({
            "timestamps": [r[0] for r in rows]
        })

    finally:
        con.close()


# 8. Heatmap API
@app.get("/api/heatmap")
def heatmap(
    ts: str = Query(
        ...,
        description="Exact UTC interval timestamp"
    )
):

    if not CELLS.exists():
        raise HTTPException(
            status_code=503,
            detail="Cell mapping missing"
        )

    metadata = {}

    with open(
        CELLS,
        newline="",
        encoding="utf-8-sig"
    ) as f:
        for row in csv.DictReader(f):
            metadata[row["cell_id"]] = row

    con = get_connection()

    try:
        found = con.execute(
            """SELECT cell_id, avail_sec
               FROM readings WHERE ts = ?""",
            (ts,)
        ).fetchall()

    finally:
        con.close()

    statuses = {
        cell: ("down" if avail == 0 else "up")
        for cell, avail in found
    }

    items = []

    for cell_id, meta in sorted(metadata.items()):
        items.append({
            "cell_id": cell_id,
            "site_id": meta.get("site_id"),
            "vendor": meta.get("vendor"),
            "status": statuses.get(cell_id, "missing")
        })

    return response({
        "timestamp": ts,
        "total_cells": len(items),
        "items": items
    })


# 9. Serve the frontend dashboard
app.mount(
    "/",
    StaticFiles(
        directory=ROOT / "frontend",
        html=True
    ),
    name="frontend"
)


