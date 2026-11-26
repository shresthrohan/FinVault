"""Health check endpoint."""

from fastapi import APIRouter, Depends, HTTPException
import psycopg

from backend.app.db.pool import get_db_conn

router = APIRouter(prefix="/api", tags=["health"])


@router.get("/health")
def health_check(conn: psycopg.Connection = Depends(get_db_conn)) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS ok;")
        row = cur.fetchone()
    if not row or row["ok"] != 1:
        raise HTTPException(status_code=503, detail="Database health check failed.")
    return {"status": "ok", "database": "connected"}
