"""Warehouse metadata endpoint."""

from fastapi import APIRouter, Depends
import psycopg

from backend.app.db.pool import get_db_conn
from backend.app.repositories.warehouse_repo import get_warehouse_metadata
from backend.app.schemas.warehouse import WarehouseSchemaResponse

router = APIRouter(prefix="/api/warehouse", tags=["warehouse"])


@router.get("/schema", response_model=WarehouseSchemaResponse)
def warehouse_schema(
    conn: psycopg.Connection = Depends(get_db_conn),
) -> WarehouseSchemaResponse:
    return WarehouseSchemaResponse(**get_warehouse_metadata(conn))
