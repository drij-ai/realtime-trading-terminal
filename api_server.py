import asyncio
import json
import os
import threading
import time
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import mysql.connector
from pydantic import BaseModel, Field

load_dotenv()

app = FastAPI(title="SmartAPI MySQL Feed API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_STATE_LOCK = threading.Lock()
_ORDERS: List[Dict[str, Any]] = []
_HOLDINGS: Dict[str, Dict[str, Any]] = {}
_POSITIONS: List[Dict[str, Any]] = []


class TrackedSymbolCreate(BaseModel):
    symbol: str = Field(..., min_length=1, max_length=100)
    token: str = Field(..., min_length=1, max_length=30)
    exchange_type: int = Field(default=1, ge=1)
    is_active: int = Field(default=1, ge=0, le=1)


class TrackedSymbolUpdate(BaseModel):
    is_active: int = Field(..., ge=0, le=1)
    exchange_type: Optional[int] = Field(default=None, ge=1)


class OrderCreatePayload(BaseModel):
    id: Optional[str] = None
    symbol: str = Field(..., min_length=1)
    side: str = Field(..., min_length=3)
    product: str = Field(default="CNC")
    orderType: str = Field(default="MARKET")
    qty: int = Field(..., ge=1)
    price: float = Field(..., gt=0)
    status: Optional[str] = None
    time: Optional[str] = None
    reason: Optional[str] = ""


def get_db_connection():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "smartapi_feed"),
    )


def _format_updated_at(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not row:
        return row
    if row.get("updated_at") is not None and not isinstance(row["updated_at"], str):
        row["updated_at"] = row["updated_at"].isoformat()
    return row


def query_all_quotes() -> List[Dict[str, Any]]:
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        cur.execute(
            """
            SELECT
                lq.token,
                COALESCE(
                    ts.symbol,
                    (SELECT sm.symbol FROM scrip_master sm WHERE sm.token = lq.token LIMIT 1)
                ) AS symbol,
                lq.exchange_type,
                lq.ltp,
                lq.exchange_timestamp,
                lq.updated_at
            FROM latest_quotes lq
            LEFT JOIN tracked_symbols ts ON lq.token = ts.token
            WHERE ts.is_active = 1 OR ts.is_active IS NULL
            ORDER BY lq.token
            """
        )
        rows = cur.fetchall()
        for r in rows:
            _format_updated_at(r)
        return rows
    finally:
        cur.close()
        conn.close()


def _fetch_smartapi_ltp(cur, symbol: str, token: str, exchange_type: int) -> Optional[float]:
    api_key = os.getenv("ANGEL_API_KEY")
    client_code = os.getenv("ANGEL_CLIENT_CODE")
    mpin = os.getenv("ANGEL_MPIN")
    totp_secret = os.getenv("ANGEL_TOTP_SECRET")

    if not all([api_key, client_code, mpin, totp_secret]):
        return None

    try:
        import pyotp
        from SmartApi import SmartConnect

        exch_map = {1: "NSE", 2: "NFO", 3: "BSE", 4: "BFO", 5: "MCX", 7: "NCDEX"}
        cur.execute("SELECT exch_seg FROM scrip_master WHERE token = %s LIMIT 1", (token,))
        sm = cur.fetchone()
        exchange_str = (sm.get("exch_seg") if sm else None) or exch_map.get(exchange_type, "NSE")

        smart = SmartConnect(api_key=api_key)
        totp_code = pyotp.TOTP(totp_secret).now()
        sess = smart.generateSession(client_code, mpin, totp_code)
        if not sess or not sess.get("status"):
            return None

        try:
            ltp_resp = smart.ltpData(exchange_str, symbol, token)
            fetched_ltp = (ltp_resp or {}).get("data", {}).get("ltp")
            if fetched_ltp is not None and float(fetched_ltp) > 0:
                return float(fetched_ltp)
        finally:
            try:
                smart.terminateSession(client_code)
            except Exception:
                pass
    except Exception:
        return None

    return None


def _seed_initial_quote_for_symbol(
    cur, conn, symbol: str, token: str, exchange_type: int
) -> Optional[Dict[str, Any]]:
    cur.execute(
        """
        SELECT token, %s AS symbol, exchange_type, ltp, exchange_timestamp, updated_at
        FROM latest_quotes
        WHERE token = %s
        LIMIT 1
        """,
        (symbol, token),
    )
    existing = cur.fetchone()
    if existing and existing.get("ltp") is not None and float(existing["ltp"]) > 0:
        return _format_updated_at(existing)

    cur.execute(
        """
        SELECT ltp, exchange_timestamp
        FROM live_ticks
        WHERE token = %s AND ltp IS NOT NULL AND ltp > 0
        ORDER BY id DESC
        LIMIT 1
        """,
        (token,),
    )
    tick_row = cur.fetchone()
    ltp_val: Optional[float] = float(tick_row["ltp"]) if tick_row else None
    exch_ts = tick_row.get("exchange_timestamp") if tick_row else None

    if ltp_val is None:
        ltp_val = _fetch_smartapi_ltp(cur, symbol, token, exchange_type)

    if ltp_val is not None and ltp_val > 0:
        cur.execute(
            """
            INSERT INTO latest_quotes (token, exchange_type, ltp, exchange_timestamp)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                exchange_type = VALUES(exchange_type),
                ltp = VALUES(ltp),
                exchange_timestamp = COALESCE(VALUES(exchange_timestamp), exchange_timestamp)
            """,
            (token, exchange_type, ltp_val, exch_ts),
        )
        conn.commit()

        cur.execute(
            """
            SELECT token, %s AS symbol, exchange_type, ltp, exchange_timestamp, updated_at
            FROM latest_quotes
            WHERE token = %s
            LIMIT 1
            """,
            (symbol, token),
        )
        return _format_updated_at(cur.fetchone())

    return None


@app.get("/health")
def health():
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT 1")
        cur.fetchone()
        return {"status": "ok", "database": os.getenv("MYSQL_DATABASE", "smartapi_feed")}
    finally:
        cur.close()
        conn.close()


@app.get("/symbols")
def get_symbols(active_only: bool = True):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        query = (
            "SELECT id, symbol, token, exchange_type, is_active, updated_at "
            "FROM tracked_symbols WHERE is_active = 1 ORDER BY id"
            if active_only
            else "SELECT id, symbol, token, exchange_type, is_active, updated_at "
            "FROM tracked_symbols ORDER BY id"
        )
        cur.execute(query)
        rows = cur.fetchall()
        for r in rows:
            _format_updated_at(r)
        return {"symbols": rows}
    finally:
        cur.close()
        conn.close()


@app.post("/symbols", status_code=201)
def add_or_update_symbol(payload: TrackedSymbolCreate):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        clean_symbol = payload.symbol.strip().upper()
        clean_token = payload.token.strip()

        cur.execute(
            """
            INSERT INTO tracked_symbols (symbol, token, exchange_type, is_active)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                symbol = VALUES(symbol),
                exchange_type = VALUES(exchange_type),
                is_active = VALUES(is_active)
            """,
            (clean_symbol, clean_token, payload.exchange_type, payload.is_active),
        )
        conn.commit()

        cur.execute(
            "SELECT id, symbol, token, exchange_type, is_active, updated_at "
            "FROM tracked_symbols WHERE token = %s",
            (clean_token,),
        )
        saved_symbol = _format_updated_at(cur.fetchone())

        initial_quote = (
            _seed_initial_quote_for_symbol(cur, conn, clean_symbol, clean_token, payload.exchange_type)
            if payload.is_active == 1
            else None
        )

        return {
            "message": "Symbol saved",
            "symbol": saved_symbol,
            "initial_quote": initial_quote,
        }
    finally:
        cur.close()
        conn.close()


@app.patch("/symbols/{token}")
def update_symbol_status(token: str, payload: TrackedSymbolUpdate):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        if payload.exchange_type is not None:
            cur.execute(
                "UPDATE tracked_symbols SET is_active = %s, exchange_type = %s WHERE token = %s",
                (payload.is_active, payload.exchange_type, token),
            )
        else:
            cur.execute(
                "UPDATE tracked_symbols SET is_active = %s WHERE token = %s",
                (payload.is_active, token),
            )
        if payload.is_active == 0:
            cur.execute("DELETE FROM latest_quotes WHERE token = %s", (token,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Token not found in tracked_symbols")

        cur.execute(
            "SELECT id, symbol, token, exchange_type, is_active, updated_at "
            "FROM tracked_symbols WHERE token = %s",
            (token,),
        )
        return {"message": "Symbol updated", "symbol": _format_updated_at(cur.fetchone())}
    finally:
        cur.close()
        conn.close()


@app.get("/scrips/status")
def get_scrips_status():
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        cur.execute(
            "SELECT COUNT(*) AS total_scrips, MAX(updated_at) AS last_updated FROM scrip_master"
        )
        row = cur.fetchone() or {"total_scrips": 0, "last_updated": None}
        return _format_updated_at(row)
    finally:
        cur.close()
        conn.close()


@app.get("/scrips/search")
def search_scrips(
    q: str = Query(..., min_length=1, description="Search by symbol, name, or token"),
    exch: Optional[str] = Query(default=None, description="Optional exchange segment e.g. NSE, NFO, BSE"),
    limit: int = Query(default=50, ge=1, le=200),
):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        clean_q = q.strip()
        like_q = f"%{clean_q}%"
        prefix_q = f"{clean_q}%"
        if exch and exch.strip():
            cur.execute(
                """
                SELECT
                    token,
                    symbol,
                    name,
                    expiry,
                    strike,
                    lotsize,
                    instrumenttype,
                    exch_seg,
                    tick_size
                FROM scrip_master
                WHERE exch_seg = %s
                  AND (UPPER(symbol) LIKE UPPER(%s) OR UPPER(name) LIKE UPPER(%s) OR token = %s)
                ORDER BY
                    CASE WHEN UPPER(symbol) LIKE UPPER(%s) THEN 0 ELSE 1 END,
                    symbol ASC
                LIMIT %s
                """,
                (exch.strip().upper(), like_q, like_q, clean_q, prefix_q, limit),
            )
        else:
            cur.execute(
                """
                SELECT
                    token,
                    symbol,
                    name,
                    expiry,
                    strike,
                    lotsize,
                    instrumenttype,
                    exch_seg,
                    tick_size
                FROM scrip_master
                WHERE UPPER(symbol) LIKE UPPER(%s) OR UPPER(name) LIKE UPPER(%s) OR token = %s
                ORDER BY
                    CASE WHEN UPPER(symbol) LIKE UPPER(%s) THEN 0 ELSE 1 END,
                    symbol ASC
                LIMIT %s
                """,
                (like_q, like_q, clean_q, prefix_q, limit),
            )
        rows = cur.fetchall()
        return {"query": q, "count": len(rows), "scrips": rows}
    finally:
        cur.close()
        conn.close()


@app.post("/scrips/sync")
def sync_scrips_now():
    try:
        from market_feed.load_scrip_master import (
            SCRIP_MASTER_URL,
            fetch_scrip_master_json,
            load_scrips_to_mysql,
        )

        scrips = fetch_scrip_master_json(SCRIP_MASTER_URL)
        load_scrips_to_mysql(scrips)
        return {"status": "ok", "synced_records": len(scrips)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Scrip master sync failed: {exc}")


@app.get("/quotes")
def get_all_quotes():
    return {"quotes": query_all_quotes()}


@app.websocket("/ws/quotes")
async def websocket_quotes(websocket: WebSocket):
    await websocket.accept()
    last_snapshot = None
    try:
        while True:
            try:
                quotes = await asyncio.to_thread(query_all_quotes)
                snapshot = json.dumps(quotes, default=str)
                if snapshot != last_snapshot:
                    last_snapshot = snapshot
                    await websocket.send_text(
                        json.dumps({"type": "quotes", "quotes": quotes}, default=str)
                    )
            except WebSocketDisconnect:
                break
            except Exception as exc:
                try:
                    await websocket.send_text(json.dumps({"type": "error", "detail": str(exc)}))
                except Exception:
                    break
            await asyncio.sleep(1)
    except WebSocketDisconnect:
        pass


@app.get("/quotes/{token}")
def get_quote_by_token(token: str):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        cur.execute(
            """
            SELECT
                lq.token,
                COALESCE(
                    ts.symbol,
                    (SELECT sm.symbol FROM scrip_master sm WHERE sm.token = lq.token LIMIT 1)
                ) AS symbol,
                lq.exchange_type,
                lq.ltp,
                lq.exchange_timestamp,
                lq.updated_at
            FROM latest_quotes lq
            LEFT JOIN tracked_symbols ts ON lq.token = ts.token
            WHERE lq.token = %s
            LIMIT 1
            """,
            (token,),
        )
        row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Token not found in latest_quotes")
        return _format_updated_at(row)
    finally:
        cur.close()
        conn.close()


@app.get("/ticks/{token}")
def get_ticks_by_token(token: str, limit: int = Query(default=100, ge=1, le=2000)):
    conn = get_db_connection()
    cur = conn.cursor(dictionary=True)
    try:
        cur.execute(
            """
            SELECT
                id,
                token,
                exchange_type,
                subscription_mode,
                ltp,
                sequence_number,
                exchange_timestamp,
                received_at
            FROM live_ticks
            WHERE token = %s
            ORDER BY id DESC
            LIMIT %s
            """,
            (token, limit),
        )
        rows = cur.fetchall()
        return {"token": token, "count": len(rows), "ticks": rows}
    finally:
        cur.close()
        conn.close()


@app.get("/orders")
def list_orders():
    with _STATE_LOCK:
        return {"orders": list(_ORDERS)}


@app.post("/orders", status_code=201)
def create_order(payload: OrderCreatePayload):
    symbol = payload.symbol.strip().upper()
    side = payload.side.strip().upper()
    product = payload.product.strip().upper()
    order_type = payload.orderType.strip().upper()
    status = (payload.status or ("PENDING" if order_type == "LIMIT" else "SUCCESS")).strip().upper()
    order_id = payload.id or f"ORD-{int(time.time() * 1000)}"
    order_time = payload.time or time.strftime("%H:%M:%S")

    record = {
        "id": order_id,
        "symbol": symbol,
        "side": side,
        "product": product,
        "orderType": order_type,
        "qty": int(payload.qty),
        "price": float(payload.price),
        "status": status,
        "time": order_time,
        "reason": payload.reason or "",
    }

    with _STATE_LOCK:
        _ORDERS.insert(0, record)
        if status == "SUCCESS":
            if product == "CNC" and side == "BUY":
                existing = _HOLDINGS.get(symbol)
                if existing:
                    new_qty = existing["qty"] + record["qty"]
                    existing["avgPrice"] = (
                        existing["qty"] * existing["avgPrice"] + record["qty"] * record["price"]
                    ) / new_qty
                    existing["qty"] = new_qty
                else:
                    _HOLDINGS[symbol] = {
                        "symbol": symbol,
                        "qty": record["qty"],
                        "avgPrice": record["price"],
                    }
            elif product == "MIS":
                _POSITIONS.insert(
                    0,
                    {
                        "symbol": symbol,
                        "side": side,
                        "qty": record["qty"],
                        "avgPrice": record["price"],
                        "closed": False,
                    },
                )

    return {"order": record}


@app.get("/holdings")
def list_holdings():
    with _STATE_LOCK:
        return {"holdings": list(_HOLDINGS.values())}


@app.get("/positions")
def list_positions():
    with _STATE_LOCK:
        return {"positions": list(_POSITIONS)}
