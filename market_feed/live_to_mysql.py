import os
import threading
from dotenv import load_dotenv
from logzero import logger
import mysql.connector
import pyotp
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

load_dotenv()

API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

CORRELATION_ID = "mysql_live_001"
MODE = 1  # 1 = LTP
SYNC_INTERVAL_SECONDS = 3


def get_db_connection():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "smartapi_feed"),
    )


def fetch_active_token_pairs():
    """Returns set of (exchange_type: int, token: str) for active tracked symbols."""
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT exchange_type, token FROM tracked_symbols WHERE is_active = 1"
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
        conn.close()

    pairs = set()
    for exch_type, token in rows:
        tok = str(token or "").strip()
        if tok:
            pairs.add((int(exch_type), tok))
    return pairs


def group_pairs_for_ws(pairs):
    grouped = {}
    for exch_type, token in sorted(pairs):
        grouped.setdefault(int(exch_type), []).append(str(token))
    return [{"exchangeType": k, "tokens": v} for k, v in grouped.items()]


def is_token_currently_active(token: str, exch_type: int) -> bool:
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT 1 FROM tracked_symbols WHERE token = %s AND exchange_type = %s AND is_active = 1 LIMIT 1",
            (str(token), int(exch_type)),
        )
        return cursor.fetchone() is not None
    finally:
        cursor.close()
        conn.close()


def save_tick_to_mysql(msg: dict):
    raw_ltp = msg.get("last_traded_price")
    if raw_ltp is None:
        return

    token = str(msg.get("token", "")).strip()
    exch_type = int(msg.get("exchange_type", 1))
    if not token:
        return

    if not is_token_currently_active(token, exch_type):
        return

    ltp = round(float(raw_ltp) / 100.0, 2)
    sub_mode = int(msg.get("subscription_mode", MODE))
    seq_num = msg.get("sequence_number")
    exch_ts = msg.get("exchange_timestamp")

    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            INSERT INTO live_ticks
                (token, exchange_type, subscription_mode, ltp, sequence_number, exchange_timestamp)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (token, exch_type, sub_mode, ltp, seq_num, exch_ts),
        )
        cursor.execute(
            """
            INSERT INTO latest_quotes (token, exchange_type, ltp, exchange_timestamp)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                exchange_type = VALUES(exchange_type),
                ltp = VALUES(ltp),
                exchange_timestamp = VALUES(exchange_timestamp)
            """,
            (token, exch_type, ltp, exch_ts),
        )
        conn.commit()
        print(f"[DB SAVED] Token: {token} | LTP: {ltp:.2f}")
    finally:
        cursor.close()
        conn.close()


def main():
    if not all([API_KEY, CLIENT_CODE, MPIN, TOTP_SECRET]):
        logger.error("Missing Angel SmartAPI credentials in .env")
        raise SystemExit(1)

    smartApi = SmartConnect(api_key=API_KEY)
    totp = pyotp.TOTP(TOTP_SECRET).now()
    session_data = smartApi.generateSession(CLIENT_CODE, MPIN, totp)

    if not session_data or not session_data.get("status"):
        logger.error(f"Login failed: {session_data}")
        raise SystemExit(1)

    data = session_data.get("data") or {}
    auth_token = data.get("jwtToken")
    feed_token = (
        data.get("feedToken")
        or smartApi.getfeedToken()
        or os.getenv("ANGEL_FEED_TOKEN")
    )

    if not auth_token or not feed_token:
        logger.error("Missing auth_token or feed_token after login")
        raise SystemExit(1)

    sws = SmartWebSocketV2(auth_token, API_KEY, CLIENT_CODE, feed_token)
    stop_event = threading.Event()
    ws_ready_event = threading.Event()
    sub_lock = threading.Lock()
    subscribed_pairs = set()

    def sync_subscriptions():
        nonlocal subscribed_pairs
        if not ws_ready_event.is_set() or stop_event.is_set():
            return
        try:
            desired_pairs = fetch_active_token_pairs()
        except Exception as e:
            logger.error(f"Failed reading active tracked_symbols: {e}")
            return

        with sub_lock:
            to_add = desired_pairs - subscribed_pairs
            to_remove = subscribed_pairs - desired_pairs

            if to_remove:
                remove_payload = group_pairs_for_ws(to_remove)
                logger.info(f"Unsubscribing removed tokens: {remove_payload}")
                try:
                    sws.unsubscribe(CORRELATION_ID, MODE, remove_payload)
                except Exception as e:
                    logger.error(f"Unsubscribe error: {e}")
                subscribed_pairs -= to_remove

            if to_add:
                add_payload = group_pairs_for_ws(to_add)
                logger.info(f"Subscribing new active tokens: {add_payload}")
                try:
                    sws.subscribe(CORRELATION_ID, MODE, add_payload)
                except Exception as e:
                    logger.error(f"Subscribe error: {e}")
                subscribed_pairs |= to_add

    def watch_tracked_symbols_loop():
        while not stop_event.is_set():
            sync_subscriptions()
            stop_event.wait(timeout=SYNC_INTERVAL_SECONDS)

    def on_open(wsapp):
        ws_ready_event.set()
        initial_pairs = fetch_active_token_pairs()
        if not initial_pairs:
            initial_pairs = {(1, "99926000")}
        payload = group_pairs_for_ws(initial_pairs)
        logger.info(f"Connected to WebSocketV2. Subscribing: {payload}")
        with sub_lock:
            subscribed_pairs = set(initial_pairs)
        sws.subscribe(CORRELATION_ID, MODE, payload)

    def on_data(wsapp, message):
        try:
            save_tick_to_mysql(message)
        except Exception as e:
            logger.error(f"MySQL insert error: {e}")

    def on_error(wsapp, error):
        logger.error(f"WebSocket error: {error}")

    def on_close(wsapp):
        ws_ready_event.clear()
        logger.info("WebSocket closed.")
        stop_event.set()

    sws.on_open = on_open
    sws.on_data = on_data
    sws.on_error = on_error
    sws.on_close = on_close

    threading.Thread(target=sws.connect, daemon=True).start()
    threading.Thread(target=watch_tracked_symbols_loop, daemon=True).start()
    print("Streaming live ticks to MySQL. Press Ctrl+C to stop.")

    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=1)
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        stop_event.set()
        try:
            sws.close_connection()
        except Exception:
            pass
        logger.info("Live feed stopped.")


if __name__ == "__main__":
    main()
