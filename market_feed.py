import os
import threading
import time
import pyotp
from dotenv import load_dotenv
from logzero import logger
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

load_dotenv()

API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

smartApi = SmartConnect(api_key=API_KEY)
totp = pyotp.TOTP(TOTP_SECRET).now()
session_data = smartApi.generateSession(CLIENT_CODE, MPIN, totp)

if not session_data.get("status"):
    logger.error(f"Login failed: {session_data}")
    raise SystemExit(1)

AUTH_TOKEN = session_data["data"]["jwtToken"]
FEED_TOKEN = smartApi.getfeedToken()
logger.info("Login & Feed Token ready!")

# 1. Historical Candle Data (wrapped in try/except so rate limits never crash live feed)
time.sleep(2)
historic_params = {
    "exchange": "NSE",
    "symboltoken": "3045",  # SBIN-EQ
    "interval": "ONE_MINUTE",
    "fromdate": "2024-02-08 09:15",
    "todate": "2024-02-08 09:30",
}
try:
    candles = smartApi.getCandleData(historic_params)
    logger.info(f"Historical candles count: {len(candles.get('data') or [])}")
except Exception as e:
    logger.warning(f"Historical candle fetch skipped (rate limit / API error): {e}")

# 2. Live Market Feed via WebSocket V2
correlation_id = "feed_001"
mode = 1  # 1 = LTP
token_list = [{"exchangeType": 1, "tokens": ["3045"]}]

sws = SmartWebSocketV2(AUTH_TOKEN, API_KEY, CLIENT_CODE, FEED_TOKEN)
received_ticks = 0
max_ticks = 1000
done_event = threading.Event()


def on_open(wsapp):
    logger.info("Live feed connected. Subscribing...")
    sws.subscribe(correlation_id, mode, token_list)


def on_data(wsapp, message):
    global received_ticks
    received_ticks += 1
    logger.info(f"Tick ({received_ticks}/{max_ticks}): {message}")
    if received_ticks >= max_ticks:
        sws.close_connection()
        done_event.set()


def on_error(wsapp, error):
    logger.error(f"WebSocket error: {error}")
    done_event.set()


def on_close(wsapp):
    logger.info("Live feed closed.")
    done_event.set()


sws.on_open = on_open
sws.on_data = on_data
sws.on_error = on_error
sws.on_close = on_close

threading.Thread(target=sws.connect, daemon=True).start()

try:
    done_event.wait(timeout=60)
except KeyboardInterrupt:
    logger.info("Stopping live feed...")
finally:
    if not done_event.is_set():
        sws.close_connection()
    smartApi.terminateSession(CLIENT_CODE)
    logger.info("Session terminated cleanly.")
