import os
import threading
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
REFRESH_TOKEN = session_data["data"]["refreshToken"]
FEED_TOKEN = smartApi.getfeedToken()

correlation_id = "abc123"
mode = 1  # 1 = LTP
token_list = [
    {
        "exchangeType": 1,  # 1 = NSE CM
        "tokens": ["3045"],  # SBIN-EQ
    }
]

sws = SmartWebSocketV2(AUTH_TOKEN, API_KEY, CLIENT_CODE, FEED_TOKEN)
received_ticks = 0
max_ticks = 3
done_event = threading.Event()


def close_connection():
    try:
        sws.close_connection()
    finally:
        done_event.set()


def on_data(wsapp, message):
    global received_ticks
    received_ticks += 1
    logger.info(f"Ticks ({received_ticks}/{max_ticks}): {message}")
    if received_ticks >= max_ticks:
        close_connection()


def on_open(wsapp):
    logger.info("WebSocket V2 on open")
    sws.subscribe(correlation_id, mode, token_list)


def on_error(wsapp, error):
    logger.error(f"WebSocket V2 error: {error}")
    done_event.set()


def on_close(wsapp):
    logger.info("WebSocket V2 closed")
    done_event.set()


sws.on_open = on_open
sws.on_data = on_data
sws.on_error = on_error
sws.on_close = on_close

ws_thread = threading.Thread(target=sws.connect, daemon=True)
ws_thread.start()

# મહત્તમ 10 સેકન્ડ રાહ જુઓ (market બંધ હોય તો પણ script અટકશે નહીં)
done_event.wait(timeout=10)
if not done_event.is_set():
    logger.info("Timeout reached (market hours outside no ticks); closing connection.")
    close_connection()

try:
    smartApi.terminateSession(CLIENT_CODE)
    logger.info("Session terminated.")
except Exception as e:
    logger.exception(f"Terminate session error: {e}")
