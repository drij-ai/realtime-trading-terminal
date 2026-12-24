import os
import threading
import time
import pyotp
from dotenv import load_dotenv
from logzero import logger
from SmartApi import SmartConnect
from SmartApi.smartWebSocketOrderUpdate import SmartWebSocketOrderUpdate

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

client = SmartWebSocketOrderUpdate(AUTH_TOKEN, API_KEY, CLIENT_CODE, FEED_TOKEN)

ws_thread = threading.Thread(target=client.connect, daemon=True)
ws_thread.start()

logger.info("OrderUpdate WebSocket started. Waiting 6 seconds to verify connection...")
time.sleep(6)

try:
    smartApi.terminateSession(CLIENT_CODE)
    logger.info("Session terminated.")
except Exception as e:
    logger.exception(f"Terminate session error: {e}")
