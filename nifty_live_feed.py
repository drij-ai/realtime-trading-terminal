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

# NIFTY 50 index token (NSE)
NIFTY_TOKEN = "99926000"
EXCHANGE_TYPE = 1  # 1 = NSE
MODE = 1  # 1 = LTP

if not all([API_KEY, CLIENT_CODE, MPIN, TOTP_SECRET]):
  logger.error("Missing one or more credentials in .env file.")
  raise SystemExit(1)

smartApi = SmartConnect(api_key=API_KEY)
totp = pyotp.TOTP(TOTP_SECRET).now()
session_data = smartApi.generateSession(CLIENT_CODE, MPIN, totp)

if not session_data.get("status"):
  logger.error(f"Login failed: {session_data}")
  raise SystemExit(1)

AUTH_TOKEN = session_data["data"]["jwtToken"]
FEED_TOKEN = smartApi.getfeedToken()
logger.info("Logged in successfully. Starting continuous NIFTY live feed...")

correlation_id = "nifty_live_001"
token_list = [{"exchangeType": EXCHANGE_TYPE, "tokens": [NIFTY_TOKEN]}]

sws = SmartWebSocketV2(AUTH_TOKEN, API_KEY, CLIENT_CODE, FEED_TOKEN)
stop_event = threading.Event()
tick_count = 0


def stop_feed():
  if not stop_event.is_set():
    stop_event.set()
    try:
      sws.close_connection()
    except Exception as e:
      logger.error(f"Error closing WebSocket: {e}")


def on_open(wsapp):
  logger.info(
      f"WebSocket connected. Subscribing to NIFTY token {NIFTY_TOKEN}..."
  )
  sws.subscribe(correlation_id, MODE, token_list)


def on_data(wsapp, message):
  global tick_count
  tick_count += 1
  raw_ltp = message.get("last_traded_price")
  if raw_ltp is not None:
    ltp = raw_ltp / 100
    print(f"[Tick #{tick_count}] NIFTY LTP: {ltp:.2f} | Token: {message.get('token')}")
  else:
    print(f"[Tick #{tick_count}] Message: {message}")


def on_error(wsapp, error):
  logger.error(f"WebSocket error: {error}")


def on_close(wsapp):
  logger.info("WebSocket connection closed.")
  stop_event.set()


sws.on_open = on_open
sws.on_data = on_data
sws.on_error = on_error
sws.on_close = on_close

ws_thread = threading.Thread(target=sws.connect, daemon=True)
ws_thread.start()

print("Continuous live feed running. Press Ctrl+C to stop.")

try:
  while not stop_event.is_set():
    stop_event.wait(timeout=1)
except KeyboardInterrupt:
  print("\nCtrl+C received. Stopping feed...")
  stop_feed()
finally:
  stop_feed()
  try:
    logout = smartApi.terminateSession(CLIENT_CODE)
    logger.info(f"Session terminated: {logout.get('status')}")
  except Exception as e:
    logger.error(f"Error terminating session: {e}")
