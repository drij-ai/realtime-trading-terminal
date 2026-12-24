import os
import pyotp
from dotenv import load_dotenv
from logzero import logger
from SmartApi import SmartConnect
import time


load_dotenv()

API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

# Safety switches: 
ENABLE_HISTORIC = True
ENABLE_GTT_CREATE = False
ENABLE_GTT_LIST = True
ENABLE_PLACE_ORDER = False

smartApi = SmartConnect(api_key=API_KEY)

try:
    # 1. TOTP & Session Login
    totp = pyotp.TOTP(TOTP_SECRET).now()
    correlation_id = "abcde"
    data = smartApi.generateSession(CLIENT_CODE, MPIN, totp)

    if not data.get("status"):
        logger.error(f"Login failed: {data}")
        raise SystemExit(1)

    auth_token = data["data"]["jwtToken"]
    refresh_token = data["data"]["refreshToken"]
    feed_token = smartApi.getfeedToken()
    profile = smartApi.getProfile(refresh_token)
    exchanges = profile.get("data", {}).get("exchanges", [])

    logger.info(f"Logged in as: {profile.get('data', {}).get('name')}")
    logger.info(f"Allowed exchanges: {exchanges}")
    logger.info(f"Feed Token ready: {bool(feed_token)}")

    # 2. Historical Candle Data (getCandleData)
    if ENABLE_HISTORIC:
        try:
            time.sleep(2)
            historic_params = {
                "exchange": "NSE",
                "symboltoken": "3045",  # SBIN-EQ
                "interval": "ONE_MINUTE",
                "fromdate": "2024-02-08 09:15",
                "todate": "2024-02-08 09:30",
            }
            candles = smartApi.getCandleData(historic_params)
            logger.info(f"Historic API response status: {candles.get('status')}")
            logger.info(f"Candles count: {len(candles.get('data') or [])}")
        except Exception as e:
            logger.exception(f"Historic Api failed: {e}")

    # 3. GTT Rule Creation (gttCreateRule)  
    if ENABLE_GTT_CREATE:
        try:
            gtt_create_params = {
                "tradingsymbol": "SBIN-EQ",
                "symboltoken": "3045",
                "exchange": "NSE",
                "producttype": "DELIVERY",  # CNC/Delivery mate
                "transactiontype": "BUY",
                "price": 800,
                "qty": 1,
                "disclosedqty": 1,
                "triggerprice": 800,
                "timeperiod": 365,
        }
            rule_id = smartApi.gttCreateRule(gtt_create_params)
            logger.info(f"The GTT rule id is: {rule_id}")
        except Exception as e:
            logger.exception(f"GTT Rule creation failed: {e}")

    # 4. GTT Rule List (gttLists)
    if ENABLE_GTT_LIST:
        try:
            status = ["FORALL"]
            page = 1
            count = 10
            gtt_list = smartApi.gttLists(status, page, count)
            logger.info(f"GTT Rule List response: {gtt_list}")
        except Exception as e:
            logger.exception(f"GTT Rule List failed: {e}")

    # 5. Place Order (placeOrder / placeOrderFullResponse)
    if ENABLE_PLACE_ORDER:
        try:
            orderparams = {
                "variety": "NORMAL",
                "tradingsymbol": "SBIN-EQ",
                "symboltoken": "3045",
                "transactiontype": "BUY",
                "exchange": "NSE",
                "ordertype": "LIMIT",
                "producttype": "INTRADAY",
                "duration": "DAY",
                "price": "800",
                "squareoff": "0",
                "stoploss": "0",
                "quantity": "1",
            }
            orderid = smartApi.placeOrder(orderparams)
            logger.info(f"PlaceOrder ID: {orderid}")
            response = smartApi.placeOrderFullResponse(orderparams)
            logger.info(f"PlaceOrder Full Response: {response}")
        except Exception as e:
            logger.exception(f"Order placement failed: {e}")

finally:
    # 6. Logout / Terminate Session
    try:
        logout = smartApi.terminateSession(CLIENT_CODE)
        logger.info(f"Logout status: {logout}")
    except Exception as e:
        logger.exception(f"Logout failed: {e}")
