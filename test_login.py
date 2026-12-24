import os
import pyotp
from dotenv import load_dotenv
from logzero import logger
from SmartApi.smartConnect import SmartConnect

load_dotenv()

API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

smartApi = SmartConnect(api_key=API_KEY)

try:
    totp = pyotp.TOTP(TOTP_SECRET).now()
    data = smartApi.generateSession(CLIENT_CODE, MPIN, totp)

    if not data.get("status"):
        logger.error(f"Login failed: {data}")
    else:
        refresh_token = data["data"]["refreshToken"]
        feed_token = smartApi.getfeedToken()

        logger.info("Login Successful!")
        profile = smartApi.getProfile(refresh_token)
        logger.info(f"User Name: {profile.get('data', {}).get('name')}")
        logger.info(f"Feed Token generated: {bool(feed_token)}")

        smartApi.terminateSession(CLIENT_CODE)
        logger.info("Session closed cleanly.")

except Exception as e:
    logger.exception(f"Error during SmartAPI test: {e}")
