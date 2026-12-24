import os
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime
from dotenv import load_dotenv
import mysql.connector

load_dotenv()

LOG_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "daily_health.log")

logger = logging.getLogger("daily_check")
logger.setLevel(logging.INFO)
logger.handlers.clear()

formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")

file_handler = RotatingFileHandler(LOG_FILE, maxBytes=2_000_000, backupCount=5, encoding="utf-8")
file_handler.setFormatter(formatter)

console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)

logger.addHandler(file_handler)
logger.addHandler(console_handler)


def get_conn():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "smartapi_feed"),
    )


def run_health_check():
    conn = get_conn()
    cur = conn.cursor()
    try:
        cur.execute("SELECT COUNT(*) FROM scrip_master")
        scrip_count = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM tracked_symbols WHERE is_active = 1")
        active_symbols = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM latest_quotes WHERE DATE(updated_at) = CURDATE()")
        today_quotes = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM live_ticks WHERE DATE(received_at) = CURDATE()")
        today_ticks = cur.fetchone()[0]

        status = "OK"
        issues = []
        if scrip_count == 0:
            issues.append("scrip_master is empty")
        if active_symbols == 0:
            issues.append("no active tracked_symbols")
        if today_quotes == 0 or today_ticks == 0:
            issues.append("no live quotes/ticks recorded today")

        if issues:
            status = "ALERT"

        logger.info(
            f"[{status}] time={datetime.now().isoformat()} | "
            f"scrip_master={scrip_count} | active_symbols={active_symbols} | "
            f"today_quotes={today_quotes} | today_ticks={today_ticks} | "
            f"issues={', '.join(issues) if issues else 'none'}"
        )
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    run_health_check()
