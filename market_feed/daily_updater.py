from datetime import datetime
import json
import os
from pathlib import Path
from dotenv import load_dotenv
from logzero import logger
import mysql.connector

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_FILE = BASE_DIR / "data" / "daily_symbols.json"
ARCHIVE_DIR = BASE_DIR / "data" / "daily_logs"


def get_db_connection():
  return mysql.connector.connect(
      host=os.getenv("MYSQL_HOST", "localhost"),
      port=int(os.getenv("MYSQL_PORT", "3306")),
      user=os.getenv("MYSQL_USER", "root"),
      password=os.getenv("MYSQL_PASSWORD", ""),
      database=os.getenv("MYSQL_DATABASE", "smartapi_feed"),
  )


def load_or_init_daily_file():
  DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
  if not DATA_FILE.exists():
    default_payload = {
        "auto_update_enabled": True,
        "morning_check_time": "08:30",
        "last_updated": None,
        "symbols": [
            {
                "symbol": "NIFTY 50",
                "token": "99926000",
                "exchange_type": 1,
                "active": True,
            }
        ],
    }
    DATA_FILE.write_text(
        json.dumps(default_payload, indent=2), encoding="utf-8"
    )

  return json.loads(DATA_FILE.read_text(encoding="utf-8"))


def save_daily_snapshot(payload: dict):
  today_str = datetime.now().strftime("%Y-%m-%d")
  payload["last_updated"] = datetime.now().isoformat()
  DATA_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")

  ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
  archive_file = ARCHIVE_DIR / f"symbols_{today_str}.json"
  archive_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
  logger.info(f"Saved daily data file & snapshot: {archive_file.name}")


def sync_symbols_to_mysql(symbols: list):
  conn = get_db_connection()
  cursor = conn.cursor()
  try:
    sql = """
            INSERT INTO tracked_symbols (symbol, token, exchange_type, is_active)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                symbol = VALUES(symbol),
                exchange_type = VALUES(exchange_type),
                is_active = VALUES(is_active)
        """
    for item in symbols:
      cursor.execute(
          sql,
          (
              item["symbol"],
              str(item["token"]),
              int(item.get("exchange_type", 1)),
              1 if item.get("active", True) else 0,
          ),
      )
    conn.commit()
    logger.info(f"Synced {len(symbols)} symbols to MySQL tracked_symbols.")
  finally:
    cursor.close()
    conn.close()


def run_daily_update():
  now = datetime.now()
  logger.info(
      "Running daily morning data file check at"
      f" {now.strftime('%Y-%m-%d %H:%M:%S')}"
  )
  payload = load_or_init_daily_file()
  symbols = payload.get("symbols", [])
  save_daily_snapshot(payload)
  sync_symbols_to_mysql(symbols)


if __name__ == "__main__":
  run_daily_update()
