import os
import json
import urllib.request
from dotenv import load_dotenv
from logzero import logger
import mysql.connector

load_dotenv()

SCRIP_MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
BATCH_SIZE = 2000


def get_db_connection():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "smartapi_feed"),
    )


def fetch_scrip_master_json(url: str) -> list[dict]:
    logger.info(f"Downloading scrip master from {url} ...")
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        raw_bytes = resp.read()
    data = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(data, list):
        raise ValueError("Unexpected JSON structure: expected a list of scrips.")
    logger.info(f"Fetched {len(data)} scrips from JSON.")
    return data


def to_int_or_none(val):
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return None


def to_decimal_or_none(val):
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def load_scrips_to_mysql(scrips: list[dict]):
    conn = get_db_connection()
    cursor = conn.cursor()

    sql = """
        INSERT INTO scrip_master
            (token, symbol, name, expiry, strike, lotsize, instrumenttype, exch_seg, tick_size)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            symbol = VALUES(symbol),
            name = VALUES(name),
            expiry = VALUES(expiry),
            strike = VALUES(strike),
            lotsize = VALUES(lotsize),
            instrumenttype = VALUES(instrumenttype),
            tick_size = VALUES(tick_size)
    """

    rows = []
    for item in scrips:
        token = str(item.get("token") or "").strip()
        symbol = str(item.get("symbol") or "").strip()
        exch_seg = str(item.get("exch_seg") or "").strip()
        if not token or not symbol or not exch_seg:
            continue

        rows.append((
            token,
            symbol,
            (item.get("name") or "").strip() or None,
            (item.get("expiry") or "").strip() or None,
            (item.get("strike") or "").strip() or None,
            to_int_or_none(item.get("lotsize")),
            (item.get("instrumenttype") or "").strip() or None,
            exch_seg,
            to_decimal_or_none(item.get("tick_size")),
        ))

    total = len(rows)
    logger.info(f"Preparing to upsert {total} valid scrips in batches of {BATCH_SIZE}...")

    try:
        for i in range(0, total, BATCH_SIZE):
            batch = rows[i:i + BATCH_SIZE]
            cursor.executemany(sql, batch)
            conn.commit()
            done = min(i + BATCH_SIZE, total)
            print(f"[UPSERTED] {done} / {total}")
    finally:
        cursor.close()
        conn.close()

    logger.info("Scrip master sync completed!")


def main():
    scrips = fetch_scrip_master_json(SCRIP_MASTER_URL)
    load_scrips_to_mysql(scrips)


if __name__ == "__main__":
    main()
