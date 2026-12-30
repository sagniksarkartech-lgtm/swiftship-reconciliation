import csv
import json
import os
import re
import sqlite3
from datetime import datetime, timezone

DATA_DIR = "data"
DB_PATH = "swiftship.db"

FX_RATES = {"USD": 1.0, "EUR": 0.92, "INR": 84.50}

ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SLASH_DATE_RE = re.compile(r"^\d{2}/\d{2}/\d{4}$")
US_DATE_RE = re.compile(r"^\d{2}-\d{2}-\d{4}$")


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def init_db(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS erp_orders (
            order_id TEXT PRIMARY KEY,
            customer_tier TEXT NOT NULL,
            carrier TEXT NOT NULL,
            promised_delivery_date TEXT NOT NULL,
            order_value_usd REAL NOT NULL,
            contracted_rate_usd REAL NOT NULL,
            status TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS tracking_events (
            event_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            status TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            carrier TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS billing_ledger (
            invoice_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            carrier TEXT NOT NULL,
            billed_amount REAL NOT NULL,
            currency TEXT NOT NULL,
            amount_usd REAL NOT NULL,
            invoice_type TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS quarantine_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_table TEXT NOT NULL,
            raw_payload TEXT NOT NULL,
            reason TEXT NOT NULL,
            ingested_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_quarantine_unique
        ON quarantine_records (source_table, raw_payload, reason)
        """
    )
    conn.commit()


def normalize_date(raw_date: str) -> str | None:
    """Parse YYYY-MM-DD, DD/MM/YYYY, or MM-DD-YYYY into ISO YYYY-MM-DD."""
    value = (raw_date or "").strip()
    try:
        if ISO_DATE_RE.match(value):
            return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")
        if SLASH_DATE_RE.match(value):
            return datetime.strptime(value, "%d/%m/%Y").strftime("%Y-%m-%d")
        if US_DATE_RE.match(value):
            return datetime.strptime(value, "%m-%d-%Y").strftime("%Y-%m-%d")
    except ValueError:
        return None
    return None


def parse_non_negative_float(raw_value: str) -> float | None:
    try:
        val = float((raw_value or "").strip())
    except (ValueError, TypeError):
        return None
    if val < 0:
        return None
    return val


def is_valid_iso_timestamp(raw_ts: str) -> bool:
    value = (raw_ts or "").strip()
    if not value:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def quarantine_row(
    cur: sqlite3.Cursor,
    source_table: str,
    raw_row: dict,
    reasons: list[str],
    ingested_at: str,
) -> bool:
    """Insert a bad record into quarantine_records idempotently. Returns True if newly inserted."""
    payload = json.dumps(raw_row, sort_keys=True)
    reason_text = "; ".join(reasons)
    cur.execute(
        """
        INSERT OR IGNORE INTO quarantine_records (source_table, raw_payload, reason, ingested_at)
        VALUES (?, ?, ?, ?)
        """,
        (source_table, payload, reason_text, ingested_at),
    )
    return cur.rowcount == 1


def ingest_erp_orders(conn: sqlite3.Connection, path: str, ingested_at: str) -> dict:
    stats = {"loaded": 0, "skipped": 0, "quarantined": 0, "quarantine_skipped": 0}
    cur = conn.cursor()

    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            reasons = []
            order_id = (row.get("order_id") or "").strip()
            customer_tier = (row.get("customer_tier") or "").strip()
            carrier = (row.get("carrier") or "").strip()
            raw_date = (row.get("promised_delivery_date") or "").strip()
            raw_value = row.get("order_value_usd")
            raw_rate = row.get("contracted_rate_usd")
            status = (row.get("status") or "").strip()

            for field, val in [
                ("order_id", order_id),
                ("customer_tier", customer_tier),
                ("carrier", carrier),
                ("promised_delivery_date", raw_date),
                ("status", status),
            ]:
                if not val:
                    reasons.append(f"Missing required field: {field}")

            normalized_date = normalize_date(raw_date) if raw_date else None
            if raw_date and normalized_date is None:
                reasons.append(f"Unparseable date: {raw_date!r}")

            order_value_usd = parse_non_negative_float(raw_value)
            if order_value_usd is None:
                reasons.append(f"Invalid or negative order_value_usd: {raw_value!r}")

            contracted_rate_usd = parse_non_negative_float(raw_rate)
            if contracted_rate_usd is None:
                reasons.append(f"Invalid or negative contracted_rate_usd: {raw_rate!r}")

            if reasons:
                if quarantine_row(cur, "erp_orders", row, reasons, ingested_at):
                    stats["quarantined"] += 1
                else:
                    stats["quarantine_skipped"] += 1
                continue

            cur.execute(
                """
                INSERT OR IGNORE INTO erp_orders (
                    order_id, customer_tier, carrier, promised_delivery_date,
                    order_value_usd, contracted_rate_usd, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order_id,
                    customer_tier,
                    carrier,
                    normalized_date,
                    round(order_value_usd, 2),
                    round(contracted_rate_usd, 2),
                    status,
                ),
            )
            if cur.rowcount == 1:
                stats["loaded"] += 1
            else:
                stats["skipped"] += 1

    conn.commit()
    return stats


def ingest_tracking_events(conn: sqlite3.Connection, path: str, ingested_at: str) -> dict:
    stats = {"loaded": 0, "skipped": 0, "quarantined": 0, "quarantine_skipped": 0}
    cur = conn.cursor()

    with open(path, encoding="utf-8") as f:
        events = json.load(f)

    for row in events:
        reasons = []
        event_id = str(row.get("event_id") or "").strip()
        order_id = str(row.get("order_id") or "").strip()
        status = str(row.get("status") or "").strip()
        timestamp = str(row.get("timestamp") or "").strip()
        carrier = str(row.get("carrier") or "").strip()

        for field, val in [
            ("event_id", event_id),
            ("order_id", order_id),
            ("status", status),
            ("timestamp", timestamp),
            ("carrier", carrier),
        ]:
            if not val:
                reasons.append(f"Missing required field: {field}")

        if timestamp and not is_valid_iso_timestamp(timestamp):
            reasons.append(f"Unparseable timestamp: {timestamp!r}")

        if reasons:
            if quarantine_row(cur, "tracking_events", row, reasons, ingested_at):
                stats["quarantined"] += 1
            else:
                stats["quarantine_skipped"] += 1
            continue

        cur.execute(
            """
            INSERT OR IGNORE INTO tracking_events (
                event_id, order_id, status, timestamp, carrier
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (event_id, order_id, status, timestamp, carrier),
        )
        if cur.rowcount == 1:
            stats["loaded"] += 1
        else:
            stats["skipped"] += 1

    conn.commit()
    return stats


def ingest_billing_ledger(conn: sqlite3.Connection, path: str, ingested_at: str) -> dict:
    stats = {"loaded": 0, "skipped": 0, "quarantined": 0, "quarantine_skipped": 0}
    cur = conn.cursor()

    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            reasons = []
            invoice_id = (row.get("invoice_id") or "").strip()
            order_id = (row.get("order_id") or "").strip()
            carrier = (row.get("carrier") or "").strip()
            raw_amount = row.get("billed_amount")
            currency = (row.get("currency") or "").strip().upper()
            invoice_type = (row.get("invoice_type") or "").strip()

            for field, val in [
                ("invoice_id", invoice_id),
                ("order_id", order_id),
                ("carrier", carrier),
                ("currency", currency),
                ("invoice_type", invoice_type),
            ]:
                if not val:
                    reasons.append(f"Missing required field: {field}")

            if currency and currency not in FX_RATES:
                reasons.append(f"Invalid currency: {currency!r}")

            billed_amount = parse_non_negative_float(raw_amount)
            if billed_amount is None:
                reasons.append(f"Invalid or negative billed_amount: {raw_amount!r}")

            if reasons:
                if quarantine_row(cur, "billing_ledger", row, reasons, ingested_at):
                    stats["quarantined"] += 1
                else:
                    stats["quarantine_skipped"] += 1
                continue

            amount_usd = round(billed_amount / FX_RATES[currency], 2)

            cur.execute(
                """
                INSERT OR IGNORE INTO billing_ledger (
                    invoice_id, order_id, carrier, billed_amount,
                    currency, amount_usd, invoice_type
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    invoice_id,
                    order_id,
                    carrier,
                    round(billed_amount, 2),
                    currency,
                    amount_usd,
                    invoice_type,
                ),
            )
            if cur.rowcount == 1:
                stats["loaded"] += 1
            else:
                stats["skipped"] += 1

    conn.commit()
    return stats


def print_summary(conn: sqlite3.Connection, results: dict[str, dict]) -> None:
    cur = conn.cursor()
    print(f"\nIngestion Summary ({DB_PATH})")
    print("-" * 82)
    print(f"{'Table':<20} {'Loaded':>8} {'Skipped':>10} {'Quarantined':>13} {'Q-Skipped':>11} {'DB Total':>10}")
    print("-" * 82)
    for table, s in results.items():
        total = cur.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(
            f"{table:<20} {s['loaded']:>8} {s['skipped']:>10} "
            f"{s['quarantined']:>13} {s['quarantine_skipped']:>11} {total:>10}"
        )
    q_total = cur.execute("SELECT COUNT(*) FROM quarantine_records").fetchone()[0]
    print("-" * 82)
    print(f"{'quarantine_records':<20} {'':>8} {'':>10} {'':>13} {'':>11} {q_total:>10}")


def main() -> None:
    ingested_at = now_iso()
    conn = sqlite3.connect(DB_PATH)
    try:
        init_db(conn)
        results = {
            "erp_orders": ingest_erp_orders(
                conn, os.path.join(DATA_DIR, "erp_orders.csv"), ingested_at
            ),
            "tracking_events": ingest_tracking_events(
                conn, os.path.join(DATA_DIR, "carrier_webhooks.json"), ingested_at
            ),
            "billing_ledger": ingest_billing_ledger(
                conn, os.path.join(DATA_DIR, "billing_ledger.csv"), ingested_at
            ),
        }
        print_summary(conn, results)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
