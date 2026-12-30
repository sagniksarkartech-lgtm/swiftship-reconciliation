import contextlib
import html
import io
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import streamlit as st

import ingest
import reconcile
import seed_data

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DB_PATH = BASE_DIR / "swiftship.db"

EXCEPTION_TYPES = [
    "SLA_BREACH",
    "BILLING_OVERCHARGE",
    "STALLED_SHIPMENT",
    "ORPHAN_OR_CONFLICT",
]
CUSTOMER_TIERS = ["Enterprise", "Standard", "Unknown"]


@contextlib.contextmanager
def _in_project_dir():
    prev = Path.cwd()
    os.chdir(BASE_DIR)
    try:
        yield
    finally:
        os.chdir(prev)


def _db_ready() -> bool:
    if not DB_PATH.exists():
        return False
    required = {
        "erp_orders",
        "tracking_events",
        "billing_ledger",
        "quarantine_records",
        "exceptions",
    }
    try:
        with sqlite3.connect(DB_PATH) as conn:
            existing = {
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        return required.issubset(existing)
    except sqlite3.Error:
        return False


def _data_files_exist() -> bool:
    return all(
        (DATA_DIR / name).exists()
        for name in ("erp_orders.csv", "carrier_webhooks.json", "billing_ledger.csv")
    )


def ensure_initialized() -> bool:
    """Seed, ingest, and reconcile automatically if swiftship.db is missing or incomplete."""
    if _db_ready():
        return False
    with _in_project_dir():
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            if not _data_files_exist():
                seed_data.main()
            ingest.main()
            reconcile.main()
    return True


def parse_ingest_log(log_text: str) -> tuple[list[dict], str]:
    """Parse ingest.py and reconcile.py stdout into compact sidebar rows + reconcile note."""
    short_names = {
        "erp_orders": "orders",
        "tracking_events": "events",
        "billing_ledger": "billing",
    }
    rows: list[dict] = []
    rec_exc = ""
    rec_risk = ""
    for line in (log_text or "").splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0] in short_names:
            try:
                rows.append(
                    {
                        "table": short_names[parts[0]],
                        "load": int(parts[1]),
                        "skip": int(parts[2]),
                        "quar": int(parts[3]),
                    }
                )
            except ValueError:
                pass
        elif line.strip().startswith("Total exceptions"):
            rec_exc = line.split(":", 1)[1].strip()
        elif line.strip().startswith("Total $ at risk"):
            rec_risk = line.split(":", 1)[1].strip()
    footer = f"Exceptions: {rec_exc} · Risk: {rec_risk}" if (rec_exc and rec_risk) else ""
    return rows, footer


def rerun_pipeline() -> tuple[dict[str, int], dict[str, int], str]:
    """Run ingest.py and reconcile.py idempotently and return before/after counts + log."""
    before = get_table_counts()
    buf = io.StringIO()
    with _in_project_dir():
        with contextlib.redirect_stdout(buf):
            if not _data_files_exist():
                seed_data.main()
            ingest.main()
            reconcile.main()
    after = get_table_counts()
    return before, after, buf.getvalue().strip()


def replay_quarantined_record(
    quarantine_id: int,
    source_table: str,
    edited: dict[str, str],
) -> tuple[bool, str, dict]:
    """Validate edited fields, insert into target table, remove from quarantine, and re-run reconcile."""
    reasons: list[str] = []
    before_counts = get_table_counts()

    if source_table == "erp_orders":
        order_id = (edited.get("order_id") or "").strip()
        customer_tier = (edited.get("customer_tier") or "").strip()
        carrier = (edited.get("carrier") or "").strip()
        raw_date = (edited.get("promised_delivery_date") or "").strip()
        status = (edited.get("status") or "").strip()

        for field, val in (
            ("order_id", order_id),
            ("customer_tier", customer_tier),
            ("carrier", carrier),
            ("promised_delivery_date", raw_date),
            ("status", status),
        ):
            if not val:
                reasons.append(f"Missing required field: {field}")

        norm_date = ingest.normalize_date(raw_date) if raw_date else None
        if raw_date and norm_date is None:
            reasons.append(f"Unparseable date: {raw_date!r} (use YYYY-MM-DD, DD/MM/YYYY, or MM-DD-YYYY)")

        order_value = ingest.parse_non_negative_float(str(edited.get("order_value_usd", "")))
        if order_value is None:
            reasons.append(f"Invalid or negative order_value_usd: {edited.get('order_value_usd')!r}")

        contracted_rate = ingest.parse_non_negative_float(str(edited.get("contracted_rate_usd", "")))
        if contracted_rate is None:
            reasons.append(f"Invalid or negative contracted_rate_usd: {edited.get('contracted_rate_usd')!r}")

        if reasons:
            return False, "; ".join(reasons), {}

        with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO erp_orders (
                    order_id, customer_tier, carrier, promised_delivery_date,
                    order_value_usd, contracted_rate_usd, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order_id,
                    customer_tier,
                    carrier,
                    norm_date,
                    round(order_value, 2),
                    round(contracted_rate, 2),
                    status,
                ),
            )
            conn.execute("DELETE FROM quarantine_records WHERE id = ?", (quarantine_id,))
            conn.commit()
        record_label = order_id

    elif source_table == "tracking_events":
        event_id = (edited.get("event_id") or "").strip()
        order_id = (edited.get("order_id") or "").strip()
        status = (edited.get("status") or "").strip()
        timestamp = (edited.get("timestamp") or "").strip()
        carrier = (edited.get("carrier") or "").strip()

        for field, val in (
            ("event_id", event_id),
            ("order_id", order_id),
            ("status", status),
            ("timestamp", timestamp),
            ("carrier", carrier),
        ):
            if not val:
                reasons.append(f"Missing required field: {field}")

        if timestamp and not ingest.is_valid_iso_timestamp(timestamp):
            reasons.append(f"Unparseable ISO timestamp: {timestamp!r}")

        if reasons:
            return False, "; ".join(reasons), {}

        with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO tracking_events (
                    event_id, order_id, status, timestamp, carrier
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (event_id, order_id, status, timestamp, carrier),
            )
            conn.execute("DELETE FROM quarantine_records WHERE id = ?", (quarantine_id,))
            conn.commit()
        record_label = event_id

    elif source_table == "billing_ledger":
        invoice_id = (edited.get("invoice_id") or "").strip()
        order_id = (edited.get("order_id") or "").strip()
        carrier = (edited.get("carrier") or "").strip()
        currency = (edited.get("currency") or "").strip().upper()
        invoice_type = (edited.get("invoice_type") or "").strip()

        for field, val in (
            ("invoice_id", invoice_id),
            ("order_id", order_id),
            ("carrier", carrier),
            ("currency", currency),
            ("invoice_type", invoice_type),
        ):
            if not val:
                reasons.append(f"Missing required field: {field}")

        if currency and currency not in ingest.FX_RATES:
            reasons.append(f"Invalid currency: {currency!r} (expected {', '.join(ingest.FX_RATES)})")

        billed_amount = ingest.parse_non_negative_float(str(edited.get("billed_amount", "")))
        if billed_amount is None:
            reasons.append(f"Invalid or negative billed_amount: {edited.get('billed_amount')!r}")

        if reasons:
            return False, "; ".join(reasons), {}

        amount_usd = round(billed_amount / ingest.FX_RATES[currency], 2)
        with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO billing_ledger (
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
            conn.execute("DELETE FROM quarantine_records WHERE id = ?", (quarantine_id,))
            conn.commit()
        record_label = invoice_id

    else:
        return False, f"Unsupported source table: {source_table}", {}

    buf = io.StringIO()
    with _in_project_dir():
        with contextlib.redirect_stdout(buf):
            reconcile.main()

    after_counts = get_table_counts()
    return True, f"Replayed {record_label} into {source_table} and re-ran reconcile.py.", {
        "record_label": record_label,
        "source_table": source_table,
        "before_exc": before_counts["exceptions"],
        "after_exc": after_counts["exceptions"],
        "before_q": before_counts["quarantine_records"],
        "after_q": after_counts["quarantine_records"],
    }


def ensure_audit_log_table() -> None:
    """Create the persistent audit_log table in swiftship.db if it does not exist."""
    with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                exception_id INTEGER NOT NULL,
                order_id TEXT NOT NULL,
                action TEXT NOT NULL,
                actor TEXT NOT NULL,
                notes TEXT NOT NULL DEFAULT '',
                timestamp_utc TEXT NOT NULL
            )
            """
        )
        conn.commit()


def log_audit_action(
    exception_id: int,
    order_id: str,
    action: str,
    notes: str = "",
    actor: str = "VP of Operations",
) -> None:
    """Append an exception decision to the persistent audit_log table."""
    ensure_audit_log_table()
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
        conn.execute(
            """
            INSERT INTO audit_log (exception_id, order_id, action, actor, notes, timestamp_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (int(exception_id), str(order_id), action, actor, (notes or "").strip(), ts),
        )
        conn.commit()


def load_audit_log(exception_id: int) -> pd.DataFrame:
    """Load persisted audit history for a single exception (newest first)."""
    ensure_audit_log_table()
    with contextlib.closing(sqlite3.connect(DB_PATH)) as conn:
        return pd.read_sql_query(
            """
            SELECT id, exception_id, order_id, action, actor, notes, timestamp_utc
            FROM audit_log
            WHERE exception_id = ?
            ORDER BY id DESC
            """,
            conn,
            params=(int(exception_id),),
        )


def get_table_counts() -> dict[str, int]:
    tables = [
        "erp_orders",
        "tracking_events",
        "billing_ledger",
        "quarantine_records",
        "exceptions",
        "audit_log",
    ]
    counts: dict[str, int] = {}
    if not DB_PATH.exists():
        return {t: 0 for t in tables}
    with sqlite3.connect(DB_PATH) as conn:
        for t in tables:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (t,)
            ).fetchone()
            counts[t] = (
                conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] if exists else 0
            )
    return counts


def load_tables() -> dict[str, pd.DataFrame]:
    with sqlite3.connect(DB_PATH) as conn:
        return {
            "erp_orders": pd.read_sql_query(
                "SELECT * FROM erp_orders ORDER BY order_id", conn
            ),
            "tracking_events": pd.read_sql_query(
                "SELECT * FROM tracking_events ORDER BY order_id, timestamp", conn
            ),
            "billing_ledger": pd.read_sql_query(
                "SELECT * FROM billing_ledger ORDER BY order_id, invoice_id", conn
            ),
            "quarantine_records": pd.read_sql_query(
                "SELECT * FROM quarantine_records ORDER BY id", conn
            ),
            "exceptions": pd.read_sql_query(
                "SELECT * FROM exceptions ORDER BY dollar_impact_usd DESC, exception_id ASC",
                conn,
            ),
        }


def _find_quarantined_erp(quarantine_df: pd.DataFrame, order_id: str) -> dict | None:
    if quarantine_df.empty:
        return None
    sub = quarantine_df[quarantine_df["source_table"] == "erp_orders"]
    for _, row in sub.iterrows():
        try:
            payload = json.loads(row["raw_payload"])
        except (TypeError, json.JSONDecodeError):
            continue
        if str(payload.get("order_id", "")).strip() == order_id:
            return {"reason": row["reason"], "ingested_at": row["ingested_at"], "payload": payload}
    return None


def build_carrier_dispute_email(
    exc_df: pd.DataFrame,
    erp_df: pd.DataFrame,
    events_df: pd.DataFrame,
    billing_df: pd.DataFrame,
) -> tuple[dict | None, str]:
    """Generate a plain-text Carrier Dispute Notice strictly from DB values."""
    overcharges = exc_df[exc_df["exception_type"] == "BILLING_OVERCHARGE"].sort_values(
        by=["dollar_impact_usd", "exception_id"], ascending=[False, True]
    )
    if overcharges.empty:
        return None, "No BILLING_OVERCHARGE exceptions found in swiftship.db."

    top = overcharges.iloc[0].to_dict()
    oid = top["order_id"]
    carrier = top["carrier"]
    inv_rows = billing_df[billing_df["order_id"] == oid].sort_values("invoice_id")
    erp_rows = erp_df[erp_df["order_id"] == oid]
    ev_rows = events_df[events_df["order_id"] == oid].sort_values("timestamp")

    erp_status = erp_rows.iloc[0]["status"] if not erp_rows.empty else "Unknown"
    promised_date = (
        erp_rows.iloc[0]["promised_delivery_date"] if not erp_rows.empty else "N/A"
    )
    latest_event_line = "No tracking events recorded."
    if not ev_rows.empty:
        last_ev = ev_rows.iloc[-1]
        latest_event_line = (
            f"{last_ev['status']} on {last_ev['timestamp']} (Event ID: {last_ev['event_id']})"
        )

    invoice_lines = []
    for _, r in inv_rows.iterrows():
        invoice_lines.append(
            f"  - {r['invoice_id']} | {r['invoice_type']} | "
            f"{r['billed_amount']:,.2f} {r['currency']} "
            f"(${r['amount_usd']:,.2f} USD normalized)"
        )
    invoices_block = "\n".join(invoice_lines) if invoice_lines else "  - None on file"

    ref_date = reconcile.REFERENCE_NOW.strftime("%Y-%m-%d")
    body = f"""To: {carrier} Freight Billing & Claims Team
From: VP of Operations, SwiftShip Logistics
Date: {ref_date}
Subject: Formal Billing Dispute — Order {oid} | Disputed Amount: ${top['dollar_impact_usd']:,.2f} USD

Hello {carrier} Billing Team,

Our automated reconciliation audit (as of {reconcile.fmt_ts(reconcile.REFERENCE_NOW)}) identified a billing discrepancy on the shipment below. Please review the supporting ledger records and issue a credit or refund for the overcharged amount.

Shipment & Dispute Summary
--------------------------
Order ID           : {oid}
Exception ID       : EXC-{int(top['exception_id'])} ({top['exception_type']})
Order Status       : {erp_status}
Promised Delivery  : {promised_date}
Latest Tracking    : {latest_event_line}
Contracted Rate    : ${top['contracted_usd']:,.2f} USD
Net Amount Billed  : ${top['invoiced_usd']:,.2f} USD
Disputed Overcharge: ${top['dollar_impact_usd']:,.2f} USD

Invoices on File
----------------
{invoices_block}

Diagnosis
---------
{top['root_cause']}

Requested Resolution
--------------------
Please reverse the duplicate/excess billing and issue a credit memo of ${top['dollar_impact_usd']:,.2f} USD within 5 business days, referencing Order {oid} and this notice. If you believe any charge above our contracted rate of ${top['contracted_usd']:,.2f} USD is authorized, please send signed rate-addendum documentation.

Thank you for your prompt attention.

Best regards,
VP of Operations
SwiftShip Logistics
"""
    return top, body


def build_customer_update_email(
    exc_df: pd.DataFrame,
    erp_df: pd.DataFrame,
    events_df: pd.DataFrame,
) -> tuple[dict | None, str]:
    """Generate a plain-text Customer Update strictly from DB values."""
    candidates = exc_df[
        exc_df["exception_type"].isin(["SLA_BREACH", "STALLED_SHIPMENT"])
    ].sort_values(by=["dollar_impact_usd", "exception_id"], ascending=[False, True])
    if candidates.empty:
        return None, "No SLA_BREACH or STALLED_SHIPMENT exceptions found in swiftship.db."

    top = candidates.iloc[0].to_dict()
    oid = top["order_id"]
    carrier = top["carrier"]
    tier = top["customer_tier"]
    erp_rows = erp_df[erp_df["order_id"] == oid]
    ev_rows = events_df[events_df["order_id"] == oid].sort_values("timestamp")

    promised_date = (
        erp_rows.iloc[0]["promised_delivery_date"] if not erp_rows.empty else "N/A"
    )
    order_value = (
        float(erp_rows.iloc[0]["order_value_usd"]) if not erp_rows.empty else 0.0
    )

    if not ev_rows.empty:
        pickup_rows = ev_rows[ev_rows["status"] == "PickedUp"]
        pickup_line = (
            f"{pickup_rows.iloc[0]['timestamp']} (Event ID: {pickup_rows.iloc[0]['event_id']})"
            if not pickup_rows.empty
            else "Not recorded"
        )
        last_ev = ev_rows.iloc[-1]
        latest_line = (
            f"{last_ev['status']} at {last_ev['timestamp']} (Event ID: {last_ev['event_id']})"
        )
        is_delivered = last_ev["status"] == "Delivered"
    else:
        pickup_line = "Not recorded"
        latest_line = "No carrier scans recorded"
        is_delivered = False

    status_sentence = (
        f"Your shipment was delivered later than our promised date of {promised_date}."
        if is_delivered
        else f"Your shipment has not yet been delivered past our promised date of {promised_date}."
    )
    ref_date = reconcile.REFERENCE_NOW.strftime("%Y-%m-%d")
    credit_pct = 15 if tier == "Enterprise" else 5
    if top["exception_type"] == "STALLED_SHIPMENT":
        credit_pct = 10 if tier == "Enterprise" else 5

    body = f"""To: {tier} Account Team — Order {oid}
From: Operations & Customer Success, SwiftShip Logistics
Date: {ref_date}
Subject: Proactive Delivery Update & Service Credit — Order {oid} ({carrier})

Hello,

We are reaching out proactively regarding your {tier} shipment (Order {oid}). {status_sentence} We sincerely apologize for the delay and want to share the exact current status along with the remediation we are applying to your account.

Shipment Timeline & Status
--------------------------
Order ID           : {oid}
Customer Tier      : {tier}
Carrier            : {carrier}
Order Value        : ${order_value:,.2f} USD
Promised Delivery  : {promised_date} (end of day UTC)
Picked Up          : {pickup_line}
Latest Carrier Scan: {latest_line}
Issue Classification : {top['exception_type']} (Exception EXC-{int(top['exception_id'])})

What Happened
-------------
{top['root_cause']}

Remediation & Next Steps
------------------------
1. Our Operations team has escalated Order {oid} directly with {carrier} for priority resolution and continuous status monitoring.
2. Under your {tier} service commitment ({credit_pct}% of order value), we have logged an estimated service credit / exposure of ${top['dollar_impact_usd']:,.2f} USD for immediate review and application.
3. We will send the next confirmed scan update as soon as {carrier} posts final delivery confirmation.

If you would like to request an alternative delivery window or expedite a replacement shipment, please reply directly to this message referencing Order {oid}.

Sincerely,
VP of Operations
SwiftShip Logistics
"""
    return top, body


def inject_styles() -> None:
    st.markdown(
        """
        <style>
        @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600&family=Montserrat:wght@500;600;700;800&display=swap');

        /* Deep-space ambient background (Linear / Vercel / Stripe aesthetic) */
        html, body, [data-testid="stAppViewContainer"] {
            scroll-behavior: smooth;
            background-color: #0B0D13 !important;
            background-image:
                radial-gradient(ellipse 60% 45% at 8% 0%, rgba(99, 102, 241, 0.09), transparent 60%),
                radial-gradient(ellipse 50% 40% at 92% 6%, rgba(20, 184, 166, 0.08), transparent 60%),
                radial-gradient(ellipse 55% 45% at 88% 95%, rgba(244, 63, 94, 0.07), transparent 60%) !important;
            background-attachment: fixed !important;
        }
        [data-testid="stApp"] {
            background: transparent !important;
        }
        header[data-testid="stHeader"] {
            background: rgba(11, 13, 19, 0.55) !important;
            backdrop-filter: blur(10px) !important;
            -webkit-backdrop-filter: blur(10px) !important;
            border-bottom: 1px solid rgba(255, 255, 255, 0.04);
        }
        section[data-testid="stSidebar"] {
            scroll-behavior: smooth;
            background: rgba(13, 16, 24, 0.88) !important;
            backdrop-filter: blur(16px) !important;
            -webkit-backdrop-filter: blur(16px) !important;
            border-right: 1px solid rgba(255, 255, 255, 0.07) !important;
        }
        /* Minimal scrollbars (subtle until hovered) */
        ::-webkit-scrollbar {
            width: 6px;
            height: 6px;
        }
        ::-webkit-scrollbar-track {
            background: transparent;
        }
        ::-webkit-scrollbar-thumb {
            background: transparent;
            border-radius: 999px;
            transition: background 0.2s ease;
        }
        *:hover::-webkit-scrollbar-thumb {
            background: rgba(148, 163, 184, 0.28);
        }
        ::-webkit-scrollbar-thumb:hover {
            background: rgba(148, 163, 184, 0.52) !important;
        }
        /* Modern Typography: Montserrat for headings/numbers, JetBrains Mono for IDs/timestamps */
        h1, h2, h3, .chart-title, .section-title, .kpi-value, .chart-total-badge,
        .top-fix-amount, .diag-stat-val, .diagnosis-title, .dd-title {
            font-family: 'Montserrat', -apple-system, BlinkMacSystemFont, sans-serif !important;
        }
        code, .tl-evt, .inv-id, .tl-meta, .q-time, .sidebar-live code {
            font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, monospace !important;
        }
        /* Hero gradient title */
        h1 {
            background: linear-gradient(90deg, #FFFFFF 0%, #CBD5E1 62%, #94A3B8 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            background-clip: text;
            letter-spacing: -0.03em !important;
            font-weight: 800 !important;
        }
        /* Keyframe animations */
        @keyframes fadeSlideUp {
            from {
                opacity: 0;
                transform: translateY(14px);
            }
            to {
                opacity: 1;
                transform: translateY(0);
            }
        }
        @keyframes shimmerSweep {
            0% {
                transform: translateX(-120%) skewX(-18deg);
            }
            100% {
                transform: translateX(220%) skewX(-18deg);
            }
        }
        @keyframes pulse {
            0% {
                box-shadow: 0 0 0 0 var(--pulse-color, rgba(20, 184, 166, 0.55));
                opacity: 1;
            }
            70% {
                box-shadow: 0 0 0 6px rgba(20, 184, 166, 0);
                opacity: 0.78;
            }
            100% {
                box-shadow: 0 0 0 0 rgba(20, 184, 166, 0);
                opacity: 1;
            }
        }
        .pulse-dot {
            display: inline-block;
            width: 8px;
            height: 8px;
            border-radius: 999px;
            background: #14B8A6;
            --pulse-color: rgba(20, 184, 166, 0.55);
            animation: pulse 2s ease-out infinite;
            vertical-align: middle;
            flex-shrink: 0;
        }
        .pulse-dot-red {
            display: inline-block;
            width: 7px;
            height: 7px;
            border-radius: 999px;
            background: #F87171;
            --pulse-color: rgba(248, 113, 113, 0.60);
            animation: pulse 1.8s ease-out infinite;
            margin-right: 5px;
            vertical-align: middle;
        }
        /* Modern segmented pill tab bar (Linear / Vercel style) */
        [data-testid="stTabs"] [data-baseweb="tab-list"] {
            display: inline-flex !important;
            width: fit-content !important;
            max-width: 100% !important;
            gap: 6px !important;
            background: rgba(255, 255, 255, 0.04) !important;
            backdrop-filter: blur(12px) !important;
            -webkit-backdrop-filter: blur(12px) !important;
            border: 1px solid rgba(255, 255, 255, 0.08) !important;
            border-radius: 12px !important;
            padding: 4px !important;
            margin-bottom: 10px !important;
        }
        [data-testid="stTabs"] div[data-baseweb="tab-highlight"],
        [data-testid="stTabs"] div[data-baseweb="tab-border"] {
            display: none !important;
            height: 0 !important;
            background: transparent !important;
            border: none !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"] {
            position: relative !important;
            padding: 8px 18px !important;
            border-radius: 8px !important;
            border: 1px solid transparent !important;
            background: transparent !important;
            color: #94A3B8 !important;
            font-weight: 500 !important;
            font-size: 0.90rem !important;
            box-shadow: none !important;
            outline: none !important;
            height: auto !important;
            margin: 0 !important;
            transition: all 0.2s ease !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"]::before,
        [data-testid="stTabs"] button[data-baseweb="tab"]::after {
            display: none !important;
            content: none !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"] p {
            color: inherit !important;
            font-weight: inherit !important;
            margin: 0 !important;
            line-height: 1.3 !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"]:hover {
            color: #F8FAFC !important;
            background: rgba(255, 255, 255, 0.06) !important;
            border-color: rgba(255, 255, 255, 0.08) !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"][aria-selected="true"] {
            color: #F8FAFC !important;
            font-weight: 600 !important;
            background: rgba(239, 68, 68, 0.14) !important;
            border: 1px solid rgba(248, 113, 113, 0.35) !important;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 2px 8px rgba(0, 0, 0, 0.25) !important;
        }
        [data-testid="stTabs"] button[data-baseweb="tab"]:focus,
        [data-testid="stTabs"] button[data-baseweb="tab"]:focus-visible {
            outline: none !important;
            box-shadow: none !important;
        }
        /* Sidebar selectbox smooth hover transitions */
        section[data-testid="stSidebar"] [data-baseweb="select"] > div {
            background: rgba(22, 26, 38, 0.72) !important;
            border: 1px solid rgba(255, 255, 255, 0.08) !important;
            border-radius: 8px !important;
            transition: border-color 0.2s ease, box-shadow 0.2s ease, background-color 0.2s ease !important;
        }
        section[data-testid="stSidebar"] [data-baseweb="select"] > div:hover {
            border-color: rgba(20, 184, 166, 0.45) !important;
            background: rgba(30, 35, 50, 0.85) !important;
            box-shadow: 0 0 12px rgba(20, 184, 166, 0.12) !important;
        }
        /* Interactive gradient button & link button transitions */
        section[data-testid="stSidebar"] .stButton > button {
            background: linear-gradient(135deg, #F43F5E 0%, #E11D48 55%, #BE123C 100%) !important;
            border: 1px solid rgba(255, 255, 255, 0.14) !important;
            border-radius: 10px !important;
            color: #FFFFFF !important;
            font-weight: 600 !important;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.20), 0 4px 14px rgba(244, 63, 94, 0.28) !important;
            transition: transform 0.22s cubic-bezier(0.4, 0, 0.2, 1),
                        box-shadow 0.22s cubic-bezier(0.4, 0, 0.2, 1),
                        filter 0.22s ease !important;
        }
        section[data-testid="stSidebar"] .stButton > button:hover {
            transform: translateY(-1px) scale(1.02);
            filter: brightness(1.08);
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.28),
                        0 0 22px rgba(244, 63, 94, 0.45),
                        0 8px 18px rgba(0, 0, 0, 0.35) !important;
        }
        [data-testid="stLinkButton"] a {
            background: rgba(22, 26, 38, 0.78) !important;
            border: 1px solid rgba(255, 255, 255, 0.10) !important;
            border-radius: 8px !important;
            transition: transform 0.22s cubic-bezier(0.4, 0, 0.2, 1),
                        box-shadow 0.22s cubic-bezier(0.4, 0, 0.2, 1),
                        border-color 0.22s ease !important;
        }
        [data-testid="stLinkButton"] a:hover {
            transform: translateY(-1px) scale(1.02);
            border-color: rgba(59, 130, 246, 0.65) !important;
            box-shadow: 0 0 18px rgba(59, 130, 246, 0.32), 0 6px 14px rgba(0, 0, 0, 0.32) !important;
        }
        section[data-testid="stSidebar"] .stButton > button:active,
        [data-testid="stLinkButton"] a:active {
            transform: scale(0.97) !important;
        }
        /* Sidebar live status row */
        .sidebar-live {
            display: flex;
            align-items: center;
            gap: 8px;
            font-size: 0.80rem;
            color: #CBD5E1;
            margin: 4px 0 6px 0;
        }
        /* Respect reduced motion preferences */
        @media (prefers-reduced-motion: reduce) {
            *, *::before, *::after {
                animation-duration: 0.01ms !important;
                animation-iteration-count: 1 !important;
                transition-duration: 0.01ms !important;
            }
        }
        .block-container {
            padding-top: 1.5rem;
            padding-bottom: 2.5rem;
        }
        /* Hide Streamlit's hover chain-link icons on headings */
        [data-testid="stHeaderActionElements"] {
            display: none !important;
        }
        /* Glassmorphic bordered chart & drill-down containers */
        div[data-testid="stVerticalBlockBorderWrapper"] {
            background: rgba(22, 26, 38, 0.72) !important;
            backdrop-filter: blur(14px) !important;
            -webkit-backdrop-filter: blur(14px) !important;
            border: 1px solid rgba(255, 255, 255, 0.08) !important;
            border-radius: 14px !important;
            padding: 16px 18px 12px 18px !important;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 8px 24px rgba(0, 0, 0, 0.30);
            animation: fadeSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) both;
            transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:hover {
            transform: translateY(-4px) scale(1.01);
            border-color: rgba(255, 255, 255, 0.16) !important;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.10),
                        0 16px 34px rgba(0, 0, 0, 0.42),
                        0 0 22px rgba(99, 102, 241, 0.10);
        }
        .chart-header {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 12px;
            margin: -2px -4px 16px -4px;
            padding: 12px 16px;
            border-radius: 10px;
            border: 1px solid var(--chart-border, #2E3445);
            border-left: 5px solid var(--chart-accent, #14B8A6);
            background: linear-gradient(90deg, var(--chart-tint, rgba(20, 184, 166, 0.16)) 0%, rgba(30, 33, 43, 0.4) 75%);
        }
        .chart-title-wrap {
            display: flex;
            align-items: center;
            gap: 12px;
        }
        .chart-title {
            font-size: 1.25rem;
            font-weight: 700;
            color: #FFFFFF;
            letter-spacing: -0.015em;
            line-height: 1.2;
        }
        .chart-subtitle {
            font-size: 0.84rem;
            color: #CBD5E1;
            margin-top: 3px;
        }
        .chart-total-badge {
            font-size: 1.8rem;
            font-weight: 700;
            color: #F87171;
            background: transparent;
            border: none;
            padding: 0;
            line-height: 1.1;
            font-variant-numeric: tabular-nums;
            white-space: nowrap;
        }
        /* Glassmorphic executive KPI cards with shimmer sweep */
        .kpi-card {
            position: relative;
            overflow: hidden;
            background: rgba(22, 26, 38, 0.72);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-top: 3px solid var(--kpi-accent, #14B8A6);
            border-radius: 12px;
            padding: 16px 18px;
            min-height: 112px;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 8px 24px rgba(0, 0, 0, 0.30);
            animation: fadeSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) var(--kpi-delay, 0s) both;
            transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }
        .kpi-card::before,
        .top-fix-card::before {
            content: "";
            position: absolute;
            top: 0;
            left: 0;
            width: 55%;
            height: 100%;
            background: linear-gradient(90deg, transparent, rgba(255, 255, 255, 0.07), transparent);
            transform: translateX(-140%) skewX(-18deg);
            pointer-events: none;
        }
        .kpi-card:hover::before,
        .top-fix-card:hover::before {
            animation: shimmerSweep 0.75s ease forwards;
        }
        .kpi-card:hover {
            transform: translateY(-4px) scale(1.01);
            border-color: rgba(255, 255, 255, 0.16);
            border-top-color: var(--kpi-accent, #14B8A6);
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.10),
                        0 16px 32px rgba(0, 0, 0, 0.42),
                        0 0 20px rgba(99, 102, 241, 0.10);
        }
        .kpi-label {
            font-size: 0.78rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            color: #94A3B8;
        }
        .kpi-value {
            font-size: 1.85rem;
            font-weight: 700;
            line-height: 1.2;
            color: #F8FAFC;
            font-variant-numeric: tabular-nums;
            margin: 6px 0 8px 0;
        }
        .kpi-sub {
            font-size: 0.80rem;
            color: #CBD5E1;
        }
        /* Top 3 Fix Cards (glassmorphic + shimmer sweep) */
        .top-fix-card {
            position: relative;
            overflow: hidden;
            background: rgba(22, 26, 38, 0.72);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-left: 4px solid #14B8A6;
            border-radius: 12px;
            padding: 16px 18px;
            height: 100%;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 8px 24px rgba(0, 0, 0, 0.30);
            animation: fadeSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) var(--card-delay, 0.1s) both;
            transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }
        .top-fix-card:hover {
            transform: translateY(-4px) scale(1.01);
            border-color: rgba(20, 184, 166, 0.45);
            border-left-color: #2DD4BF;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.10),
                        0 16px 32px rgba(0, 0, 0, 0.42),
                        0 0 22px rgba(20, 184, 166, 0.16);
        }
        .top-fix-rank {
            font-size: 0.74rem;
            font-weight: 700;
            letter-spacing: 0.05em;
            text-transform: uppercase;
            color: #2DD4BF;
        }
        .top-fix-amount {
            font-size: 1.60rem;
            font-weight: 700;
            color: #F8FAFC;
            font-variant-numeric: tabular-nums;
            margin: 4px 0 6px 0;
        }
        .top-fix-meta {
            font-size: 0.84rem;
            color: #CBD5E1;
            margin-bottom: 10px;
            line-height: 1.45;
        }
        .top-fix-meta strong {
            color: #F8FAFC;
        }
        .top-fix-desc {
            font-size: 0.88rem;
            color: #E2E8F0;
            line-height: 1.5;
            margin-bottom: 10px;
        }
        .top-fix-desc strong {
            color: #FFFFFF;
        }
        .top-fix-action {
            font-size: 0.80rem;
            color: #94A3B8;
            line-height: 1.4;
            padding-top: 8px;
            border-top: 1px solid #2E3445;
        }
        .top-fix-action strong {
            color: #CBD5E1;
        }
        /* Severity pills */
        .sev-pill {
            display: inline-block;
            padding: 2px 8px;
            border-radius: 999px;
            font-size: 0.74rem;
            font-weight: 600;
            vertical-align: middle;
        }
        .sev-high {
            background: rgba(239, 68, 68, 0.18);
            color: #FCA5A5;
            border: 1px solid rgba(239, 68, 68, 0.45);
        }
        .sev-medium {
            background: rgba(245, 158, 11, 0.18);
            color: #FCD34D;
            border: 1px solid rgba(245, 158, 11, 0.45);
        }
        .sev-low {
            background: rgba(16, 185, 129, 0.18);
            color: #6EE7B7;
            border: 1px solid rgba(16, 185, 129, 0.45);
        }
        /* Root Cause Diagnosis Banner */
        .diagnosis-box {
            background: #272219;
            border: 1px solid #5B4721;
            border-left: 4px solid #F59E0B;
            border-radius: 10px;
            padding: 16px 18px;
            margin: 12px 0 18px 0;
            color: #F8FAFC;
            line-height: 1.5;
            box-shadow: 0 2px 6px rgba(0, 0, 0, 0.25);
        }
        .diagnosis-header {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 10px;
            margin-bottom: 8px;
            font-size: 0.94rem;
            color: #FEF3C7;
        }
        .diagnosis-stats {
            font-size: 0.84rem;
            color: #E2E8F0;
            margin-bottom: 8px;
            font-variant-numeric: tabular-nums;
        }
        .diagnosis-body {
            font-size: 0.88rem;
            color: #F1F5F9;
        }
        /* Executive email composer styling (Tab 2) */
        .email-meta {
            background: #141824;
            border: 1px solid #262C3D;
            border-radius: 8px;
            padding: 10px 14px;
            margin-bottom: 12px;
            font-size: 0.83rem;
            line-height: 1.55;
            color: #CBD5E1;
        }
        .email-meta strong {
            color: #94A3B8;
            font-weight: 600;
            display: inline-block;
            width: 62px;
        }
        .email-meta span {
            color: #F1F5F9;
        }
        div[data-testid="stTextArea"] textarea {
            font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace !important;
            font-size: 0.82rem !important;
            line-height: 1.55 !important;
            background: #0F1219 !important;
            color: #E2E8F0 !important;
            border: 1px solid #2E3445 !important;
            border-radius: 8px !important;
            padding: 14px 16px !important;
        }
        div[data-testid="stTextArea"] textarea:focus {
            border-color: #3B82F6 !important;
            box-shadow: 0 0 0 1px rgba(59, 130, 246, 0.35) !important;
        }
        /* Clean section header bar */
        .section-header {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 12px;
            margin-bottom: 14px;
            padding-bottom: 10px;
            border-bottom: 1px solid #2E3445;
        }
        .section-title {
            font-size: 1.15rem;
            font-weight: 700;
            color: #F8FAFC;
        }
        .section-sub {
            font-size: 0.80rem;
            color: #94A3B8;
            margin-top: 2px;
        }
        .count-pill {
            font-size: 0.78rem;
            font-weight: 600;
            color: #CBD5E1;
            background: rgba(148, 163, 184, 0.14);
            border: 1px solid #334155;
            border-radius: 999px;
            padding: 4px 12px;
            white-space: nowrap;
        }
        /* Drill-down Diagnosis Card (glassmorphic) */
        .diagnosis-box {
            background: rgba(22, 26, 38, 0.72);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-left: 5px solid #F59E0B;
            border-radius: 14px;
            padding: 18px 20px;
            margin: 12px 0 18px 0;
            color: #F8FAFC;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 8px 24px rgba(0, 0, 0, 0.30);
            animation: fadeSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) both;
            transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }
        .diagnosis-box:hover {
            border-color: rgba(245, 158, 11, 0.42);
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.09),
                        0 14px 30px rgba(0, 0, 0, 0.40),
                        0 0 18px rgba(245, 158, 11, 0.12);
        }
        .diagnosis-header {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 10px;
            margin-bottom: 12px;
        }
        .diagnosis-title {
            font-size: 1.08rem;
            font-weight: 700;
            color: #FFFFFF;
            display: flex;
            align-items: center;
            gap: 10px;
            flex-wrap: wrap;
        }
        .diag-metrics {
            display: grid;
            grid-template-columns: repeat(4, minmax(0, 1fr));
            gap: 10px;
            margin-bottom: 12px;
        }
        .diag-stat {
            background: #141824;
            border: 1px solid #262C3D;
            border-radius: 8px;
            padding: 9px 12px;
        }
        .diag-stat-label {
            font-size: 0.70rem;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            color: #94A3B8;
            font-weight: 600;
        }
        .diag-stat-val {
            font-size: 1.05rem;
            font-weight: 700;
            color: #F8FAFC;
            font-variant-numeric: tabular-nums;
            margin-top: 2px;
        }
        .diag-stat-val.risk {
            color: #F87171;
        }
        .diag-panels {
            display: grid;
            grid-template-columns: 1.45fr 1fr;
            gap: 10px;
        }
        .diag-panel {
            background: #141824;
            border: 1px solid #262C3D;
            border-radius: 8px;
            padding: 12px 14px;
        }
        .diag-panel-amber {
            border-left: 3px solid #F59E0B;
        }
        .diag-panel-teal {
            border-left: 3px solid #14B8A6;
        }
        .diag-panel-label {
            font-size: 0.70rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            margin-bottom: 5px;
        }
        .diag-panel-text {
            font-size: 0.90rem;
            color: #F1F5F9;
            line-height: 1.48;
        }
        .diag-panel-text strong {
            color: #FFFFFF;
        }
        .diagnosis-summary {
            font-size: 0.94rem;
            color: #F1F5F9;
            line-height: 1.5;
            margin-bottom: 6px;
        }
        .diagnosis-audit {
            font-size: 0.79rem;
            color: #94A3B8;
            line-height: 1.45;
            padding-top: 8px;
            border-top: 1px solid #2A3042;
        }
        /* Drill-down 3-column mini cards */
        .dd-head {
            display: flex;
            align-items: center;
            justify-content: space-between;
            padding-bottom: 10px;
            margin-bottom: 12px;
            border-bottom: 1px solid #2E3445;
        }
        .dd-title {
            font-size: 0.96rem;
            font-weight: 700;
            color: #FFFFFF;
            display: flex;
            align-items: center;
            gap: 8px;
        }
        .dd-dot {
            width: 8px;
            height: 8px;
            border-radius: 999px;
            display: inline-block;
        }
        .kv-list {
            display: flex;
            flex-direction: column;
            gap: 0;
        }
        .kv-row {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 10px;
            padding: 8px 2px;
            border-bottom: 1px solid rgba(46, 52, 69, 0.7);
            font-size: 0.85rem;
        }
        .kv-row:last-child {
            border-bottom: none;
        }
        .kv-key {
            color: #94A3B8;
        }
        .kv-val {
            color: #F8FAFC;
            font-weight: 600;
            text-align: right;
            font-variant-numeric: tabular-nums;
        }
        .status-pill {
            display: inline-block;
            padding: 2px 9px;
            border-radius: 999px;
            font-size: 0.73rem;
            font-weight: 600;
        }
        .status-ok {
            background: rgba(16, 185, 129, 0.16);
            color: #6EE7B7;
            border: 1px solid rgba(16, 185, 129, 0.38);
        }
        .status-warn {
            background: rgba(245, 158, 11, 0.16);
            color: #FCD34D;
            border: 1px solid rgba(245, 158, 11, 0.38);
        }
        .status-bad {
            background: rgba(239, 68, 68, 0.16);
            color: #FCA5A5;
            border: 1px solid rgba(239, 68, 68, 0.38);
        }
        /* Tracking timeline */
        .tl-wrap {
            position: relative;
            padding-left: 18px;
        }
        .tl-wrap::before {
            content: "";
            position: absolute;
            left: 5px;
            top: 8px;
            bottom: 8px;
            width: 2px;
            background: #2E3445;
        }
        .tl-item {
            position: relative;
            padding: 0 0 14px 10px;
        }
        .tl-item:last-child {
            padding-bottom: 2px;
        }
        .tl-dot {
            position: absolute;
            left: -18px;
            top: 5px;
            width: 12px;
            height: 12px;
            border-radius: 999px;
            border: 2px solid #1E212B;
        }
        .tl-status {
            font-size: 0.88rem;
            font-weight: 600;
            color: #F8FAFC;
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
        }
        .tl-evt {
            font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
            font-size: 0.72rem;
            color: #94A3B8;
            background: #141824;
            border: 1px solid #262C3D;
            padding: 1px 6px;
            border-radius: 4px;
        }
        .tl-meta {
            font-size: 0.78rem;
            color: #94A3B8;
            margin-top: 2px;
        }
        /* Billing mini-cards */
        .inv-item {
            background: #141824;
            border: 1px solid #262C3D;
            border-radius: 8px;
            padding: 10px 12px;
            margin-bottom: 8px;
        }
        .inv-top {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
        }
        .inv-id {
            font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
            font-size: 0.82rem;
            font-weight: 700;
            color: #F8FAFC;
        }
        .inv-usd {
            font-size: 0.96rem;
            font-weight: 700;
            color: #F8FAFC;
            font-variant-numeric: tabular-nums;
        }
        .inv-sub {
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-top: 5px;
            font-size: 0.78rem;
            color: #94A3B8;
        }
        .inv-total {
            display: flex;
            align-items: center;
            justify-content: space-between;
            padding-top: 10px;
            margin-top: 6px;
            border-top: 1px solid #2E3445;
            font-size: 0.86rem;
            color: #CBD5E1;
            font-weight: 600;
        }
        .inv-total strong {
            color: #F8FAFC;
            font-size: 1.02rem;
            font-variant-numeric: tabular-nums;
        }
        /* Quarantine record cards (Tab 3 - glassmorphic) */
        .q-card {
            background: rgba(22, 26, 38, 0.72);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-left: 4px solid #EF4444;
            border-radius: 12px;
            padding: 16px 18px;
            margin-bottom: 12px;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 8px 24px rgba(0, 0, 0, 0.30);
            animation: fadeSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) both;
            transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1);
        }
        .q-card:hover {
            transform: translateY(-3px) scale(1.005);
            border-color: rgba(239, 68, 68, 0.42);
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.09),
                        0 14px 30px rgba(0, 0, 0, 0.40),
                        0 0 18px rgba(239, 68, 68, 0.12);
        }
        .q-top {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 10px;
            margin-bottom: 10px;
        }
        .q-title {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 8px;
            font-size: 0.98rem;
            font-weight: 700;
            color: #FFFFFF;
        }
        .q-time {
            font-size: 0.78rem;
            color: #94A3B8;
        }
        .q-reason {
            font-size: 0.84rem;
            color: #FCA5A5;
            background: rgba(239, 68, 68, 0.12);
            border: 1px solid rgba(239, 68, 68, 0.30);
            border-radius: 6px;
            padding: 7px 10px;
            margin-bottom: 12px;
        }
        .q-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
            gap: 8px;
        }
        .q-chip {
            background: #141824;
            border: 1px solid #262C3D;
            border-radius: 6px;
            padding: 7px 10px;
        }
        .q-chip-missing {
            background: rgba(239, 68, 68, 0.12);
            border: 1px solid rgba(239, 68, 68, 0.45);
        }
        .q-chip-key {
            font-size: 0.69rem;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            color: #94A3B8;
            font-weight: 600;
        }
        .q-chip-val {
            font-size: 0.85rem;
            color: #F1F5F9;
            font-weight: 600;
            margin-top: 2px;
            word-break: break-word;
        }
        .q-chip-missing .q-chip-val {
            color: #F87171;
        }
        /* Sidebar Pipeline Status Card & Compact Log Table */
        .pipe-card {
            background: rgba(22, 26, 38, 0.78);
            backdrop-filter: blur(12px);
            -webkit-backdrop-filter: blur(12px);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-radius: 10px;
            padding: 11px 12px;
            margin: 8px 0 10px 0;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.05), 0 6px 18px rgba(0, 0, 0, 0.28);
            animation: fadeSlideUp 0.4s cubic-bezier(0.22, 1, 0.36, 1) both;
        }
        .pipe-card-warn {
            border-color: rgba(245, 158, 11, 0.35);
            background: rgba(34, 28, 18, 0.75);
        }
        .pipe-card-ok {
            border-color: rgba(20, 184, 166, 0.32);
        }
        .pipe-head {
            display: flex;
            align-items: center;
            gap: 8px;
            font-size: 0.80rem;
            font-weight: 700;
            color: #F8FAFC;
            margin-bottom: 9px;
        }
        .pipe-dot-ok {
            width: 8px;
            height: 8px;
            border-radius: 999px;
            background: #10B981;
            --pulse-color: rgba(16, 185, 129, 0.60);
            animation: pulse 2s ease-out infinite;
            flex-shrink: 0;
        }
        .pipe-dot-warn {
            width: 8px;
            height: 8px;
            border-radius: 999px;
            background: #F59E0B;
            --pulse-color: rgba(245, 158, 11, 0.60);
            animation: pulse 1.8s ease-out infinite;
            flex-shrink: 0;
        }
        .pipe-grid {
            display: grid;
            grid-template-columns: repeat(2, minmax(0, 1fr));
            gap: 5px;
        }
        .pipe-stat {
            display: flex;
            align-items: center;
            justify-content: space-between;
            background: rgba(15, 18, 25, 0.65);
            border: 1px solid rgba(255, 255, 255, 0.05);
            border-radius: 6px;
            padding: 4px 7px;
            font-size: 11px;
            color: #94A3B8;
            font-family: 'JetBrains Mono', ui-monospace, monospace;
        }
        .pipe-stat strong {
            color: #64748B;
            font-weight: 600;
        }
        .pipe-stat-pos strong {
            color: #6EE7B7;
        }
        .pipe-stat-warn {
            border-color: rgba(245, 158, 11, 0.35);
            background: rgba(245, 158, 11, 0.08);
        }
        .pipe-stat-warn strong {
            color: #FCD34D;
        }
        .pipe-log-tbl {
            width: 100%;
            border-collapse: collapse;
            font-family: 'JetBrains Mono', ui-monospace, monospace;
            font-size: 11px;
            table-layout: fixed;
        }
        .pipe-log-tbl th {
            text-align: right;
            color: #64748B;
            font-weight: 600;
            padding: 4px 4px 6px 4px;
            border-bottom: 1px solid rgba(255, 255, 255, 0.08);
            text-transform: uppercase;
            font-size: 9.5px;
            letter-spacing: 0.04em;
        }
        .pipe-log-tbl th:first-child {
            text-align: left;
            width: 38%;
        }
        .pipe-log-tbl td {
            text-align: right;
            padding: 5px 4px;
            border-bottom: 1px solid rgba(255, 255, 255, 0.05);
            color: #64748B;
            font-variant-numeric: tabular-nums;
        }
        .pipe-log-tbl td:first-child {
            text-align: left;
            color: #CBD5E1;
            font-weight: 500;
        }
        .pipe-log-tbl tr:last-child td {
            border-bottom: none;
        }
        .pipe-log-tbl tbody tr {
            transition: background-color 0.16s ease;
        }
        .pipe-log-tbl tbody tr:hover {
            background: rgba(255, 255, 255, 0.05);
        }
        .pipe-log-load {
            color: #6EE7B7 !important;
            font-weight: 600;
        }
        .pipe-log-quar {
            color: #FCD34D !important;
            font-weight: 600;
        }
        .pipe-log-foot {
            margin-top: 7px;
            padding-top: 6px;
            border-top: 1px solid rgba(255, 255, 255, 0.07);
            font-family: 'JetBrains Mono', ui-monospace, monospace;
            font-size: 10.5px;
            color: #94A3B8;
            text-align: center;
        }
        /* Quarantine replay form polish */
        [data-testid="stForm"] {
            background: rgba(15, 18, 25, 0.55) !important;
            border: 1px solid rgba(255, 255, 255, 0.06) !important;
            border-radius: 10px !important;
            padding: 16px 18px !important;
        }
        [data-testid="stFormSubmitButton"] > button {
            background: linear-gradient(135deg, #14B8A6 0%, #0D9488 100%) !important;
            color: #FFFFFF !important;
            font-weight: 700 !important;
            border: 1px solid rgba(255, 255, 255, 0.14) !important;
            border-radius: 10px !important;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.18), 0 4px 14px rgba(20, 184, 166, 0.28) !important;
            transition: transform 0.22s cubic-bezier(0.4, 0, 0.2, 1), box-shadow 0.22s ease, filter 0.22s ease !important;
        }
        [data-testid="stFormSubmitButton"] > button:hover {
            transform: translateY(-1px) scale(1.01);
            filter: brightness(1.08);
            box-shadow: 0 0 20px rgba(20, 184, 166, 0.42), 0 8px 18px rgba(0, 0, 0, 0.35) !important;
        }
        [data-testid="stFormSubmitButton"] > button:active {
            transform: scale(0.98);
        }
        /* Audit trail history list (Drill-Down) */
        .audit-head {
            font-size: 0.72rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: #94A3B8;
            margin: 14px 0 8px 0;
            padding-top: 10px;
            border-top: 1px solid rgba(255, 255, 255, 0.07);
        }
        .audit-row {
            background: rgba(15, 18, 25, 0.58);
            border: 1px solid rgba(255, 255, 255, 0.06);
            border-radius: 8px;
            padding: 9px 12px;
            margin-bottom: 6px;
        }
        .audit-top {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
        }
        .audit-meta {
            font-size: 0.76rem;
            color: #94A3B8;
        }
        .audit-note {
            font-size: 0.82rem;
            color: #CBD5E1;
            margin-top: 4px;
            line-height: 1.4;
        }
        .audit-empty {
            font-size: 0.82rem;
            color: #64748B;
            padding: 4px 2px;
        }
        /* Clean metric cards inside Tab 3 too */
        div[data-testid="stMetric"] {
            background: #1E212B;
            border: 1px solid #2E3445;
            border-radius: 10px;
            padding: 14px 16px;
        }
        div[data-testid="stMetric"] label,
        div[data-testid="stMetric"] label p {
            color: #94A3B8 !important;
        }
        div[data-testid="stMetric"] [data-testid="stMetricValue"] {
            color: #F8FAFC !important;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def severity_pill(severity: str, pulse: bool = False) -> str:
    cls = {
        "High": "sev-high",
        "Medium": "sev-medium",
        "Low": "sev-low",
    }.get(severity, "sev-medium")
    dot = '<span class="pulse-dot-red"></span>' if (pulse and severity == "High") else ""
    return f'<span class="sev-pill {cls}">{dot}{severity}</span>'


def human_type(exc_type: str) -> str:
    return {
        "SLA_BREACH": "SLA Breach",
        "BILLING_OVERCHARGE": "Billing Overcharge",
        "STALLED_SHIPMENT": "Stalled Shipment",
        "ORPHAN_OR_CONFLICT": "Orphan / Conflict",
    }.get(exc_type, str(exc_type).replace("_", " ").title())


def human_status(status: str) -> str:
    return {
        "PickedUp": "Picked Up",
        "InTransit": "In Transit",
        "OutForDelivery": "Out for Delivery",
        "Delayed": "Delayed",
        "Delivered": "Delivered",
    }.get(status, status)


def human_date(raw: str) -> str:
    try:
        dt = reconcile.parse_iso_ts(raw) if "T" in str(raw) else reconcile.parse_iso_ts(f"{raw}T00:00:00Z")
        return dt.strftime("%b %d").replace(" 0", " ")
    except Exception:
        return str(raw)


def human_datetime(raw: str) -> str:
    try:
        dt = reconcile.parse_iso_ts(str(raw))
        return dt.strftime(f"%b {dt.day}, %H:%M UTC")
    except Exception:
        return str(raw)


def format_top_fix_summary(
    row: pd.Series,
    erp_df: pd.DataFrame,
    events_df: pd.DataFrame,
    billing_df: pd.DataFrame,
) -> tuple[str, str]:
    """Return a concise, human-readable (summary_html, action_text) pair from DB records."""
    oid = row["order_id"]
    exc_type = row["exception_type"]
    carrier = row["carrier"]
    tier = row["customer_tier"]

    erp_sub = erp_df[erp_df["order_id"] == oid]
    ev_sub = events_df[events_df["order_id"] == oid].sort_values("timestamp")
    bill_sub = billing_df[billing_df["order_id"] == oid]

    promised_raw = erp_sub.iloc[0]["promised_delivery_date"] if not erp_sub.empty else None
    promised_str = human_date(promised_raw) if promised_raw else "unknown date"
    promised_eod = (
        reconcile.parse_iso_ts(f"{promised_raw}T23:59:59Z") if promised_raw else None
    )

    if exc_type == "SLA_BREACH":
        pct = 15 if tier == "Enterprise" else 5
        del_evs = ev_sub[ev_sub["status"] == "Delivered"] if not ev_sub.empty else pd.DataFrame()
        if not del_evs.empty and promised_eod is not None:
            del_dt = reconcile.parse_iso_ts(del_evs.iloc[-1]["timestamp"])
            days_late = max(0.1, (del_dt - promised_eod).total_seconds() / 86400)
            summary = (
                f"<strong>Delivered {days_late:.1f} days late</strong> — "
                f"promised {promised_str}, arrived {human_date(del_evs.iloc[-1]['timestamp'])}."
            )
            action = f"Review {pct}% {tier} SLA penalty with {carrier}."
        elif promised_eod is not None:
            days_over = max(0.1, (reconcile.REFERENCE_NOW - promised_eod).total_seconds() / 86400)
            if not ev_sub.empty:
                last_ev = ev_sub.iloc[-1]
                last_note = f"last scan: {human_status(last_ev['status'])}, {human_date(last_ev['timestamp'])}"
            else:
                last_note = "no tracking scans yet"
            summary = (
                f"<strong>{days_over:.1f} days overdue</strong> — "
                f"promised {promised_str}, still undelivered ({last_note})."
            )
            action = f"Escalate with {carrier} &amp; prepare {pct}% SLA credit."
        else:
            summary = f"<strong>Missed SLA delivery window</strong> (promised {promised_str})."
            action = f"Escalate with {carrier}."
        return summary, action

    if exc_type == "BILLING_OVERCHARGE":
        invoiced = float(row["invoiced_usd"])
        contracted = float(row["contracted_usd"])
        charge_ids = (
            sorted(bill_sub[bill_sub["invoice_type"] == "Charge"]["invoice_id"].unique())
            if not bill_sub.empty
            else []
        )
        if not erp_sub.empty and erp_sub.iloc[0]["status"] == "Cancelled":
            summary = f"<strong>Cancelled order billed ${invoiced:,.2f}</strong> instead of $0.00."
            action = f"Request full ${row['dollar_impact_usd']:,.2f} refund from {carrier}."
        elif len(charge_ids) >= 2:
            summary = (
                f"<strong>Double-billed ({len(charge_ids)} invoices)</strong> — "
                f"${invoiced:,.2f} billed vs ${contracted:,.2f} contracted."
            )
            action = f"Dispute duplicate invoice with {carrier}."
        else:
            summary = (
                f"<strong>Overcharged above contract</strong> — "
                f"${invoiced:,.2f} billed vs ${contracted:,.2f} contracted."
            )
            action = f"Request ${row['dollar_impact_usd']:,.2f} credit memo from {carrier}."
        return summary, action

    if exc_type == "STALLED_SHIPMENT":
        if not ev_sub.empty:
            last_ev = ev_sub.iloc[-1]
            last_dt = reconcile.parse_iso_ts(last_ev["timestamp"])
            hours_idle = (reconcile.REFERENCE_NOW - last_dt).total_seconds() / 3600
            summary = (
                f"<strong>Stalled {hours_idle / 24:.1f} days</strong> — "
                f"no update since {human_status(last_ev['status'])} on {human_date(last_ev['timestamp'])}."
            )
        else:
            summary = "<strong>Shipment stalled</strong> with no carrier updates in 48+ hours."
        return summary, f"Contact {carrier} to confirm parcel location."

    invoiced = float(row["invoiced_usd"])
    if invoiced > 0 and erp_sub.empty:
        summary = f"<strong>Unknown order billed ${invoiced:,.2f}</strong> with no matching ERP record."
        action = f"Verify invoice ownership with {carrier} before paying."
    else:
        summary = f"<strong>Data conflict on {oid}</strong> — check tracking timestamps and ERP record."
        action = "Review full record details in the drill-down below."
    return summary, action


def render_kpi_card(
    label: str, value: str, subtitle: str, accent: str, delay: float = 0.0
) -> None:
    st.markdown(
        f'<div class="kpi-card" style="--kpi-accent: {accent}; --kpi-delay: {delay:.2f}s;">'
        f'<div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div>'
        f'<div class="kpi-sub">{subtitle}</div>'
        f'</div>',
        unsafe_allow_html=True,
    )


def build_mailto_url(email_text: str) -> str:
    """Build a URL-encoded mailto: link pre-filled with Subject and full email body."""
    subject = ""
    for line in email_text.splitlines():
        if line.startswith("Subject:"):
            subject = line[len("Subject:"):].strip()
            break
    return f"mailto:?subject={quote(subject, safe='')}&body={quote(email_text, safe='')}"


def main() -> None:
    st.set_page_config(
        page_title="SwiftShip Logistics Reconciliation",
        page_icon="📦",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    inject_styles()

    bootstrapped = ensure_initialized()
    ensure_audit_log_table()
    if bootstrapped:
        st.toast("Initialized swiftship.db from seed, ingest, and reconcile pipeline.", icon="✅")

    tables = load_tables()
    erp_df = tables["erp_orders"]
    events_df = tables["tracking_events"]
    billing_df = tables["billing_ledger"]
    quarantine_df = tables["quarantine_records"]
    exc_df = tables["exceptions"]

    # ── Sidebar Controls ──────────────────────────────────────────────────────
    with st.sidebar:
        st.title("SwiftShip Ops")
        st.markdown(
            f'<div class="sidebar-live"><span class="pulse-dot"></span>'
            f'<span>Ref: <code>{reconcile.fmt_ts(reconcile.REFERENCE_NOW)}</code></span></div>',
            unsafe_allow_html=True,
        )
        st.divider()

        st.subheader("Filters")
        all_carriers = sorted(exc_df["carrier"].dropna().unique().tolist()) if not exc_df.empty else []
        selected_carrier = st.selectbox(
            "Carrier", ["All"] + all_carriers, index=0, key="filter_carrier"
        )

        tier_options = [t for t in CUSTOMER_TIERS if exc_df.empty or t in exc_df["customer_tier"].values]
        for t in CUSTOMER_TIERS:
            if t not in tier_options:
                tier_options.append(t)
        selected_tier = st.selectbox(
            "Customer Tier", ["All"] + tier_options, index=0, key="filter_tier"
        )

        selected_type = st.selectbox(
            "Exception Type", ["All"] + EXCEPTION_TYPES, index=0, key="filter_type"
        )

        st.divider()
        st.subheader("Pipeline Controls")
        if st.button("Re-run Ingest & Reconcile", type="primary", use_container_width=True):
            with st.spinner("Running idempotent ingest & reconcile pipeline..."):
                before, after, log_text = rerun_pipeline()
            st.session_state["last_pipeline_run"] = {
                "before": before,
                "after": after,
                "log": log_text,
            }
            st.rerun()

        if "last_pipeline_run" in st.session_state:
            run_info = st.session_state["last_pipeline_run"]
            deltas = {
                k: run_info["after"].get(k, 0) - run_info["before"].get(k, 0)
                for k in run_info["after"]
            }
            q_delta = deltas.get("quarantine_records", 0)
            if q_delta > 0:
                card_cls = "pipe-card pipe-card-warn"
                dot_cls = "pipe-dot-warn"
                title = f"{q_delta} Quarantined Record" + ("s" if q_delta != 1 else "")
            elif all(v == 0 for v in deltas.values()):
                card_cls = "pipe-card pipe-card-ok"
                dot_cls = "pipe-dot-ok"
                title = "Pipeline Synced"
            else:
                card_cls = "pipe-card pipe-card-ok"
                dot_cls = "pipe-dot-ok"
                title = "Pipeline Updated"

            label_order = [
                ("erp_orders", "Orders"),
                ("tracking_events", "Events"),
                ("billing_ledger", "Billing"),
                ("quarantine_records", "Quarantine"),
                ("exceptions", "Exceptions"),
                ("audit_log", "Audit"),
            ]
            stat_items = []
            for key, short_lbl in label_order:
                val = deltas.get(key, 0)
                val_str = f"{val:+d}" if val != 0 else "0"
                if key == "quarantine_records" and val > 0:
                    s_cls = "pipe-stat pipe-stat-warn"
                elif val > 0:
                    s_cls = "pipe-stat pipe-stat-pos"
                else:
                    s_cls = "pipe-stat"
                stat_items.append(
                    f'<div class="{s_cls}"><span>{short_lbl}</span><strong>{val_str}</strong></div>'
                )

            st.markdown(
                f'<div class="{card_cls}">'
                f'<div class="pipe-head"><span class="{dot_cls}"></span><span>{title}</span></div>'
                f'<div class="pipe-grid">{"".join(stat_items)}</div>'
                f'</div>',
                unsafe_allow_html=True,
            )

            with st.expander("View last run log"):
                log_rows, log_footer = parse_ingest_log(run_info["log"])
                if log_rows:
                    body_rows = []
                    for lr in log_rows:
                        ld_cls = ' class="pipe-log-load"' if lr["load"] > 0 else ""
                        qr_cls = ' class="pipe-log-quar"' if lr["quar"] > 0 else ""
                        body_rows.append(
                            f'<tr><td>{lr["table"]}</td>'
                            f'<td{ld_cls}>{lr["load"]}</td>'
                            f'<td>{lr["skip"]}</td>'
                            f'<td{qr_cls}>{lr["quar"]}</td></tr>'
                        )
                    foot_html = f'<div class="pipe-log-foot">{html.escape(log_footer)}</div>' if log_footer else ""
                    st.markdown(
                        '<table class="pipe-log-tbl">'
                        '<thead><tr><th>Table</th><th>Load</th><th>Skip</th><th>Quar</th></tr></thead>'
                        f'<tbody>{"".join(body_rows)}</tbody></table>{foot_html}',
                        unsafe_allow_html=True,
                    )
                else:
                    st.caption("No summary rows parsed from the last run.")

        st.divider()
        st.markdown(
            '<div class="sidebar-live"><span class="pulse-dot"></span>'
            '<span><strong>Database Snapshot</strong> &middot; <code>swiftship.db</code></span></div>',
            unsafe_allow_html=True,
        )
        counts = get_table_counts()
        st.caption(
            f"ERP Orders: **{counts['erp_orders']}**  \n"
            f"Tracking Events: **{counts['tracking_events']}**  \n"
            f"Billing Invoices: **{counts['billing_ledger']}**  \n"
            f"Exceptions: **{counts['exceptions']}**  \n"
            f"Quarantined: **{counts['quarantine_records']}**"
        )

    # ── Apply Filters ─────────────────────────────────────────────────────────
    filtered_exc = exc_df.copy()
    filtered_erp = erp_df.copy()

    if selected_carrier != "All":
        filtered_exc = filtered_exc[filtered_exc["carrier"] == selected_carrier]
        filtered_erp = filtered_erp[filtered_erp["carrier"] == selected_carrier]
    if selected_tier != "All":
        filtered_exc = filtered_exc[filtered_exc["customer_tier"] == selected_tier]
        filtered_erp = filtered_erp[filtered_erp["customer_tier"] == selected_tier]
    if selected_type != "All":
        filtered_exc = filtered_exc[filtered_exc["exception_type"] == selected_type]

    filters_active = any(
        val != "All" for val in (selected_carrier, selected_tier, selected_type)
    )

    # ── Header ────────────────────────────────────────────────────────────────
    st.title("SwiftShip Logistics Reconciliation Dashboard")

    # ── KPI Cards ─────────────────────────────────────────────────────────────
    total_risk = float(filtered_exc["dollar_impact_usd"].sum()) if not filtered_exc.empty else 0.0
    total_exc_count = len(filtered_exc)

    active_orders = filtered_erp[filtered_erp["status"] == "Active"] if not filtered_erp.empty else pd.DataFrame()
    sla_breach_orders = (
        filtered_exc[filtered_exc["exception_type"] == "SLA_BREACH"]["order_id"].nunique()
        if not filtered_exc.empty
        else 0
    )
    sla_denom = len(active_orders)
    sla_rate = (sla_breach_orders / sla_denom * 100.0) if sla_denom > 0 else 0.0

    overcharge_df = (
        filtered_exc[filtered_exc["exception_type"] == "BILLING_OVERCHARGE"]
        if not filtered_exc.empty
        else pd.DataFrame()
    )
    overcharge_total = float(overcharge_df["dollar_impact_usd"].sum()) if not overcharge_df.empty else 0.0
    overcharge_count = len(overcharge_df)

    quarantine_count = len(quarantine_df)

    k1, k2, k3, k4 = st.columns(4)
    with k1:
        render_kpi_card(
            "Total $ at Risk",
            f"${total_risk:,.2f}",
            f"{total_exc_count} exception(s)" + (" · filtered" if filters_active else " · all records"),
            "#f43f5e",
            delay=0.05,
        )
    with k2:
        render_kpi_card(
            "SLA Breach Rate",
            f"{sla_rate:.1f}%",
            f"{sla_breach_orders} of {sla_denom} active order(s)",
            "#f59e0b",
            delay=0.12,
        )
    with k3:
        render_kpi_card(
            "Billing Overcharges Found",
            f"${overcharge_total:,.2f}",
            f"{overcharge_count} billing exception(s)",
            "#3b82f6",
            delay=0.19,
        )
    with k4:
        render_kpi_card(
            "Quarantined Records",
            f"{quarantine_count}",
            "Held for data quality review",
            "#14b8a6",
            delay=0.26,
        )

    st.markdown("")

    # ── Main Tabs ─────────────────────────────────────────────────────────────
    tab1, tab2, tab3 = st.tabs(
        ["Overview & Exceptions", "Customer Emails", "Quarantine Records"]
    )

    # ── Tab 1: Overview & Exceptions ──────────────────────────────────────────
    with tab1:
        if filtered_exc.empty:
            st.info("No exceptions match the current sidebar filters.")
        else:
            # Charts
            c_left, c_right = st.columns(2, gap="medium")
            with c_left:
                with st.container(border=True):
                    by_type = (
                        filtered_exc.groupby("exception_type")["dollar_impact_usd"]
                        .sum()
                        .sort_values(ascending=False)
                    )
                    by_type.index = [
                        str(k).replace("_", " ").title().replace("Sla ", "SLA ")
                        for k in by_type.index
                    ]
                    type_total = float(by_type.sum())
                    st.markdown(
                        f"""
                        <div class="chart-header" style="--chart-accent: #14B8A6; --chart-tint: rgba(20, 184, 166, 0.18); --chart-border: rgba(20, 184, 166, 0.32);">
                            <div class="chart-title-wrap">
                                <div>
                                    <div class="chart-title">Exposure by Exception Type</div>
                                    <div class="chart-subtitle">Total USD impact grouped by rule</div>
                                </div>
                            </div>
                            <span class="chart-total-badge">${type_total:,.2f}</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    st.bar_chart(by_type, color="#14B8A6", height=290, use_container_width=True)
            with c_right:
                with st.container(border=True):
                    by_carrier = (
                        filtered_exc.groupby("carrier")["dollar_impact_usd"]
                        .sum()
                        .sort_values(ascending=False)
                    )
                    carrier_total = float(by_carrier.sum())
                    st.markdown(
                        f"""
                        <div class="chart-header" style="--chart-accent: #3B82F6; --chart-tint: rgba(59, 130, 246, 0.18); --chart-border: rgba(59, 130, 246, 0.32);">
                            <div class="chart-title-wrap">
                                <div>
                                    <div class="chart-title">Exposure by Carrier</div>
                                    <div class="chart-subtitle">Total USD impact per logistics partner</div>
                                </div>
                            </div>
                            <span class="chart-total-badge">${carrier_total:,.2f}</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    st.bar_chart(by_carrier, color="#3B82F6", height=290, use_container_width=True)

            # Top 3 Fixes Cards
            st.markdown("")
            st.subheader("Top 3 Fixes Worth the Most Money")
            top3 = filtered_exc.sort_values(
                by=["dollar_impact_usd", "exception_id"], ascending=[False, True]
            ).head(3)
            card_cols = st.columns(max(1, len(top3)))
            for idx, (_, row) in enumerate(top3.iterrows()):
                with card_cols[idx]:
                    summary_html, action_text = format_top_fix_summary(
                        row, erp_df, events_df, billing_df
                    )
                    st.markdown(
                        f"""
                        <div class="top-fix-card" style="--card-delay: {0.06 + idx * 0.08:.2f}s;">
                            <div class="top-fix-rank">#{idx + 1} Highest Impact</div>
                            <div class="top-fix-amount">${row['dollar_impact_usd']:,.2f}</div>
                            <div class="top-fix-meta">
                                <strong>{row['order_id']}</strong> &middot; {human_type(row['exception_type'])}<br>
                                {row['carrier']} &middot; {row['customer_tier']} &nbsp;{severity_pill(row['severity'])}
                            </div>
                            <div class="top-fix-desc">{summary_html}</div>
                            <div class="top-fix-action"><strong>Next step:</strong> {action_text}</div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )

            st.markdown("")
            with st.container(border=True):
                sev_order = {"High": 0, "Medium": 1, "Low": 2}
                ledger_sorted = (
                    filtered_exc.assign(_sev_rank=filtered_exc["severity"].map(sev_order).fillna(3))
                    .sort_values(
                        by=["_sev_rank", "dollar_impact_usd", "exception_id"],
                        ascending=[True, False, True],
                    )
                    .drop(columns=["_sev_rank"])
                )

                h_l, h_r = st.columns([4, 1])
                with h_l:
                    st.markdown(
                        f"""
                        <div class="section-header" style="border-bottom: none; margin-bottom: 10px; padding-bottom: 0;">
                            <div>
                                <div class="section-title">Exceptions Ledger</div>
                                <div class="section-sub">Sorted by severity (High &rarr; Medium &rarr; Low), then highest $ impact</div>
                            </div>
                            <span class="count-pill">{len(ledger_sorted)} record(s)</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                with h_r:
                    st.download_button(
                        "Export CSV",
                        data=ledger_sorted.to_csv(index=False),
                        file_name="swiftship_exceptions.csv",
                        mime="text/csv",
                        use_container_width=True,
                    )

                display_df = ledger_sorted[
                    [
                        "exception_id",
                        "order_id",
                        "exception_type",
                        "carrier",
                        "customer_tier",
                        "severity",
                        "dollar_impact_usd",
                        "invoiced_usd",
                        "contracted_usd",
                        "status",
                    ]
                ].copy()
                display_df["exception_type"] = display_df["exception_type"].map(human_type)

                def _style_severity(val: str) -> str:
                    if val == "High":
                        return "color: #FCA5A5; background-color: rgba(239, 68, 68, 0.16); font-weight: 600;"
                    if val == "Medium":
                        return "color: #FCD34D; background-color: rgba(245, 158, 11, 0.14); font-weight: 600;"
                    return "color: #6EE7B7; background-color: rgba(16, 185, 129, 0.14); font-weight: 600;"

                def _style_impact_by_severity(row: pd.Series) -> list[str]:
                    sev = row["severity"]
                    if sev == "High":
                        style = "color: #F87171; font-weight: 700;"
                    elif sev == "Medium":
                        style = "color: #FCD34D; font-weight: 600;"
                    elif row["dollar_impact_usd"] == 0:
                        style = "color: #94A3B8; font-weight: 500;"
                    else:
                        style = "color: #6EE7B7; font-weight: 600;"
                    return [style if col == "dollar_impact_usd" else "" for col in row.index]

                styled_ledger = (
                    display_df.style
                    .map(_style_severity, subset=["severity"])
                    .apply(_style_impact_by_severity, axis=1)
                )
                st.dataframe(
                    styled_ledger,
                    hide_index=True,
                    use_container_width=True,
                    height=380,
                    column_config={
                        "exception_id": st.column_config.NumberColumn("ID", format="#%d", width="small"),
                        "order_id": st.column_config.TextColumn("Order ID"),
                        "exception_type": st.column_config.TextColumn("Exception Type"),
                        "carrier": st.column_config.TextColumn("Carrier"),
                        "customer_tier": st.column_config.TextColumn("Tier"),
                        "severity": st.column_config.TextColumn("Severity", width="small"),
                        "dollar_impact_usd": st.column_config.NumberColumn("$ Impact", format="$%,.2f"),
                        "invoiced_usd": st.column_config.NumberColumn("Invoiced", format="$%,.2f"),
                        "contracted_usd": st.column_config.NumberColumn("Contracted", format="$%,.2f"),
                        "status": st.column_config.TextColumn("Status", width="small"),
                    },
                )

            # Side-by-Side Exception Inspector
            st.markdown("")
            st.subheader("Exception Drill-Down")
            ordered_exc = filtered_exc.sort_values(
                by=["dollar_impact_usd", "exception_id"], ascending=[False, True]
            )
            label_map = {
                (
                    f"EXC-{int(r['exception_id'])}  ·  {r['order_id']}  ·  "
                    f"{human_type(r['exception_type'])}  ·  ${r['dollar_impact_usd']:,.2f}  ·  {r['carrier']}"
                ): int(r["exception_id"])
                for _, r in ordered_exc.iterrows()
            }
            chosen_label = st.selectbox(
                "Select an exception to inspect source records:",
                list(label_map.keys()),
                index=0,
            )
            chosen_id = label_map[chosen_label]
            chosen = ordered_exc[ordered_exc["exception_id"] == chosen_id].iloc[0]
            chosen_oid = chosen["order_id"]
            chosen_summary, chosen_action = format_top_fix_summary(
                chosen, erp_df, events_df, billing_df
            )

            st.markdown(
                f"""
                <div class="diagnosis-box">
                    <div class="diagnosis-header">
                        <div class="diagnosis-title">
                            <span>Root Cause Diagnosis — EXC-{chosen_id} ({chosen_oid})</span>
                            {severity_pill(chosen['severity'], pulse=True)}
                            <span class="count-pill">{human_type(chosen['exception_type'])}</span>
                        </div>
                    </div>
                    <div class="diag-metrics">
                        <div class="diag-stat">
                            <div class="diag-stat-label">Financial Impact</div>
                            <div class="diag-stat-val risk">${chosen['dollar_impact_usd']:,.2f}</div>
                        </div>
                        <div class="diag-stat">
                            <div class="diag-stat-label">Invoiced (USD)</div>
                            <div class="diag-stat-val">${chosen['invoiced_usd']:,.2f}</div>
                        </div>
                        <div class="diag-stat">
                            <div class="diag-stat-label">Contracted (USD)</div>
                            <div class="diag-stat-val">${chosen['contracted_usd']:,.2f}</div>
                        </div>
                        <div class="diag-stat">
                            <div class="diag-stat-label">Carrier</div>
                            <div class="diag-stat-val">{chosen['carrier']}</div>
                        </div>
                    </div>
                    <div class="diag-panels">
                        <div class="diag-panel diag-panel-amber">
                            <div class="diag-panel-label" style="color:#FBBF24;">What Happened</div>
                            <div class="diag-panel-text">{chosen_summary}</div>
                        </div>
                        <div class="diag-panel diag-panel-teal">
                            <div class="diag-panel-label" style="color:#2DD4BF;">Recommended Action</div>
                            <div class="diag-panel-text">{chosen_action}</div>
                        </div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            with st.expander("View technical audit detail"):
                st.caption(chosen["root_cause"])

            col_erp, col_events, col_billing = st.columns(3, gap="medium")
            with col_erp:
                with st.container(border=True):
                    erp_sub = erp_df[erp_df["order_id"] == chosen_oid]
                    erp_badge = "1 record" if not erp_sub.empty else "missing"
                    st.markdown(
                        f"""
                        <div class="dd-head">
                            <div class="dd-title"><span class="dd-dot" style="background:#14B8A6;"></span>ERP Order</div>
                            <span class="count-pill">{erp_badge}</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    if not erp_sub.empty:
                        rec = erp_sub.iloc[0]
                        st_cls = "status-ok" if rec["status"] == "Active" else "status-bad"
                        tier_cls = "status-warn" if rec["customer_tier"] == "Enterprise" else "count-pill"
                        st.markdown(
                            f"""
                            <div class="kv-list">
                                <div class="kv-row"><span class="kv-key">Order ID</span><span class="kv-val">{rec['order_id']}</span></div>
                                <div class="kv-row"><span class="kv-key">Customer Tier</span><span class="status-pill {tier_cls}">{rec['customer_tier']}</span></div>
                                <div class="kv-row"><span class="kv-key">Carrier</span><span class="kv-val">{rec['carrier']}</span></div>
                                <div class="kv-row"><span class="kv-key">Promised Delivery</span><span class="kv-val">{human_date(rec['promised_delivery_date'])}</span></div>
                                <div class="kv-row"><span class="kv-key">Order Value</span><span class="kv-val">${rec['order_value_usd']:,.2f}</span></div>
                                <div class="kv-row"><span class="kv-key">Contracted Rate</span><span class="kv-val">${rec['contracted_rate_usd']:,.2f}</span></div>
                                <div class="kv-row"><span class="kv-key">Status</span><span class="status-pill {st_cls}">{rec['status']}</span></div>
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )
                    else:
                        q_match = _find_quarantined_erp(quarantine_df, chosen_oid)
                        if q_match:
                            st.warning(
                                f"Held in `quarantine_records`: **{q_match['reason']}**"
                            )
                            st.json(q_match["payload"])
                        else:
                            st.error(
                                f"No ERP record found for **{chosen_oid}** (true orphan reference)."
                            )

            with col_events:
                with st.container(border=True):
                    ev_sub = events_df[events_df["order_id"] == chosen_oid].sort_values("timestamp")
                    st.markdown(
                        f"""
                        <div class="dd-head">
                            <div class="dd-title"><span class="dd-dot" style="background:#3B82F6;"></span>Tracking Timeline</div>
                            <span class="count-pill">{len(ev_sub)} event(s)</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    if not ev_sub.empty:
                        dot_colors = {
                            "PickedUp": "#3B82F6",
                            "InTransit": "#F59E0B",
                            "Delayed": "#EF4444",
                            "OutForDelivery": "#A855F7",
                            "Delivered": "#10B981",
                        }
                        tl_items = []
                        for _, ev in ev_sub.iterrows():
                            dcol = dot_colors.get(ev["status"], "#94A3B8")
                            tl_items.append(
                                f'<div class="tl-item">'
                                f'<span class="tl-dot" style="background:{dcol};"></span>'
                                f'<div class="tl-status"><span>{human_status(ev["status"])}</span>'
                                f'<span class="tl-evt">{ev["event_id"]}</span></div>'
                                f'<div class="tl-meta">{human_datetime(ev["timestamp"])} &middot; {ev["carrier"]}</div>'
                                f'</div>'
                            )
                        st.markdown(
                            f'<div class="tl-wrap">{"".join(tl_items)}</div>',
                            unsafe_allow_html=True,
                        )
                    else:
                        st.info(f"No tracking events for **{chosen_oid}**.")

            with col_billing:
                with st.container(border=True):
                    bill_sub = billing_df[billing_df["order_id"] == chosen_oid].sort_values("invoice_id")
                    st.markdown(
                        f"""
                        <div class="dd-head">
                            <div class="dd-title"><span class="dd-dot" style="background:#F59E0B;"></span>Billing Ledger</div>
                            <span class="count-pill">{len(bill_sub)} invoice(s)</span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                    if not bill_sub.empty:
                        inv_html = []
                        net_usd = 0.0
                        for _, inv in bill_sub.iterrows():
                            is_refund = inv["invoice_type"] == "Refund"
                            net_usd += -float(inv["amount_usd"]) if is_refund else float(inv["amount_usd"])
                            t_cls = "status-ok" if is_refund else "status-warn"
                            sign = "−" if is_refund else ""
                            inv_html.append(
                                f'<div class="inv-item">'
                                f'<div class="inv-top">'
                                f'<span class="inv-id">{inv["invoice_id"]}</span>'
                                f'<span class="inv-usd">{sign}${inv["amount_usd"]:,.2f}</span>'
                                f'</div>'
                                f'<div class="inv-sub">'
                                f'<span class="status-pill {t_cls}">{inv["invoice_type"]}</span>'
                                f'<span>{inv["billed_amount"]:,.2f} {inv["currency"]}</span>'
                                f'</div>'
                                f'</div>'
                            )
                        inv_html.append(
                            f'<div class="inv-total"><span>Net Billed (USD)</span><strong>${net_usd:,.2f}</strong></div>'
                        )
                        st.markdown("".join(inv_html), unsafe_allow_html=True)
                    else:
                        st.info(f"No billing invoices for **{chosen_oid}**.")

            # Decision & Persistent Audit Trail
            st.markdown("")
            with st.container(border=True):
                st.markdown(
                    '<div class="dd-head">'
                    '<div class="dd-title"><span class="dd-dot" style="background:#6366F1;"></span>Decision &amp; Audit Trail</div>'
                    f'<span class="count-pill">EXC-{chosen_id} &middot; {chosen_oid}</span>'
                    '</div>',
                    unsafe_allow_html=True,
                )

                if st.session_state.get("last_audit_exc") == chosen_id:
                    last_act = st.session_state.pop("last_audit_action", None)
                    st.session_state.pop("last_audit_exc", None)
                    if last_act:
                        st.success(f"Logged **{last_act}** for **EXC-{chosen_id} ({chosen_oid})** to `audit_log`.")

                audit_note = st.text_input(
                    "Decision note (optional)",
                    placeholder="Optional note (e.g., dispute sent to claims team, credit memo pending)...",
                    key=f"audit_note_{chosen_id}",
                    label_visibility="collapsed",
                )

                a_col1, a_col2, a_col3 = st.columns(3, gap="small")
                with a_col1:
                    if st.button("Approve Dispute", key=f"btn_dispute_{chosen_id}", use_container_width=True):
                        log_audit_action(chosen_id, chosen_oid, "Approve Dispute", audit_note)
                        st.session_state["last_audit_exc"] = chosen_id
                        st.session_state["last_audit_action"] = "Approve Dispute"
                        st.rerun()
                with a_col2:
                    if st.button("Mark Resolved", key=f"btn_resolve_{chosen_id}", use_container_width=True):
                        log_audit_action(chosen_id, chosen_oid, "Mark Resolved", audit_note)
                        st.session_state["last_audit_exc"] = chosen_id
                        st.session_state["last_audit_action"] = "Mark Resolved"
                        st.rerun()
                with a_col3:
                    if st.button("Escalate", key=f"btn_escalate_{chosen_id}", use_container_width=True):
                        log_audit_action(chosen_id, chosen_oid, "Escalate", audit_note)
                        st.session_state["last_audit_exc"] = chosen_id
                        st.session_state["last_audit_action"] = "Escalate"
                        st.rerun()

                history_df = load_audit_log(chosen_id)
                st.markdown('<div class="audit-head">Action History</div>', unsafe_allow_html=True)
                if history_df.empty:
                    st.markdown(
                        '<div class="audit-empty">No decisions logged yet for this exception.</div>',
                        unsafe_allow_html=True,
                    )
                else:
                    action_cls_map = {
                        "Approve Dispute": "status-warn",
                        "Mark Resolved": "status-ok",
                        "Escalate": "status-bad",
                    }
                    rows_html = []
                    for _, arow in history_df.iterrows():
                        a_cls = action_cls_map.get(arow["action"], "count-pill")
                        note_txt = html.escape(str(arow["notes"]).strip())
                        note_div = f'<div class="audit-note">{note_txt}</div>' if note_txt else ""
                        rows_html.append(
                            f'<div class="audit-row">'
                            f'<div class="audit-top">'
                            f'<span class="status-pill {a_cls}">{html.escape(str(arow["action"]))}</span>'
                            f'<span class="audit-meta">{html.escape(str(arow["actor"]))} &middot; <code>{human_datetime(arow["timestamp_utc"])}</code></span>'
                            f'</div>'
                            f'{note_div}'
                            f'</div>'
                        )
                    st.markdown("".join(rows_html), unsafe_allow_html=True)

    # ── Tab 2: Customer Emails ────────────────────────────────────────────────
    with tab2:
        st.subheader("Ready-to-Send Emails")
        if filters_active:
            st.info(
                "Note: Emails below always reflect the highest-impact records across the full "
                "`swiftship.db` dataset (unaffected by sidebar filters)."
            )

        dispute_exc, dispute_text = build_carrier_dispute_email(
            exc_df, erp_df, events_df, billing_df
        )
        update_exc, update_text = build_customer_update_email(
            exc_df, erp_df, events_df
        )

        def _extract_header(text: str, prefix: str) -> str:
            for line in text.splitlines():
                if line.startswith(prefix):
                    return line[len(prefix):].strip()
            return "—"

        e_col1, e_col2 = st.columns(2, gap="medium")
        with e_col1:
            with st.container(border=True):
                d_sub = (
                    f"{dispute_exc['order_id']} · {dispute_exc['carrier']} · Billing Dispute"
                    if dispute_exc
                    else "No billing overcharges found"
                )
                d_amt = f"${dispute_exc['dollar_impact_usd']:,.2f}" if dispute_exc else "$0.00"
                st.markdown(
                    f"""
                    <div class="chart-header" style="--chart-accent: #3B82F6; --chart-tint: rgba(59, 130, 246, 0.18); --chart-border: rgba(59, 130, 246, 0.32);">
                        <div class="chart-title-wrap">
                            <div>
                                <div class="chart-title">Carrier Dispute Notice</div>
                                <div class="chart-subtitle">{d_sub}</div>
                            </div>
                        </div>
                        <span class="chart-total-badge">{d_amt}</span>
                    </div>
                    <div class="email-meta">
                        <div><strong>To</strong> <span>{_extract_header(dispute_text, 'To:')}</span></div>
                        <div><strong>Subject</strong> <span>{_extract_header(dispute_text, 'Subject:')}</span></div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                st.text_area(
                    "Carrier Dispute Email",
                    value=dispute_text,
                    height=460,
                    key="carrier_dispute_email",
                    label_visibility="collapsed",
                )
                btn_d1, btn_d2 = st.columns(2)
                with btn_d1:
                    if dispute_exc:
                        st.link_button(
                            "Open in Email App",
                            url=build_mailto_url(dispute_text),
                            use_container_width=True,
                        )
                with btn_d2:
                    st.download_button(
                        "Download (.txt)",
                        data=dispute_text,
                        file_name=f"carrier_dispute_{dispute_exc['order_id'] if dispute_exc else 'none'}.txt",
                        mime="text/plain",
                        use_container_width=True,
                    )

        with e_col2:
            with st.container(border=True):
                u_sub = (
                    f"{update_exc['order_id']} · {update_exc['customer_tier']} · {update_exc['carrier']}"
                    if update_exc
                    else "No SLA breach or stalled orders found"
                )
                u_amt = f"${update_exc['dollar_impact_usd']:,.2f}" if update_exc else "$0.00"
                st.markdown(
                    f"""
                    <div class="chart-header" style="--chart-accent: #14B8A6; --chart-tint: rgba(20, 184, 166, 0.18); --chart-border: rgba(20, 184, 166, 0.32);">
                        <div class="chart-title-wrap">
                            <div>
                                <div class="chart-title">Customer Update</div>
                                <div class="chart-subtitle">{u_sub}</div>
                            </div>
                        </div>
                        <span class="chart-total-badge">{u_amt}</span>
                    </div>
                    <div class="email-meta">
                        <div><strong>To</strong> <span>{_extract_header(update_text, 'To:')}</span></div>
                        <div><strong>Subject</strong> <span>{_extract_header(update_text, 'Subject:')}</span></div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                st.text_area(
                    "Customer Update Email",
                    value=update_text,
                    height=460,
                    key="customer_update_email",
                    label_visibility="collapsed",
                )
                btn_u1, btn_u2 = st.columns(2)
                with btn_u1:
                    if update_exc:
                        st.link_button(
                            "Open in Email App",
                            url=build_mailto_url(update_text),
                            use_container_width=True,
                        )
                with btn_u2:
                    st.download_button(
                        "Download (.txt)",
                        data=update_text,
                        file_name=f"customer_update_{update_exc['order_id'] if update_exc else 'none'}.txt",
                        mime="text/plain",
                        use_container_width=True,
                    )

    # ── Tab 3: Quarantine Records ─────────────────────────────────────────────
    with tab3:
        st.subheader("Quarantine Records")

        if "last_replay_result" in st.session_state:
            rr = st.session_state["last_replay_result"]
            exc_delta = rr["after_exc"] - rr["before_exc"]
            delta_str = f"{exc_delta:+d}" if exc_delta != 0 else "0"
            st.success(
                f"**Fixed & replayed `{rr['record_label']}` into `{rr['source_table']}`.** "
                f"Quarantined rows: **{rr['before_q']} → {rr['after_q']}** · "
                f"Exceptions: **{rr['before_exc']} → {rr['after_exc']}** ({delta_str})."
            )

        if quarantine_df.empty:
            st.success("All quarantined records have been resolved and replayed into the pipeline.")
        else:
            top_reason = quarantine_df["reason"].value_counts().index[0]
            q_col1, q_col2, q_col3 = st.columns(3)
            with q_col1:
                render_kpi_card(
                    "Quarantined Rows",
                    f"{len(quarantine_df)}",
                    "Isolated instead of dropped",
                    "#EF4444",
                    delay=0.05,
                )
            with q_col2:
                render_kpi_card(
                    "Affected Source Tables",
                    f"{quarantine_df['source_table'].nunique()}",
                    ", ".join(sorted(quarantine_df["source_table"].unique())),
                    "#F59E0B",
                    delay=0.12,
                )
            with q_col3:
                render_kpi_card(
                    "Primary Issue",
                    "Missing Field" if "Missing" in top_reason else "Validation",
                    top_reason,
                    "#3B82F6",
                    delay=0.19,
                )

            st.markdown("")
            with st.container(border=True):
                st.markdown(
                    '<div class="chart-header" style="--chart-accent:#14B8A6;--chart-tint:rgba(20,184,166,0.16);--chart-border:rgba(20,184,166,0.32);">'
                    '<div class="chart-title-wrap"><div>'
                    '<div class="chart-title">Fix &amp; Replay into Pipeline</div>'
                    '</div></div></div>',
                    unsafe_allow_html=True,
                )

                q_label_map: dict[str, dict] = {}
                for _, qrow in quarantine_df.iterrows():
                    try:
                        q_pay = json.loads(qrow["raw_payload"])
                    except (TypeError, json.JSONDecodeError):
                        q_pay = {}
                    rid = (
                        q_pay.get("order_id")
                        or q_pay.get("invoice_id")
                        or q_pay.get("event_id")
                        or f"Row #{qrow['id']}"
                    )
                    lbl = f"#{int(qrow['id'])}  ·  {rid}  ·  {qrow['source_table']}  ·  {qrow['reason']}"
                    q_label_map[lbl] = {
                        "id": int(qrow["id"]),
                        "source_table": qrow["source_table"],
                        "reason": qrow["reason"],
                        "payload": q_pay,
                    }

                selected_q_label = st.selectbox(
                    "Select a quarantined record to repair:",
                    list(q_label_map.keys()),
                    key="quarantine_replay_select",
                )
                sel_q = q_label_map[selected_q_label]
                qid = sel_q["id"]
                src_tbl = sel_q["source_table"]
                pay = sel_q["payload"]

                st.caption(f"Current failure reason: **{sel_q['reason']}**")

                edited_fields: dict[str, str] = {}
                with st.form(key=f"replay_form_{qid}"):
                    if src_tbl == "erp_orders":
                        f1, f2, f3 = st.columns(3)
                        with f1:
                            edited_fields["order_id"] = st.text_input(
                                "Order ID", value=str(pay.get("order_id", "")), key=f"q_{qid}_oid"
                            )
                            tier_opts = ["Enterprise", "Standard"]
                            cur_tier = str(pay.get("customer_tier", "Standard"))
                            if cur_tier and cur_tier not in tier_opts:
                                tier_opts.append(cur_tier)
                            edited_fields["customer_tier"] = st.selectbox(
                                "Customer Tier",
                                tier_opts,
                                index=tier_opts.index(cur_tier) if cur_tier in tier_opts else 0,
                                key=f"q_{qid}_tier",
                            )
                        with f2:
                            carrier_opts = ["", "FedEx", "UPS", "DHL", "Delhivery"]
                            cur_carrier = str(pay.get("carrier", "")).strip()
                            if cur_carrier and cur_carrier not in carrier_opts:
                                carrier_opts.append(cur_carrier)
                            edited_fields["carrier"] = st.selectbox(
                                "Carrier (required)",
                                carrier_opts,
                                index=carrier_opts.index(cur_carrier) if cur_carrier in carrier_opts else 0,
                                key=f"q_{qid}_carrier",
                            )
                            edited_fields["promised_delivery_date"] = st.text_input(
                                "Promised Delivery Date",
                                value=str(pay.get("promised_delivery_date", "")),
                                help="Accepts YYYY-MM-DD, DD/MM/YYYY, or MM-DD-YYYY.",
                                key=f"q_{qid}_date",
                            )
                        with f3:
                            edited_fields["order_value_usd"] = st.text_input(
                                "Order Value (USD)",
                                value=str(pay.get("order_value_usd", "")),
                                key=f"q_{qid}_val",
                            )
                            edited_fields["contracted_rate_usd"] = st.text_input(
                                "Contracted Rate (USD)",
                                value=str(pay.get("contracted_rate_usd", "")),
                                key=f"q_{qid}_rate",
                            )
                        status_opts = ["Active", "Cancelled"]
                        cur_status = str(pay.get("status", "Active"))
                        if cur_status and cur_status not in status_opts:
                            status_opts.append(cur_status)
                        edited_fields["status"] = st.selectbox(
                            "Order Status",
                            status_opts,
                            index=status_opts.index(cur_status) if cur_status in status_opts else 0,
                            key=f"q_{qid}_status",
                        )

                    elif src_tbl == "tracking_events":
                        f1, f2 = st.columns(2)
                        with f1:
                            edited_fields["event_id"] = st.text_input(
                                "Event ID", value=str(pay.get("event_id", "")), key=f"q_{qid}_eid"
                            )
                            edited_fields["order_id"] = st.text_input(
                                "Order ID", value=str(pay.get("order_id", "")), key=f"q_{qid}_oid"
                            )
                            carrier_opts = ["", "FedEx", "UPS", "DHL", "Delhivery"]
                            cur_carrier = str(pay.get("carrier", "")).strip()
                            if cur_carrier and cur_carrier not in carrier_opts:
                                carrier_opts.append(cur_carrier)
                            edited_fields["carrier"] = st.selectbox(
                                "Carrier",
                                carrier_opts,
                                index=carrier_opts.index(cur_carrier) if cur_carrier in carrier_opts else 0,
                                key=f"q_{qid}_carrier",
                            )
                        with f2:
                            st_opts = ["", "PickedUp", "InTransit", "Delayed", "OutForDelivery", "Delivered"]
                            cur_st = str(pay.get("status", "")).strip()
                            if cur_st and cur_st not in st_opts:
                                st_opts.append(cur_st)
                            edited_fields["status"] = st.selectbox(
                                "Event Status",
                                st_opts,
                                index=st_opts.index(cur_st) if cur_st in st_opts else 0,
                                key=f"q_{qid}_status",
                            )
                            edited_fields["timestamp"] = st.text_input(
                                "Timestamp (ISO UTC)",
                                value=str(pay.get("timestamp", "")),
                                key=f"q_{qid}_ts",
                            )

                    elif src_tbl == "billing_ledger":
                        f1, f2, f3 = st.columns(3)
                        with f1:
                            edited_fields["invoice_id"] = st.text_input(
                                "Invoice ID", value=str(pay.get("invoice_id", "")), key=f"q_{qid}_iid"
                            )
                            edited_fields["order_id"] = st.text_input(
                                "Order ID", value=str(pay.get("order_id", "")), key=f"q_{qid}_oid"
                            )
                        with f2:
                            carrier_opts = ["", "FedEx", "UPS", "DHL", "Delhivery"]
                            cur_carrier = str(pay.get("carrier", "")).strip()
                            if cur_carrier and cur_carrier not in carrier_opts:
                                carrier_opts.append(cur_carrier)
                            edited_fields["carrier"] = st.selectbox(
                                "Carrier",
                                carrier_opts,
                                index=carrier_opts.index(cur_carrier) if cur_carrier in carrier_opts else 0,
                                key=f"q_{qid}_carrier",
                            )
                            edited_fields["billed_amount"] = st.text_input(
                                "Billed Amount",
                                value=str(pay.get("billed_amount", "")),
                                key=f"q_{qid}_amt",
                            )
                        with f3:
                            cur_opts = ["", "USD", "EUR", "INR"]
                            cur_c = str(pay.get("currency", "")).strip().upper()
                            if cur_c and cur_c not in cur_opts:
                                cur_opts.append(cur_c)
                            edited_fields["currency"] = st.selectbox(
                                "Currency",
                                cur_opts,
                                index=cur_opts.index(cur_c) if cur_c in cur_opts else 0,
                                key=f"q_{qid}_cur",
                            )
                            type_opts = ["Charge", "Refund"]
                            cur_t = str(pay.get("invoice_type", "Charge")).strip()
                            if cur_t and cur_t not in type_opts:
                                type_opts.append(cur_t)
                            edited_fields["invoice_type"] = st.selectbox(
                                "Invoice Type",
                                type_opts,
                                index=type_opts.index(cur_t) if cur_t in type_opts else 0,
                                key=f"q_{qid}_type",
                            )

                    submitted = st.form_submit_button(
                        "Fix & Replay into Pipeline", use_container_width=True
                    )
                    if submitted:
                        ok, msg, stats = replay_quarantined_record(qid, src_tbl, edited_fields)
                        if ok:
                            st.session_state["last_replay_result"] = stats
                            st.rerun()
                        else:
                            st.error(f"Validation failed: {msg}")

                st.caption(
                    "Note: Re-running full raw CSV ingestion later (`Re-run Ingest & Reconcile`) "
                    "will re-flag the original unmodified row from `data/`."
                )

            st.markdown("")
            for _, row in quarantine_df.iterrows():
                try:
                    payload = json.loads(row["raw_payload"])
                except (TypeError, json.JSONDecodeError):
                    payload = {}
                rec_id = payload.get("order_id") or payload.get("invoice_id") or payload.get("event_id") or f"Row #{row['id']}"

                chips_html = []
                for k, v in payload.items():
                    is_missing = str(v).strip() == ""
                    cls = "q-chip q-chip-missing" if is_missing else "q-chip"
                    label = k.replace("_", " ")
                    display_v = "MISSING" if is_missing else str(v)
                    chips_html.append(
                        f'<div class="{cls}"><div class="q-chip-key">{label}</div>'
                        f'<div class="q-chip-val">{display_v}</div></div>'
                    )

                st.markdown(
                    f"""
                    <div class="q-card">
                        <div class="q-top">
                            <div class="q-title">
                                <span>{rec_id}</span>
                                <span class="count-pill">{row['source_table']}</span>
                                <span class="status-pill status-bad">Quarantined</span>
                            </div>
                            <span class="q-time">Ingested {human_datetime(row['ingested_at'])}</span>
                        </div>
                        <div class="q-reason"><strong>Reason:</strong> {row['reason']}</div>
                        <div class="q-grid">{"".join(chips_html)}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

            with st.expander("View raw JSON payloads"):
                for _, row in quarantine_df.iterrows():
                    st.caption(f"Row #{row['id']} · `{row['source_table']}` · {row['ingested_at']}")
                    try:
                        st.json(json.loads(row["raw_payload"]))
                    except (TypeError, json.JSONDecodeError):
                        st.code(str(row["raw_payload"]), language="text")


if __name__ == "__main__":
    main()
