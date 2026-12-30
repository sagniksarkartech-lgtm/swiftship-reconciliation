import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone

DB_PATH = "swiftship.db"
REFERENCE_NOW = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)


def parse_iso_ts(raw_ts: str) -> datetime:
    dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def recreate_exceptions_table(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS exceptions")
    cur.execute(
        """
        CREATE TABLE exceptions (
            exception_id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id TEXT NOT NULL,
            exception_type TEXT NOT NULL,
            carrier TEXT NOT NULL,
            customer_tier TEXT NOT NULL,
            severity TEXT NOT NULL,
            dollar_impact_usd REAL NOT NULL,
            invoiced_usd REAL NOT NULL,
            contracted_usd REAL NOT NULL,
            root_cause TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'Open'
        )
        """
    )
    conn.commit()


def load_source_data(conn: sqlite3.Connection):
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    erp_orders = {
        r["order_id"]: dict(r)
        for r in cur.execute("SELECT * FROM erp_orders ORDER BY order_id").fetchall()
    }

    events_by_order: dict[str, list[dict]] = defaultdict(list)
    for r in cur.execute("SELECT * FROM tracking_events ORDER BY order_id, timestamp").fetchall():
        ev = dict(r)
        ev["_dt"] = parse_iso_ts(ev["timestamp"])
        events_by_order[ev["order_id"]].append(ev)

    invoices_by_order: dict[str, list[dict]] = defaultdict(list)
    for r in cur.execute("SELECT * FROM billing_ledger ORDER BY order_id, invoice_id").fetchall():
        invoices_by_order[r["order_id"]].append(dict(r))

    quarantined_erp: dict[str, dict] = {}
    for r in cur.execute(
        "SELECT source_table, raw_payload, reason FROM quarantine_records WHERE source_table = 'erp_orders'"
    ).fetchall():
        payload = json.loads(r["raw_payload"])
        oid = (payload.get("order_id") or "").strip()
        if oid:
            quarantined_erp[oid] = {
                "payload": payload,
                "reason": r["reason"],
            }

    return erp_orders, events_by_order, invoices_by_order, quarantined_erp


def billing_totals(invoices: list[dict]) -> tuple[float, float, float, list[str], list[str]]:
    charges = round(sum(i["amount_usd"] for i in invoices if i["invoice_type"] == "Charge"), 2)
    refunds = round(sum(i["amount_usd"] for i in invoices if i["invoice_type"] == "Refund"), 2)
    net = round(charges - refunds, 2)
    charge_ids = sorted({i["invoice_id"] for i in invoices if i["invoice_type"] == "Charge"})
    refund_ids = sorted({i["invoice_id"] for i in invoices if i["invoice_type"] == "Refund"})
    return charges, refunds, net, charge_ids, refund_ids


def evaluate_exceptions(erp_orders, events_by_order, invoices_by_order, quarantined_erp) -> list[dict]:
    exceptions: list[dict] = []

    def add_exc(
        order_id: str,
        exception_type: str,
        carrier: str,
        customer_tier: str,
        severity: str,
        dollar_impact_usd: float,
        invoiced_usd: float,
        contracted_usd: float,
        root_cause: str,
    ) -> None:
        exceptions.append(
            {
                "order_id": order_id,
                "exception_type": exception_type,
                "carrier": carrier,
                "customer_tier": customer_tier,
                "severity": severity,
                "dollar_impact_usd": round(dollar_impact_usd, 2),
                "invoiced_usd": round(invoiced_usd, 2),
                "contracted_usd": round(contracted_usd, 2),
                "root_cause": root_cause,
                "status": "Open",
            }
        )

    # Rules 1, 2, 3, and conflict checks (4B) for known ERP orders
    for oid, order in sorted(erp_orders.items()):
        carrier = order["carrier"]
        tier = order["customer_tier"]
        status = order["status"]
        order_value = float(order["order_value_usd"])
        contracted = float(order["contracted_rate_usd"])
        promised_date_str = order["promised_delivery_date"]
        promised_eod = datetime.fromisoformat(promised_date_str).replace(
            hour=23, minute=59, second=59, tzinfo=timezone.utc
        )

        evs = sorted(events_by_order.get(oid, []), key=lambda e: e["_dt"])
        invs = invoices_by_order.get(oid, [])
        charges, refunds, net_billed, charge_ids, refund_ids = billing_totals(invs)

        delivered_evs = [e for e in evs if e["status"] == "Delivered"]
        pickup_evs = [e for e in evs if e["status"] == "PickedUp"]

        # ── Rule 1: SLA_BREACH ────────────────────────────────────────────────
        if status == "Active":
            penalty_rate = 0.15 if tier == "Enterprise" else 0.05
            penalty_usd = round(order_value * penalty_rate, 2)
            pct_label = int(penalty_rate * 100)

            if delivered_evs:
                latest_del = delivered_evs[-1]
                if latest_del["_dt"] > promised_eod:
                    hours_late = (latest_del["_dt"] - promised_eod).total_seconds() / 3600
                    severity = "High" if (tier == "Enterprise" or hours_late >= 48) else "Medium"
                    add_exc(
                        oid,
                        "SLA_BREACH",
                        carrier,
                        tier,
                        severity,
                        penalty_usd,
                        net_billed,
                        contracted,
                        (
                            f"Order {oid} ({tier}) delivered at {fmt_ts(latest_del['_dt'])}, "
                            f"{hours_late:.1f}h past promised delivery EOD {fmt_ts(promised_eod)}. "
                            f"SLA penalty = {pct_label}% of ${order_value:,.2f} order value (${penalty_usd:,.2f}). "
                            f"Invoiced ${net_billed:,.2f} vs contracted ${contracted:,.2f}."
                        ),
                    )
            elif REFERENCE_NOW > promised_eod:
                hours_overdue = (REFERENCE_NOW - promised_eod).total_seconds() / 3600
                last_info = (
                    f"{evs[-1]['status']} at {fmt_ts(evs[-1]['_dt'])}"
                    if evs
                    else "no tracking events"
                )
                severity = "High" if (tier == "Enterprise" or hours_overdue >= 48) else "Medium"
                add_exc(
                    oid,
                    "SLA_BREACH",
                    carrier,
                    tier,
                    severity,
                    penalty_usd,
                    net_billed,
                    contracted,
                    (
                        f"Active order {oid} ({tier}) is undelivered as of {fmt_ts(REFERENCE_NOW)}, "
                        f"{hours_overdue:.1f}h past promised delivery EOD {fmt_ts(promised_eod)} "
                        f"(latest event: {last_info}). SLA penalty = {pct_label}% of "
                        f"${order_value:,.2f} order value (${penalty_usd:,.2f}). "
                        f"Invoiced ${net_billed:,.2f} vs contracted ${contracted:,.2f}."
                    ),
                )

        # ── Rule 2: BILLING_OVERCHARGE ────────────────────────────────────────
        if status == "Cancelled":
            if charge_ids and net_billed > 0.01:
                severity = "High" if net_billed >= 50.0 else "Medium"
                refund_note = f", refunds ${refunds:,.2f} ({', '.join(refund_ids)})" if refunds > 0 else ""
                add_exc(
                    oid,
                    "BILLING_OVERCHARGE",
                    carrier,
                    tier,
                    severity,
                    net_billed,
                    net_billed,
                    0.0,
                    (
                        f"Cancelled order {oid} was billed with unrefunded charges: "
                        f"charges ${charges:,.2f} ({', '.join(charge_ids)}){refund_note}, "
                        f"net invoiced ${net_billed:,.2f} vs expected $0.00."
                    ),
                )
        else:
            tolerance = max(2.00, round(contracted * 0.02, 2))
            is_double_billed = len(charge_ids) >= 2
            is_overcharged = net_billed > round(contracted + tolerance, 2)
            if is_double_billed or is_overcharged:
                overcharge_amt = round(max(0.0, net_billed - contracted), 2)
                if overcharge_amt >= 50.0 or is_double_billed:
                    severity = "High"
                elif overcharge_amt >= 10.0:
                    severity = "Medium"
                else:
                    severity = "Low"

                reasons = []
                if is_double_billed:
                    reasons.append(
                        f"double-billed across {len(charge_ids)} invoices ({', '.join(charge_ids)})"
                    )
                if is_overcharged:
                    reasons.append(
                        f"exceeds contracted rate ${contracted:,.2f} + tolerance ${tolerance:,.2f} "
                        f"(max($2.00, 2%))"
                    )
                refund_note = f" (gross charges ${charges:,.2f} - refunds ${refunds:,.2f})" if refunds > 0 else ""
                add_exc(
                    oid,
                    "BILLING_OVERCHARGE",
                    carrier,
                    tier,
                    severity,
                    overcharge_amt,
                    net_billed,
                    contracted,
                    (
                        f"Order {oid} billed ${net_billed:,.2f}{refund_note} vs contracted "
                        f"${contracted:,.2f} (overcharge ${overcharge_amt:,.2f}): "
                        f"{'; '.join(reasons)}."
                    ),
                )

        # ── Rule 3: STALLED_SHIPMENT ──────────────────────────────────────────
        if status == "Active" and evs:
            latest_ev = evs[-1]
            stalled_hours = (REFERENCE_NOW - latest_ev["_dt"]).total_seconds() / 3600
            if latest_ev["status"] != "Delivered" and (REFERENCE_NOW - latest_ev["_dt"]) > timedelta(hours=48):
                risk_rate = 0.10 if tier == "Enterprise" else 0.05
                risk_usd = round(order_value * risk_rate, 2)
                pct_label = int(risk_rate * 100)
                severity = "High" if (tier == "Enterprise" or stalled_hours >= 72) else "Medium"
                add_exc(
                    oid,
                    "STALLED_SHIPMENT",
                    carrier,
                    tier,
                    severity,
                    risk_usd,
                    net_billed,
                    contracted,
                    (
                        f"Active order {oid} ({tier}) stalled at status '{latest_ev['status']}' "
                        f"since {fmt_ts(latest_ev['_dt'])} ({stalled_hours:.1f}h before "
                        f"{fmt_ts(REFERENCE_NOW)}, >48h threshold). Estimated risk = {pct_label}% "
                        f"of ${order_value:,.2f} order value (${risk_usd:,.2f}). "
                        f"Invoiced ${net_billed:,.2f} vs contracted ${contracted:,.2f}."
                    ),
                )

        # ── Rule 4B: Contradictory / out-of-order tracking events ─────────────
        if delivered_evs and pickup_evs:
            earliest_del = delivered_evs[0]
            latest_pickup = pickup_evs[-1]
            if earliest_del["_dt"] < latest_pickup["_dt"]:
                gap_hours = (latest_pickup["_dt"] - earliest_del["_dt"]).total_seconds() / 3600
                add_exc(
                    oid,
                    "ORPHAN_OR_CONFLICT",
                    carrier,
                    tier,
                    "Medium",
                    0.0,
                    net_billed,
                    contracted,
                    (
                        f"Out-of-order timestamps for {oid}: Delivered at {fmt_ts(earliest_del['_dt'])} "
                        f"({earliest_del['event_id']}) is {gap_hours:.1f}h before PickedUp at "
                        f"{fmt_ts(latest_pickup['_dt'])} ({latest_pickup['event_id']}). "
                        f"Invoiced ${net_billed:,.2f} vs contracted ${contracted:,.2f}."
                    ),
                )

        if status == "Cancelled" and delivered_evs:
            latest_del = delivered_evs[-1]
            add_exc(
                oid,
                "ORPHAN_OR_CONFLICT",
                carrier,
                tier,
                "High",
                0.0,
                net_billed,
                0.0,
                (
                    f"Contradictory status for cancelled order {oid}: tracking shows Delivered "
                    f"at {fmt_ts(latest_del['_dt'])} ({latest_del['event_id']}). "
                    f"Invoiced ${net_billed:,.2f} vs expected $0.00."
                ),
            )

    # ── Rule 4A: Orphan / Quarantined order references ────────────────────────
    unknown_ids = sorted((set(events_by_order) | set(invoices_by_order)) - set(erp_orders))
    for oid in unknown_ids:
        evs = sorted(events_by_order.get(oid, []), key=lambda e: e["_dt"])
        invs = invoices_by_order.get(oid, [])
        charges, refunds, net_billed, charge_ids, refund_ids = billing_totals(invs)

        carriers_seen = sorted({e["carrier"] for e in evs} | {i["carrier"] for i in invs})
        carrier_str = ", ".join(carriers_seen) if carriers_seen else "Unknown"

        ev_desc = (
            f"{len(evs)} tracking event(s) ({evs[0]['status']} {fmt_ts(evs[0]['_dt'])} "
            f"to {evs[-1]['status']} {fmt_ts(evs[-1]['_dt'])})"
            if evs
            else "no tracking events"
        )
        inv_desc = (
            f"invoices {', '.join(charge_ids + refund_ids)} totaling net ${net_billed:,.2f}"
            if invs
            else "no invoices"
        )

        if oid in quarantined_erp:
            q_info = quarantined_erp[oid]
            q_payload = q_info["payload"]
            q_tier = q_payload.get("customer_tier") or "Unknown"
            q_contracted = float(q_payload.get("contracted_rate_usd") or 0.0)
            add_exc(
                oid,
                "ORPHAN_OR_CONFLICT",
                carrier_str,
                q_tier,
                "Medium",
                0.0,
                net_billed,
                q_contracted,
                (
                    f"Quarantined ERP order {oid} (not a true orphan — held in quarantine_records: "
                    f"{q_info['reason']}) still referenced by {ev_desc} and {inv_desc}. "
                    f"Invoiced ${net_billed:,.2f} vs contracted ${q_contracted:,.2f}."
                ),
            )
        else:
            severity = "High" if net_billed >= 50.0 else ("Medium" if net_billed > 0 else "Low")
            add_exc(
                oid,
                "ORPHAN_OR_CONFLICT",
                carrier_str,
                "Unknown",
                severity,
                net_billed,
                net_billed,
                0.0,
                (
                    f"True orphan order {oid} does not exist in erp_orders or quarantine_records: "
                    f"referenced by {ev_desc} and {inv_desc}. "
                    f"Invoiced ${net_billed:,.2f} vs contracted $0.00."
                ),
            )

    return exceptions


def persist_exceptions(conn: sqlite3.Connection, exceptions: list[dict]) -> None:
    cur = conn.cursor()
    cur.executemany(
        """
        INSERT INTO exceptions (
            order_id, exception_type, carrier, customer_tier, severity,
            dollar_impact_usd, invoiced_usd, contracted_usd, root_cause, status
        ) VALUES (
            :order_id, :exception_type, :carrier, :customer_tier, :severity,
            :dollar_impact_usd, :invoiced_usd, :contracted_usd, :root_cause, :status
        )
        """,
        exceptions,
    )
    conn.commit()


def print_report(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    total_count, total_impact = cur.execute(
        "SELECT COUNT(*), COALESCE(SUM(dollar_impact_usd), 0.0) FROM exceptions"
    ).fetchone()

    print(f"\nSwiftShip Reconciliation Report (as of {fmt_ts(REFERENCE_NOW)})")
    print("=" * 78)
    print(f"Total exceptions : {total_count}")
    print(f"Total $ at risk  : ${total_impact:,.2f}")

    print("\nBreakdown by Exception Type")
    print("-" * 52)
    print(f"{'Exception Type':<24} {'Count':>8} {'$ at Risk':>16}")
    print("-" * 52)
    for exc_type, cnt, amt in cur.execute(
        """
        SELECT exception_type, COUNT(*), COALESCE(SUM(dollar_impact_usd), 0.0)
        FROM exceptions
        GROUP BY exception_type
        ORDER BY SUM(dollar_impact_usd) DESC, COUNT(*) DESC
        """
    ):
        print(f"{exc_type:<24} {cnt:>8} ${amt:>15,.2f}")

    print("\nBreakdown by Carrier")
    print("-" * 52)
    print(f"{'Carrier':<24} {'Count':>8} {'$ at Risk':>16}")
    print("-" * 52)
    for carrier, cnt, amt in cur.execute(
        """
        SELECT carrier, COUNT(*), COALESCE(SUM(dollar_impact_usd), 0.0)
        FROM exceptions
        GROUP BY carrier
        ORDER BY SUM(dollar_impact_usd) DESC, COUNT(*) DESC
        """
    ):
        print(f"{carrier:<24} {cnt:>8} ${amt:>15,.2f}")

    print("\nTop 3 Fixes Worth the Most Money")
    print("-" * 78)
    top3 = cur.execute(
        """
        SELECT exception_id, order_id, exception_type, carrier, customer_tier,
               severity, dollar_impact_usd, invoiced_usd, contracted_usd, root_cause
        FROM exceptions
        ORDER BY dollar_impact_usd DESC, exception_id ASC
        LIMIT 3
        """
    ).fetchall()
    for rank, row in enumerate(top3, start=1):
        print(
            f"{rank}. ${row['dollar_impact_usd']:,.2f} — {row['order_id']} "
            f"[{row['exception_type']}] | {row['carrier']} | {row['customer_tier']} | {row['severity']}"
        )
        print(f"   {row['root_cause']}")
    print("=" * 78)


def main() -> None:
    conn = sqlite3.connect(DB_PATH)
    try:
        recreate_exceptions_table(conn)
        erp_orders, events_by_order, invoices_by_order, quarantined_erp = load_source_data(conn)
        exceptions = evaluate_exceptions(erp_orders, events_by_order, invoices_by_order, quarantined_erp)
        persist_exceptions(conn, exceptions)
        print_report(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
