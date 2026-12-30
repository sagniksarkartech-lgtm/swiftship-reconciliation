import csv
import json
import os
import random
from datetime import datetime, timedelta

DATA_DIR = "data"
REFERENCE_NOW = datetime(2026, 12, 30, 12, 0, 0)

CARRIERS = ["FedEx", "UPS", "DHL", "Delhivery"]
CUSTOMER_TIERS = ["Enterprise", "Standard"]
DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%m-%d-%Y"]

# Approximate FX rates relative to 1 USD for realistic multi-currency billing
FX_RATES = {
    "USD": 1.0,
    "EUR": 0.92,
    "INR": 84.50,
}


def format_iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def convert_from_usd(amount_usd: float, currency: str) -> float:
    return round(amount_usd * FX_RATES[currency], 2)


def generate_erp_orders():
    orders = []
    # 60 unique orders: ORD-1001 .. ORD-1060
    cancelled_indices = {4, 15, 27, 41, 53}       # 5 cancelled orders
    missing_carrier_indices = {8, 22, 47}         # 3 active orders missing carrier code

    for i in range(60):
        order_id = f"ORD-{1001 + i}"
        tier = random.choices(CUSTOMER_TIERS, weights=[0.35, 0.65])[0]
        true_carrier = random.choice(CARRIERS)
        carrier = "" if i in missing_carrier_indices else true_carrier

        # Dates clustered around late Dec 2026 (include days > 12 to test format parsing)
        day_offset = random.randint(-10, 6)
        promised_dt = REFERENCE_NOW + timedelta(days=day_offset)
        date_fmt = DATE_FORMATS[i % len(DATE_FORMATS)]
        promised_date_str = promised_dt.strftime(date_fmt)

        if tier == "Enterprise":
            order_value = round(random.uniform(1200.0, 4800.0), 2)
            contracted_rate = round(random.uniform(65.0, 185.0), 2)
        else:
            order_value = round(random.uniform(120.0, 1400.0), 2)
            contracted_rate = round(random.uniform(18.0, 75.0), 2)

        status = "Cancelled" if i in cancelled_indices else "Active"

        orders.append({
            "order_id": order_id,
            "customer_tier": tier,
            "carrier": carrier,
            "promised_delivery_date": promised_date_str,
            "order_value_usd": f"{order_value:.2f}",
            "contracted_rate_usd": f"{contracted_rate:.2f}",
            "status": status,
            "_true_carrier": true_carrier,
            "_promised_dt": promised_dt,
            "_contracted_rate_float": contracted_rate,
        })

    # Choose 5 distinct active orders with valid carrier codes to duplicate verbatim
    dup_candidates = [
        o for i, o in enumerate(orders)
        if i not in cancelled_indices and i not in missing_carrier_indices
    ]
    duplicate_rows = [dict(o) for o in random.sample(dup_candidates, 5)]

    all_rows = orders + duplicate_rows
    random.shuffle(all_rows)

    csv_path = os.path.join(DATA_DIR, "erp_orders.csv")
    fieldnames = [
        "order_id",
        "customer_tier",
        "carrier",
        "promised_delivery_date",
        "order_value_usd",
        "contracted_rate_usd",
        "status",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in all_rows:
            writer.writerow({k: row[k] for k in fieldnames})

    return orders, all_rows


def generate_carrier_webhooks(unique_orders):
    events = []
    event_counter = 1

    def next_event_id() -> str:
        nonlocal event_counter
        eid = f"EVT-{event_counter:05d}"
        event_counter += 1
        return eid

    active_orders = [o for o in unique_orders if o["status"] == "Active"]
    cancelled_orders = [o for o in unique_orders if o["status"] == "Cancelled"]

    # Partition active orders for explicit fault injection
    stalled_orders = active_orders[:7]          # 7 stalled InTransit >48h ago
    out_of_order_orders = active_orders[7:12]   # 5 out-of-order (Delivered before PickedUp)
    normal_active = active_orders[12:]          # remaining 43 active orders

    stalled_ids = {o["order_id"] for o in stalled_orders}
    out_of_order_ids = {o["order_id"] for o in out_of_order_orders}

    # 1. Stalled InTransit shipments (>48 hours before 2026-12-30T12:00:00Z)
    for o in stalled_orders:
        hours_since_last = random.randint(54, 130)
        last_update = REFERENCE_NOW - timedelta(hours=hours_since_last)
        pickup_time = last_update - timedelta(hours=random.randint(10, 28))
        carrier = o["_true_carrier"]

        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "PickedUp",
            "timestamp": format_iso(pickup_time),
            "carrier": carrier,
        })
        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "InTransit",
            "timestamp": format_iso(last_update),
            "carrier": carrier,
        })

    # 2. Out-of-order timestamp shipments (Delivered timestamp earlier than PickedUp)
    for o in out_of_order_orders:
        carrier = o["_true_carrier"]
        pickup_time = REFERENCE_NOW - timedelta(hours=random.randint(12, 36))
        in_transit_time = pickup_time + timedelta(hours=random.randint(4, 10))
        # Inject fault: Delivered recorded hours BEFORE PickedUp
        delivered_time = pickup_time - timedelta(hours=random.randint(12, 48))

        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "PickedUp",
            "timestamp": format_iso(pickup_time),
            "carrier": carrier,
        })
        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "InTransit",
            "timestamp": format_iso(in_transit_time),
            "carrier": carrier,
        })
        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "Delivered",
            "timestamp": format_iso(delivered_time),
            "carrier": carrier,
        })

    # 3. Normal active shipments (mix of full lifecycle and active in-flight)
    for o in normal_active:
        carrier = o["_true_carrier"]
        include_delayed = random.random() < 0.30
        is_delivered = random.random() < 0.72

        base_time = REFERENCE_NOW - timedelta(hours=random.randint(36, 160))
        t_pickup = base_time
        t_transit = t_pickup + timedelta(hours=random.randint(6, 18))

        seq = [
            ("PickedUp", t_pickup),
            ("InTransit", t_transit),
        ]
        last_t = t_transit

        if include_delayed:
            last_t = last_t + timedelta(hours=random.randint(8, 24))
            seq.append(("Delayed", last_t))

        if is_delivered:
            t_ofd = last_t + timedelta(hours=random.randint(6, 20))
            t_del = t_ofd + timedelta(hours=random.randint(2, 9))
            # Keep timestamps realistic (not far into the future)
            if t_del > REFERENCE_NOW:
                shift = t_del - REFERENCE_NOW + timedelta(hours=random.randint(1, 12))
                seq = [(st, ts - shift) for st, ts in seq]
                t_ofd -= shift
                t_del -= shift
            seq.append(("OutForDelivery", t_ofd))
            seq.append(("Delivered", t_del))
        else:
            # Recent in-flight update (within 24h so it isn't mistaken for stalled)
            recent_t = REFERENCE_NOW - timedelta(hours=random.randint(2, 24))
            if recent_t <= last_t:
                shift = last_t - recent_t + timedelta(hours=random.randint(4, 12))
                seq = [(st, ts - shift) for st, ts in seq]
            seq.append(("OutForDelivery", recent_t))

        for status, ts in seq:
            events.append({
                "event_id": next_event_id(),
                "order_id": o["order_id"],
                "status": status,
                "timestamp": format_iso(ts),
                "carrier": carrier,
            })

    # 4. A couple of stray pickup/transit events for cancelled orders (realistic lag)
    for o in cancelled_orders[:2]:
        t_pickup = REFERENCE_NOW - timedelta(hours=random.randint(60, 110))
        events.append({
            "event_id": next_event_id(),
            "order_id": o["order_id"],
            "status": "PickedUp",
            "timestamp": format_iso(t_pickup),
            "carrier": o["_true_carrier"],
        })

    # 5. Orphan events referencing unknown order_ids
    orphan_specs = [
        ("ORD-9991", "FedEx", ["PickedUp", "InTransit", "Delivered"]),
        ("ORD-9992", "UPS", ["PickedUp", "Delayed"]),
        ("ORD-9993", "DHL", ["PickedUp", "InTransit"]),
        ("ORD-9994", "Delhivery", ["OutForDelivery", "Delivered"]),
    ]
    for orphan_id, carrier, statuses in orphan_specs:
        ts = REFERENCE_NOW - timedelta(hours=random.randint(48, 96))
        for st in statuses:
            events.append({
                "event_id": next_event_id(),
                "order_id": orphan_id,
                "status": st,
                "timestamp": format_iso(ts),
                "carrier": carrier,
            })
            ts += timedelta(hours=random.randint(6, 18))

    # 6. Duplicate webhooks with exact same event_id
    dup_events = [dict(e) for e in random.sample(events, 12)]
    events.extend(dup_events)

    random.shuffle(events)

    json_path = os.path.join(DATA_DIR, "carrier_webhooks.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(events, f, indent=2)

    return events, {
        "duplicate_events": len(dup_events),
        "out_of_order_orders": len(out_of_order_ids),
        "stalled_orders": len(stalled_ids),
        "orphan_events": sum(len(s[2]) for s in orphan_specs),
    }


def generate_billing_ledger(unique_orders):
    invoices = []
    inv_counter = 1

    def next_invoice_id() -> str:
        nonlocal inv_counter
        iid = f"INV-{inv_counter:04d}"
        inv_counter += 1
        return iid

    active_orders = [o for o in unique_orders if o["status"] == "Active"]
    cancelled_orders = [o for o in unique_orders if o["status"] == "Cancelled"]

    # Choose specific subsets of active orders for billing faults
    large_overcharge_ids = {o["order_id"] for o in active_orders[:8]}       # $20-$165 over
    small_overcharge_ids = {o["order_id"] for o in active_orders[8:14]}     # $0.25-$3.50 over
    double_billed_ids = {o["order_id"] for o in active_orders[14:19]}       # 2 distinct invoices

    def pick_currency(carrier: str) -> str:
        if carrier == "Delhivery":
            return random.choices(["INR", "USD"], weights=[0.75, 0.25])[0]
        if carrier == "DHL":
            return random.choices(["EUR", "USD", "INR"], weights=[0.45, 0.45, 0.10])[0]
        return random.choices(["USD", "EUR", "INR"], weights=[0.65, 0.20, 0.15])[0]

    # 1. Invoices for active orders
    exact_dup_pool = []
    for o in active_orders:
        carrier = o["_true_carrier"]
        currency = pick_currency(carrier)
        base_usd = o["_contracted_rate_float"]

        if o["order_id"] in large_overcharge_ids:
            amount_usd = base_usd + random.uniform(20.0, 165.0)
        elif o["order_id"] in small_overcharge_ids:
            amount_usd = base_usd + random.uniform(0.25, 3.50)
        else:
            amount_usd = base_usd

        inv = {
            "invoice_id": next_invoice_id(),
            "order_id": o["order_id"],
            "carrier": carrier,
            "billed_amount": f"{convert_from_usd(amount_usd, currency):.2f}",
            "currency": currency,
            "invoice_type": "Charge",
        }
        invoices.append(inv)
        exact_dup_pool.append(inv)

        # Double-billing fault: same order billed a second time with a new invoice_id
        if o["order_id"] in double_billed_ids:
            invoices.append({
                "invoice_id": next_invoice_id(),
                "order_id": o["order_id"],
                "carrier": carrier,
                "billed_amount": f"{convert_from_usd(amount_usd, currency):.2f}",
                "currency": currency,
                "invoice_type": "Charge",
            })

    # 2. Refunds for 2 of the large overcharges (partial credit)
    for o in active_orders[:2]:
        carrier = o["_true_carrier"]
        currency = pick_currency(carrier)
        refund_usd = random.uniform(15.0, 45.0)
        invoices.append({
            "invoice_id": next_invoice_id(),
            "order_id": o["order_id"],
            "carrier": carrier,
            "billed_amount": f"{convert_from_usd(refund_usd, currency):.2f}",
            "currency": currency,
            "invoice_type": "Refund",
        })

    # 3. Bills for Cancelled orders (3 unrefunded charges + 1 charged & refunded)
    for idx, o in enumerate(cancelled_orders[:4]):
        carrier = o["_true_carrier"]
        currency = pick_currency(carrier)
        amount_usd = o["_contracted_rate_float"]
        invoices.append({
            "invoice_id": next_invoice_id(),
            "order_id": o["order_id"],
            "carrier": carrier,
            "billed_amount": f"{convert_from_usd(amount_usd, currency):.2f}",
            "currency": currency,
            "invoice_type": "Charge",
        })
        if idx == 3:
            invoices.append({
                "invoice_id": next_invoice_id(),
                "order_id": o["order_id"],
                "carrier": carrier,
                "billed_amount": f"{convert_from_usd(amount_usd, currency):.2f}",
                "currency": currency,
                "invoice_type": "Refund",
            })

    # 4. Orphan invoices with unknown order_ids
    orphan_invoices = [
        ("ORD-9991", "FedEx", 92.40, "USD", "Charge"),
        ("ORD-9995", "UPS", 118.75, "USD", "Charge"),
        ("ORD-9996", "DHL", 84.50, "EUR", "Charge"),
        ("ORD-9997", "Delhivery", 4850.00, "INR", "Charge"),
    ]
    for orphan_id, carrier, amount, currency, inv_type in orphan_invoices:
        invoices.append({
            "invoice_id": next_invoice_id(),
            "order_id": orphan_id,
            "carrier": carrier,
            "billed_amount": f"{amount:.2f}",
            "currency": currency,
            "invoice_type": inv_type,
        })

    # 5. Exact duplicate invoice_id rows
    exact_dup_invoices = [dict(inv) for inv in random.sample(exact_dup_pool, 5)]
    invoices.extend(exact_dup_invoices)

    random.shuffle(invoices)

    csv_path = os.path.join(DATA_DIR, "billing_ledger.csv")
    fieldnames = [
        "invoice_id",
        "order_id",
        "carrier",
        "billed_amount",
        "currency",
        "invoice_type",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(invoices)

    return invoices, {
        "exact_duplicate_invoices": len(exact_dup_invoices),
        "double_billed_orders": len(double_billed_ids),
        "large_overcharges": len(large_overcharge_ids),
        "small_overcharges": len(small_overcharge_ids),
        "cancelled_order_charges": 4,
        "orphan_invoices": len(orphan_invoices),
    }


def main():
    random.seed(42)
    os.makedirs(DATA_DIR, exist_ok=True)

    unique_orders, erp_rows = generate_erp_orders()
    webhook_events, webhook_stats = generate_carrier_webhooks(unique_orders)
    billing_rows, billing_stats = generate_billing_ledger(unique_orders)

    missing_carriers = sum(1 for r in erp_rows if not r["carrier"])
    cancelled_unique = sum(1 for o in unique_orders if o["status"] == "Cancelled")
    dup_erp = len(erp_rows) - len(unique_orders)

    print(f"data/erp_orders.csv: {len(erp_rows)} rows "
          f"({len(unique_orders)} unique orders, {dup_erp} duplicate rows, "
          f"{missing_carriers} missing carrier rows, {cancelled_unique} cancelled orders)")
    print(f"data/carrier_webhooks.json: {len(webhook_events)} events "
          f"({webhook_stats['duplicate_events']} duplicate event_ids, "
          f"{webhook_stats['out_of_order_orders']} out-of-order orders, "
          f"{webhook_stats['stalled_orders']} stalled >48h InTransit, "
          f"{webhook_stats['orphan_events']} orphan events)")
    print(f"data/billing_ledger.csv: {len(billing_rows)} rows "
          f"({billing_stats['exact_duplicate_invoices']} duplicate invoice_ids, "
          f"{billing_stats['double_billed_orders']} double-billed orders, "
          f"{billing_stats['large_overcharges']} large overcharges, "
          f"{billing_stats['small_overcharges']} small overcharges, "
          f"{billing_stats['cancelled_order_charges']} cancelled-order charges, "
          f"{billing_stats['orphan_invoices']} orphan invoices)")


if __name__ == "__main__":
    main()
