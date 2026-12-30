# SwiftShip Logistics — Reconciliation Engine & Executive Dashboard

An automated shipment reconciliation pipeline and interactive Streamlit dashboard built with **Python, SQLite, Pandas, and Streamlit**. It identifies SLA breaches, billing overcharges, duplicate invoices, and stalled shipments—complete with database-verified dispute emails, self-service quarantine repair, and a persistent audit trail.

## Live Demo & Walkthrough
- **Live App:** `https://swiftship-reconciliation-itxmfrrqiwjzqmxymura4s.streamlit.app/`
- **Video Walkthrough:** `[Paste your Loom / YouTube Unlisted link here if recorded]`

## Key Features
- **Idempotent Ingestion (`ingest.py`):** Safely loads messy CSV/JSON feeds with currency normalization (EUR/INR → USD) and zero duplicate rows on re-run.
- **Deterministic Reconciliation (`reconcile.py`):** Cross-checks ERP orders, carrier tracking events, and billing ledgers in SQLite to calculate exact financial exposure (**$9,004.46 across 68 exceptions** after repairing and replaying a quarantined record).
- **Executive Dashboard (`app.py`):** Dark glassmorphic UI with KPI cards, severity/carrier filters, side-by-side Drill-Down proof, and pre-filled `mailto:` dispute & customer update emails.
- **Stretch Features Included:**
  - **Quarantine Edit & Replay:** Fix bad/missing fields directly in the UI and replay them into the pipeline.
  - **Decision & Audit Trail:** `Approve Dispute`, `Mark Resolved`, and `Escalate` buttons persisted to the `audit_log` table in `swiftship.db`.

## Project Structure
- `app.py` — Streamlit executive dashboard
- `ingest.py` — Batch ingestion & quarantine pipeline
- `reconcile.py` — Reconciliation rules & exception generator
- `seed_data.py` — Synthetic dataset generator (`data/` folder)
- `CUSTOMER_HANDOVER.md` — Operations handover pack for the VP of Operations
- `requirements.txt` — Python dependencies

## Run Locally
```bash
pip install -r requirements.txt
python seed_data.py
python ingest.py
python reconcile.py
streamlit run app.py
