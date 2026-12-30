1. Diagnosis 
    
    The reconciliation audit as per 30th December 2026 is $9,004.46 risk out of 68 exceptions.(Before it was $8,878.54 / 67 exception but fixing a quarantine record and replaying it a hidden $125.92 issue came in the situation.)
    
    Three Reasons for the big loss:

        1.SLA Breach: The big enterprises on not delivering on their promising dates 15% penalty is imposed. For example: ORD-1029 (Delhivery) is 3.5 days late which have resulted in $681.61 loss.
        
        2.Billing Overcharges / Duplicate Invoices: Sometimes carriers genarate bill 2 times for a same order or asking more than the given rates. For example: ORD-1020 INV-0021 and INV-0022 have been charged twice - contracted rate $181.53, billed $363.06, which means $181.53 is overcharged.

        3.Stalled & Orphan/Conflict Shipments: Some shipments are stalled or some tracking or billing details is not matching.

    Recovering this amount on the first month is there only by handling billing overcharge and Enterprise SLA breach is possible

2. Day 1 vs. Next 30 Days

    Day 01    

            Safe Batch Data Ingestion

            Converting EUR/INR to USD automatically.

            To find out exact risk by matching ERP, Tracking and Billing data with the help of SQLite.

            The interactive dashboard allows for side-by-side viewing of evidence, and a single click 
            opens a ready-to-send dispute or customer email.

            The Bad data can be edited from the Quarantine Records tabs and can be replayed, and in
            Decision and Audit Trail who is taking a descision can be save.

    Week 02 to Week 04

            We can connect webhook / API feed instead of Batch file.

            Scheduling daily automatic run.

            Sending updates of direct ERP system and credit memo.

            Sending automatic Slack/email alert if there is a high severity SLA breach.
3. Runbook

    In case of Carrier Feed goes down :

            Go to the sidebar and see the Reference Date/Database Sanpshot and View last run log and then
            check if the last data is loaded correctly.

            Keep a backup CSV/JSON file and store it in the data/ folder

            Click on the Re-run Ingest & Reconcile button in the sidebar. Only new records will get added
            not the previous duplicate data.

            If the feed is closed more than 4 hours then inform the IT team.

    If Quarantied records freezes:

            Open Quarantine Records tab.

            Select the missing or wrong field and edit the the form correctly

            Click the Fix & Replay into Pipeline button - the data will get cleaned and will get inserted
            in the original table and the reconciliation automatically update hoye jabe.

            If wrong data arises from the ERP system itself then raise a ticket from the Order-ID in the
            IT.

4. 30-Day KPIs(Track these 4 numbers weekly)

    Billing Overcharge($): How much dollars can be refunded from the carrier in 30 days?

    Enterprise SLA Breach Rate(%): In case of late deliveries Enterprise order percentage

    Quarantine Backlog Age (Hours): How much hours the bad data in stored before fixing

    Mean Time to Escalate (Hours): Before identifying the problem how much time is needed for the ops team
    to  Approve Dispute or Escalate?



