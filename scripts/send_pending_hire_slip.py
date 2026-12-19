#!/usr/bin/env python3
"""Send the Pending reports (Hire Slip + CN Triplogs) by email.

Standalone job (no Streamlit) intended to run from GitHub Actions on a
schedule. It sends THREE pending reports in a single email:
  * Pending CN - Triplogs
  * Pending Hire Slip
  * Trip Settlement pending > 30 days after unloading
Details below:

  * Pending Hire Slip  — from cn_data: Hire Vehicle rows whose hire slip
    (tl_no) is still blank, excluding Ranjeet Singh Logistics and TEST CNs,
    with CN date from FROM_DATE (default 2026-04-01) onward.

  * Pending CN - Triplogs — from swift_trip_log: Loaded trips with no LR
    number, loaded on or before yesterday (D-1), over last + current month,
    minus manually excluded trips, minus trips already matched in cn_data.

Each report's full detail rows go out as a CSV attachment; the email body
shows summaries only.

Configuration (env vars / GitHub Secrets):
  Database:  DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
  SMTP:      SMTP_SERVER, SMTP_PORT, EMAIL_SENDER, EMAIL_PASSWORD
  Mail:      EMAIL_TO (comma-separated), EMAIL_CC (comma-separated, optional)
  Options:   FROM_DATE (YYYY-MM-DD), SEND_WHEN_EMPTY ("true"/"false")
"""
from __future__ import annotations

import io
import os
import smtplib
import ssl
import sys
from datetime import datetime, timedelta
from email.message import EmailMessage

import pandas as pd
import psycopg2

IST_LABEL = "IST"
IST_OFFSET = timedelta(hours=5, minutes=30)

# Pending Hire Slip: only include CN dates from here onward (inclusive).
DEFAULT_FROM_DATE = "2026-06-01"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _env(name: str, default: str | None = None, required: bool = False) -> str:
    val = os.environ.get(name, default)
    if required and not val:
        sys.exit(f"ERROR: required environment variable {name} is not set")
    return val or ""


def _recipients(raw: str) -> list[str]:
    return [a.strip() for a in raw.replace(";", ",").split(",") if a.strip()]


def _esc(v) -> str:
    if pd.isna(v) or v is None:
        return ""
    return str(v).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _connect():
    return psycopg2.connect(
        host=_env("DB_HOST", required=True),
        dbname=_env("DB_NAME", "postgres"),
        user=_env("DB_USER", required=True),
        password=_env("DB_PASSWORD", required=True),
        port=_env("DB_PORT", "5432"),
        connect_timeout=15,
        options="-c statement_timeout=60000",  # never let a stuck query hang the job
    )


def now_ist() -> datetime:
    return datetime.utcnow() + IST_OFFSET


TH = 'style="background:#1e40af;color:#fff;padding:8px;text-align:left;"'


# --------------------------------------------------------------------------- #
# Pending Hire Slip (from cn_data)
# --------------------------------------------------------------------------- #
HS_QUERY = """
    SELECT cn_no, cn_date, billing_party, vehicle_no, route,
           hire_vehicle_party, qty, branch
    FROM cn_data
    WHERE vehicle_type = 'Hire Vehicle'
      AND (tl_no IS NULL OR tl_no = '')
      AND (cn_no IS NULL OR cn_no NOT LIKE 'TEST%')
      AND (billing_party IS NULL OR billing_party NOT ILIKE '%Ranjeet Singh Logistics%')
      AND (is_active = true OR is_active = 'Yes')
      AND cn_date >= '{from_date}'
    ORDER BY cn_date DESC
"""


def fetch_pending_hs() -> pd.DataFrame:
    from_date = _env("FROM_DATE", DEFAULT_FROM_DATE)
    try:
        datetime.strptime(from_date, "%Y-%m-%d")
    except ValueError:
        sys.exit(f"ERROR: FROM_DATE must be YYYY-MM-DD, got {from_date!r}")
    conn = _connect()
    try:
        df = pd.read_sql_query(HS_QUERY.format(from_date=from_date), conn)
    finally:
        conn.close()
    if not df.empty:
        df["cn_date"] = pd.to_datetime(df["cn_date"], errors="coerce")
        df["qty"] = pd.to_numeric(df["qty"], errors="coerce").fillna(0)
    return df


def _hs_detail_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df[["cn_no", "cn_date", "branch", "billing_party", "vehicle_no",
              "route", "hire_vehicle_party", "qty"]].copy()
    out = out.sort_values("cn_date", ascending=False)
    out["cn_date"] = pd.to_datetime(out["cn_date"], errors="coerce").dt.strftime("%d-%b-%Y")
    out["qty"] = pd.to_numeric(out["qty"], errors="coerce").fillna(0).astype(int)
    return out.rename(columns={
        "cn_no": "CN No", "cn_date": "CN Date", "branch": "Branch",
        "billing_party": "Billing Party", "vehicle_no": "Vehicle No",
        "route": "Route", "hire_vehicle_party": "Hire Vehicle Party", "qty": "Qty",
    })


def build_hs_csv(df: pd.DataFrame) -> str:
    return _hs_detail_frame(df).to_csv(index=False)


def build_hs_section(df: pd.DataFrame) -> str:
    if df.empty:
        return (
            '<h2 style="margin:0 0 4px;">📄 Pending Hire Slip</h2>'
            '<p style="color:#15803d;font-weight:bold;">✅ No pending hire slip records.</p>'
        )
    total_records = len(df)
    total_cars = int(df["qty"].sum())

    tmp = df.copy()
    tmp["Month"] = tmp["cn_date"].dt.to_period("M")
    month_summary = (
        tmp.groupby("Month").agg(Records=("cn_no", "count"), Cars=("qty", "sum"))
        .reset_index().sort_values("Month", ascending=False)
    )
    month_cards = ""
    for _, mr in month_summary.iterrows():
        month_cards += (
            f'<td style="background:#1e3a5f;padding:8px 14px;border-radius:6px;text-align:center;">'
            f'<div style="color:#93c5fd;font-size:11px;">{_esc(str(mr["Month"]))}</div>'
            f'<div style="color:#fff;font-size:16px;font-weight:bold;">{int(mr["Records"])}</div>'
            f'<div style="color:#6ee7b7;font-size:11px;">{int(mr["Cars"])} cars</div>'
            f'</td><td style="width:8px;"></td>'
        )
    month_block = f'<table cellpadding="0" cellspacing="0"><tr>{month_cards}</tr></table>'

    bp = (
        df.groupby("billing_party").agg(CN_Count=("cn_no", "count"), Qty=("qty", "sum"))
        .reset_index().sort_values("CN_Count", ascending=False)
    )
    bp_rows = ""
    for i, (_, r) in enumerate(bp.iterrows(), 1):
        bp_rows += (
            f'<tr><td style="padding:5px 8px;border-bottom:1px solid #ddd;">{i}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;">{_esc(r["billing_party"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["CN_Count"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["Qty"])}</td></tr>'
        )
    bp_rows += (
        f'<tr style="background:#1e40af;color:#fff;font-weight:bold;">'
        f'<td style="padding:6px 8px;"></td><td style="padding:6px 8px;">Total</td>'
        f'<td style="padding:6px 8px;text-align:center;">{int(bp["CN_Count"].sum())}</td>'
        f'<td style="padding:6px 8px;text-align:center;">{int(bp["Qty"].sum())}</td></tr>'
    )

    hv = df.copy()
    hv["hire_vehicle_party"] = hv["hire_vehicle_party"].fillna("").replace("", "Unknown")
    hv = (
        hv.groupby("hire_vehicle_party").agg(CN_Count=("cn_no", "count"), Qty=("qty", "sum"))
        .reset_index().sort_values("CN_Count", ascending=False)
    )
    hv_rows = ""
    for i, (_, r) in enumerate(hv.iterrows(), 1):
        hv_rows += (
            f'<tr><td style="padding:5px 8px;border-bottom:1px solid #ddd;">{i}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;">{_esc(r["hire_vehicle_party"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["CN_Count"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["Qty"])}</td></tr>'
        )
    hv_rows += (
        f'<tr style="background:#1e40af;color:#fff;font-weight:bold;">'
        f'<td style="padding:6px 8px;"></td><td style="padding:6px 8px;">Total</td>'
        f'<td style="padding:6px 8px;text-align:center;">{int(hv["CN_Count"].sum())}</td>'
        f'<td style="padding:6px 8px;text-align:center;">{int(hv["Qty"].sum())}</td></tr>'
    )

    return f"""
      <h2 style="margin:0 0 4px;">📄 Pending Hire Slip</h2>
      <p style="color:#555;margin:0 0 14px;"><b>{total_records}</b> records &nbsp;|&nbsp; <b>{total_cars}</b> cars</p>
      <h3 style="margin:16px 0 6px;">Month-wise</h3>
      {month_block}
      <h3 style="margin:18px 0 6px;">Billing Party Summary</h3>
      <table cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:13px;min-width:420px;">
        <thead><tr><th {TH}>#</th><th {TH}>Billing Party</th><th {TH}>CN Count</th><th {TH}>Qty</th></tr></thead>
        <tbody>{bp_rows}</tbody>
      </table>
      <h3 style="margin:18px 0 6px;">Hire Vehicle Party Summary</h3>
      <table cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:13px;min-width:420px;">
        <thead><tr><th {TH}>#</th><th {TH}>Hire Vehicle Party</th><th {TH}>CN Count</th><th {TH}>Qty</th></tr></thead>
        <tbody>{hv_rows}</tbody>
      </table>
      <p style="color:#555;font-size:13px;margin-top:12px;">📎 Full details ({total_records} records) in the attached <b>pending_hire_slip</b> CSV.</p>
    """


# --------------------------------------------------------------------------- #
# Pending CN - Triplogs (from swift_trip_log, cross-checked against cn_data)
# --------------------------------------------------------------------------- #
CN_CROSS_QUERY = """
    SELECT DISTINCT cn_date, vehicle_no
    FROM cn_data
    WHERE cn_date IS NOT NULL AND vehicle_no IS NOT NULL
      AND (billing_party IS NULL OR billing_party NOT ILIKE '%Ranjeet Singh Logistics%')
      AND (is_active = true OR is_active = 'Yes')
"""

OWN_VEHICLE_QUERY = """
    SELECT DISTINCT route, vehicle_no
    FROM cn_data
    WHERE (tl_no IS NULL OR tl_no = '')
      AND vehicle_type = 'Own Vehicle'
      AND route IS NOT NULL AND route != ''
      AND vehicle_no IS NOT NULL AND vehicle_no != ''
      AND (billing_party IS NULL OR billing_party NOT ILIKE '%Ranjeet Singh Logistics%')
      AND (is_active = true OR is_active = 'Yes')
"""


def fetch_pending_cn() -> pd.DataFrame:
    today = now_ist().date()
    first_this = today.replace(day=1)
    first_last = (first_this - timedelta(days=1)).replace(day=1)
    d_minus_1 = today - timedelta(days=1)

    trip_query = f"""
        SELECT tlhs_no, loading_date, vehicle_no, driver_name, driver_code,
               route, party, car_qty
        FROM swift_trip_log
        WHERE is_active = true
          AND trip_status = 'Loaded'
          AND (lr_nos IS NULL OR TRIM(lr_nos) = '')
          AND loading_date IS NOT NULL
          AND loading_date::date >= '{first_last}'
          AND loading_date::date <= '{d_minus_1}'
    """
    conn = _connect()
    try:
        trips = pd.read_sql_query(trip_query, conn)
        excluded = pd.read_sql_query("SELECT trip_no FROM excluded_pending_trips", conn)
        cn_records = pd.read_sql_query(CN_CROSS_QUERY, conn)
        own_vehicle = pd.read_sql_query(OWN_VEHICLE_QUERY, conn)
    finally:
        conn.close()

    if trips.empty:
        return trips

    trips["loading_date"] = pd.to_datetime(trips["loading_date"], errors="coerce")
    trips["car_qty"] = pd.to_numeric(trips["car_qty"], errors="coerce").fillna(0)

    # Exclude manually-excluded trip numbers
    excl = set()
    if not excluded.empty:
        excl = set(excluded["trip_no"].dropna().astype(str).str.strip())
    trips = trips[~trips["tlhs_no"].astype(str).str.strip().isin(excl)]

    # Cross-check 1: cn_date + vehicle_no already has a CN
    if not cn_records.empty and len(trips):
        cn_records["cn_date"] = pd.to_datetime(cn_records["cn_date"], errors="coerce").dt.date
        cn_records["vehicle_no"] = cn_records["vehicle_no"].astype(str).str.upper().str.strip()
        cn_keys = set(cn_records["cn_date"].astype(str) + "_" + cn_records["vehicle_no"])
        key = trips["loading_date"].dt.date.astype(str) + "_" + trips["vehicle_no"].astype(str).str.upper().str.strip()
        trips = trips[~key.isin(cn_keys)]

    # Cross-check 2: Own Vehicle matched by route + vehicle_no
    if not own_vehicle.empty and len(trips):
        own_vehicle["route"] = own_vehicle["route"].astype(str).str.upper().str.strip()
        own_vehicle["vehicle_no"] = own_vehicle["vehicle_no"].astype(str).str.upper().str.strip()
        own_keys = set(own_vehicle["route"] + "_" + own_vehicle["vehicle_no"])
        rvkey = trips["route"].astype(str).str.upper().str.strip() + "_" + trips["vehicle_no"].astype(str).str.upper().str.strip()
        trips = trips[~rvkey.isin(own_keys)]

    if trips.empty:
        return trips

    trips = trips.sort_values("loading_date")
    trips["Driver"] = trips.apply(
        lambda r: f"{r['driver_name']} ({r['driver_code']})"
        if pd.notna(r["driver_code"]) and str(r["driver_code"]).strip() != ""
        else r["driver_name"],
        axis=1,
    )
    out = trips[["tlhs_no", "loading_date", "vehicle_no", "Driver", "route", "party", "car_qty"]].copy()
    out.columns = ["Trip No", "Loading Date", "Vehicle No", "Driver", "Route", "Party", "Cars"]
    out["Cars"] = out["Cars"].astype(int)
    return out


def build_cn_csv(df: pd.DataFrame) -> str:
    out = df.copy()
    out["Loading Date"] = pd.to_datetime(out["Loading Date"], errors="coerce").dt.strftime("%d-%b-%Y")
    return out.to_csv(index=False)


def build_cn_section(df: pd.DataFrame) -> str:
    d_minus_1 = (now_ist().date() - timedelta(days=1)).strftime("%d-%b-%Y")
    if df.empty:
        return (
            '<h2 style="margin:0 0 4px;">📋 Pending CN - Triplogs</h2>'
            f'<p style="color:#777;font-size:12px;margin:0 0 6px;">Trips loaded on or before {d_minus_1} (D-1)</p>'
            '<p style="color:#15803d;font-weight:bold;">✅ No pending CN trips.</p>'
        )
    total_trips = len(df)
    total_cars = int(df["Cars"].sum())

    party = (
        df.groupby("Party").agg(Trips=("Trip No", "count"), Cars=("Cars", "sum"))
        .reset_index().sort_values("Trips", ascending=False)
    )
    rows = ""
    for i, (_, r) in enumerate(party.iterrows(), 1):
        rows += (
            f'<tr><td style="padding:5px 8px;border-bottom:1px solid #ddd;">{i}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;">{_esc(r["Party"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["Trips"])}</td>'
            f'<td style="padding:5px 8px;border-bottom:1px solid #ddd;text-align:center;">{int(r["Cars"])}</td></tr>'
        )
    rows += (
        f'<tr style="background:#991b1b;color:#fff;font-weight:bold;">'
        f'<td style="padding:6px 8px;"></td><td style="padding:6px 8px;">Total</td>'
        f'<td style="padding:6px 8px;text-align:center;">{total_trips}</td>'
        f'<td style="padding:6px 8px;text-align:center;">{total_cars}</td></tr>'
    )
    rth = 'style="background:#dc2626;color:#fff;padding:8px;text-align:left;"'
    return f"""
      <h2 style="margin:0 0 4px;">📋 Pending CN - Triplogs</h2>
      <p style="color:#777;font-size:12px;margin:0 0 6px;">Trips loaded on or before {d_minus_1} (D-1)</p>
      <p style="color:#555;margin:0 0 14px;"><b>{total_trips}</b> pending trips &nbsp;|&nbsp; <b>{total_cars}</b> cars</p>
      <h3 style="margin:12px 0 6px;">Party-wise Summary</h3>
      <table cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:13px;min-width:420px;">
        <thead><tr><th {rth}>#</th><th {rth}>Party</th><th {rth}>Trips</th><th {rth}>Cars</th></tr></thead>
        <tbody>{rows}</tbody>
      </table>
      <p style="color:#555;font-size:13px;margin-top:12px;">📎 Full details ({total_trips} trips) in the attached <b>pending_cn_trips</b> CSV.</p>
    """


# --------------------------------------------------------------------------- #
# Trip Settlement pending > 30 days after unloading (from swift_trip_log)
# --------------------------------------------------------------------------- #
SETTLEMENT_COLS = ["loading_date", "tlhs_no", "vehicle_no", "driver_name",
                   "driver_code", "route", "trip_status", "party",
                   "unloading_date", "settlement_no"]

# Trip Settlement Pending: only include trips loaded from this date onward.
SETTLEMENT_FROM_DATE = "2026-04-01"


def fetch_pending_settlement() -> pd.DataFrame:
    # unloading_date + 30 days < today  ==>  unloading_date < (today - 30)
    cutoff = (now_ist().date() - timedelta(days=30)).strftime("%Y-%m-%d")
    query = f"""
        SELECT tlhs_no, loading_date, vehicle_no, driver_name, driver_code,
               route, trip_status, party, unloading_date, settlement_no
        FROM swift_trip_log
        WHERE is_active = true
          AND (settlement_no IS NULL OR TRIM(settlement_no::text) = '')
          AND unloading_date IS NOT NULL
          AND unloading_date::date < '{cutoff}'
          AND loading_date::date >= '{SETTLEMENT_FROM_DATE}'
    """
    conn = _connect()
    try:
        df = pd.read_sql_query(query, conn)
    finally:
        conn.close()
    if not df.empty:
        df["loading_date"] = pd.to_datetime(df["loading_date"], errors="coerce")
        df["unloading_date"] = pd.to_datetime(df["unloading_date"], errors="coerce")
    return df


def build_settlement_excel(df: pd.DataFrame) -> bytes:
    out = df[SETTLEMENT_COLS].copy().sort_values("loading_date")
    out["loading_date"] = pd.to_datetime(out["loading_date"], errors="coerce").dt.strftime("%d-%b-%Y")
    out["unloading_date"] = pd.to_datetime(out["unloading_date"], errors="coerce").dt.strftime("%d-%b-%Y")
    out = out.rename(columns={
        "loading_date": "Loading Date", "tlhs_no": "Trip No", "vehicle_no": "Vehicle No",
        "driver_name": "Driver Name", "driver_code": "Driver Code", "route": "Route",
        "trip_status": "Trip Status", "party": "Party", "unloading_date": "Unloading Date",
        "settlement_no": "Settlement No",
    })
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        out.to_excel(writer, index=False, sheet_name="Settlement Pending")
        ws = writer.sheets["Settlement Pending"]
        for col_cells in ws.columns:
            width = max((len(str(c.value)) for c in col_cells if c.value is not None), default=10)
            ws.column_dimensions[col_cells[0].column_letter].width = min(width + 2, 45)
        ws.freeze_panes = "A2"
    return buf.getvalue()


def build_settlement_section(df: pd.DataFrame) -> str:
    title = '<h2 style="margin:0 0 4px;">🧾 Trip Settlement Pending &gt; 30 days after Unloading</h2>'
    if df.empty:
        return title + '<p style="color:#15803d;font-weight:bold;">✅ No trips pending settlement beyond 30 days.</p>'
    total = len(df)
    tmp = df.copy()
    tmp["Month"] = tmp["loading_date"].dt.to_period("M")
    month_summary = (
        tmp.groupby("Month").agg(Trips=("tlhs_no", "count"))
        .reset_index().sort_values("Month", ascending=False)
    )
    cards = ""
    for _, mr in month_summary.iterrows():
        cards += (
            f'<td style="background:#4c1d95;padding:8px 16px;border-radius:6px;text-align:center;">'
            f'<div style="color:#c4b5fd;font-size:11px;">{_esc(str(mr["Month"]))}</div>'
            f'<div style="color:#fff;font-size:18px;font-weight:bold;">{int(mr["Trips"])}</div>'
            f'<div style="color:#ddd6fe;font-size:10px;">trips</div>'
            f'</td><td style="width:8px;"></td>'
        )
    cards_block = f'<table cellpadding="0" cellspacing="0"><tr>{cards}</tr></table>'
    return f"""
      {title}
      <p style="color:#555;margin:0 0 12px;"><b>{total}</b> trips pending settlement (unloaded &gt; 30 days ago, no settlement no.)</p>
      <h3 style="margin:12px 0 6px;">Month-wise (by Loading Date)</h3>
      {cards_block}
      <p style="color:#555;font-size:13px;margin-top:12px;">📎 Full raw data ({total} trips) in the attached <b>trip_settlement_pending</b> Excel file.</p>
    """


# --------------------------------------------------------------------------- #
# Email
# --------------------------------------------------------------------------- #
def build_email_html(cn_section: str, hs_section: str, st_section: str, as_of: str) -> str:
    hr = '<hr style="border:none;border-top:1px solid #e5e7eb;margin:24px 0;">'
    return f"""<html><body style="font-family:Arial,Helvetica,sans-serif;color:#111;">
      <p style="color:#555;margin:0 0 16px;">Daily pending report &nbsp;|&nbsp; As of {as_of} {IST_LABEL}</p>
      {cn_section}
      {hr}
      {hs_section}
      {hr}
      {st_section}
      <p style="color:#888;font-size:12px;margin-top:18px;">
        Automated report from the Swift Trip Log dashboard.</p>
    </body></html>"""


def send_email(html: str, attachments: list[tuple[str, bytes, str, str]], subject: str) -> None:
    """attachments: list of (filename, data_bytes, maintype, subtype)."""
    sender = _env("EMAIL_SENDER", required=True)
    to = _recipients(_env("EMAIL_TO", required=True))
    cc = _recipients(_env("EMAIL_CC", ""))
    if not to:
        sys.exit("ERROR: EMAIL_TO resolved to no recipients")

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"Tech - Swift RoadLink <{sender}>"
    msg["To"] = ", ".join(to)
    if cc:
        msg["Cc"] = ", ".join(cc)
    msg.set_content("This report is formatted as HTML. Please view it in an HTML-capable mail client.")
    msg.add_alternative(html, subtype="html")

    for filename, data, maintype, subtype in attachments:
        msg.add_attachment(data, maintype=maintype, subtype=subtype, filename=filename)

    host = _env("SMTP_SERVER", "smtp.gmail.com")
    port = int(_env("SMTP_PORT", "465"))
    password = _env("EMAIL_PASSWORD", required=True).replace(" ", "")  # app passwords have no spaces
    ctx = ssl.create_default_context()
    try:
        if port == 465:
            with smtplib.SMTP_SSL(host, port, timeout=30, context=ctx) as s:
                s.login(sender, password)
                s.send_message(msg, from_addr=sender, to_addrs=to + cc)
        else:
            with smtplib.SMTP(host, port, timeout=30) as s:
                s.ehlo()
                s.starttls(context=ctx)
                s.ehlo()
                s.login(sender, password)
                s.send_message(msg, from_addr=sender, to_addrs=to + cc)
    except smtplib.SMTPAuthenticationError as e:
        sys.exit(
            f"SMTP AUTH REJECTED by {host}: {e.smtp_code} {e.smtp_error!r}\n"
            "Fix: on tech@swiftroadlink.com enable 2-Step Verification and use a "
            "valid 16-char Gmail App Password as EMAIL_PASSWORD."
        )
    except smtplib.SMTPException as e:
        sys.exit(f"SMTP error talking to {host}:{port} — {type(e).__name__}: {e}")
    print(f"Email sent to {len(to)} To + {len(cc)} Cc recipient(s).")


def main() -> None:
    as_of = now_ist().strftime("%d-%b-%Y %H:%M")

    hs = fetch_pending_hs()
    cn = fetch_pending_cn()
    settle = fetch_pending_settlement()
    hs_count, cn_count, settle_count = len(hs), len(cn), len(settle)
    print(f"Pending Hire Slip: {hs_count} | Pending CN Triplogs: {cn_count} | Settlement >30d: {settle_count}")

    send_when_empty = _env("SEND_WHEN_EMPTY", "false").strip().lower() in ("1", "true", "yes")
    if hs_count == 0 and cn_count == 0 and settle_count == 0 and not send_when_empty:
        print("Nothing pending and SEND_WHEN_EMPTY is false — skipping email.")
        return

    html = build_email_html(
        build_cn_section(cn), build_hs_section(hs), build_settlement_section(settle), as_of
    )

    stamp = now_ist().strftime("%Y%m%d")
    attachments: list[tuple[str, bytes, str, str]] = []
    if cn_count:
        attachments.append((f"pending_cn_trips_{stamp}.csv", build_cn_csv(cn).encode("utf-8"), "text", "csv"))
    if hs_count:
        attachments.append((f"pending_hire_slip_{stamp}.csv", build_hs_csv(hs).encode("utf-8"), "text", "csv"))
    if settle_count:
        attachments.append((
            f"trip_settlement_pending_{stamp}.xlsx",
            build_settlement_excel(settle),
            "application",
            "vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ))

    date_str = now_ist().strftime("%d-%b-%Y")
    subject = (
        f"Pending Report — CN Triplogs: {cn_count}, Hire Slip: {hs_count}, "
        f"Settlement>30d: {settle_count} ({date_str})"
    )
    send_email(html, attachments, subject)


if __name__ == "__main__":
    main()
