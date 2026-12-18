import os, re, uuid, json, random, logging
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
from functools import wraps

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError, BotoCoreError, NoCredentialsError
from flask import (Flask, g, jsonify, redirect, render_template_string, request,
                   session, url_for, flash, abort)
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from flask_wtf.csrf import CSRFProtect
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import generate_password_hash, check_password_hash

REGION = "ap-south-1"
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
SYMBOL_RE = re.compile(r"^[A-Z0-9.]{1,12}$")
EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[^@\s]{1,255}\.[^@\s]{2,}$")
PHONE_RE = re.compile(r"^[0-9+\-\s]{7,18}$")
STARTING_BALANCE = Decimal("100000.00")

log = logging.getLogger("stocker")


def has_aws_credentials():
    creds = boto3.Session().get_credentials()
    if not creds:
        return False
    frozen = creds.get_frozen_credentials()
    return bool(frozen.access_key and frozen.access_key != "testing")


IS_LOCAL = not has_aws_credentials()
_mock_aws = None

if IS_LOCAL:
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = REGION
    os.environ.setdefault("DEV", "1")
    try:
        from moto import mock_aws
        _mock_aws = mock_aws()
        _mock_aws.start()
    except ImportError:
        log.warning("moto not installed; run 'python -m pip install moto[dynamodb,ssm]'")


def load_secret_key():
    if os.environ.get("SECRET_KEY"):
        return os.environ["SECRET_KEY"]
    if IS_LOCAL:
        return "local-dev-secret-key-stocker-pro"
    try:
        ssm = boto3.client("ssm", region_name=REGION)
        return ssm.get_parameter(Name="/stocker/SECRET_KEY", WithDecryption=True)["Parameter"]["Value"]
    except (NoCredentialsError, ClientError, BotoCoreError):
        return "local-dev-secret-key-stocker-pro"


app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)
app.config.update(
    SECRET_KEY=load_secret_key(),
    SESSION_COOKIE_SECURE=(os.environ.get("DEV") != "1" and not IS_LOCAL),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    PERMANENT_SESSION_LIFETIME=timedelta(minutes=60),
)
CSRFProtect(app)
limiter = Limiter(get_remote_address, app=app, default_limits=["600/hour"])

ddb = boto3.resource("dynamodb", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)
ddb_client = ddb.meta.client

INITIAL_STOCKS = [
    {"symbol": "AAPL", "company_name": "Apple Inc.", "sector": "Technology", "price": Decimal("228.50"), "prev_close": Decimal("225.00"), "available_qty": 2500, "status": "ACTIVE"},
    {"symbol": "MSFT", "company_name": "Microsoft Corp.", "sector": "Technology", "price": Decimal("432.10"), "prev_close": Decimal("428.00"), "available_qty": 1800, "status": "ACTIVE"},
    {"symbol": "GOOGL", "company_name": "Alphabet Inc.", "sector": "Technology", "price": Decimal("186.40"), "prev_close": Decimal("188.20"), "available_qty": 2200, "status": "ACTIVE"},
    {"symbol": "NVDA", "company_name": "NVIDIA Corp.", "sector": "Semiconductors", "price": Decimal("138.75"), "prev_close": Decimal("132.50"), "available_qty": 3000, "status": "ACTIVE"},
    {"symbol": "AMZN", "company_name": "Amazon.com Inc.", "sector": "E-Commerce", "price": Decimal("205.30"), "prev_close": Decimal("203.90"), "available_qty": 2100, "status": "ACTIVE"},
    {"symbol": "TSLA", "company_name": "Tesla Inc.", "sector": "Automotive", "price": Decimal("342.80"), "prev_close": Decimal("350.00"), "available_qty": 1500, "status": "ACTIVE"},
    {"symbol": "META", "company_name": "Meta Platforms", "sector": "Social Media", "price": Decimal("585.20"), "prev_close": Decimal("579.00"), "available_qty": 1200, "status": "ACTIVE"},
    {"symbol": "NFLX", "company_name": "Netflix Inc.", "sector": "Entertainment", "price": Decimal("812.00"), "prev_close": Decimal("805.50"), "available_qty": 900, "status": "ACTIVE"},
    {"symbol": "AMD", "company_name": "Advanced Micro Devices", "sector": "Semiconductors", "price": Decimal("144.60"), "prev_close": Decimal("146.10"), "available_qty": 2600, "status": "ACTIVE"},
    {"symbol": "JPM", "company_name": "JPMorgan Chase", "sector": "Finance", "price": Decimal("241.90"), "prev_close": Decimal("239.40"), "available_qty": 1900, "status": "ACTIVE"},
    {"symbol": "V", "company_name": "Visa Inc.", "sector": "Finance", "price": Decimal("308.45"), "prev_close": Decimal("306.00"), "available_qty": 1700, "status": "ACTIVE"},
    {"symbol": "RELIANCE", "company_name": "Reliance Industries", "sector": "Energy & Telecom", "price": Decimal("1295.00"), "prev_close": Decimal("1284.00"), "available_qty": 4000, "status": "ACTIVE"},
    {"symbol": "TCS", "company_name": "Tata Consultancy Services", "sector": "IT Services", "price": Decimal("4120.50"), "prev_close": Decimal("4145.00"), "available_qty": 1500, "status": "ACTIVE"},
    {"symbol": "INFY", "company_name": "Infosys Ltd.", "sector": "IT Services", "price": Decimal("1892.75"), "prev_close": Decimal("1875.00"), "available_qty": 3200, "status": "ACTIVE"},
]


def init_local_tables():
    existing = ddb_client.list_tables().get("TableNames", [])
    tables_spec = [
        ("Users", [{"AttributeName": "email", "KeyType": "HASH"}],
         [{"AttributeName": "email", "AttributeType": "S"}]),
        ("Stocks", [{"AttributeName": "symbol", "KeyType": "HASH"}],
         [{"AttributeName": "symbol", "AttributeType": "S"}]),
        ("Portfolio", [{"AttributeName": "user_id", "KeyType": "HASH"}, {"AttributeName": "symbol", "KeyType": "RANGE"}],
         [{"AttributeName": "user_id", "AttributeType": "S"}, {"AttributeName": "symbol", "AttributeType": "S"}]),
        ("Transactions", [{"AttributeName": "user_id", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
         [{"AttributeName": "user_id", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}]),
    ]
    for name, key_schema, attr_defs in tables_spec:
        if name not in existing:
            ddb.create_table(
                TableName=name,
                KeySchema=key_schema,
                AttributeDefinitions=attr_defs,
                BillingMode="PAY_PER_REQUEST",
            )
    stocks_table = ddb.Table("Stocks")
    if not stocks_table.scan().get("Items"):
        for item in INITIAL_STOCKS:
            stocks_table.put_item(Item=item)


if IS_LOCAL:
    init_local_tables()

users_t, stocks_t = ddb.Table("Users"), ddb.Table("Stocks")
portfolio_t, txns_t = ddb.Table("Portfolio"), ddb.Table("Transactions")


# ---------- helpers ----------
def dec(value, places="0.01"):
    try:
        d = Decimal(str(value)).quantize(Decimal(places))
    except (InvalidOperation, ValueError):
        raise ValueError("Invalid numeric amount")
    if d <= 0:
        raise ValueError("Amount must be greater than zero")
    return d


def parse_qty():
    raw = request.form.get("quantity", "").strip()
    try:
        q = int(raw)
    except ValueError:
        raise ValueError("Quantity must be a whole number")
    if not 1 <= q <= 10000:
        raise ValueError("Quantity must be between 1 and 10,000 shares")
    return q


def parse_symbol():
    s = request.form.get("symbol", "").strip().upper()
    if not SYMBOL_RE.match(s):
        raise ValueError("Invalid stock symbol selected")
    return s


def push_alert(category, title, detail):
    """Stores persistent transaction alerts in session so users never miss a failure or fill."""
    alerts = session.get("alerts", [])
    alerts.insert(0, {
        "id": str(uuid.uuid4())[:8],
        "type": category,  # 'error' | 'success' | 'warning'
        "title": title,
        "detail": detail,
        "time": datetime.now().strftime("%H:%M:%S"),
    })
    session["alerts"] = alerts[:8]


def notify(email, subject, message):
    if not TOPIC_ARN or IS_LOCAL:
        return
    try:
        sns.publish(
            TopicArn=TOPIC_ARN, Subject=subject[:100], Message=message,
            MessageAttributes={"user_id": {"DataType": "String", "StringValue": email}},
        )
    except (ClientError, BotoCoreError):
        log.exception("SNS publish failed")


def subscribe_user(email):
    if not TOPIC_ARN or IS_LOCAL:
        return
    try:
        sns.subscribe(
            TopicArn=TOPIC_ARN, Protocol="email", Endpoint=email,
            Attributes={"FilterPolicy": json.dumps({"user_id": [email]})},
        )
    except (ClientError, BotoCoreError):
        log.exception("SNS subscribe failed")


def get_all_stocks():
    raw_items = []
    resp = stocks_t.scan()
    raw_items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = stocks_t.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        raw_items.extend(resp.get("Items", []))
    return sorted(raw_items, key=lambda s: s["symbol"])


@app.before_request
def load_user():
    g.user = None
    email = session.get("email")
    if email:
        try:
            g.user = users_t.get_item(Key={"email": email}).get("Item")
        except (ClientError, BotoCoreError):
            log.exception("Failed to load user")
            g.user = None
        if not g.user:
            session.clear()


def login_required(f):
    @wraps(f)
    def wrapper(*a, **kw):
        if not g.user:
            return redirect(url_for("login"))
        return f(*a, **kw)
    return wrapper


def admin_required(f):
    @wraps(f)
    @login_required
    def wrapper(*a, **kw):
        if g.user.get("role") != "admin":
            abort(403)
        return f(*a, **kw)
    return wrapper


@app.after_request
def headers(resp):
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
    resp.headers["Content-Security-Policy"] = "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'"
    return resp


# ---------- UI templates ----------
AUTH_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Stocker Pro — {{ mode }}</title>
  <style>
    :root { --bg:#0b1120; --card:#111827; --border:#1f2937; --text:#f3f4f6; --muted:#9ca3af; --accent:#10b981; --accent2:#3b82f6; --danger:#ef4444; }
    * { box-sizing: border-box; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
    body { margin:0; background:radial-gradient(circle at top, #132238 0%, var(--bg) 60%); color:var(--text); min-height:100vh; display:flex; align-items:center; justify-content:center; padding:20px; }
    .auth-wrap { width:100%; max-width:480px; background:var(--card); border:1px solid var(--border); border-radius:16px; padding:28px; box-shadow:0 20px 50px rgba(0,0,0,.5); }
    .brand { display:flex; align-items:center; gap:10px; font-size:22px; font-weight:800; margin-bottom:6px; }
    .badge { background:rgba(16,185,129,.15); color:var(--accent); font-size:11px; padding:3px 8px; border-radius:999px; border:1px solid rgba(16,185,129,.35); }
    .sub { color:var(--muted); font-size:13px; margin:0 0 20px; }
    .tabs { display:grid; grid-template-columns:1fr 1fr; background:#090d16; padding:4px; border-radius:10px; margin-bottom:20px; border:1px solid var(--border); }
    .tabs a { text-align:center; padding:9px; border-radius:7px; text-decoration:none; color:var(--muted); font-weight:600; font-size:14px; }
    .tabs a.active { background:var(--accent2); color:#fff; }
    .grid-2 { display:grid; grid-template-columns:1fr 1fr; gap:12px; }
    .field { margin-bottom:14px; }
    label { display:block; font-size:12px; font-weight:600; color:#d1d5db; margin-bottom:5px; }
    input, select { width:100%; padding:10px 12px; border-radius:9px; border:1px solid #374151; background:#090d16; color:#fff; font-size:14px; }
    input:focus, select:focus { outline:none; border-color:var(--accent2); }
    button { width:100%; padding:12px; border:none; border-radius:10px; background:linear-gradient(135deg, #10b981, #059669); color:#fff; font-weight:700; font-size:15px; cursor:pointer; margin-top:4px; }
    button:hover { opacity:.95; }
    .alert { background:rgba(239,68,68,.15); border:1px solid rgba(239,68,68,.5); color:#fca5a5; padding:10px 12px; border-radius:9px; font-size:13px; margin-bottom:14px; }
    .perk { margin-top:16px; padding-top:14px; border-top:1px solid var(--border); font-size:12px; color:var(--muted); display:flex; justify-content:space-between; }
  </style>
</head>
<body>
  <div class="auth-wrap">
    <div class="brand">📈 Stocker Pro <span class="badge">LIVE TERMINAL</span></div>
    <p class="sub">Real-time multi-stock trading & portfolio analytics platform</p>
    <div class="tabs">
      <a href="/login" class="{{ 'active' if mode=='Login' else '' }}">Login</a>
      <a href="/register" class="{{ 'active' if mode=='Register' else '' }}">Create Account</a>
    </div>
    {% for m in get_flashed_messages() %}
      <div class="alert">⚠️ {{ m }}</div>
    {% endfor %}

    {% if mode == 'Login' %}
      <form method="post" action="/login">
        <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
        <div class="field">
          <label>Gmail / Email Address</label>
          <input type="email" name="email" placeholder="you@gmail.com" required>
        </div>
        <div class="field">
          <label>Password</label>
          <input type="password" name="password" placeholder="Enter your password" required>
        </div>
        <button type="submit">Sign In to Dashboard →</button>
      </form>
    {% else %}
      <form method="post" action="/register">
        <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
        <div class="grid-2">
          <div class="field">
            <label>Full Name *</label>
            <input type="text" name="name" placeholder="e.g. Rahul Sharma" required>
          </div>
          <div class="field">
            <label>Mobile Number *</label>
            <input type="tel" name="mobile" placeholder="+91 9876543210" required>
          </div>
        </div>
        <div class="field">
          <label>Gmail / Email Address *</label>
          <input type="email" name="email" placeholder="yourname@gmail.com" required>
        </div>
        <div class="grid-2">
          <div class="field">
            <label>Gender *</label>
            <select name="gender" required>
              <option value="">Select Gender</option>
              <option value="Male">Male</option>
              <option value="Female">Female</option>
              <option value="Non-Binary">Non-Binary</option>
              <option value="Prefer not to say">Prefer not to say</option>
            </select>
          </div>
          <div class="field">
            <label>City / Country</label>
            <input type="text" name="city" placeholder="e.g. Hyderabad, IN">
          </div>
        </div>
        <div class="field">
          <label>Create Password (minimum 10 characters) *</label>
          <input type="password" name="password" minlength="10" placeholder="At least 10 characters" required>
        </div>
        <button type="submit">Register & Claim $100,000 Demo Funds →</button>
      </form>
    {% endif %}
    <div class="perk">
      <span>⚡ 14 Live Stocks</span>
      <span>🛡️ Real-Time Risk Alerts</span>
      <span>🎛️ Customizable Layout</span>
    </div>
  </div>
</body>
</html>"""

DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Stocker Pro — Real-Time Trading Dashboard</title>
  <style>
    :root { --bg:#090d16; --panel:#111827; --panel2:#0f172a; --border:#1f2937; --text:#f3f4f6; --muted:#9ca3af; --green:#10b981; --red:#ef4444; --blue:#3b82f6; --amber:#f59e0b; }
    * { box-sizing:border-box; font-family:system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
    body { margin:0; background:var(--bg); color:var(--text); }
    .topbar { position:sticky; top:0; z-index:50; background:rgba(17,24,39,.95); backdrop-filter:blur(8px); border-bottom:1px solid var(--border); padding:10px 20px; display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:12px; }
    .brand { display:flex; align-items:center; gap:10px; font-weight:800; font-size:18px; }
    .live-dot { width:9px; height:9px; border-radius:50%; background:var(--green); box-shadow:0 0 10px var(--green); animation:pulse 1.5s infinite; }
    @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.35} }
    .user-pill { display:flex; align-items:center; gap:12px; font-size:13px; color:#d1d5db; }
    .btn { padding:7px 12px; border-radius:8px; border:1px solid var(--border); background:#1f2937; color:#fff; font-size:12px; font-weight:600; cursor:pointer; text-decoration:none; }
    .btn:hover { background:#374151; }
    .btn-green { background:var(--green); border-color:var(--green); color:#04130d; font-weight:700; }
    .btn-red { background:var(--red); border-color:var(--red); color:#fff; font-weight:700; }
    .btn-blue { background:var(--blue); border-color:var(--blue); color:#fff; }
    .ticker-bar { background:#060911; border-bottom:1px solid var(--border); padding:7px 20px; display:flex; gap:18px; overflow-x:auto; font-size:12px; white-space:nowrap; }
    .ticker-item { display:inline-flex; gap:6px; align-items:center; cursor:pointer; padding:2px 6px; border-radius:5px; }
    .ticker-item:hover { background:#1f2937; }
    .up { color:var(--green); font-weight:700; }
    .down { color:var(--red); font-weight:700; }
    .container { max-width:1440px; margin:0 auto; padding:16px 20px 50px; }

    /* Alerts banner */
    .alert-stack { display:flex; flex-direction:column; gap:8px; margin-bottom:14px; }
    .alert-box { display:flex; justify-content:space-between; align-items:center; padding:11px 14px; border-radius:10px; font-size:13px; border:1px solid; }
    .alert-error { background:rgba(239,68,68,.15); border-color:rgba(239,68,68,.55); color:#fecaca; }
    .alert-success { background:rgba(16,185,129,.14); border-color:rgba(16,185,129,.5); color:#a7f3d0; }
    .alert-warning { background:rgba(245,158,11,.15); border-color:rgba(245,158,11,.5); color:#fde68a; }

    /* Drag & Drop Grid */
    .hint-bar { display:flex; justify-content:space-between; align-items:center; font-size:12px; color:var(--muted); margin-bottom:12px; flex-wrap:wrap; gap:8px; }
    .dashboard-grid { display:grid; grid-template-columns:repeat(12, 1fr); gap:16px; }
    .widget { background:var(--panel); border:1px solid var(--border); border-radius:14px; padding:16px; transition:transform .15s, border-color .15s; }
    .widget.dragging { opacity:.55; border:2px dashed var(--blue); }
    .widget.drag-over { border-color:var(--green); box-shadow:0 0 0 2px rgba(16,185,129,.25); }
    .span-12 { grid-column:span 12; }
    .span-8 { grid-column:span 8; }
    .span-6 { grid-column:span 6; }
    .span-4 { grid-column:span 4; }
    @media (max-width:1024px) { .span-8,.span-6,.span-4 { grid-column:span 12; } }

    .widget-head { display:flex; justify-content:space-between; align-items:center; margin-bottom:12px; padding-bottom:8px; border-bottom:1px solid var(--border); gap:8px; }
    .widget-title { font-weight:700; font-size:15px; display:flex; align-items:center; gap:8px; }
    .drag-handle { cursor:grab; user-select:none; background:#1f2937; color:#9ca3af; padding:3px 8px; border-radius:6px; font-size:12px; }
    .drag-handle:active { cursor:grabbing; }

    /* KPIs */
    .kpi-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(180px, 1fr)); gap:12px; }
    .kpi { background:var(--panel2); border:1px solid var(--border); border-radius:10px; padding:12px; }
    .kpi-label { font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:.04em; }
    .kpi-val { font-size:22px; font-weight:800; margin-top:4px; }

    /* Forms & Inputs */
    input, select { background:#090d16; border:1px solid #374151; color:#fff; padding:7px 10px; border-radius:8px; font-size:13px; }
    .trade-box { display:grid; gap:10px; }
    .row-2 { display:grid; grid-template-columns:1fr 1fr; gap:10px; }

    /* Tables */
    .table-wrap { overflow-x:auto; max-height:430px; }
    table { width:100%; border-collapse:collapse; font-size:13px; }
    th { text-align:left; color:var(--muted); font-weight:600; padding:9px 8px; border-bottom:1px solid var(--border); position:sticky; top:0; background:var(--panel); }
    td { padding:9px 8px; border-bottom:1px solid #182032; vertical-align:middle; }
    tr:hover td { background:rgba(255,255,255,.02); }
    .sector-tag { font-size:11px; background:#1f2937; color:#cbd5e1; padding:2px 7px; border-radius:999px; }
    .inline-trade { display:inline-flex; gap:5px; align-items:center; }
    .qty-in { width:64px; padding:5px 7px; }
    canvas { width:100%; height:230px; background:#070b14; border-radius:10px; border:1px solid var(--border); display:block; }
  </style>
</head>
<body>
  <div class="topbar">
    <div class="brand"><span class="live-dot"></span> Stocker Pro <span style="font-size:12px;color:#9ca3af;font-weight:500;">Real-Time Market Terminal</span></div>
    <div class="user-pill">
      <span>👤 <b>{{ user.name }}</b> ({{ user.gender or 'Trader' }} • {{ user.mobile or user.email }})</span>
      <button class="btn" onclick="resetLayout()" title="Restore default widget order">↺ Reset Layout</button>
      {% if user.role == 'admin' %}<a class="btn btn-blue" href="/admin/stocks">Admin</a>{% endif %}
      <form method="post" action="/logout" style="display:inline;margin:0">
        <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
        <button class="btn btn-red" type="submit">Logout</button>
      </form>
    </div>
  </div>

  <!-- Live Scrolling / Interactive Ticker -->
  <div class="ticker-bar" id="tickerBar">
    {% for s in stocks %}
      {% set diff = s.price - s.prev_close %}
      <div class="ticker-item" onclick="selectChartStock('{{ s.symbol }}')">
        <b>{{ s.symbol }}</b>
        <span id="tk-price-{{ s.symbol }}">${{ s.price }}</span>
        <span id="tk-chg-{{ s.symbol }}" class="{{ 'up' if diff >= 0 else 'down' }}">
          {{ '+' if diff >= 0 else '' }}{{ '%.2f'|format(diff) }}
        </span>
      </div>
    {% endfor %}
  </div>

  <div class="container">
    <!-- Persistent Transaction & System Alerts -->
    <div class="alert-stack" id="alertStack">
      {% for m in get_flashed_messages(with_categories=true) %}
        <div class="alert-box {{ 'alert-error' if m[0]=='error' else 'alert-success' }}">
          <span>{{ '🚨' if m[0]=='error' else '✅' }} {{ m[1] }}</span>
          <button class="btn" onclick="this.parentElement.remove()">Dismiss</button>
        </div>
      {% endfor %}
      {% for a in alerts %}
        <div class="alert-box alert-{{ a.type }}">
          <span><b>[{{ a.time }}] {{ a.title }}:</b> {{ a.detail }}</span>
          <button class="btn" onclick="this.parentElement.remove()">✕</button>
        </div>
      {% endfor %}
    </div>

    <div class="hint-bar">
      <span>💡 <b>Tip:</b> Grab the <b>⠿ Drag</b> handle on any panel to shift and rearrange your dashboard layout. Click any stock row to inspect its live chart.</span>
      <span id="syncStatus">🟢 Live feed active (updates every 3s)</span>
    </div>

    <!-- Reorderable Dashboard Grid -->
    <div class="dashboard-grid" id="dashboardGrid">

      <!-- WIDGET 1: Account & Market KPIs -->
      <div class="widget span-12" draggable="true" data-widget-id="w-kpis">
        <div class="widget-head">
          <div class="widget-title">📊 Real-Time Account & Market Overview</div>
          <span class="drag-handle">⠿ Drag</span>
        </div>
        <div class="kpi-grid">
          <div class="kpi">
            <div class="kpi-label">Available Cash Balance</div>
            <div class="kpi-val up" id="kpiCash">${{ '%.2f'|format(user.balance) }}</div>
          </div>
          <div class="kpi">
            <div class="kpi-label">Live Portfolio Value</div>
            <div class="kpi-val" id="kpiHoldings">${{ '%.2f'|format(holdings_value) }}</div>
          </div>
          <div class="kpi">
            <div class="kpi-label">Total Net Worth</div>
            <div class="kpi-val" style="color:#60a5fa" id="kpiNetWorth">${{ '%.2f'|format(user.balance + holdings_value) }}</div>
          </div>
          <div class="kpi">
            <div class="kpi-label">Unrealized P&L</div>
            <div class="kpi-val {{ 'up' if unrealized_pnl >= 0 else 'down' }}" id="kpiPnl">
              {{ '+' if unrealized_pnl >= 0 else '' }}${{ '%.2f'|format(unrealized_pnl) }}
            </div>
          </div>
          <div class="kpi">
            <div class="kpi-label">Market Breadth</div>
            <div class="kpi-val" style="font-size:16px" id="kpiBreadth">Loading...</div>
          </div>
        </div>
      </div>

      <!-- WIDGET 2: Live Intraday Stock Chart -->
      <div class="widget span-8" draggable="true" data-widget-id="w-chart">
        <div class="widget-head">
          <div class="widget-title">📈 Real-Time Price Insights: <span id="chartTitle" style="color:#60a5fa">AAPL</span></div>
          <div style="display:flex;gap:8px;align-items:center;">
            <select id="chartSymbolSelect" onchange="selectChartStock(this.value)">
              {% for s in stocks %}
                <option value="{{ s.symbol }}">{{ s.symbol }} — {{ s.company_name }}</option>
              {% endfor %}
            </select>
            <span class="drag-handle">⠿ Drag</span>
          </div>
        </div>
        <div style="display:flex;gap:18px;font-size:13px;margin-bottom:10px;flex-wrap:wrap;" id="chartStats"></div>
        <canvas id="priceCanvas" width="800" height="230"></canvas>
      </div>

      <!-- WIDGET 3: Instant Order Ticket & Risk Guard -->
      <div class="widget span-4" draggable="true" data-widget-id="w-order">
        <div class="widget-head">
          <div class="widget-title">⚡ Instant Order Ticket</div>
          <span class="drag-handle">⠿ Drag</span>
        </div>
        <form method="post" id="quickTradeForm" action="/buy" class="trade-box" onsubmit="return validateOrderBeforeSubmit()">
          <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
          <div>
            <label style="font-size:12px;color:#9ca3af;display:block;margin-bottom:4px;">Select Stock</label>
            <select name="symbol" id="qtSymbol" style="width:100%" onchange="updateOrderEstimate()">
              {% for s in stocks %}
                <option value="{{ s.symbol }}" data-price="{{ s.price }}" data-avail="{{ s.available_qty }}">
                  {{ s.symbol }} — {{ s.company_name }} (${{ s.price }})
                </option>
              {% endfor %}
            </select>
          </div>
          <div class="row-2">
            <div>
              <label style="font-size:12px;color:#9ca3af;display:block;margin-bottom:4px;">Action</label>
              <select id="qtAction" style="width:100%" onchange="document.getElementById('quickTradeForm').action='/' + this.value; updateOrderEstimate();">
                <option value="buy">BUY Shares</option>
                <option value="sell">SELL Shares</option>
              </select>
            </div>
            <div>
              <label style="font-size:12px;color:#9ca3af;display:block;margin-bottom:4px;">Quantity</label>
              <input type="number" name="quantity" id="qtQty" min="1" max="10000" value="1" style="width:100%" oninput="updateOrderEstimate()" required>
            </div>
          </div>
          <div style="background:#090d16;border:1px solid var(--border);border-radius:9px;padding:10px;font-size:13px;">
            <div style="display:flex;justify-content:space-between;"><span>Live Price:</span><b id="estPrice">$0.00</b></div>
            <div style="display:flex;justify-content:space-between;margin-top:4px;"><span>Estimated Total:</span><b id="estTotal" style="color:#60a5fa">$0.00</b></div>
            <div style="display:flex;justify-content:space-between;margin-top:4px;font-size:12px;color:#9ca3af;"><span>Available Market Supply:</span><span id="estAvail">0</span></div>
          </div>
          <button type="submit" class="btn btn-green" style="padding:10px;font-size:14px;">Execute Order Now</button>
        </form>
      </div>

      <!-- WIDGET 4: Live Multi-Stock Market Screener & Trade Table -->
      <div class="widget span-12" draggable="true" data-widget-id="w-market">
        <div class="widget-head">
          <div class="widget-title">🌐 Live Stocks Market (Buy & Sell Any Quantity)</div>
          <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
            <input type="text" id="stockSearch" placeholder="Filter symbol, company, sector..." oninput="filterMarketTable()">
            <select id="sectorFilter" onchange="filterMarketTable()">
              <option value="">All Sectors</option>
              <option value="Technology">Technology</option>
              <option value="Semiconductors">Semiconductors</option>
              <option value="Finance">Finance</option>
              <option value="IT Services">IT Services</option>
              <option value="E-Commerce">E-Commerce</option>
              <option value="Automotive">Automotive</option>
            </select>
            <span class="drag-handle">⠿ Drag</span>
          </div>
        </div>
        <div class="table-wrap">
          <table id="marketTable">
            <thead>
              <tr>
                <th>Symbol</th>
                <th>Company</th>
                <th>Sector</th>
                <th>Live Price</th>
                <th>24h Change</th>
                <th>Available Qty</th>
                <th>Quick Trade (Buy / Sell)</th>
              </tr>
            </thead>
            <tbody>
              {% for s in stocks %}
                {% set diff = s.price - s.prev_close %}
                {% set pct = (diff / s.prev_close * 100) if s.prev_close else 0 %}
                <tr data-symbol="{{ s.symbol }}" data-company="{{ s.company_name|lower }}" data-sector="{{ s.sector or 'General' }}">
                  <td><b style="color:#60a5fa;cursor:pointer;" onclick="selectChartStock('{{ s.symbol }}')">{{ s.symbol }}</b></td>
                  <td>{{ s.company_name }}</td>
                  <td><span class="sector-tag">{{ s.sector or 'Equity' }}</span></td>
                  <td id="tbl-price-{{ s.symbol }}"><b>${{ '%.2f'|format(s.price) }}</b></td>
                  <td id="tbl-chg-{{ s.symbol }}" class="{{ 'up' if diff >= 0 else 'down' }}">
                    {{ '+' if diff >= 0 else '' }}{{ '%.2f'|format(diff) }} ({{ '%.2f'|format(pct) }}%)
                  </td>
                  <td id="tbl-qty-{{ s.symbol }}">{{ s.available_qty }}</td>
                  <td>
                    <form method="post" action="/buy" class="inline-trade">
                      <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
                      <input type="hidden" name="symbol" value="{{ s.symbol }}">
                      <input class="qty-in" type="number" name="quantity" min="1" max="10000" value="1" required>
                      <button class="btn btn-green" type="submit">Buy</button>
                    </form>
                    <form method="post" action="/sell" class="inline-trade" style="margin-left:4px;">
                      <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
                      <input type="hidden" name="symbol" value="{{ s.symbol }}">
                      <input class="qty-in" type="number" name="quantity" min="1" max="10000" value="1" required>
                      <button class="btn btn-red" type="submit">Sell</button>
                    </form>
                  </td>
                </tr>
              {% endfor %}
            </tbody>
          </table>
        </div>
      </div>

      <!-- WIDGET 5: My Active Portfolio -->
      <div class="widget span-6" draggable="true" data-widget-id="w-portfolio">
        <div class="widget-head">
          <div class="widget-title">💼 My Portfolio Holdings</div>
          <span class="drag-handle">⠿ Drag</span>
        </div>
        {% if portfolio %}
          <div class="table-wrap">
            <table>
              <thead>
                <tr><th>Symbol</th><th>Shares</th><th>Avg Cost</th><th>Live Price</th><th>P&L</th><th>Sell</th></tr>
              </thead>
              <tbody>
                {% for p in portfolio %}
                  <tr>
                    <td><b>{{ p.symbol }}</b></td>
                    <td>{{ p.quantity }}</td>
                    <td>${{ '%.2f'|format(p.avg) }}</td>
                    <td id="pf-price-{{ p.symbol }}">${{ '%.2f'|format(p.live_price) }}</td>
                    <td id="pf-pnl-{{ p.symbol }}" class="{{ 'up' if p.pnl >= 0 else 'down' }}">
                      {{ '+' if p.pnl >= 0 else '' }}${{ '%.2f'|format(p.pnl) }}
                    </td>
                    <td>
                      <form method="post" action="/sell" class="inline-trade">
                        <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
                        <input type="hidden" name="symbol" value="{{ p.symbol }}">
                        <input class="qty-in" type="number" name="quantity" min="1" max="{{ p.quantity }}" value="{{ p.quantity }}" required>
                        <button class="btn btn-red" type="submit">Sell</button>
                      </form>
                    </td>
                  </tr>
                {% endfor %}
              </tbody>
            </table>
          </div>
        {% else %}
          <p style="color:#9ca3af;font-size:13px;">You don't own any shares yet. Buy any stock from the Live Market table above!</p>
        {% endif %}
      </div>

      <!-- WIDGET 6: Recent Transactions & Alert Log -->
      <div class="widget span-6" draggable="true" data-widget-id="w-history">
        <div class="widget-head">
          <div class="widget-title">🧾 Recent Orders & Transaction Log</div>
          <span class="drag-handle">⠿ Drag</span>
        </div>
        {% if transactions %}
          <div class="table-wrap">
            <table>
              <thead>
                <tr><th>Time (UTC)</th><th>Type</th><th>Symbol</th><th>Qty</th><th>Price</th><th>Total</th></tr>
              </thead>
              <tbody>
                {% for t in transactions %}
                  <tr>
                    <td style="font-size:11px;color:#9ca3af;">{{ t.sk.split('#')[0][:19].replace('T',' ') }}</td>
                    <td class="{{ 'up' if t.type=='BUY' else 'down' }}">{{ t.type }}</td>
                    <td><b>{{ t.symbol }}</b></td>
                    <td>{{ t.quantity }}</td>
                    <td>${{ '%.2f'|format(t.price) }}</td>
                    <td>${{ '%.2f'|format(t.total) }}</td>
                  </tr>
                {% endfor %}
              </tbody>
            </table>
          </div>
        {% else %}
          <p style="color:#9ca3af;font-size:13px;">No trades executed yet.</p>
        {% endif %}
      </div>

    </div>
  </div>

  <script>
    const USER_CASH = {{ user.balance|float }};
    const PORTFOLIO_MAP = {
      {% for p in portfolio %}
        "{{ p.symbol }}": { qty: {{ p.quantity|int }}, cost: {{ p.total_cost|float }} },
      {% endfor %}
    };
    let liveStocks = {};
    let priceHistory = {};
    let selectedSymbol = "AAPL";

    // Initialize price history from server-rendered values
    {% for s in stocks %}
      liveStocks["{{ s.symbol }}"] = {
        symbol: "{{ s.symbol }}",
        company_name: "{{ s.company_name }}",
        price: {{ s.price|float }},
        prev_close: {{ s.prev_close|float }},
        available_qty: {{ s.available_qty|int }}
      };
      priceHistory["{{ s.symbol }}"] = Array.from({length: 18}, (_, i) => {
        const base = {{ s.prev_close|float }};
        const target = {{ s.price|float }};
        return +(base + (target - base) * (i / 17) + (Math.random() - 0.5) * (base * 0.004)).toFixed(2);
      });
    {% endfor %}

    function showClientAlert(type, title, detail) {
      const stack = document.getElementById("alertStack");
      const div = document.createElement("div");
      div.className = "alert-box alert-" + type;
      div.innerHTML = `<span>🚨 <b>${title}:</b> ${detail}</span><button class="btn" onclick="this.parentElement.remove()">Dismiss</button>`;
      stack.prepend(div);
    }

    function validateOrderBeforeSubmit() {
      const sym = document.getElementById("qtSymbol").value;
      const act = document.getElementById("qtAction").value;
      const qty = parseInt(document.getElementById("qtQty").value || "0", 10);
      const st = liveStocks[sym];
      if (!st || qty < 1) {
        showClientAlert("error", "Invalid Order", "Please enter a valid share quantity of at least 1.");
        return false;
      }
      if (act === "buy") {
        const total = st.price * qty;
        if (total > USER_CASH) {
          showClientAlert("error", "Insufficient Cash Balance", `Order requires $${total.toFixed(2)} but you only have $${USER_CASH.toFixed(2)}.`);
          return false;
        }
        if (qty > st.available_qty) {
          showClientAlert("error", "Insufficient Market Supply", `Only ${st.available_qty} shares of ${sym} are currently available.`);
          return false;
        }
      } else {
        const owned = PORTFOLIO_MAP[sym] ? PORTFOLIO_MAP[sym].qty : 0;
        if (qty > owned) {
          showClientAlert("error", "Insufficient Shares to Sell", `You tried to sell ${qty} ${sym}, but you only hold ${owned} shares.`);
          return false;
        }
      }
      return true;
    }

    function updateOrderEstimate() {
      const sym = document.getElementById("qtSymbol").value;
      const qty = parseInt(document.getElementById("qtQty").value || "0", 10);
      const st = liveStocks[sym];
      if (!st) return;
      document.getElementById("estPrice").textContent = "$" + st.price.toFixed(2);
      document.getElementById("estTotal").textContent = "$" + (st.price * Math.max(0, qty)).toFixed(2);
      document.getElementById("estAvail").textContent = st.available_qty + " shares";
    }

    function selectChartStock(sym) {
      if (!liveStocks[sym]) return;
      selectedSymbol = sym;
      document.getElementById("chartTitle").textContent = sym + " (" + liveStocks[sym].company_name + ")";
      document.getElementById("chartSymbolSelect").value = sym;
      document.getElementById("qtSymbol").value = sym;
      updateOrderEstimate();
      drawChart();
    }

    function drawChart() {
      const canvas = document.getElementById("priceCanvas");
      const ctx = canvas.getContext("2d");
      const pts = priceHistory[selectedSymbol] || [];
      const st = liveStocks[selectedSymbol];
      if (!pts.length || !st) return;

      const diff = st.price - st.prev_close;
      const pct = (diff / st.prev_close) * 100;
      const hi = Math.max(...pts);
      const lo = Math.min(...pts);
      document.getElementById("chartStats").innerHTML = `
        <span>Live: <b>$${st.price.toFixed(2)}</b></span>
        <span class="${diff >= 0 ? 'up' : 'down'}">${diff >= 0 ? '+' : ''}${diff.toFixed(2)} (${pct.toFixed(2)}%)</span>
        <span>Session High: <b>$${hi.toFixed(2)}</b></span>
        <span>Session Low: <b>$${lo.toFixed(2)}</b></span>
        <span>Available: <b>${st.available_qty}</b></span>
      `;

      const w = canvas.width, h = canvas.height, pad = 28;
      ctx.clearRect(0, 0, w, h);

      // Grid lines
      ctx.strokeStyle = "#1e293b";
      ctx.lineWidth = 1;
      for (let i = 0; i <= 4; i++) {
        const y = pad + ((h - pad * 2) * i) / 4;
        ctx.beginPath(); ctx.moveTo(pad, y); ctx.lineTo(w - pad, y); ctx.stroke();
      }

      const minV = lo * 0.998;
      const maxV = hi * 1.002;
      const span = Math.max(0.01, maxV - minV);
      const color = diff >= 0 ? "#10b981" : "#ef4444";

      ctx.beginPath();
      pts.forEach((v, idx) => {
        const x = pad + ((w - pad * 2) * idx) / (pts.length - 1);
        const y = h - pad - ((v - minV) / span) * (h - pad * 2);
        if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      });
      ctx.strokeStyle = color;
      ctx.lineWidth = 3;
      ctx.stroke();

      // Fill gradient
      ctx.lineTo(w - pad, h - pad);
      ctx.lineTo(pad, h - pad);
      ctx.closePath();
      ctx.fillStyle = diff >= 0 ? "rgba(16,185,129,0.14)" : "rgba(239,68,68,0.14)";
      ctx.fill();
    }

    function filterMarketTable() {
      const q = document.getElementById("stockSearch").value.trim().toLowerCase();
      const sec = document.getElementById("sectorFilter").value;
      document.querySelectorAll("#marketTable tbody tr").forEach(tr => {
        const matchText = tr.dataset.symbol.toLowerCase().includes(q) || tr.dataset.company.includes(q) || tr.dataset.sector.toLowerCase().includes(q);
        const matchSec = !sec || tr.dataset.sector === sec;
        tr.style.display = (matchText && matchSec) ? "" : "none";
      });
    }

    async function pollLiveQuotes() {
      try {
        const res = await fetch("/api/quotes");
        if (!res.ok) return;
        const data = await res.json();
        let gainers = 0, losers = 0;
        let holdingsVal = 0, totalCost = 0;

        data.stocks.forEach(s => {
          liveStocks[s.symbol] = s;
          if (!priceHistory[s.symbol]) priceHistory[s.symbol] = [];
          priceHistory[s.symbol].push(s.price);
          if (priceHistory[s.symbol].length > 30) priceHistory[s.symbol].shift();

          const diff = s.price - s.prev_close;
          const pct = (diff / s.prev_close) * 100;
          if (diff >= 0) gainers++; else losers++;

          const tkP = document.getElementById("tk-price-" + s.symbol);
          const tkC = document.getElementById("tk-chg-" + s.symbol);
          if (tkP) tkP.textContent = "$" + s.price.toFixed(2);
          if (tkC) {
            tkC.textContent = (diff >= 0 ? "+" : "") + diff.toFixed(2);
            tkC.className = diff >= 0 ? "up" : "down";
          }

          const tbP = document.getElementById("tbl-price-" + s.symbol);
          const tbC = document.getElementById("tbl-chg-" + s.symbol);
          const tbQ = document.getElementById("tbl-qty-" + s.symbol);
          if (tbP) tbP.innerHTML = "<b>$" + s.price.toFixed(2) + "</b>";
          if (tbC) {
            tbC.textContent = `${diff >= 0 ? "+" : ""}${diff.toFixed(2)} (${pct.toFixed(2)}%)`;
            tbC.className = diff >= 0 ? "up" : "down";
          }
          if (tbQ) tbQ.textContent = s.available_qty;

          if (PORTFOLIO_MAP[s.symbol]) {
            const pos = PORTFOLIO_MAP[s.symbol];
            const val = pos.qty * s.price;
            const pnl = val - pos.cost;
            holdingsVal += val;
            totalCost += pos.cost;
            const pfP = document.getElementById("pf-price-" + s.symbol);
            const pfL = document.getElementById("pf-pnl-" + s.symbol);
            if (pfP) pfP.textContent = "$" + s.price.toFixed(2);
            if (pfL) {
              pfL.textContent = `${pnl >= 0 ? "+" : ""}$${pnl.toFixed(2)}`;
              pfL.className = pnl >= 0 ? "up" : "down";
            }
          }
        });

        document.getElementById("kpiBreadth").innerHTML = `<span class="up">▲ ${gainers} Gainers</span> / <span class="down">▼ ${losers} Losers</span>`;
        if (Object.keys(PORTFOLIO_MAP).length > 0) {
          const net = USER_CASH + holdingsVal;
          const totalPnl = holdingsVal - totalCost;
          document.getElementById("kpiHoldings").textContent = "$" + holdingsVal.toFixed(2);
          document.getElementById("kpiNetWorth").textContent = "$" + net.toFixed(2);
          const pnlEl = document.getElementById("kpiPnl");
          pnlEl.textContent = `${totalPnl >= 0 ? "+" : ""}$${totalPnl.toFixed(2)}`;
          pnlEl.className = "kpi-val " + (totalPnl >= 0 ? "up" : "down");
        }
        updateOrderEstimate();
        drawChart();
      } catch (e) {
        document.getElementById("syncStatus").textContent = "🟠 Reconnecting live feed...";
      }
    }

    // Drag-and-Drop Dashboard Widget Reordering
    const grid = document.getElementById("dashboardGrid");
    let draggedEl = null;

    function saveLayout() {
      const order = Array.from(grid.children).map(el => el.dataset.widgetId);
      localStorage.setItem("stocker_widget_order", JSON.stringify(order));
    }

    function restoreLayout() {
      try {
        const saved = JSON.parse(localStorage.getItem("stocker_widget_order") || "[]");
        saved.forEach(id => {
          const el = grid.querySelector(`[data-widget-id="${id}"]`);
          if (el) grid.appendChild(el);
        });
      } catch (e) {}
    }

    function resetLayout() {
      localStorage.removeItem("stocker_widget_order");
      location.reload();
    }

    grid.querySelectorAll(".widget").forEach(widget => {
      widget.addEventListener("dragstart", () => {
        draggedEl = widget;
        widget.classList.add("dragging");
      });
      widget.addEventListener("dragend", () => {
        widget.classList.remove("dragging");
        grid.querySelectorAll(".widget").forEach(w => w.classList.remove("drag-over"));
        draggedEl = null;
        saveLayout();
      });
      widget.addEventListener("dragover", e => {
        e.preventDefault();
        if (draggedEl && draggedEl !== widget) widget.classList.add("drag-over");
      });
      widget.addEventListener("dragleave", () => widget.classList.remove("drag-over"));
      widget.addEventListener("drop", e => {
        e.preventDefault();
        widget.classList.remove("drag-over");
        if (draggedEl && draggedEl !== widget) {
          const all = Array.from(grid.children);
          const dragIdx = all.indexOf(draggedEl);
          const dropIdx = all.indexOf(widget);
          if (dragIdx < dropIdx) {
            grid.insertBefore(draggedEl, widget.nextSibling);
          } else {
            grid.insertBefore(draggedEl, widget);
          }
          saveLayout();
        }
      });
    });

    restoreLayout();
    selectChartStock("AAPL");
    pollLiveQuotes();
    setInterval(pollLiveQuotes, 3000);
  </script>
</body>
</html>"""


# ---------- routes ----------
@app.route("/")
def index():
    return redirect(url_for("stocks" if g.user else "login"))


@app.route("/register", methods=["GET", "POST"])
@limiter.limit("10/minute", methods=["POST"])
def register():
    if g.user:
        return redirect(url_for("stocks"))
    if request.method == "POST":
        name = request.form.get("name", "").strip()[:60]
        mobile = request.form.get("mobile", "").strip()[:20]
        email = request.form.get("email", "").strip().lower()
        gender = request.form.get("gender", "").strip()[:24]
        city = request.form.get("city", "").strip()[:50]
        pw = request.form.get("password", "")

        if not name or not EMAIL_RE.match(email) or not PHONE_RE.match(mobile) or not gender or len(pw) < 10:
            flash("Please provide a valid Name, Mobile Number, Gmail/Email, Gender, and a 10+ character Password.")
            return redirect(url_for("register"))

        try:
            users_t.put_item(
                Item={
                    "email": email,
                    "name": name,
                    "mobile": mobile,
                    "gender": gender,
                    "city": city,
                    "role": "trader",
                    "password_hash": generate_password_hash(pw),
                    "balance": STARTING_BALANCE,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                },
                ConditionExpression="attribute_not_exists(email)",
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash("An account with this email already exists. Please log in instead.")
                return redirect(url_for("login"))
            raise

        subscribe_user(email)
        notify(email, "Welcome to Stocker Pro", f"Hi {name}, your account is ready.")
        session.clear()
        session.permanent = True
        session["email"] = email
        push_alert("success", "Welcome to Stocker Pro", f"Account created for {name} ({gender}, {mobile}) with $100,000.00 starting capital.")
        return redirect(url_for("stocks"))

    return render_template_string(AUTH_HTML, mode="Register")


@app.route("/login", methods=["GET", "POST"])
@limiter.limit("10/minute", methods=["POST"])
def login():
    if g.user:
        return redirect(url_for("stocks"))
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        user = users_t.get_item(Key={"email": email}).get("Item")
        if user and check_password_hash(user["password_hash"], request.form.get("password", "")):
            session.clear()
            session.permanent = True
            session["email"] = email
            push_alert("success", "Session Active", f"Welcome back, {user.get('name', email)}!")
            return redirect(url_for("stocks"))
        flash("Invalid Gmail/Email or Password. If you are new, click 'Create Account' above.")
    return render_template_string(AUTH_HTML, mode="Login")


@app.post("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


@app.route("/api/quotes")
@login_required
def api_quotes():
    """Simulates real-time market ticks and persists updated quotes in DynamoDB."""
    items = get_all_stocks()
    out = []
    for s in items:
        if s.get("status") == "ACTIVE":
            pct_move = Decimal(str(round(random.uniform(-0.006, 0.0065), 5)))
            new_price = max(Decimal("1.00"), (s["price"] * (Decimal("1") + pct_move)).quantize(Decimal("0.01")))
            if new_price != s["price"]:
                stocks_t.update_item(
                    Key={"symbol": s["symbol"]},
                    UpdateExpression="SET price = :p",
                    ExpressionAttributeValues={":p": new_price},
                )
                s["price"] = new_price
        prev = s.get("prev_close", s["price"])
        out.append({
            "symbol": s["symbol"],
            "company_name": s["company_name"],
            "sector": s.get("sector", "Equity"),
            "price": float(s["price"]),
            "prev_close": float(prev),
            "available_qty": int(s["available_qty"]),
        })
    return jsonify({"stocks": out})


@app.route("/stocks")
@login_required
def stocks():
    all_stocks = get_all_stocks()
    stock_map = {s["symbol"]: s for s in all_stocks}

    raw_pf = [r for r in portfolio_t.query(KeyConditionExpression=Key("user_id").eq(g.user["email"]))["Items"] if r["quantity"] > 0]
    holdings_value = Decimal("0.00")
    total_cost = Decimal("0.00")
    for r in raw_pf:
        live_p = stock_map.get(r["symbol"], {}).get("price", Decimal("0.00"))
        r["avg"] = (r["total_cost"] / r["quantity"]).quantize(Decimal("0.01"))
        r["live_price"] = live_p
        r["pnl"] = (live_p * r["quantity"]) - r["total_cost"]
        holdings_value += live_p * r["quantity"]
        total_cost += r["total_cost"]

    unrealized_pnl = holdings_value - total_cost
    txns = txns_t.query(KeyConditionExpression=Key("user_id").eq(g.user["email"]), ScanIndexForward=False, Limit=25)["Items"]
    alerts = session.pop("alerts", [])

    return render_template_string(
        DASHBOARD_HTML,
        user=g.user,
        stocks=all_stocks,
        portfolio=raw_pf,
        transactions=txns,
        holdings_value=holdings_value,
        unrealized_pnl=unrealized_pnl,
        alerts=alerts,
    )


@app.post("/buy")
@login_required
def buy():
    try:
        symbol, qty = parse_symbol(), parse_qty()
    except ValueError as e:
        push_alert("error", "Buy Order Rejected", str(e))
        return redirect(url_for("stocks"))

    stock = stocks_t.get_item(Key={"symbol": symbol}).get("Item")
    if not stock or stock.get("status") != "ACTIVE":
        push_alert("error", "Stock Unavailable", f"{symbol} is currently halted or unavailable for trading.")
        return redirect(url_for("stocks"))

    price, q = stock["price"], Decimal(qty)
    total = price * q
    email = g.user["email"]
    now = datetime.now(timezone.utc).isoformat()

    if g.user["balance"] < total:
        push_alert("error", "Insufficient Funds", f"Buying {qty} {symbol} costs ${total:.2f}, exceeding your balance of ${g.user['balance']:.2f}.")
        return redirect(url_for("stocks"))

    if stock["available_qty"] < qty:
        push_alert("error", "Insufficient Market Liquidity", f"Only {stock['available_qty']} shares of {symbol} are available to buy.")
        return redirect(url_for("stocks"))

    try:
        ddb_client.transact_write_items(TransactItems=[
            {"Update": {
                "TableName": "Stocks", "Key": {"symbol": {"S": symbol}},
                "UpdateExpression": "SET available_qty = available_qty - :q",
                "ConditionExpression": "available_qty >= :q AND price = :p AND #s = :act",
                "ExpressionAttributeNames": {"#s": "status"},
                "ExpressionAttributeValues": {":q": {"N": str(q)}, ":p": {"N": str(price)}, ":act": {"S": "ACTIVE"}}}},
            {"Update": {
                "TableName": "Users", "Key": {"email": {"S": email}},
                "UpdateExpression": "SET balance = balance - :t",
                "ConditionExpression": "balance >= :t",
                "ExpressionAttributeValues": {":t": {"N": str(total)}}}},
            {"Update": {
                "TableName": "Portfolio", "Key": {"user_id": {"S": email}, "symbol": {"S": symbol}},
                "UpdateExpression": "ADD quantity :q, total_cost :t",
                "ExpressionAttributeValues": {":q": {"N": str(q)}, ":t": {"N": str(total)}}}},
            {"Put": {
                "TableName": "Transactions",
                "Item": {"user_id": {"S": email}, "sk": {"S": f"{now}#{uuid.uuid4()}"},
                         "symbol": {"S": symbol}, "type": {"S": "BUY"}, "quantity": {"N": str(q)},
                         "price": {"N": str(price)}, "total": {"N": str(total)}}}},
        ])
    except ClientError as e:
        if e.response["Error"]["Code"] == "TransactionCanceledException":
            push_alert("error", "Price Moved / Transaction Conflict", f"Live price for {symbol} changed during execution. Please retry your order.")
            return redirect(url_for("stocks"))
        raise

    notify(email, f"Bought {qty} {symbol}", f"Bought {qty} x {symbol} @ {price} (total {total}).")
    push_alert("success", "Buy Order Executed", f"Purchased {qty} shares of {symbol} at ${price:.2f} (Total: ${total:.2f}).")
    return redirect(url_for("stocks"))


@app.post("/sell")
@login_required
def sell():
    try:
        symbol, qty = parse_symbol(), parse_qty()
    except ValueError as e:
        push_alert("error", "Sell Order Rejected", str(e))
        return redirect(url_for("stocks"))

    email = g.user["email"]
    pos = portfolio_t.get_item(Key={"user_id": email, "symbol": symbol}).get("Item")
    stock = stocks_t.get_item(Key={"symbol": symbol}).get("Item")

    if not pos or pos["quantity"] < qty:
        owned = int(pos["quantity"]) if pos else 0
        push_alert("error", "Insufficient Holdings", f"You attempted to sell {qty} {symbol}, but you only own {owned} shares.")
        return redirect(url_for("stocks"))

    if not stock or stock.get("status") != "ACTIVE":
        push_alert("error", "Market Halted", f"{symbol} cannot be sold while halted.")
        return redirect(url_for("stocks"))

    q = Decimal(qty)
    proceeds = stock["price"] * q
    if q == pos["quantity"]:
        cost_removed = pos["total_cost"]
    else:
        proportional = (pos["total_cost"] * q / pos["quantity"]).quantize(Decimal("0.01"))
        cost_removed = min(pos["total_cost"], proportional)
    now = datetime.now(timezone.utc).isoformat()

    try:
        ddb_client.transact_write_items(TransactItems=[
            {"Update": {
                "TableName": "Portfolio", "Key": {"user_id": {"S": email}, "symbol": {"S": symbol}},
                "UpdateExpression": "SET quantity = quantity - :q, total_cost = total_cost - :c",
                "ConditionExpression": "quantity = :seen",
                "ExpressionAttributeValues": {":q": {"N": str(q)}, ":c": {"N": str(cost_removed)},
                                              ":seen": {"N": str(pos["quantity"])}}}},
            {"Update": {"TableName": "Stocks", "Key": {"symbol": {"S": symbol}},
                        "UpdateExpression": "SET available_qty = available_qty + :q",
                        "ExpressionAttributeValues": {":q": {"N": str(q)}}}},
            {"Update": {"TableName": "Users", "Key": {"email": {"S": email}},
                        "UpdateExpression": "SET balance = balance + :t",
                        "ExpressionAttributeValues": {":t": {"N": str(proceeds)}}}},
            {"Put": {"TableName": "Transactions",
                     "Item": {"user_id": {"S": email}, "sk": {"S": f"{now}#{uuid.uuid4()}"},
                              "symbol": {"S": symbol}, "type": {"S": "SELL"}, "quantity": {"N": str(q)},
                              "price": {"N": str(stock["price"])}, "total": {"N": str(proceeds)}}}},
        ])
    except ClientError as e:
        if e.response["Error"]["Code"] == "TransactionCanceledException":
            push_alert("error", "Sell Order Conflict", f"Concurrent update detected on {symbol}. Please retry.")
            return redirect(url_for("stocks"))
        raise

    notify(email, f"Sold {qty} {symbol}", f"Sold {qty} x {symbol} @ {stock['price']} (total {proceeds}).")
    push_alert("success", "Sell Order Executed", f"Sold {qty} shares of {symbol} at ${stock['price']:.2f} (Proceeds: +${proceeds:.2f}).")
    return redirect(url_for("stocks"))


@app.route("/portfolio")
@login_required
def portfolio():
    return redirect(url_for("stocks"))


@app.route("/history")
@login_required
def history():
    return redirect(url_for("stocks"))


@app.route("/admin/stocks", methods=["GET", "POST"])
@admin_required
def admin_stocks():
    if request.method == "POST":
        try:
            price = dec(request.form.get("price"))
            item = {
                "symbol": parse_symbol(),
                "company_name": request.form.get("company_name", "").strip()[:80],
                "sector": request.form.get("sector", "Technology").strip()[:40],
                "price": price,
                "prev_close": price,
                "available_qty": int(request.form.get("available_qty", "0")),
                "status": "ACTIVE" if request.form.get("status") != "HALTED" else "HALTED",
            }
            if not item["company_name"] or item["available_qty"] < 0:
                raise ValueError("Company name and non-negative quantity required")
        except ValueError as e:
            flash(str(e), "error")
            return redirect(url_for("admin_stocks"))
        stocks_t.put_item(Item=item)
        push_alert("success", "Stock Updated", f"Admin saved {item['symbol']}.")
        return redirect(url_for("stocks"))

    return render_template_string("""<!doctype html><body style="background:#090d16;color:#fff;font-family:sans-serif;padding:30px;">
      <h2>Admin: Add / Update Stock</h2>
      <form method="post">
        <input type="hidden" name="csrf_token" value="{{ csrf_token() }}">
        <p>Symbol: <input name="symbol" required></p>
        <p>Company: <input name="company_name" required></p>
        <p>Sector: <input name="sector" value="Technology" required></p>
        <p>Price: <input name="price" type="number" step="0.01" min="0.01" required></p>
        <p>Quantity: <input name="available_qty" type="number" min="0" required></p>
        <p>Status: <select name="status"><option value="ACTIVE">ACTIVE</option><option value="HALTED">HALTED</option></select></p>
        <button type="submit">Save Stock</button> <a href="/stocks" style="color:#60a5fa;margin-left:12px;">Back to Dashboard</a>
      </form>
    </body>""")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, debug=True, use_reloader=False)