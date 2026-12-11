import json
import logging
import os
import threading
import time
import uuid
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, redirect, render_template_string, request, session, url_for

try:
    from pymongo import MongoClient
except ImportError:
    MongoClient = None

try:
    import certifi
except ImportError:
    certifi = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("hosty_pinger")

app = Flask(__name__)
app.secret_key = os.getenv("SECRET_KEY") or os.urandom(24).hex()

PING_INTERVAL_SECONDS = max(60, int(os.getenv("PING_INTERVAL_SECONDS", "600")))
RESTART_COOLDOWN_SECONDS = max(300, int(os.getenv("RESTART_COOLDOWN_SECONDS", "900")))
ADMIN_PASS = (os.getenv("ADMIN_PASS") or "").strip()
MONGO_URI = (os.getenv("MONGO_URI") or "").strip()
DATA_FILE = os.getenv("DATA_FILE", "targets.json")

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "no-cache",
}

_lock = threading.Lock()
_scheduler_started = False
_targets = {}
_last_cycle_at = None
_mongo_col = None
_mongo_error = ""


def init_storage():
    global _mongo_col, _mongo_error
    if MONGO_URI and MongoClient is not None:
        try:
            kwargs = {"serverSelectionTimeoutMS": 8000}
            if certifi is not None and ("mongodb+srv://" in MONGO_URI or "tls=true" in MONGO_URI.lower() or "ssl=true" in MONGO_URI.lower()):
                kwargs["tlsCAFile"] = certifi.where()
            client = MongoClient(MONGO_URI, **kwargs)
            client.admin.command("ping")
            try:
                db = client.get_default_database()
            except Exception:
                db = client["hosty_pinger"]
            if db is None:
                db = client["hosty_pinger"]
            _mongo_col = db["pinger_targets"]
            for doc in _mongo_col.find({}):
                tid = doc.get("id")
                if tid:
                    doc.pop("_id", None)
                    _targets[tid] = doc
            _mongo_error = ""
            logger.info("Loaded %d target(s) from MongoDB (db=%s).", len(_targets), db.name)
        except Exception as exc:
            _mongo_error = str(exc)[:120]
            logger.warning("MongoDB unavailable, falling back to local JSON: %s", exc)
            _mongo_col = None

    if _mongo_col is None and os.path.exists(DATA_FILE):
        try:
            with open(DATA_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, list):
                for item in saved:
                    tid = item.get("id") or uuid.uuid4().hex[:10]
                    item["id"] = tid
                    _targets[tid] = item
            logger.info("Loaded %d target(s) from %s.", len(_targets), DATA_FILE)
        except Exception as exc:
            logger.warning("Could not load %s: %s", DATA_FILE, exc)

    env_json = (os.getenv("TARGETS_JSON") or "").strip()
    if env_json:
        try:
            env_items = json.loads(env_json)
            if isinstance(env_items, list):
                existing_urls = {t.get("url", "").rstrip("/") for t in _targets.values()}
                for item in env_items:
                    url = (item.get("url") or "").strip().rstrip("/")
                    if not url or url in existing_urls:
                        continue
                    tid = item.get("id") or uuid.uuid4().hex[:10]
                    record = _build_target(
                        tid=tid,
                        name=item.get("name") or url,
                        url=url,
                        space_id=item.get("space_id") or "",
                        hf_token=item.get("hf_token") or "",
                        ping_path=item.get("ping_path") or "/ping",
                    )
                    _targets[tid] = record
                    existing_urls.add(url)
                save_all_targets()
                logger.info("Synced targets from TARGETS_JSON env var.")
        except Exception as exc:
            logger.warning("Invalid TARGETS_JSON env var: %s", exc)


def _build_target(tid, name, url, space_id="", hf_token="", ping_path="/ping"):
    clean_url = url.strip().rstrip("/")
    clean_path = (ping_path or "").strip()
    if clean_path and not clean_path.startswith("/"):
        clean_path = "/" + clean_path
    return {
        "id": tid,
        "name": (name or clean_url).strip(),
        "url": clean_url,
        "space_id": (space_id or "").strip(),
        "hf_token": (hf_token or "").strip(),
        "ping_path": clean_path,
        "status": "pending",
        "http_code": None,
        "latency_ms": None,
        "last_checked": None,
        "last_restart": None,
        "last_restart_ts": 0,
        "restart_count": 0,
        "note": "بانتظار أول فحص",
    }


def save_target(target):
    if _mongo_col is not None:
        try:
            _mongo_col.update_one({"id": target["id"]}, {"$set": target}, upsert=True)
            return
        except Exception as exc:
            logger.warning("MongoDB save failed: %s", exc)
    save_all_targets()


def delete_target_storage(tid):
    if _mongo_col is not None:
        try:
            _mongo_col.delete_one({"id": tid})
            return
        except Exception as exc:
            logger.warning("MongoDB delete failed: %s", exc)
    save_all_targets()


def save_all_targets():
    if _mongo_col is not None:
        for t in list(_targets.values()):
            try:
                _mongo_col.update_one({"id": t["id"]}, {"$set": t}, upsert=True)
            except Exception as exc:
                logger.warning("MongoDB bulk save error: %s", exc)
        return
    try:
        with open(DATA_FILE, "w", encoding="utf-8") as f:
            json.dump(list(_targets.values()), f, ensure_ascii=False, indent=2)
    except Exception as exc:
        logger.warning("Could not write %s: %s", DATA_FILE, exc)


def trigger_hf_restart(target):
    space_id = (target.get("space_id") or "").strip()
    hf_token = (target.get("hf_token") or "").strip()
    if not space_id or not hf_token:
        return False, "لا يوجد Space ID أو HF Token لعمل Restart"

    now_ts = time.time()
    last_ts = float(target.get("last_restart_ts") or 0)
    if now_ts - last_ts < RESTART_COOLDOWN_SECONDS:
        remaining = int(RESTART_COOLDOWN_SECONDS - (now_ts - last_ts))
        return False, f"انتظار التهدئة ({remaining} ثانية قبل إعادة المحاولة)"

    api_url = f"https://huggingface.co/api/spaces/{space_id}/restart"
    try:
        resp = requests.post(
            api_url,
            headers={"Authorization": f"Bearer {hf_token}"},
            timeout=20,
        )
        target["last_restart_ts"] = now_ts
        target["last_restart"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if resp.status_code in (200, 201, 202):
            target["restart_count"] = int(target.get("restart_count") or 0) + 1
            logger.info("Triggered HF restart for %s (HTTP %d)", space_id, resp.status_code)
            return True, f"تم إرسال طلب Restart بنجاح (HTTP {resp.status_code})"
        msg = f"فشل طلب Restart (HTTP {resp.status_code}): {resp.text[:120]}"
        logger.warning("HF restart failed for %s: %s", space_id, msg)
        return False, msg
    except Exception as exc:
        logger.warning("HF restart exception for %s: %s", space_id, exc)
        return False, f"خطأ أثناء إرسال Restart: {exc}"


def check_single_target(target):
    base_url = target["url"].rstrip("/")
    ping_path = target.get("ping_path") or ""
    primary_url = base_url + ping_path if ping_path else base_url
    is_hf = ".hf.space" in base_url.lower()

    needs_restart = False
    http_code = None
    latency_ms = None
    note = "شغال"
    status = "online"

    start = time.perf_counter()
    try:
        resp = requests.get(primary_url, headers=BROWSER_HEADERS, timeout=20, allow_redirects=True)
        latency_ms = int((time.perf_counter() - start) * 1000)
        http_code = resp.status_code
        body_lower = (resp.text[:1500] or "").lower()

        # For HF Spaces, also visit root `/` so HF resets the 48h inactivity timer
        if is_hf and primary_url != base_url:
            try:
                root_resp = requests.get(base_url + "/", headers=BROWSER_HEADERS, timeout=15, allow_redirects=True)
                root_lower = (root_resp.text[:1500] or "").lower()
                if root_resp.status_code >= 500 or "this space is sleeping" in root_lower:
                    needs_restart = True
            except Exception:
                pass

        if http_code >= 500 or http_code == 404:
            status = "down"
            needs_restart = True
            note = f"رد غير سليم (HTTP {http_code})"
        elif any(k in body_lower for k in ("this space is sleeping", "space is paused", "runtime error", "building")):
            status = "sleeping"
            needs_restart = True
            note = "السبيس نايمة أو متوقفة"
        elif 200 <= http_code < 400:
            status = "online"
            note = "متصل ونشط"
        else:
            status = "warning"
            note = f"كود استجابة HTTP {http_code}"
    except Exception as exc:
        latency_ms = int((time.perf_counter() - start) * 1000)
        status = "down"
        needs_restart = True
        note = f"فشل الاتصال: {str(exc)[:100]}"

    if needs_restart and target.get("space_id") and target.get("hf_token"):
        ok, restart_msg = trigger_hf_restart(target)
        note = f"{note} | {restart_msg}"
        if ok:
            status = "restarting"

    target["status"] = status
    target["http_code"] = http_code
    target["latency_ms"] = latency_ms
    target["last_checked"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    target["note"] = note
    save_target(target)
    logger.info("[%s] %s -> %s (HTTP %s, %sms)", target["name"], primary_url, status, http_code, latency_ms)


def run_ping_cycle():
    global _last_cycle_at
    with _lock:
        items = list(_targets.values())
    for item in items:
        check_single_target(item)
    _last_cycle_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _scheduler_loop():
    time.sleep(3)
    while True:
        try:
            run_ping_cycle()
        except Exception as exc:
            logger.exception("Ping cycle error: %s", exc)
        time.sleep(PING_INTERVAL_SECONDS)


def start_scheduler_once():
    global _scheduler_started
    with _lock:
        if _scheduler_started:
            return
        init_storage()
        t = threading.Thread(target=_scheduler_loop, daemon=True, name="keepalive-loop")
        t.start()
        _scheduler_started = True
        logger.info("Keep-alive scheduler started (every %ds).", PING_INTERVAL_SECONDS)


def is_authorized():
    if not ADMIN_PASS:
        return True
    return session.get("authed") is True


def mask_token(token):
    if not token:
        return "—"
    if len(token) <= 8:
        return "****"
    return f"{token[:5]}...{token[-3:]}"


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Hosty Keep-Alive Pinger</title>
  <style>
    :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#238636; --blue:#1f6feb; --danger:#da3633; --warn:#d29922; }
    * { box-sizing:border-box; font-family: system-ui, -apple-system, sans-serif; }
    body { margin:0; background:var(--bg); color:var(--text); padding:24px; }
    .wrap { max-width:960px; margin:0 auto; }
    .header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:20px; }
    h1 { margin:0; font-size:1.5rem; }
    .sub { color:var(--muted); font-size:0.9rem; margin-top:4px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:18px; margin-bottom:18px; }
    .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(210px, 1fr)); gap:12px; }
    label { display:block; font-size:0.85rem; color:var(--muted); margin-bottom:6px; }
    input { width:100%; padding:10px 12px; border-radius:8px; border:1px solid var(--border); background:#0d1117; color:var(--text); font-size:0.92rem; }
    button, .btn { padding:10px 16px; border:none; border-radius:8px; cursor:pointer; font-weight:600; color:#fff; background:var(--accent); text-decoration:none; display:inline-block; font-size:0.9rem; }
    .btn-blue { background:var(--blue); }
    .btn-danger { background:var(--danger); padding:6px 10px; font-size:0.8rem; }
    .btn-sm { padding:6px 10px; font-size:0.8rem; }
    table { width:100%; border-collapse:collapse; font-size:0.9rem; }
    th, td { text-align:right; padding:10px 8px; border-bottom:1px solid var(--border); vertical-align:middle; }
    th { color:var(--muted); font-weight:600; }
    .badge { padding:4px 10px; border-radius:999px; font-size:0.78rem; font-weight:700; display:inline-block; }
    .online { background:rgba(35,134,54,.2); color:#3fb950; }
    .down, .sleeping { background:rgba(218,54,51,.2); color:#f85149; }
    .restarting, .warning, .pending { background:rgba(210,153,34,.2); color:#e3b341; }
    .mono { font-family: ui-monospace, SFMono-Regular, monospace; font-size:0.82rem; direction:ltr; display:inline-block; }
    .actions { display:flex; gap:6px; flex-wrap:wrap; }
    .bar { display:flex; gap:10px; flex-wrap:wrap; align-items:center; }
    .note { color:var(--muted); font-size:0.82rem; margin-top:4px; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="header">
      <div>
        <h1>⚡ Hosty Smart Keep-Alive Pinger</h1>
        <div class="sub">فحص تلقائي كل {{ interval_min }} دقائق • آخر دورة: {{ last_cycle or 'قيد التشغيل...' }} • التخزين: {{ storage_mode }}</div>
      </div>
      <div class="bar">
        <form method="post" action="/ping-all" style="margin:0;">
          <button type="submit" class="btn-blue">🔄 فحص الكل الآن</button>
        </form>
        {% if admin_enabled %}
          <a href="/logout" class="btn btn-danger" style="padding:10px 14px;">خروج</a>
        {% endif %}
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top:0;">إضافة Space أو سيرفر جديد</h3>
      <form method="post" action="/add">
        <div class="grid">
          <div>
            <label>الاسم (اختياري)</label>
            <input name="name" placeholder="مثال: HF Node 1" />
          </div>
          <div>
            <label>الرابط المباشر (URL) *</label>
            <input name="url" required placeholder="https://webb1-my-ai.hf.space" dir="ltr" />
          </div>
          <div>
            <label>مسار الفحص (اختياري)</label>
            <input name="ping_path" value="/ping" placeholder="/ping أو اتركه فاضي" dir="ltr" />
          </div>
          <div>
            <label>Space ID للـ Auto-Restart (اختياري)</label>
            <input name="space_id" placeholder="مثال: webb1/my-ai" dir="ltr" />
          </div>
          <div>
            <label>HF Token للـ Auto-Restart (اختياري)</label>
            <input name="hf_token" type="password" placeholder="hf_xxxxxxxxx (Write Token)" dir="ltr" />
          </div>
        </div>
        <div style="margin-top:14px;">
          <button type="submit">➕ إضافة وتشغيل الفحص</button>
        </div>
      </form>
    </div>

    <div class="card" style="overflow-x:auto;">
      <h3 style="margin-top:0;">السيرفرات المراقبة ({{ targets|length }})</h3>
      {% if targets %}
      <table>
        <thead>
          <tr>
            <th>الاسم والرابط</th>
            <th>الحالة</th>
            <th>الاستجابة</th>
            <th>HF Restart</th>
            <th>إجراءات</th>
          </tr>
        </thead>
        <tbody>
          {% for t in targets %}
          <tr>
            <td>
              <strong>{{ t.name }}</strong><br/>
              <span class="mono">{{ t.url }}{{ t.ping_path }}</span>
              <div class="note">{{ t.note }}</div>
            </td>
            <td>
              <span class="badge {{ t.status }}">{{ t.status }}</span>
              <div class="note">{{ t.last_checked or '—' }}</div>
            </td>
            <td>
              <span class="mono">HTTP {{ t.http_code or '—' }}</span><br/>
              <span class="note">{{ t.latency_ms ~ ' ms' if t.latency_ms is not none else '—' }}</span>
            </td>
            <td>
              {% if t.space_id %}
                <span class="mono">{{ t.space_id }}</span><br/>
                <span class="note">Token: {{ mask_token(t.hf_token) }} • Restarts: {{ t.restart_count }}</span>
              {% else %}
                <span class="note">غير مفعّل</span>
              {% endif %}
            </td>
            <td>
              <div class="actions">
                <form method="post" action="/ping-one/{{ t.id }}" style="margin:0;">
                  <button class="btn-blue btn-sm" type="submit">فحص</button>
                </form>
                {% if t.space_id and t.hf_token %}
                <form method="post" action="/restart/{{ t.id }}" style="margin:0;">
                  <button class="btn-sm" style="background:var(--warn);color:#000;" type="submit">Restart</button>
                </form>
                {% endif %}
                <form method="post" action="/delete/{{ t.id }}" style="margin:0;" onsubmit="return confirm('حذف هذا السيرفر؟');">
                  <button class="btn-danger" type="submit">حذف</button>
                </form>
              </div>
            </td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
      {% else %}
        <p class="sub">مفيش روابط مضافة لسه. أضف أول Space من الفورم فوق.</p>
      {% endif %}
    </div>
  </div>
</body>
</html>"""

LOGIN_TEMPLATE = """<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>تسجيل الدخول — Hosty Pinger</title>
  <style>
    body { margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center; background:#0d1117; color:#e6edf3; font-family:system-ui,sans-serif; }
    .box { background:#161b22; border:1px solid #30363d; border-radius:12px; padding:24px; width:340px; }
    input { width:100%; padding:10px; margin:12px 0; border-radius:8px; border:1px solid #30363d; background:#0d1117; color:#fff; box-sizing:border-box; }
    button { width:100%; padding:10px; border:none; border-radius:8px; background:#238636; color:#fff; font-weight:700; cursor:pointer; }
    .err { color:#f85149; font-size:0.85rem; }
  </style>
</head>
<body>
  <form class="box" method="post">
    <h2 style="margin-top:0;">🔐 دخول لوحة الـ Pinger</h2>
    {% if error %}<p class="err">{{ error }}</p>{% endif %}
    <input type="password" name="password" placeholder="كلمة السر (ADMIN_PASS)" required autofocus />
    <button type="submit">دخول</button>
  </form>
</body>
</html>"""


@app.route("/login", methods=["GET", "POST"])
def login():
    if not ADMIN_PASS:
        return redirect(url_for("index"))
    error = None
    if request.method == "POST":
        if request.form.get("password") == ADMIN_PASS:
            session["authed"] = True
            return redirect(url_for("index"))
        error = "كلمة السر غير صحيحة"
    return render_template_string(LOGIN_TEMPLATE, error=error)


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))


@app.route("/ping")
@app.route("/health")
def health():
    with _lock:
        total = len(_targets)
        online = sum(1 for t in _targets.values() if t.get("status") == "online")
    return jsonify({
        "status": "ok",
        "targets": total,
        "online": online,
        "last_cycle": _last_cycle_at,
    })


@app.route("/")
def index():
    if not is_authorized():
        return redirect(url_for("login"))
    with _lock:
        targets = list(_targets.values())
    storage_mode = "MongoDB (دائم)" if _mongo_col is not None else (f"ملف محلي (خطأ Mongo: {_mongo_error})" if _mongo_error else "ملف محلي + ENV")
    return render_template_string(
        HTML_TEMPLATE,
        targets=targets,
        interval_min=round(PING_INTERVAL_SECONDS / 60, 1),
        last_cycle=_last_cycle_at,
        storage_mode=storage_mode,
        admin_enabled=bool(ADMIN_PASS),
        mask_token=mask_token,
    )


@app.route("/add", methods=["POST"])
def add_target():
    if not is_authorized():
        return redirect(url_for("login"))
    url = (request.form.get("url") or "").strip().rstrip("/")
    if not url.startswith(("http://", "https://")):
        return redirect(url_for("index"))
    tid = uuid.uuid4().hex[:10]
    record = _build_target(
        tid=tid,
        name=request.form.get("name") or url,
        url=url,
        space_id=request.form.get("space_id") or "",
        hf_token=request.form.get("hf_token") or "",
        ping_path=request.form.get("ping_path") or "",
    )
    with _lock:
        _targets[tid] = record
    save_target(record)
    threading.Thread(target=check_single_target, args=(record,), daemon=True).start()
    return redirect(url_for("index"))


@app.route("/delete/<tid>", methods=["POST"])
def delete_target(tid):
    if not is_authorized():
        return redirect(url_for("login"))
    with _lock:
        _targets.pop(tid, None)
    delete_target_storage(tid)
    return redirect(url_for("index"))


@app.route("/ping-one/<tid>", methods=["POST"])
def ping_one(tid):
    if not is_authorized():
        return redirect(url_for("login"))
    with _lock:
        target = _targets.get(tid)
    if target:
        threading.Thread(target=check_single_target, args=(target,), daemon=True).start()
    return redirect(url_for("index"))


@app.route("/restart/<tid>", methods=["POST"])
def manual_restart(tid):
    if not is_authorized():
        return redirect(url_for("login"))
    with _lock:
        target = _targets.get(tid)
    if target:
        target["last_restart_ts"] = 0
        threading.Thread(target=trigger_hf_restart, args=(target,), daemon=True).start()
    return redirect(url_for("index"))


@app.route("/ping-all", methods=["POST"])
def ping_all():
    if not is_authorized():
        return redirect(url_for("login"))
    threading.Thread(target=run_ping_cycle, daemon=True).start()
    return redirect(url_for("index"))


start_scheduler_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
