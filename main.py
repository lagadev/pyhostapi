"""
PyHost API  -  main.py
Hosting backend for the Telebot Creator "Python Bot Hosting" bot.
Runs user-uploaded bot.py files as isolated subprocesses and exposes a small
JSON API (all calls need the X-API-Key header).

Render settings
  Build command : pip install -r requirements.txt
  Start command : gunicorn main:app --workers 1 --threads 8 --timeout 120 --bind 0.0.0.0:$PORT
  Env vars      : API_KEY (required, long random string)
                  BOT_RSS_MB (optional, per-bot RAM cap, default 150)
                  MAX_BOTS   (optional, total bots on this server, default 40)
                  DATA_DIR   (optional, default ./data - use a Render Disk path for persistence)

IMPORTANT: keep --workers 1 (bot processes are tracked in memory).
"""
import ast
import hmac
import importlib.util
import json
import keyword
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import base64
import urllib.request

import psutil
from flask import Flask, jsonify, request

# ----------------------------------------------------------------- config
API_KEY = os.environ.get("API_KEY", "")
PORT = int(os.environ.get("PORT", "8000"))
BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE, "data"))
BOTS_DIR = os.path.join(DATA_DIR, "bots")
STATE_FILE = os.path.join(DATA_DIR, "state.json")
BOT_RSS_MB = int(os.environ.get("BOT_RSS_MB", "150"))
MAX_BOTS = int(os.environ.get("MAX_BOTS", "40"))
MAX_CODE_BYTES = int(os.environ.get("MAX_CODE_KB", "1024")) * 1024
KEEPALIVE = os.environ.get("KEEPALIVE", "1") == "1"
APP_START = time.time()

os.makedirs(BOTS_DIR, exist_ok=True)

app = Flask(__name__)
LOCK = threading.RLock()
PIP_SLOTS = threading.Semaphore(2)
STATE = {}   # bot_id -> dict
PROCS = {}   # bot_id -> subprocess.Popen

PIP_MAP = {
    "telebot": "pyTelegramBotAPI", "telegram": "python-telegram-bot",
    "bs4": "beautifulsoup4", "PIL": "Pillow", "yaml": "PyYAML",
    "dotenv": "python-dotenv", "cv2": "opencv-python-headless",
    "sklearn": "scikit-learn", "Crypto": "pycryptodome", "jwt": "PyJWT",
    "dateutil": "python-dateutil", "telethon": "Telethon", "tgcrypto": "TgCrypto",
    "google": "google-api-python-client", "serial": "pyserial", "magic": "python-magic",
}


# ----------------------------------------------------------------- state
def save_state():
    with LOCK:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(STATE, f)
        os.replace(tmp, STATE_FILE)


def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE) as f:
                STATE.update(json.load(f))
        except Exception:
            pass


def bdir(bid):
    return os.path.join(BOTS_DIR, re.sub(r"[^A-Za-z0-9_-]", "", str(bid)))


def valid_id(bid):
    return bool(re.fullmatch(r"[A-Za-z0-9_-]{3,40}", str(bid or "")))


def log_line(bid, text):
    try:
        with open(os.path.join(bdir(bid), "bot.log"), "a", encoding="utf-8") as f:
            f.write("[host] %s\n" % text)
    except Exception:
        pass


# ----------------------------------------------------------------- processes
def rss_mb(p):
    try:
        return psutil.Process(p.pid).memory_info().rss / 1048576
    except Exception:
        return 0


def stop_proc(bid):
    p = PROCS.pop(bid, None)
    if not p:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
    except Exception:
        pass
    try:
        p.wait(timeout=5)
    except Exception:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        except Exception:
            pass


def start_proc(bid):
    s = STATE[bid]
    d = bdir(bid)
    stop_proc(bid)
    logp = os.path.join(d, "bot.log")
    if os.path.exists(logp) and os.path.getsize(logp) > 1_000_000:
        os.replace(logp, logp + ".old")
    logf = open(logp, "ab")
    logf.write(("\n[host] ---- starting %s ----\n" % time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())).encode())
    logf.flush()
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": d,
        "LANG": "C.UTF-8",
        "TZ": "UTC",
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": os.path.join(d, "libs"),
    }
    env.update(clean_env(s.get("env")))
    p = subprocess.Popen(
        [sys.executable, "-u", "bot.py"], cwd=d, env=env,
        stdout=logf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
        start_new_session=True,
    )
    logf.close()
    try:  # cap file writes at 50 MB (Linux only)
        psutil.Process(p.pid).rlimit(psutil.RLIMIT_FSIZE, (50 * 1048576, 50 * 1048576))
    except Exception:
        pass
    PROCS[bid] = p
    s.update(started_at=time.time(), desired="running", installing=False, gave_up=False, error="")
    save_state()


def status_of(bid):
    s = STATE.get(bid)
    if not s:
        return "missing"
    if s.get("installing"):
        return "installing"
    p = PROCS.get(bid)
    if p and p.poll() is None:
        return "running" if time.time() - s.get("started_at", 0) >= 4 else "starting"
    if s.get("desired") == "running" or s.get("gave_up"):
        return "crashed"
    return "stopped"


def info_of(bid):
    s = STATE.get(bid, {})
    p = PROCS.get(bid)
    alive = bool(p and p.poll() is None)
    return {
        "status": status_of(bid),
        "owner": s.get("owner"),
        "filename": s.get("filename", "bot.py"),
        "uptime": int(time.time() - s["started_at"]) if alive and s.get("started_at") else 0,
        "mem_mb": round(rss_mb(p), 1) if alive else 0,
        "restarts": s.get("restarts", 0),
        "error": s.get("error", ""),
        "env_keys": sorted((s.get("env") or {}).keys()),
    }


def supervisor():
    while True:
        time.sleep(5)
        try:
            with LOCK:
                for bid, p in list(PROCS.items()):
                    s = STATE.get(bid)
                    if not s:
                        continue
                    if p.poll() is None:
                        if rss_mb(p) > BOT_RSS_MB:
                            log_line(bid, "memory limit exceeded (%d MB) - stopped" % BOT_RSS_MB)
                            stop_proc(bid)
                            s.update(gave_up=True, error="Memory limit exceeded")
                            save_state()
                        continue
                    code = p.returncode
                    PROCS.pop(bid, None)
                    if s.get("desired") != "running":
                        continue
                    if code == 0:
                        log_line(bid, "script finished (exit 0)")
                        s["desired"] = "stopped"
                        save_state()
                        continue
                    now = time.time()
                    crashes = [t for t in s.get("crashes", []) if now - t < 600] + [now]
                    s["crashes"] = crashes
                    if len(crashes) > 5:
                        s.update(gave_up=True, error="Crash loop (exit %s)" % code)
                        log_line(bid, "crash loop - auto-restart disabled")
                    else:
                        s["restarts"] = s.get("restarts", 0) + 1
                        log_line(bid, "crashed (exit %s) - restarting" % code)
                        start_proc(bid)
                    save_state()
        except Exception as e:  # never let the supervisor die
            print("supervisor error:", e, flush=True)


# ----------------------------------------------------------------- deploy
def detect_pkgs(code, d):
    names = set()
    for n in ast.walk(ast.parse(code)):
        if isinstance(n, ast.Import):
            names.update(a.name.split(".")[0] for a in n.names)
        elif isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
            names.add(n.module.split(".")[0])
    out = []
    for n in sorted(names):
        if n in sys.stdlib_module_names or n == "__future__":
            continue
        if os.path.exists(os.path.join(d, n + ".py")):
            continue
        if n not in PIP_MAP and importlib.util.find_spec(n) is not None:
            continue
        out.append(PIP_MAP.get(n, n))
    return out


REQ_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9._-]*(\[[A-Za-z0-9,._-]+\])?"
    r"(\s*(==|>=|<=|~=|!=|>|<)\s*[A-Za-z0-9.*+!_-]+(\s*,\s*(==|>=|<=|~=|!=|>|<)\s*[A-Za-z0-9.*+!_-]+)*)?"
    r"(\s*;.*)?$"
)


def norm(name):
    return re.split(r"[<>=!~\[; ]", name.strip(), maxsplit=1)[0].lower().replace("_", "-")


RESERVED_ENV = {"PATH", "HOME", "PYTHONPATH", "LANG", "TZ", "PYTHONUNBUFFERED",
                "API_KEY", "DATA_DIR", "PORT"}


def clean_env(d):
    """Keep only safe KEY=VALUE pairs a user may pass to their bot."""
    out = {}
    if not isinstance(d, dict):
        return out
    for k, v in d.items():
        k = str(k).strip()
        if len(out) >= 20:
            break
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,39}", k):
            continue
        if k.upper() in RESERVED_ENV or k.upper().startswith(("LD_", "PYTHON")):
            continue
        out[k] = str(v)[:1000]
    return out


def deploy_worker(bid, code, reqs):
    d = bdir(bid)
    try:
        lines = []
        lines_seen = set()
        for raw in (reqs or "").splitlines():
            l = raw.split(" #")[0].strip()
            if not l or l.startswith("#"):
                continue
            if REQ_RE.match(l) and not keyword.iskeyword(norm(l)) and norm(l) not in lines_seen:
                lines_seen.add(norm(l))
                lines.append(l)
            else:
                log_line(bid, "ignored invalid requirement line: %s" % l[:80])
        lines = lines[:60]
        have = {norm(l) for l in lines}
        extra = [p for p in detect_pkgs(code, d) if norm(p) not in have]
        pkgs = lines + extra
        if pkgs:
            log_line(bid, "installing: " + ", ".join(pkgs))
            libs = os.path.join(d, "libs")
            base = [sys.executable, "-m", "pip", "install", "--no-cache-dir",
                    "--disable-pip-version-check", "--target", libs]
            with PIP_SLOTS:
                r = subprocess.run(base + pkgs, capture_output=True, text=True, timeout=420)
                if r.returncode != 0:
                    # one bad package must not block the rest: retry one by one
                    log_line(bid, "batch install failed, retrying one by one")
                    for pk in pkgs:
                        try:
                            r1 = subprocess.run(base + [pk], capture_output=True, text=True, timeout=300)
                        except Exception as e:
                            log_line(bid, "pip error for %s: %s" % (pk, e))
                            continue
                        if r1.returncode != 0:
                            log_line(bid, "could not install %s: %s" % (
                                pk, (r1.stderr or r1.stdout).strip().splitlines()[-1][:160] if (r1.stderr or r1.stdout).strip() else "error"))
        with LOCK:
            if bid in STATE:
                start_proc(bid)
    except Exception as e:
        log_line(bid, "deploy error: %s" % e)
        with LOCK:
            if bid in STATE:
                STATE[bid].update(installing=False, gave_up=True, error=str(e)[:200])
                save_state()


# ----------------------------------------------------------------- http helpers
def body():
    return request.get_json(silent=True) or {}


def err(msg, code=400):
    return jsonify(ok=False, error=msg), code


def need_bot():
    bid = str(body().get("bot_id", ""))
    if not valid_id(bid) or bid not in STATE:
        return None
    return bid


@app.before_request
def auth():
    if request.path in ("/", "/health"):
        return None
    if not API_KEY:
        return err("API_KEY is not set on the server", 500)
    if not hmac.compare_digest(request.headers.get("X-API-Key", ""), API_KEY):
        return err("unauthorized", 401)
    return None


@app.get("/")
@app.get("/health")
def health():
    return jsonify(ok=True, service="pyhost", bots=len(STATE))


# ----------------------------------------------------------------- routes
@app.post("/api/deploy")
def api_deploy():
    b = body()
    bid = str(b.get("bot_id", ""))
    if not valid_id(bid):
        return err("invalid bot_id")
    try:
        code = base64.b64decode(b.get("code_b64", ""), validate=False)
    except Exception:
        return err("bad base64")
    if not code or len(code) > MAX_CODE_BYTES:
        return err("file empty or too large")
    try:
        text = code.decode("utf-8")
        ast.parse(text)
    except UnicodeDecodeError:
        return err("file is not UTF-8 text")
    except SyntaxError as e:
        return err("SyntaxError line %s: %s" % (e.lineno, e.msg))
    with LOCK:
        if bid not in STATE and len(STATE) >= MAX_BOTS:
            return err("server is full, try again later", 503)
        d = bdir(bid)
        os.makedirs(os.path.join(d, "libs"), exist_ok=True)
        stop_proc(bid)
        with open(os.path.join(d, "bot.py"), "w", encoding="utf-8") as f:
            f.write(text)
        old = STATE.get(bid, {})
        STATE[bid] = {
            "owner": b.get("owner"), "filename": str(b.get("filename") or "bot.py")[:60],
            "desired": "running", "installing": True, "restarts": old.get("restarts", 0),
            "created": old.get("created", int(time.time())), "crashes": [], "gave_up": False,
            "started_at": 0, "error": "",
            "env": clean_env(b["env"]) if isinstance(b.get("env"), dict) else old.get("env", {}),
        }
        save_state()
    threading.Thread(target=deploy_worker, args=(bid, text, b.get("requirements", "")), daemon=True).start()
    return jsonify(ok=True, status="installing")


def simple_action(fn):
    def wrapper():
        bid = need_bot()
        if not bid:
            return err("bot not found", 404)
        with LOCK:
            fn(bid)
            save_state()
        return jsonify(ok=True, **info_of(bid))
    wrapper.__name__ = fn.__name__
    return wrapper


@app.post("/api/start")
@simple_action
def api_start(bid):
    STATE[bid]["crashes"] = []
    start_proc(bid)


@app.post("/api/restart")
@simple_action
def api_restart(bid):
    STATE[bid]["crashes"] = []
    STATE[bid]["restarts"] = STATE[bid].get("restarts", 0) + 1
    start_proc(bid)


@app.post("/api/stop")
@simple_action
def api_stop(bid):
    STATE[bid]["desired"] = "stopped"
    stop_proc(bid)


@app.post("/api/setenv")
def api_setenv():
    bid = need_bot()
    if not bid:
        return err("bot not found", 404)
    env = clean_env(body().get("env"))
    with LOCK:
        STATE[bid]["env"] = env
        if STATE[bid].get("desired") == "running" and not STATE[bid].get("installing"):
            STATE[bid]["crashes"] = []
            start_proc(bid)
        save_state()
    return jsonify(ok=True, **info_of(bid))


@app.post("/api/delete")
def api_delete():
    bid = need_bot()
    if not bid:
        return err("bot not found", 404)
    with LOCK:
        stop_proc(bid)
        STATE.pop(bid, None)
        save_state()
    shutil.rmtree(bdir(bid), ignore_errors=True)
    return jsonify(ok=True)


@app.post("/api/status")
def api_status():
    bid = need_bot()
    if not bid:
        return err("bot not found", 404)
    return jsonify(ok=True, **info_of(bid))


@app.post("/api/list")
def api_list():
    ids = [str(i) for i in (body().get("ids") or [])][:200]
    return jsonify(ok=True, bots={i: info_of(i) for i in ids if i in STATE})


@app.post("/api/logs")
def api_logs():
    bid = need_bot()
    if not bid:
        return err("bot not found", 404)
    n = min(int(body().get("lines", 30) or 30), 200)
    path = os.path.join(bdir(bid), "bot.log")
    if not os.path.exists(path):
        return jsonify(ok=True, logs="(no logs yet)")
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        f.seek(max(0, f.tell() - 20000))
        text = f.read().decode("utf-8", "replace")
    return jsonify(ok=True, logs="\n".join(text.splitlines()[-n:]) or "(no logs yet)")


@app.post("/api/all")
def api_all():
    with LOCK:
        rows = [dict(id=i, **info_of(i)) for i in STATE]
    return jsonify(ok=True, bots=rows)


@app.post("/api/stop_owner")
def api_stop_owner():
    owner = body().get("owner")
    n = 0
    with LOCK:
        for bid, s in STATE.items():
            if str(s.get("owner")) == str(owner):
                s["desired"] = "stopped"
                stop_proc(bid)
                n += 1
        save_state()
    return jsonify(ok=True, stopped=n)


@app.post("/api/stats")
def api_stats():
    vm = psutil.virtual_memory()
    with LOCK:
        running = sum(1 for i in STATE if status_of(i) in ("running", "starting"))
        total = len(STATE)
    return jsonify(
        ok=True, bots_total=total, bots_running=running, max_bots=MAX_BOTS,
        cpu=psutil.cpu_percent(interval=0.2), mem_used_mb=int(vm.used / 1048576),
        mem_total_mb=int(vm.total / 1048576),
        disk_free_mb=int(shutil.disk_usage(DATA_DIR).free / 1048576),
        uptime=int(time.time() - APP_START),
    )


@app.post("/api/errors")
def api_errors():
    rows = []
    with LOCK:
        ids = list(STATE.keys())
    for bid in ids:
        s = STATE.get(bid, {})
        st = status_of(bid)
        if st != "crashed" and not s.get("error"):
            continue
        last = ""
        path = os.path.join(bdir(bid), "bot.log")
        if os.path.exists(path):
            with open(path, "rb") as f:
                f.seek(0, os.SEEK_END)
                f.seek(max(0, f.tell() - 6000))
                lines = [l for l in f.read().decode("utf-8", "replace").splitlines()
                         if l.strip() and not l.startswith("[host] ----")]
            for l in reversed(lines):
                if re.search(r"(Error|Exception|Traceback|error:|failed)", l):
                    last = l
                    break
            if not last and lines:
                last = lines[-1]
        rows.append({
            "id": bid, "owner": s.get("owner"), "filename": s.get("filename", "bot.py"),
            "status": st, "error": s.get("error", ""), "last": last[:200],
            "restarts": s.get("restarts", 0),
        })
    return jsonify(ok=True, bots=rows)


# ----------------------------------------------------------------- boot
def boot():
    load_state()
    with LOCK:
        for bid, s in list(STATE.items()):
            s["installing"] = False
            if s.get("desired") == "running" and os.path.exists(os.path.join(bdir(bid), "bot.py")):
                try:
                    start_proc(bid)
                except Exception as e:
                    s.update(gave_up=True, error=str(e)[:200])
            elif s.get("desired") == "running":
                STATE.pop(bid, None)  # files lost (ephemeral disk) -> bot app will redeploy
        save_state()


def keepalive():
    url = os.environ.get("RENDER_EXTERNAL_URL")
    while url:
        time.sleep(600)
        try:
            urllib.request.urlopen(url + "/health", timeout=20).read()
        except Exception:
            pass


boot()
threading.Thread(target=supervisor, daemon=True).start()
if KEEPALIVE:
    threading.Thread(target=keepalive, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
