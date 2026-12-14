#!/usr/bin/env python3
"""
NexaDM Studio — Premium Multi-GC Member Scraper & Anti-Ban Auto-DM Engine
- Zero browser alerts/popups: sleek in-app toast notifications & custom modals
- Lists all joined GCs with multi-select & Select All
- Picks 100 genuine, non-bot, non-admin active users per GC per round (deduplicated via SQLite)
- Rotates multiple custom DM templates (pre-loaded with @tosifnetworkgc promo)
- Supports delay in Seconds OR Minutes + Anti-Ban suite (typing simulation, jitter, burst breather, FloodWait/PeerFlood guard)
- Automatically moves from GC #1 -> GC #2 -> ... until all selected GCs complete
"""

import asyncio
import os
import random
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from flask import Flask, jsonify, render_template_string, request

from telethon import TelegramClient, errors
from telethon.tl.functions.channels import GetParticipantsRequest
from telethon.tl.types import (
    Channel,
    ChannelParticipantAdmin,
    ChannelParticipantCreator,
    ChannelParticipantsAdmins,
    Chat,
    User,
)

# ── Configuration ─────────────────────────────────────────────────────────────
API_ID = int(os.environ.get("TG_API_ID", "2040"))
API_HASH = os.environ.get("TG_API_HASH", "b18441a1ff607e10a989891a5462e627")
PORT = int(os.environ.get("PORT", "8080"))

DATA_DIR = Path(os.environ.get("DATA_DIR", "./data")).resolve()
DATA_DIR.mkdir(parents=True, exist_ok=True)
SESSION_PATH = str(DATA_DIR / "dm_studio_session")
DB_PATH = str(DATA_DIR / "dm_studio_v1.db")

app = Flask(__name__)

# ── Background Asyncio Loop for Telethon ──────────────────────────────────────
tg_loop = asyncio.new_event_loop()


def _run_loop(loop: asyncio.AbstractEventLoop):
    asyncio.set_event_loop(loop)
    loop.run_forever()


threading.Thread(target=_run_loop, args=(tg_loop,), daemon=True).start()


def run_coro(coro, timeout: float = 120.0):
    fut = asyncio.run_coroutine_threadsafe(coro, tg_loop)
    return fut.result(timeout=timeout)


# ── SQLite Database ───────────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS messaged_users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            source_gc TEXT,
            sent_at TEXT
        )
        """
    )
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS campaign_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            username TEXT,
            first_name TEXT,
            source_gc TEXT,
            status TEXT DEFAULT 'QUEUED',
            detail TEXT DEFAULT ''
        )
        """
    )
    conn.commit()
    conn.close()


init_db()


def db_get_messaged_ids() -> set[int]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id FROM messaged_users")
    res = {int(r[0]) for r in c.fetchall()}
    conn.close()
    return res


def db_mark_messaged(user_id: int, username: str, first_name: str, source_gc: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT OR IGNORE INTO messaged_users (user_id, username, first_name, source_gc, sent_at) VALUES (?, ?, ?, ?, ?)",
        (user_id, username, first_name, source_gc, datetime.now().strftime("%I:%M:%S %p")),
    )
    conn.commit()
    conn.close()


def db_clear_queue():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM campaign_queue")
    conn.commit()
    conn.close()


def db_add_queue_batch(source_gc: str, users: list[dict]):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    for u in users:
        c.execute(
            "INSERT INTO campaign_queue (user_id, username, first_name, source_gc, status, detail) VALUES (?, ?, ?, ?, 'QUEUED', 'Waiting')",
            (u["user_id"], u["username"], u["first_name"], source_gc),
        )
    conn.commit()
    conn.close()


def db_update_queue_item(user_id: int, status: str, detail: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "UPDATE campaign_queue SET status = ?, detail = ? WHERE user_id = ?",
        (status, detail, user_id),
    )
    conn.commit()
    conn.close()


def db_get_queue(limit: int = 150) -> list[dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "SELECT user_id, username, first_name, source_gc, status, detail FROM campaign_queue ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    rows = [
        {"user_id": r[0], "username": r[1], "first_name": r[2], "source_gc": r[3], "status": r[4], "detail": r[5]}
        for r in c.fetchall()
    ]
    conn.close()
    return rows


def db_stats() -> dict:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM messaged_users")
    ever_sent = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue WHERE status = 'SENT'")
    round_sent = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue WHERE status IN ('FAILED', 'SKIPPED')")
    round_err = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue")
    round_total = c.fetchone()[0]
    conn.close()
    return {
        "ever_sent": ever_sent,
        "round_sent": round_sent,
        "round_err": round_err,
        "round_total": round_total,
    }


# ── Telethon Client & Worker State ────────────────────────────────────────────
client: TelegramClient | None = None
auth_state: dict[str, str] = {}

worker_lock = threading.Lock()
worker_state = {
    "running": False,
    "stop_requested": False,
    "current_gc": "",
    "gc_index": 0,
    "gc_total": 0,
    "progress_current": 0,
    "progress_total": 0,
    "status_text": "Ready",
    "logs": [],
}


def push_log(msg: str, level: str = "info"):
    ts = datetime.now().strftime("%I:%M:%S %p")
    with worker_lock:
        worker_state["logs"].insert(0, {"ts": ts, "msg": msg, "level": level})
        worker_state["logs"] = worker_state["logs"][:200]


async def get_client() -> TelegramClient:
    global client
    if client is None:
        client = TelegramClient(
            SESSION_PATH,
            API_ID,
            API_HASH,
            device_model="Samsung SM-S928B",
            system_version="Android 14",
            app_version="11.4.2",
            lang_code="en",
            system_lang_code="en-IN",
        )
    if not client.is_connected():
        await client.connect()
    return client


async def list_joined_gcs_async() -> list[dict]:
    tg = await get_client()
    if not await tg.is_user_authorized():
        return []
    dialogs = await tg.get_dialogs(limit=150)
    groups = []
    for d in dialogs:
        ent = d.entity
        title = (getattr(ent, "title", None) or "").strip()
        if not title:
            continue
        is_gc = False
        if isinstance(ent, Chat):
            is_gc = True
        elif isinstance(ent, Channel) and bool(getattr(ent, "megagroup", False)):
            is_gc = True

        if is_gc:
            groups.append(
                {
                    "id": int(ent.id),
                    "title": title,
                    "username": getattr(ent, "username", None) or "",
                    "members_count": int(getattr(ent, "participants_count", 0) or 0),
                }
            )
    return groups


async def fetch_genuine_users_from_gc(tg: TelegramClient, entity, limit_users: int, already_ids: set[int], me_id: int) -> list[dict]:
    """
    Scrapes genuine active chatters from the GC:
    - Excludes bots, deleted accounts, self, and group admins/creators
    - Only picks users with valid public usernames
    - Randomly shuffles and returns up to `limit_users` (default 100)
    """
    admin_ids: set[int] = {me_id}
    if isinstance(entity, Channel):
        try:
            adm = await tg(GetParticipantsRequest(channel=entity, filter=ChannelParticipantsAdmins(), offset=0, limit=100, hash=0))
            for u in getattr(adm, "users", []):
                admin_ids.add(int(u.id))
        except Exception:
            pass

    candidates: dict[int, dict] = {}
    scan_limit = max(1500, limit_users * 20)

    async for msg in tg.iter_messages(entity, limit=scan_limit):
        sender = getattr(msg, "sender", None)
        if sender is None:
            try:
                sender = await msg.get_sender()
            except Exception:
                sender = None

        if not isinstance(sender, User):
            continue
        if getattr(sender, "bot", False) or getattr(sender, "deleted", False) or getattr(sender, "scam", False) or getattr(sender, "fake", False):
            continue

        uid = int(sender.id)
        if uid in admin_ids or uid in already_ids or uid in candidates:
            continue

        uname = (getattr(sender, "username", None) or "").strip()
        if not uname:
            continue

        fname = " ".join(x for x in [getattr(sender, "first_name", None), getattr(sender, "last_name", None)] if x).strip() or uname
        candidates[uid] = {
            "user_id": uid,
            "username": uname,
            "first_name": fname,
            "entity": sender,
        }

        if len(candidates) >= limit_users * 2:
            break

    pool = list(candidates.values())
    random.shuffle(pool)
    return pool[:limit_users]


async def dm_campaign_worker(
    group_ids: list[int],
    messages: list[str],
    per_gc_limit: int = 100,
    delay_seconds: float = 3.0,
    typing_sim: bool = True,
    burst_guard: bool = True,
):
    tg = await get_client()
    db_clear_queue()
    total_sent_session = 0

    try:
        me = await tg.get_me()
        me_id = int(me.id)

        with worker_lock:
            worker_state["running"] = True
            worker_state["stop_requested"] = False
            worker_state["gc_total"] = len(group_ids)
            worker_state["status_text"] = "Starting campaign..."

        push_log(f"Campaign started across {len(group_ids)} GC(s) | {per_gc_limit} users/GC | Delay ~{delay_seconds:.1f}s", "ok")

        for g_idx, gid in enumerate(group_ids, start=1):
            with worker_lock:
                if worker_state["stop_requested"]:
                    break
                worker_state["gc_index"] = g_idx

            try:
                gc_entity = await tg.get_entity(int(gid))
                gc_title = getattr(gc_entity, "title", str(gid))
            except Exception as e:
                push_log(f"Could not open GC {gid}: {e}", "err")
                continue

            with worker_lock:
                worker_state["current_gc"] = gc_title
                worker_state["status_text"] = f"Scanning genuine users in '{gc_title}'..."

            push_log(f"[GC {g_idx}/{len(group_ids)}] Scanning '{gc_title}' for {per_gc_limit} genuine users...", "info")
            already_ids = db_get_messaged_ids()
            picked = await fetch_genuine_users_from_gc(tg, gc_entity, per_gc_limit, already_ids, me_id)

            if not picked:
                push_log(f"No new genuine users found in '{gc_title}'. Moving to next GC...", "warn")
                continue

            db_add_queue_batch(gc_title, picked)
            push_log(f"Picked {len(picked)} genuine users from '{gc_title}'. Starting DMs...", "ok")

            with worker_lock:
                worker_state["progress_current"] = 0
                worker_state["progress_total"] = len(picked)

            for u_idx, u in enumerate(picked, start=1):
                with worker_lock:
                    if worker_state["stop_requested"]:
                        push_log("Campaign stopped by user.", "warn")
                        break
                    worker_state["progress_current"] = u_idx
                    worker_state["status_text"] = f"[{g_idx}/{len(group_ids)}] Messaging @{u['username']} ({u_idx}/{len(picked)})"

                msg_text = random.choice(messages).replace("{name}", u["first_name"]).replace("{username}", "@" + u["username"])

                try:
                    peer = u["entity"]
                    if typing_sim:
                        async with tg.action(peer, "typing"):
                            await asyncio.sleep(random.uniform(0.6, 1.3))

                    await tg.send_message(peer, msg_text)
                    db_mark_messaged(u["user_id"], u["username"], u["first_name"], gc_title)
                    db_update_queue_item(u["user_id"], "SENT", f"Delivered ({gc_title})")
                    total_sent_session += 1
                    push_log(f"[{u_idx}/{len(picked)}] SENT -> @{u['username']} ({gc_title})", "ok")

                except errors.FloodWaitError as fw:
                    wait_s = int(fw.seconds) + random.randint(4, 10)
                    db_update_queue_item(u["user_id"], "SKIPPED", f"FloodWait {fw.seconds}s")
                    push_log(f"Anti-Ban Guard: FloodWait {fw.seconds}s -> sleeping {wait_s}s safely...", "warn")
                    await asyncio.sleep(wait_s)

                except errors.PeerFloodError:
                    db_update_queue_item(u["user_id"], "FAILED", "PeerFlood limit")
                    push_log("Anti-Ban Guard: Telegram PeerFlood detected! Pausing campaign to keep account safe.", "err")
                    with worker_lock:
                        worker_state["stop_requested"] = True
                    break

                except (errors.UserPrivacyRestrictedError, errors.UserIsBlockedError, errors.InputUserDeactivatedError):
                    db_update_queue_item(u["user_id"], "SKIPPED", "Privacy/Blocked")
                    push_log(f"[{u_idx}/{len(picked)}] SKIPPED @{u['username']} (Privacy/Blocked)", "warn")

                except Exception as e:
                    err_s = str(e)[:60]
                    db_update_queue_item(u["user_id"], "FAILED", err_s)
                    push_log(f"[{u_idx}/{len(picked)}] FAILED @{u['username']} -> {err_s}", "err")

                # Burst breather every 20 DMs to avoid bot pattern detection
                if burst_guard and total_sent_session > 0 and total_sent_session % 20 == 0 and u_idx < len(picked):
                    rest = random.uniform(12.0, 20.0)
                    with worker_lock:
                        worker_state["status_text"] = f"Anti-Ban Breather ({int(rest)}s)..."
                    push_log(f"Anti-Ban Breather: resting {int(rest)}s after {total_sent_session} DMs...", "info")
                    await asyncio.sleep(rest)
                elif u_idx < len(picked):
                    jitter = random.uniform(0.0, max(0.8, delay_seconds * 0.25))
                    await asyncio.sleep(max(1.5, delay_seconds + jitter))

            with worker_lock:
                if worker_state["stop_requested"]:
                    break

            if g_idx < len(group_ids):
                push_log(f"Completed '{gc_title}'. Switching to next GC in 5s...", "info")
                await asyncio.sleep(5.0)

    except Exception as fatal:
        push_log(f"Engine Error: {fatal}", "err")
    finally:
        with worker_lock:
            worker_state["running"] = False
            if not worker_state["stop_requested"]:
                worker_state["status_text"] = "All Selected GCs Completed"
        push_log("Campaign finished.", "ok")


# ── Flask API Routes ──────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route("/api/status")
def api_status():
    async def _me():
        tg = await get_client()
        if not await tg.is_user_authorized():
            return {"authorized": False}
        me = await tg.get_me()
        return {
            "authorized": True,
            "user": {
                "name": f"{me.first_name or ''} {me.last_name or ''}".strip(),
                "username": me.username or "",
                "phone": me.phone or "",
            },
        }

    try:
        auth = run_coro(_me(), timeout=15)
    except Exception:
        auth = {"authorized": False}

    with worker_lock:
        w = dict(worker_state)

    return jsonify({**auth, "stats": db_stats(), "queue": db_get_queue(120), "worker": w})


@app.route("/api/auth/send_code", methods=["POST"])
def api_send_code():
    data = request.get_json(force=True)
    phone = (data.get("phone") or "").strip()
    if not phone:
        return jsonify({"ok": False, "error": "Phone number required"}), 400

    async def _send():
        tg = await get_client()
        sent = await tg.send_code_request(phone)
        return sent.phone_code_hash

    try:
        h = run_coro(_send(), timeout=25)
        auth_state["phone"] = phone
        auth_state["hash"] = h
        return jsonify({"ok": True, "message": "OTP Telegram par bhej diya gaya hai"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/auth/verify_code", methods=["POST"])
def api_verify_code():
    data = request.get_json(force=True)
    code = (data.get("code") or "").strip()
    password = (data.get("password") or "").strip()
    phone = auth_state.get("phone", "")
    code_hash = auth_state.get("hash", "")

    if not phone or not code_hash:
        return jsonify({"ok": False, "error": "Pehle OTP send karein"}), 400

    async def _verify():
        tg = await get_client()
        try:
            await tg.sign_in(phone=phone, code=code, phone_code_hash=code_hash)
        except errors.SessionPasswordNeededError:
            if not password:
                return "2FA_REQUIRED"
            await tg.sign_in(password=password)
        return "OK"

    try:
        res = run_coro(_verify(), timeout=25)
        if res == "2FA_REQUIRED":
            return jsonify({"ok": False, "need_2fa": True, "error": "2FA Cloud Password dalein"}), 400
        push_log("Telegram account connected.", "ok")
        return jsonify({"ok": True, "message": "Account successfully connect ho gaya!"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    async def _out():
        global client
        tg = await get_client()
        await tg.log_out()
        client = None

    try:
        run_coro(_out(), timeout=20)
    except Exception:
        pass
    for p in DATA_DIR.glob("dm_studio_session*"):
        try:
            p.unlink()
        except Exception:
            pass
    return jsonify({"ok": True, "message": "Logged out cleanly"})


@app.route("/api/groups", methods=["GET"])
def api_groups():
    try:
        groups = run_coro(list_joined_gcs_async(), timeout=45)
        return jsonify({"ok": True, "groups": groups})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/start_campaign", methods=["POST"])
def api_start_campaign():
    data = request.get_json(force=True)
    group_ids = data.get("group_ids") or []
    messages = [m.strip() for m in (data.get("messages") or []) if m.strip()]
    per_gc_limit = int(data.get("per_gc_limit") or 100)
    delay_val = float(data.get("delay_value") or 3.0)
    delay_unit = (data.get("delay_unit") or "seconds").strip().lower()
    typing_sim = bool(data.get("typing_sim", True))
    burst_guard = bool(data.get("burst_guard", True))

    if not group_ids:
        return jsonify({"ok": False, "error": "Kam se kam 1 GC select karein"}), 400
    if not messages:
        return jsonify({"ok": False, "error": "Kam se kam 1 DM message template dalein"}), 400

    delay_seconds = delay_val * 60.0 if delay_unit == "minutes" else delay_val
    delay_seconds = max(2.0, delay_seconds)

    with worker_lock:
        if worker_state["running"]:
            return jsonify({"ok": False, "error": "Campaign pehle se chal raha hai"}), 400
        worker_state["running"] = True
        worker_state["stop_requested"] = False

    asyncio.run_coroutine_threadsafe(
        dm_campaign_worker(
            group_ids=[int(x) for x in group_ids],
            messages=messages,
            per_gc_limit=max(1, min(per_gc_limit, 250)),
            delay_seconds=delay_seconds,
            typing_sim=typing_sim,
            burst_guard=burst_guard,
        ),
        tg_loop,
    )
    return jsonify({"ok": True, "message": f"Campaign {len(group_ids)} GC(s) ke liye start ho gaya!"})


@app.route("/api/stop_campaign", methods=["POST"])
def api_stop_campaign():
    with worker_lock:
        worker_state["stop_requested"] = True
        worker_state["running"] = False
    return jsonify({"ok": True, "message": "Stop signal bhej diya gaya"})


@app.route("/api/reset_history", methods=["POST"])
def api_reset_history():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM messaged_users")
    c.execute("DELETE FROM campaign_queue")
    conn.commit()
    conn.close()
    push_log("Cleared messaged users history.", "info")
    return jsonify({"ok": True, "message": "History reset ho gayi"})

HTML_TEMPLATE = '<!DOCTYPE html>\n<html lang="en">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>NexaDM Studio — Premium GC Outreach</title>\n  <style>\n    :root {\n      --bg: #05070c;\n      --card: rgba(15, 21, 35, 0.86);\n      --card-2: #0c1220;\n      --border: rgba(148, 163, 184, 0.14);\n      --text: #f8fafc;\n      --muted: #94a3b8;\n      --primary: #6366f1;\n      --cyan: #22d3ee;\n      --green: #10b981;\n      --red: #ef4444;\n      --amber: #f59e0b;\n    }\n    * { box-sizing: border-box; margin: 0; padding: 0; font-family: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }\n    body {\n      background: radial-gradient(circle at 10% 10%, rgba(99,102,241,0.18), transparent 36%),\n                  radial-gradient(circle at 90% 12%, rgba(34,211,238,0.12), transparent 38%),\n                  var(--bg);\n      color: var(--text); padding: 16px; max-width: 1140px; margin: 0 auto; min-height: 100vh;\n    }\n    /* Toast System (Zero Browser Alerts) */\n    #toastWrap {\n      position: fixed; top: 18px; right: 18px; z-index: 9999;\n      display: flex; flex-direction: column; gap: 10px; max-width: 340px;\n    }\n    .toast {\n      padding: 12px 16px; border-radius: 12px; font-size: 0.84rem; font-weight: 500;\n      background: rgba(15, 23, 42, 0.96); border: 1px solid var(--border);\n      box-shadow: 0 12px 30px rgba(0,0,0,0.45); backdrop-filter: blur(12px);\n      display: flex; align-items: center; gap: 10px; animation: slideIn 0.25s ease;\n    }\n    .toast.ok { border-color: rgba(16,185,129,0.5); color: #a7f3d0; }\n    .toast.err { border-color: rgba(239,68,68,0.5); color: #fecaca; }\n    .toast.info { border-color: rgba(99,102,241,0.5); color: #c7d2fe; }\n    @keyframes slideIn { from { transform: translateX(30px); opacity: 0; } to { transform: translateX(0); opacity: 1; } }\n\n    .topbar {\n      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px;\n      padding: 14px 20px; border-radius: 16px; background: var(--card);\n      border: 1px solid var(--border); backdrop-filter: blur(14px); margin-bottom: 16px;\n    }\n    .brand { display: flex; align-items: center; gap: 11px; }\n    .logo {\n      width: 32px; height: 32px; border-radius: 10px;\n      background: linear-gradient(135deg, var(--primary), var(--cyan));\n      display: grid; place-items: center; font-weight: 800; font-size: 0.95rem;\n    }\n    .brand h1 { font-size: 1.12rem; font-weight: 700; letter-spacing: 0.2px; }\n    .pill {\n      padding: 6px 13px; border-radius: 999px; font-size: 0.76rem; font-weight: 600;\n      background: rgba(99,102,241,0.14); border: 1px solid rgba(99,102,241,0.35); color: #c7d2fe;\n    }\n    .pill.live { background: rgba(16,185,129,0.14); border-color: rgba(16,185,129,0.45); color: #6ee7b7; }\n    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(155px, 1fr)); gap: 12px; margin-bottom: 16px; }\n    .kpi { background: var(--card); border: 1px solid var(--border); border-radius: 14px; padding: 14px 16px; }\n    .kpi-v { font-size: 1.45rem; font-weight: 800; margin-bottom: 2px; }\n    .kpi-l { font-size: 0.74rem; color: var(--muted); }\n    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(330px, 1fr)); gap: 16px; margin-bottom: 16px; }\n    .card { background: var(--card); border: 1px solid var(--border); border-radius: 16px; padding: 18px; backdrop-filter: blur(12px); }\n    .card-hd { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }\n    .card-hd h2 { font-size: 0.98rem; font-weight: 700; color: #f1f5f9; }\n    .hint { font-size: 0.76rem; color: var(--muted); line-height: 1.45; margin-bottom: 10px; }\n    label { display: block; font-size: 0.77rem; color: var(--muted); margin: 8px 0 4px; font-weight: 500; }\n    input, select, textarea {\n      width: 100%; padding: 10px 12px; border-radius: 10px;\n      border: 1px solid rgba(148,163,184,0.2); background: var(--card-2);\n      color: var(--text); font-size: 0.87rem; outline: none; transition: border-color 0.2s;\n    }\n    input:focus, select:focus, textarea:focus { border-color: var(--primary); }\n    button {\n      margin-top: 10px; padding: 9px 15px; border-radius: 10px; border: none;\n      background: linear-gradient(135deg, var(--primary), #4f46e5); color: #fff;\n      font-weight: 600; font-size: 0.84rem; cursor: pointer; transition: transform 0.12s, opacity 0.2s;\n    }\n    button:active { transform: scale(0.98); }\n    button:disabled { opacity: 0.45; cursor: not-allowed; }\n    button.green { background: linear-gradient(135deg, var(--green), #059669); }\n    button.red { background: linear-gradient(135deg, var(--red), #dc2626); }\n    button.ghost { background: rgba(148,163,184,0.12); border: 1px solid var(--border); color: var(--text); }\n    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }\n    .scroll-box { max-height: 270px; overflow-y: auto; border-radius: 11px; border: 1px solid var(--border); background: var(--card-2); padding: 8px; }\n    .gc-item {\n      display: flex; align-items: center; justify-content: space-between; gap: 10px;\n      padding: 8px 10px; border-radius: 9px; border: 1px solid transparent;\n      cursor: pointer; transition: background 0.15s; font-size: 0.83rem;\n    }\n    .gc-item:hover { background: rgba(99,102,241,0.1); }\n    .gc-item input { width: auto; accent-color: var(--primary); cursor: pointer; }\n    .q-row { display: flex; justify-content: space-between; align-items: center; padding: 6px 8px; border-bottom: 1px solid rgba(148,163,184,0.08); font-size: 0.8rem; }\n    .tag-SENT { color: #34d399; font-weight: 700; font-size: 0.73rem; }\n    .tag-SKIPPED { color: #fbbf24; font-weight: 700; font-size: 0.73rem; }\n    .tag-FAILED { color: #f87171; font-weight: 700; font-size: 0.73rem; }\n    .tag-QUEUED { color: #94a3b8; font-weight: 600; font-size: 0.73rem; }\n    .log-line { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.75rem; padding: 4px 2px; border-bottom: 1px solid rgba(148,163,184,0.07); }\n    .log-ok { color: #6ee7b7; }\n    .log-warn { color: #fcd34d; }\n    .log-err { color: #fca5a5; }\n    .log-info { color: #cbd5e1; }\n    .msg-chip { display: flex; justify-content: space-between; align-items: center; gap: 8px; padding: 8px 10px; border-radius: 9px; background: rgba(99,102,241,0.09); border: 1px solid rgba(99,102,241,0.25); margin-bottom: 6px; font-size: 0.8rem; }\n    .chk-row { display: flex; align-items: center; gap: 8px; margin-top: 10px; font-size: 0.81rem; color: #cbd5e1; }\n    .chk-row input { width: auto; accent-color: var(--green); }\n    .hidden { display: none; }\n  </style>\n</head>\n<body>\n  <div id="toastWrap"></div>\n\n  <div class="topbar">\n    <div class="brand">\n      <div class="logo">NX</div>\n      <h1>NexaDM Studio</h1>\n    </div>\n    <div class="row" style="margin-top:0;">\n      <span id="authPill" class="pill">Connecting...</span>\n      <button id="logoutBtn" class="red hidden" style="margin-top:0; padding:6px 12px; font-size:0.77rem;" onclick="logoutAccount()">Sign Out</button>\n    </div>\n  </div>\n\n  <!-- Auth Card -->\n  <div id="authCard" class="card hidden" style="margin-bottom:16px;">\n    <div class="card-hd"><h2>Connect Telegram Account</h2></div>\n    <div class="grid-2" style="margin-bottom:0;">\n      <div>\n        <label>Phone Number (with country code)</label>\n        <input id="phoneInp" placeholder="+919876543210" />\n        <button id="sendOtpBtn" onclick="sendOtp()">Send OTP</button>\n      </div>\n      <div>\n        <label>OTP Code</label>\n        <input id="otpInp" placeholder="Enter Telegram OTP" />\n        <label>2FA Password (Optional)</label>\n        <input id="twoFaInp" type="password" placeholder="Cloud Password" />\n        <button id="verifyOtpBtn" class="green" onclick="verifyOtp()">Verify & Connect</button>\n      </div>\n    </div>\n  </div>\n\n  <div class="kpis">\n    <div class="kpi"><div class="kpi-v" id="kEver" style="color:#38bdf8;">0</div><div class="kpi-l">Total Messaged (Unique)</div></div>\n    <div class="kpi"><div class="kpi-v" id="kSent" style="color:#34d399;">0</div><div class="kpi-l">Current Round Sent</div></div>\n    <div class="kpi"><div class="kpi-v" id="kErr" style="color:#fbbf24;">0</div><div class="kpi-l">Skipped / Failed</div></div>\n    <div class="kpi"><div class="kpi-v" id="kGC">0 / 0</div><div class="kpi-l">GC Progress</div></div>\n  </div>\n\n  <div class="grid-2">\n    <!-- Joined GCs Multi-Select -->\n    <div class="card">\n      <div class="card-hd">\n        <h2>1. Joined Group Chats (<span id="gcSelectedCount">0</span> selected)</h2>\n        <div class="row" style="margin-top:0;">\n          <button class="ghost" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="loadGroups()">Refresh</button>\n          <button class="ghost" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="toggleAllGCs(true)">Select All</button>\n          <button class="ghost" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="toggleAllGCs(false)">Clear</button>\n        </div>\n      </div>\n      <div class="hint">Jitni bhi GCs select karenge, engine ek-ek karke har GC se 100 genuine users (bots & admins ignore karke) nikal kar DM karega.</div>\n      <div id="gcListBox" class="scroll-box">Click Refresh to load your joined GCs...</div>\n    </div>\n\n    <!-- Message Templates & Anti-Ban Settings -->\n    <div class="card">\n      <div class="card-hd"><h2>2. DM Templates & Anti-Ban Settings</h2></div>\n      <div class="hint">Alag-alag messages add karein — engine har user ko randomly alag template bhejega (Anti-Ban). <code>{name}</code> use kar sakte hain.</div>\n\n      <div id="msgListBox" style="max-height:130px; overflow-y:auto; margin-bottom:8px;"></div>\n\n      <textarea id="newMsgInp" rows="2" placeholder="Naya message template likhein..."></textarea>\n      <button class="ghost" style="margin-top:6px; padding:6px 12px; font-size:0.78rem;" onclick="addMessageTemplate()">+ Add Message Variation</button>\n\n      <div style="display:flex; gap:8px; margin-top:8px;">\n        <div style="flex:1;">\n          <label>Users / GC (Round)</label>\n          <input id="perGcInp" type="number" value="100" min="1" max="250" />\n        </div>\n        <div style="flex:1;">\n          <label>Gap Between DMs</label>\n          <input id="delayValInp" type="number" step="0.5" value="3" min="2" />\n        </div>\n        <div style="flex:1;">\n          <label>Unit</label>\n          <select id="delayUnitSel">\n            <option value="seconds">Seconds</option>\n            <option value="minutes">Minutes</option>\n          </select>\n        </div>\n      </div>\n\n      <div class="chk-row">\n        <input type="checkbox" id="typingSimChk" checked />\n        <label for="typingSimChk" style="margin:0;">Human Typing Simulation (Anti-Ban)</label>\n      </div>\n      <div class="chk-row">\n        <input type="checkbox" id="burstGuardChk" checked />\n        <label for="burstGuardChk" style="margin:0;">Auto Burst Breather (Every 20 DMs) + FloodWait Guard</label>\n      </div>\n\n      <div class="row">\n        <button id="startBtn" class="green" onclick="startCampaign()">Start Auto-DM Campaign</button>\n        <button id="stopBtn" class="red" onclick="stopCampaign()" disabled>Stop</button>\n        <button class="ghost" onclick="resetHistory()">Reset Seen History</button>\n      </div>\n      <div id="statusLine" style="margin-top:10px; font-size:0.82rem; color:#38bdf8;">Status: Ready</div>\n    </div>\n  </div>\n\n  <!-- Live Queue & Logs -->\n  <div class="grid-2">\n    <div class="card">\n      <div class="card-hd"><h2>Current Round User Queue (<span id="qLen">0</span>)</h2></div>\n      <div id="queueBox" class="scroll-box">No active queue yet.</div>\n    </div>\n    <div class="card">\n      <div class="card-hd"><h2>Live Anti-Ban & Delivery Logs</h2></div>\n      <div id="logBox" class="scroll-box">Waiting for activity...</div>\n    </div>\n  </div>\n\n<script>\nlet msgTemplates = [\n  "@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active & Trusted Community!",\n  "Hey {name}! @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 — Best deals & active chat 🚀",\n  "@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 ✨ Fast response & trusted members!"\n];\nlet loadedGroups = [];\nlet selectedGroupIds = new Set();\n\nfunction showToast(msg, type = \'info\') {\n  const wrap = document.getElementById(\'toastWrap\');\n  const el = document.createElement(\'div\');\n  el.className = `toast ${type}`;\n  el.textContent = msg;\n  wrap.appendChild(el);\n  setTimeout(() => { el.style.opacity = \'0\'; setTimeout(() => el.remove(), 300); }, 3500);\n}\n\nfunction renderTemplates() {\n  const box = document.getElementById(\'msgListBox\');\n  box.innerHTML = msgTemplates.map((t, i) => `\n    <div class="msg-chip">\n      <span>${t}</span>\n      <button class="red" style="margin-top:0; padding:3px 7px; font-size:0.7rem;" onclick="removeTemplate(${i})">✕</button>\n    </div>\n  `).join(\'\');\n}\n\nfunction addMessageTemplate() {\n  const val = document.getElementById(\'newMsgInp\').value.trim();\n  if (!val) { showToast(\'Pehle message likhein\', \'err\'); return; }\n  msgTemplates.push(val);\n  document.getElementById(\'newMsgInp\').value = \'\';\n  renderTemplates();\n  showToast(\'Message template add ho gaya\', \'ok\');\n}\n\nfunction removeTemplate(idx) {\n  if (msgTemplates.length <= 1) { showToast(\'Kam se kam 1 message zaroori hai\', \'err\'); return; }\n  msgTemplates.splice(idx, 1);\n  renderTemplates();\n}\n\nfunction renderGroups() {\n  const box = document.getElementById(\'gcListBox\');\n  document.getElementById(\'gcSelectedCount\').textContent = selectedGroupIds.size;\n  if (!loadedGroups.length) {\n    box.innerHTML = \'<div style="color:#94a3b8; font-size:0.8rem;">No joined GCs found.</div>\';\n    return;\n  }\n  box.innerHTML = loadedGroups.map(g => {\n    const chk = selectedGroupIds.has(g.id) ? \'checked\' : \'\';\n    return `\n      <label class="gc-item" style="margin:0;">\n        <div style="display:flex; align-items:center; gap:9px;">\n          <input type="checkbox" ${chk} onchange="toggleGC(${g.id}, this.checked)" />\n          <span><b>${g.title}</b> ${g.username ? `<span style="color:#94a3b8;">(@${g.username})</span>` : \'\'}</span>\n        </div>\n        <span style="color:#64748b; font-size:0.74rem;">${g.members_count || \'\'}</span>\n      </label>\n    `;\n  }).join(\'\');\n}\n\nfunction toggleGC(id, isChecked) {\n  if (isChecked) selectedGroupIds.add(id);\n  else selectedGroupIds.delete(id);\n  document.getElementById(\'gcSelectedCount\').textContent = selectedGroupIds.size;\n}\n\nfunction toggleAllGCs(selectAll) {\n  selectedGroupIds.clear();\n  if (selectAll) loadedGroups.forEach(g => selectedGroupIds.add(g.id));\n  renderGroups();\n}\n\nasync function loadGroups() {\n  const r = await fetch(\'/api/groups\');\n  const d = await r.json();\n  if (!d.ok) { showToast(d.error || \'Failed to load GCs\', \'err\'); return; }\n  loadedGroups = d.groups || [];\n  renderGroups();\n  showToast(`${loadedGroups.length} joined GCs load ho gayi`, \'ok\');\n}\n\nasync function sendOtp() {\n  const phone = document.getElementById(\'phoneInp\').value.trim();\n  const btn = document.getElementById(\'sendOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Sending...\';\n  try {\n    const r = await fetch(\'/api/auth/send_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({phone})\n    });\n    const d = await r.json();\n    showToast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  } finally {\n    btn.disabled = false; btn.textContent = \'Send OTP\';\n  }\n}\n\nasync function verifyOtp() {\n  const code = document.getElementById(\'otpInp\').value.trim();\n  const password = document.getElementById(\'twoFaInp\').value.trim();\n  const btn = document.getElementById(\'verifyOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Verifying...\';\n  try {\n    const r = await fetch(\'/api/auth/verify_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({code, password})\n    });\n    const d = await r.json();\n    if (d.ok) {\n      showToast(d.message, \'ok\');\n      document.getElementById(\'otpInp\').value = \'\';\n      document.getElementById(\'twoFaInp\').value = \'\';\n      syncStatus();\n      loadGroups();\n    } else {\n      showToast(d.error, \'err\');\n    }\n  } finally {\n    btn.disabled = false; btn.textContent = \'Verify & Connect\';\n  }\n}\n\nasync function logoutAccount() {\n  const r = await fetch(\'/api/auth/logout\', {method: \'POST\'});\n  const d = await r.json();\n  showToast(d.message || \'Signed out\', \'info\');\n  syncStatus();\n}\n\nasync function startCampaign() {\n  if (selectedGroupIds.size === 0) { showToast(\'Pehle kam se kam 1 GC select karein\', \'err\'); return; }\n  const payload = {\n    group_ids: Array.from(selectedGroupIds),\n    messages: msgTemplates,\n    per_gc_limit: document.getElementById(\'perGcInp\').value,\n    delay_value: document.getElementById(\'delayValInp\').value,\n    delay_unit: document.getElementById(\'delayUnitSel\').value,\n    typing_sim: document.getElementById(\'typingSimChk\').checked,\n    burst_guard: document.getElementById(\'burstGuardChk\').checked,\n  };\n  const r = await fetch(\'/api/start_campaign\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify(payload)\n  });\n  const d = await r.json();\n  showToast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  syncStatus();\n}\n\nasync function stopCampaign() {\n  const r = await fetch(\'/api/stop_campaign\', {method: \'POST\'});\n  const d = await r.json();\n  showToast(d.message, \'info\');\n  syncStatus();\n}\n\nasync function resetHistory() {\n  const r = await fetch(\'/api/reset_history\', {method: \'POST\'});\n  const d = await r.json();\n  showToast(d.message, \'ok\');\n  syncStatus();\n}\n\nasync function syncStatus() {\n  try {\n    const r = await fetch(\'/api/status\');\n    const d = await r.json();\n    const pill = document.getElementById(\'authPill\');\n    const authCard = document.getElementById(\'authCard\');\n    const logoutBtn = document.getElementById(\'logoutBtn\');\n\n    if (d.authorized) {\n      pill.textContent = `${d.user.name || \'Online\'} (+${d.user.phone})`;\n      pill.className = \'pill live\';\n      authCard.classList.add(\'hidden\');\n      logoutBtn.classList.remove(\'hidden\');\n    } else {\n      pill.textContent = \'Not Connected\';\n      pill.className = \'pill\';\n      authCard.classList.remove(\'hidden\');\n      logoutBtn.classList.add(\'hidden\');\n    }\n\n    document.getElementById(\'kEver\').textContent = d.stats.ever_sent;\n    document.getElementById(\'kSent\').textContent = d.stats.round_sent;\n    document.getElementById(\'kErr\').textContent = d.stats.round_err;\n\n    const w = d.worker;\n    document.getElementById(\'kGC\').textContent = `${w.gc_index} / ${w.gc_total}`;\n    document.getElementById(\'statusLine\').textContent = `Status: ${w.status_text}`;\n    document.getElementById(\'startBtn\').disabled = Boolean(w.running);\n    document.getElementById(\'stopBtn\').disabled = !w.running;\n\n    const q = d.queue || [];\n    document.getElementById(\'qLen\').textContent = q.length;\n    document.getElementById(\'queueBox\').innerHTML = q.length === 0\n      ? \'<div style="color:#94a3b8; font-size:0.8rem;">No active queue yet.</div>\'\n      : q.map(u => `\n        <div class="q-row">\n          <span><b>@${u.username}</b> <span style="color:#94a3b8;">(${u.first_name})</span></span>\n          <span class="tag-${u.status}">${u.status}</span>\n        </div>\n      `).join(\'\');\n\n    const logs = w.logs || [];\n    if (logs.length > 0) {\n      document.getElementById(\'logBox\').innerHTML = logs.map(l =>\n        `<div class="log-line log-${l.level}">[${l.ts}] ${l.msg}</div>`\n      ).join(\'\');\n    }\n  } catch (e) {}\n}\n\nrenderTemplates();\nsyncStatus();\nloadGroups();\nsetInterval(syncStatus, 2000);\n</script>\n</body>\n</html>'

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=PORT, debug=False)
