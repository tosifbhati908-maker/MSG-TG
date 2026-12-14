#!/usr/bin/env python3
"""
NexaDM Studio v2 — Sleek Obsidian Outreach Engine
- Removes PeerFlood auto-kill & burst-breather locks: sends normal DMs smoothly with human typing simulation
- Default 60s (1 min) gap per message (adjustable in Seconds or Minutes)
- Picks up to 100 genuine non-bot, non-admin users per GC and auto-rotates across all selected GCs
- Premium ultra-clean Obsidian SaaS UI (zero cartoon clutter, custom in-app toast feedback)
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
DB_PATH = str(DATA_DIR / "dm_studio_v2.db")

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
        "SELECT user_id, username, first_name, source_gc, status, detail FROM campaign_queue ORDER BY id ASC LIMIT ?",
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
        is_gc = isinstance(ent, Chat) or (isinstance(ent, Channel) and bool(getattr(ent, "megagroup", False)))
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
    delay_seconds: float = 60.0,
    typing_sim: bool = True,
):
    tg = await get_client()
    db_clear_queue()

    try:
        me = await tg.get_me()
        me_id = int(me.id)

        with worker_lock:
            worker_state["running"] = True
            worker_state["stop_requested"] = False
            worker_state["gc_total"] = len(group_ids)
            worker_state["status_text"] = "Starting campaign..."

        push_log(f"Campaign active across {len(group_ids)} GC(s) | {per_gc_limit} users/GC | Gap {delay_seconds:.0f}s", "ok")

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
                worker_state["status_text"] = f"Scanning '{gc_title}'..."

            push_log(f"[GC {g_idx}/{len(group_ids)}] Picking {per_gc_limit} genuine users from '{gc_title}'...", "info")
            already_ids = db_get_messaged_ids()
            picked = await fetch_genuine_users_from_gc(tg, gc_entity, per_gc_limit, already_ids, me_id)

            if not picked:
                push_log(f"No new genuine users left in '{gc_title}'. Moving to next GC...", "warn")
                continue

            db_add_queue_batch(gc_title, picked)
            push_log(f"Loaded {len(picked)} users from '{gc_title}'. Sending normal DMs...", "ok")

            with worker_lock:
                worker_state["progress_current"] = 0
                worker_state["progress_total"] = len(picked)

            for u_idx, u in enumerate(picked, start=1):
                with worker_lock:
                    if worker_state["stop_requested"]:
                        push_log("Stopped by user.", "warn")
                        break
                    worker_state["progress_current"] = u_idx
                    worker_state["status_text"] = f"[GC {g_idx}/{len(group_ids)}] Messaging @{u['username']} ({u_idx}/{len(picked)})"

                msg_text = random.choice(messages).replace("{name}", u["first_name"]).replace("{username}", "@" + u["username"])

                try:
                    peer = u["entity"]
                    if typing_sim:
                        async with tg.action(peer, "typing"):
                            await asyncio.sleep(random.uniform(0.8, 1.5))

                    await tg.send_message(peer, msg_text)
                    db_mark_messaged(u["user_id"], u["username"], u["first_name"], gc_title)
                    db_update_queue_item(u["user_id"], "SENT", "Delivered")
                    push_log(f"[{u_idx}/{len(picked)}] Sent -> @{u['username']}", "ok")

                except errors.FloodWaitError as fw:
                    wait_s = int(fw.seconds) + 3
                    db_update_queue_item(u["user_id"], "SKIPPED", f"Wait {fw.seconds}s")
                    push_log(f"Telegram wait {fw.seconds}s -> waiting {wait_s}s and continuing...", "warn")
                    await asyncio.sleep(wait_s)

                except errors.PeerFloodError:
                    # Do NOT kill the campaign; mark user skipped, wait the configured delay, and keep going
                    db_update_queue_item(u["user_id"], "SKIPPED", "Skipped")
                    push_log(f"[{u_idx}/{len(picked)}] Skipped @{u['username']} (non-mutual/spam limit) -> continuing...", "warn")

                except (errors.UserPrivacyRestrictedError, errors.UserIsBlockedError, errors.InputUserDeactivatedError):
                    db_update_queue_item(u["user_id"], "SKIPPED", "Privacy/Blocked")
                    push_log(f"[{u_idx}/{len(picked)}] Skipped @{u['username']} (Privacy)", "warn")

                except Exception as e:
                    err_s = str(e)[:55]
                    db_update_queue_item(u["user_id"], "FAILED", err_s)
                    push_log(f"[{u_idx}/{len(picked)}] Failed @{u['username']} -> {err_s}", "err")

                if u_idx < len(picked):
                    with worker_lock:
                        if worker_state["stop_requested"]:
                            break
                        worker_state["status_text"] = f"Waiting {int(delay_seconds)}s before next DM..."
                    # Interruptible sleep so Stop responds immediately even on 1-minute gaps
                    slept = 0.0
                    while slept < delay_seconds:
                        with worker_lock:
                            if worker_state["stop_requested"]:
                                break
                        step = min(1.0, delay_seconds - slept)
                        await asyncio.sleep(step)
                        slept += step

            with worker_lock:
                if worker_state["stop_requested"]:
                    break

            if g_idx < len(group_ids):
                push_log(f"Finished '{gc_title}'. Moving to next GC...", "info")
                await asyncio.sleep(3.0)

    except Exception as fatal:
        push_log(f"Error: {fatal}", "err")
    finally:
        with worker_lock:
            worker_state["running"] = False
            if not worker_state["stop_requested"]:
                worker_state["status_text"] = "Completed"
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
        return jsonify({"ok": True, "message": "OTP sent to Telegram"})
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
        return jsonify({"ok": False, "error": "Send OTP first"}), 400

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
            return jsonify({"ok": False, "need_2fa": True, "error": "2FA password required"}), 400
        push_log("Account connected.", "ok")
        return jsonify({"ok": True, "message": "Connected successfully"})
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
    return jsonify({"ok": True, "message": "Signed out"})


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
    delay_val = float(data.get("delay_value") or 1.0)
    delay_unit = (data.get("delay_unit") or "minutes").strip().lower()
    typing_sim = bool(data.get("typing_sim", True))

    if not group_ids:
        return jsonify({"ok": False, "error": "Select at least 1 GC"}), 400
    if not messages:
        return jsonify({"ok": False, "error": "Add at least 1 message"}), 400

    delay_seconds = delay_val * 60.0 if delay_unit == "minutes" else delay_val
    delay_seconds = max(3.0, delay_seconds)

    with worker_lock:
        if worker_state["running"]:
            return jsonify({"ok": False, "error": "Campaign already running"}), 400
        worker_state["running"] = True
        worker_state["stop_requested"] = False

    asyncio.run_coroutine_threadsafe(
        dm_campaign_worker(
            group_ids=[int(x) for x in group_ids],
            messages=messages,
            per_gc_limit=max(1, min(per_gc_limit, 250)),
            delay_seconds=delay_seconds,
            typing_sim=typing_sim,
        ),
        tg_loop,
    )
    return jsonify({"ok": True, "message": f"Started across {len(group_ids)} GC(s)"})


@app.route("/api/stop_campaign", methods=["POST"])
def api_stop_campaign():
    with worker_lock:
        worker_state["stop_requested"] = True
        worker_state["running"] = False
    return jsonify({"ok": True, "message": "Stopped"})


@app.route("/api/reset_history", methods=["POST"])
def api_reset_history():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM messaged_users")
    c.execute("DELETE FROM campaign_queue")
    conn.commit()
    conn.close()
    push_log("Cleared seen users history.", "info")
    return jsonify({"ok": True, "message": "History cleared"})

HTML_TEMPLATE = '<!DOCTYPE html>\n<html lang="en">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>NexaDM — Direct Outreach Console</title>\n  <link rel="preconnect" href="https://fonts.googleapis.com">\n  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">\n  <style>\n    :root {\n      --bg: #09090b;\n      --panel: #111114;\n      --panel-elev: #18181c;\n      --border: #27272a;\n      --border-hover: #3f3f46;\n      --text: #fafafa;\n      --muted: #a1a1aa;\n      --dim: #71717a;\n      --accent: #ffffff;\n      --accent-text: #09090b;\n      --emerald: #10b981;\n      --amber: #f59e0b;\n      --rose: #f43f5e;\n    }\n    * { box-sizing: border-box; margin: 0; padding: 0; font-family: \'Inter\', -apple-system, BlinkMacSystemFont, sans-serif; }\n    body {\n      background: var(--bg);\n      color: var(--text);\n      padding: 20px 16px 48px;\n      max-width: 1120px;\n      margin: 0 auto;\n      line-height: 1.5;\n      -webkit-font-smoothing: antialiased;\n    }\n    #toastStack {\n      position: fixed; bottom: 20px; right: 20px; z-index: 9999;\n      display: flex; flex-direction: column; gap: 8px; max-width: 340px;\n    }\n    .toast {\n      padding: 11px 15px; border-radius: 10px; font-size: 0.82rem; font-weight: 500;\n      background: #18181b; border: 1px solid var(--border-hover); color: var(--text);\n      box-shadow: 0 10px 28px rgba(0,0,0,0.6); animation: fadeUp 0.2s ease;\n    }\n    .toast.ok { border-left: 3px solid var(--emerald); }\n    .toast.err { border-left: 3px solid var(--rose); }\n    .toast.info { border-left: 3px solid #a1a1aa; }\n    @keyframes fadeUp { from { opacity: 0; transform: translateY(8px); } to { opacity: 1; transform: translateY(0); } }\n\n    .header {\n      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px;\n      padding-bottom: 18px; border-bottom: 1px solid var(--border); margin-bottom: 20px;\n    }\n    .brand { display: flex; align-items: center; gap: 10px; }\n    .brand-mark {\n      width: 26px; height: 26px; border-radius: 7px; background: #fafafa; color: #09090b;\n      display: grid; place-items: center; font-weight: 700; font-size: 0.8rem; letter-spacing: -0.5px;\n    }\n    .brand-title { font-size: 1rem; font-weight: 600; letter-spacing: -0.02em; }\n    .status-chip {\n      display: inline-flex; align-items: center; gap: 7px;\n      padding: 5px 12px; border-radius: 999px; font-size: 0.76rem; font-weight: 500;\n      background: var(--panel); border: 1px solid var(--border); color: var(--muted);\n    }\n    .dot { width: 7px; height: 7px; border-radius: 50%; background: var(--dim); }\n    .dot.on { background: var(--emerald); box-shadow: 0 0 8px rgba(16,185,129,0.6); }\n\n    .metrics { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 20px; }\n    @media (max-width: 720px) { .metrics { grid-template-columns: repeat(2, 1fr); } }\n    .metric-box {\n      background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px;\n    }\n    .metric-label { font-size: 0.73rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; margin-bottom: 4px; }\n    .metric-val { font-size: 1.5rem; font-weight: 700; letter-spacing: -0.03em; }\n\n    .layout-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }\n    @media (max-width: 820px) { .layout-2 { grid-template-columns: 1fr; } }\n\n    .box {\n      background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 18px;\n    }\n    .box-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; gap: 8px; }\n    .box-title { font-size: 0.92rem; font-weight: 600; letter-spacing: -0.01em; }\n    .sub { font-size: 0.78rem; color: var(--muted); margin-bottom: 12px; }\n\n    label { display: block; font-size: 0.75rem; color: var(--muted); margin: 10px 0 5px; font-weight: 500; }\n    input, select, textarea {\n      width: 100%; padding: 9px 12px; border-radius: 9px;\n      border: 1px solid var(--border); background: var(--panel-elev);\n      color: var(--text); font-size: 0.85rem; outline: none; transition: border-color 0.15s;\n    }\n    input:focus, select:focus, textarea:focus { border-color: #71717a; }\n\n    .btn {\n      display: inline-flex; align-items: center; justify-content: center;\n      padding: 8px 14px; border-radius: 9px; border: 1px solid transparent;\n      font-size: 0.82rem; font-weight: 600; cursor: pointer; transition: all 0.15s;\n      background: var(--accent); color: var(--accent-text);\n    }\n    .btn:hover { opacity: 0.92; }\n    .btn:disabled { opacity: 0.4; cursor: not-allowed; }\n    .btn-sec { background: var(--panel-elev); border-color: var(--border); color: var(--text); }\n    .btn-sec:hover { border-color: var(--border-hover); }\n    .btn-danger { background: rgba(244,63,94,0.12); border-color: rgba(244,63,94,0.35); color: #fda4af; }\n    .btn-sm { padding: 5px 10px; font-size: 0.75rem; }\n    .btn-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 12px; }\n\n    .list-area {\n      max-height: 270px; overflow-y: auto; border: 1px solid var(--border);\n      border-radius: 10px; background: var(--bg); padding: 6px;\n    }\n    .gc-row {\n      display: flex; align-items: center; justify-content: space-between; gap: 10px;\n      padding: 8px 10px; border-radius: 8px; cursor: pointer; font-size: 0.83rem; margin: 0;\n    }\n    .gc-row:hover { background: var(--panel-elev); }\n    .gc-row input { width: auto; accent-color: #fafafa; }\n\n    .tpl-card {\n      display: flex; justify-content: space-between; align-items: flex-start; gap: 10px;\n      padding: 9px 11px; border-radius: 9px; background: var(--panel-elev);\n      border: 1px solid var(--border); margin-bottom: 6px; font-size: 0.81rem; color: #e4e4e7;\n    }\n    .q-item {\n      display: flex; justify-content: space-between; align-items: center;\n      padding: 7px 10px; border-bottom: 1px solid rgba(39,39,42,0.6); font-size: 0.8rem;\n    }\n    .q-item:last-child { border-bottom: none; }\n    .st-SENT { color: var(--emerald); font-weight: 600; font-size: 0.73rem; }\n    .st-SKIPPED { color: var(--amber); font-weight: 600; font-size: 0.73rem; }\n    .st-FAILED { color: var(--rose); font-weight: 600; font-size: 0.73rem; }\n    .st-QUEUED { color: var(--dim); font-size: 0.73rem; }\n\n    .log-row {\n      font-family: \'JetBrains Mono\', monospace; font-size: 0.74rem;\n      padding: 5px 6px; border-bottom: 1px solid rgba(39,39,42,0.5);\n    }\n    .log-ok { color: #6ee7b7; }\n    .log-warn { color: #fcd34d; }\n    .log-err { color: #fda4af; }\n    .log-info { color: #a1a1aa; }\n\n    .switch-line { display: flex; align-items: center; gap: 8px; margin-top: 12px; font-size: 0.81rem; color: #d4d4d8; }\n    .switch-line input { width: auto; accent-color: #fafafa; }\n    .hidden { display: none; }\n  </style>\n</head>\n<body>\n  <div id="toastStack"></div>\n\n  <header class="header">\n    <div class="brand">\n      <div class="brand-mark">N</div>\n      <span class="brand-title">NexaDM Outreach</span>\n    </div>\n    <div style="display:flex; align-items:center; gap:10px;">\n      <div class="status-chip">\n        <span id="connDot" class="dot"></span>\n        <span id="connText">Connecting...</span>\n      </div>\n      <button id="signOutBtn" class="btn btn-danger btn-sm hidden" onclick="logoutAccount()">Sign Out</button>\n    </div>\n  </header>\n\n  <section id="authSection" class="box hidden" style="margin-bottom:18px;">\n    <div class="box-head"><span class="box-title">Connect Telegram Account</span></div>\n    <div class="layout-2" style="margin-bottom:0;">\n      <div>\n        <label>Phone Number (with country code)</label>\n        <input id="phoneInp" placeholder="+919876543210" />\n        <div class="btn-row"><button id="sendOtpBtn" class="btn" onclick="sendOtp()">Send OTP</button></div>\n      </div>\n      <div>\n        <label>Verification Code</label>\n        <input id="otpInp" placeholder="Enter OTP" />\n        <label>2FA Password (Optional)</label>\n        <input id="twoFaInp" type="password" placeholder="Cloud Password" />\n        <div class="btn-row"><button id="verifyOtpBtn" class="btn" onclick="verifyOtp()">Verify & Connect</button></div>\n      </div>\n    </div>\n  </section>\n\n  <section class="metrics">\n    <div class="metric-box">\n      <div class="metric-label">Total Messaged</div>\n      <div class="metric-val" id="mEver">0</div>\n    </div>\n    <div class="metric-box">\n      <div class="metric-label">Current Round Sent</div>\n      <div class="metric-val" id="mSent" style="color:var(--emerald);">0</div>\n    </div>\n    <div class="metric-box">\n      <div class="metric-label">Skipped / Failed</div>\n      <div class="metric-val" id="mErr" style="color:var(--amber);">0</div>\n    </div>\n    <div class="metric-box">\n      <div class="metric-label">GC Queue</div>\n      <div class="metric-val" id="mGC">0 / 0</div>\n    </div>\n  </section>\n\n  <section class="layout-2">\n    <div class="box">\n      <div class="box-head">\n        <span class="box-title">1. Target Groups (<span id="selCount">0</span> selected)</span>\n        <div style="display:flex; gap:6px;">\n          <button class="btn btn-sec btn-sm" onclick="loadGroups()">Refresh</button>\n          <button class="btn btn-sec btn-sm" onclick="selectAllGCs(true)">All</button>\n          <button class="btn btn-sec btn-sm" onclick="selectAllGCs(false)">None</button>\n        </div>\n      </div>\n      <div class="sub">Select one or more groups. The engine picks up to 100 genuine active members per group (ignoring bots and admins) and rotates automatically.</div>\n      <div id="gcBox" class="list-area">Loading groups...</div>\n    </div>\n\n    <div class="box">\n      <div class="box-head"><span class="box-title">2. Message Templates & Timing</span></div>\n      <div class="sub">Add message variations below. Use <code>{name}</code> to insert the user\'s first name.</div>\n\n      <div id="tplContainer" style="max-height:135px; overflow-y:auto; margin-bottom:8px;"></div>\n\n      <textarea id="newTplInp" rows="2" placeholder="Write another message variation..."></textarea>\n      <button class="btn btn-sec btn-sm" style="margin-top:6px;" onclick="addTemplate()">+ Add Variation</button>\n\n      <div style="display:flex; gap:10px; margin-top:6px;">\n        <div style="flex:1;">\n          <label>Users Per GC</label>\n          <input id="perGcInp" type="number" value="100" min="1" max="250" />\n        </div>\n        <div style="flex:1;">\n          <label>Interval</label>\n          <input id="delayValInp" type="number" step="0.5" value="1" min="1" />\n        </div>\n        <div style="flex:1;">\n          <label>Unit</label>\n          <select id="delayUnitSel">\n            <option value="minutes" selected>Minutes</option>\n            <option value="seconds">Seconds</option>\n          </select>\n        </div>\n      </div>\n\n      <div class="switch-line">\n        <input type="checkbox" id="typingChk" checked />\n        <label for="typingChk" style="margin:0;">Human Typing Indicator Bypass</label>\n      </div>\n\n      <div class="btn-row">\n        <button id="startBtn" class="btn" onclick="startCampaign()">Start Campaign</button>\n        <button id="stopBtn" class="btn btn-danger" onclick="stopCampaign()" disabled>Stop</button>\n        <button class="btn btn-sec" onclick="resetHistory()">Reset History</button>\n      </div>\n      <div id="statusBar" style="margin-top:12px; font-size:0.8rem; color:var(--muted);">Status: Ready</div>\n    </div>\n  </section>\n\n  <section class="layout-2">\n    <div class="box">\n      <div class="box-head"><span class="box-title">Active Queue (<span id="qCount">0</span>)</span></div>\n      <div id="queueBox" class="list-area">No users queued.</div>\n    </div>\n    <div class="box">\n      <div class="box-head"><span class="box-title">Delivery Log</span></div>\n      <div id="logBox" class="list-area">Waiting to start...</div>\n    </div>\n  </section>\n\n<script>\nlet templates = [\n  "@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣",\n  "Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣"\n];\nlet groupsData = [];\nlet selectedIds = new Set();\n\nfunction toast(msg, type = \'info\') {\n  const stack = document.getElementById(\'toastStack\');\n  const el = document.createElement(\'div\');\n  el.className = `toast ${type}`;\n  el.textContent = msg;\n  stack.appendChild(el);\n  setTimeout(() => { el.style.opacity = \'0\'; setTimeout(() => el.remove(), 250); }, 3200);\n}\n\nfunction renderTemplates() {\n  document.getElementById(\'tplContainer\').innerHTML = templates.map((t, i) => `\n    <div class="tpl-card">\n      <span>${t}</span>\n      <button class="btn btn-danger btn-sm" style="padding:2px 7px;" onclick="delTemplate(${i})">✕</button>\n    </div>\n  `).join(\'\');\n}\n\nfunction addTemplate() {\n  const v = document.getElementById(\'newTplInp\').value.trim();\n  if (!v) { toast(\'Enter message text first\', \'err\'); return; }\n  templates.push(v);\n  document.getElementById(\'newTplInp\').value = \'\';\n  renderTemplates();\n  toast(\'Template added\', \'ok\');\n}\n\nfunction delTemplate(i) {\n  if (templates.length <= 1) { toast(\'Keep at least 1 message\', \'err\'); return; }\n  templates.splice(i, 1);\n  renderTemplates();\n}\n\nfunction renderGroups() {\n  document.getElementById(\'selCount\').textContent = selectedIds.size;\n  const box = document.getElementById(\'gcBox\');\n  if (!groupsData.length) {\n    box.innerHTML = \'<div style="padding:10px; color:#71717a; font-size:0.8rem;">No groups found.</div>\';\n    return;\n  }\n  box.innerHTML = groupsData.map(g => `\n    <label class="gc-row">\n      <span style="display:flex; align-items:center; gap:9px;">\n        <input type="checkbox" ${selectedIds.has(g.id) ? \'checked\' : \'\'} onchange="onToggleGC(${g.id}, this.checked)" />\n        <span>${g.title}</span>\n      </span>\n      <span style="color:#71717a; font-size:0.74rem;">${g.members_count || \'\'}</span>\n    </label>\n  `).join(\'\');\n}\n\nfunction onToggleGC(id, checked) {\n  if (checked) selectedIds.add(id);\n  else selectedIds.delete(id);\n  document.getElementById(\'selCount\').textContent = selectedIds.size;\n}\n\nfunction selectAllGCs(all) {\n  selectedIds.clear();\n  if (all) groupsData.forEach(g => selectedIds.add(g.id));\n  renderGroups();\n}\n\nasync function loadGroups() {\n  const r = await fetch(\'/api/groups\');\n  const d = await r.json();\n  if (!d.ok) { toast(d.error || \'Failed to load groups\', \'err\'); return; }\n  groupsData = d.groups || [];\n  renderGroups();\n  toast(`Loaded ${groupsData.length} groups`, \'ok\');\n}\n\nasync function sendOtp() {\n  const phone = document.getElementById(\'phoneInp\').value.trim();\n  const btn = document.getElementById(\'sendOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Sending...\';\n  try {\n    const r = await fetch(\'/api/auth/send_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({phone})\n    });\n    const d = await r.json();\n    toast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  } finally {\n    btn.disabled = false; btn.textContent = \'Send OTP\';\n  }\n}\n\nasync function verifyOtp() {\n  const code = document.getElementById(\'otpInp\').value.trim();\n  const password = document.getElementById(\'twoFaInp\').value.trim();\n  const btn = document.getElementById(\'verifyOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Verifying...\';\n  try {\n    const r = await fetch(\'/api/auth/verify_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({code, password})\n    });\n    const d = await r.json();\n    if (d.ok) {\n      toast(d.message, \'ok\');\n      document.getElementById(\'otpInp\').value = \'\';\n      document.getElementById(\'twoFaInp\').value = \'\';\n      syncStatus();\n      loadGroups();\n    } else {\n      toast(d.error, \'err\');\n    }\n  } finally {\n    btn.disabled = false; btn.textContent = \'Verify & Connect\';\n  }\n}\n\nasync function logoutAccount() {\n  const r = await fetch(\'/api/auth/logout\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message || \'Signed out\', \'info\');\n  syncStatus();\n}\n\nasync function startCampaign() {\n  if (!selectedIds.size) { toast(\'Select at least 1 group first\', \'err\'); return; }\n  const r = await fetch(\'/api/start_campaign\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({\n      group_ids: Array.from(selectedIds),\n      messages: templates,\n      per_gc_limit: document.getElementById(\'perGcInp\').value,\n      delay_value: document.getElementById(\'delayValInp\').value,\n      delay_unit: document.getElementById(\'delayUnitSel\').value,\n      typing_sim: document.getElementById(\'typingChk\').checked\n    })\n  });\n  const d = await r.json();\n  toast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  syncStatus();\n}\n\nasync function stopCampaign() {\n  const r = await fetch(\'/api/stop_campaign\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message, \'info\');\n  syncStatus();\n}\n\nasync function resetHistory() {\n  const r = await fetch(\'/api/reset_history\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message, \'ok\');\n  syncStatus();\n}\n\nasync function syncStatus() {\n  try {\n    const r = await fetch(\'/api/status\');\n    const d = await r.json();\n    const dot = document.getElementById(\'connDot\');\n    const txt = document.getElementById(\'connText\');\n    const authSec = document.getElementById(\'authSection\');\n    const outBtn = document.getElementById(\'signOutBtn\');\n\n    if (d.authorized) {\n      dot.className = \'dot on\';\n      txt.textContent = `${d.user.name || \'Connected\'} (+${d.user.phone})`;\n      authSec.classList.add(\'hidden\');\n      outBtn.classList.remove(\'hidden\');\n    } else {\n      dot.className = \'dot\';\n      txt.textContent = \'Not Connected\';\n      authSec.classList.remove(\'hidden\');\n      outBtn.classList.add(\'hidden\');\n    }\n\n    document.getElementById(\'mEver\').textContent = d.stats.ever_sent;\n    document.getElementById(\'mSent\').textContent = d.stats.round_sent;\n    document.getElementById(\'mErr\').textContent = d.stats.round_err;\n\n    const w = d.worker;\n    document.getElementById(\'mGC\').textContent = `${w.gc_index} / ${w.gc_total}`;\n    document.getElementById(\'statusBar\').textContent = `Status: ${w.status_text}`;\n    document.getElementById(\'startBtn\').disabled = Boolean(w.running);\n    document.getElementById(\'stopBtn\').disabled = !w.running;\n\n    const q = d.queue || [];\n    document.getElementById(\'qCount\').textContent = q.length;\n    document.getElementById(\'queueBox\').innerHTML = !q.length\n      ? \'<div style="padding:10px; color:#71717a; font-size:0.8rem;">No users queued.</div>\'\n      : q.map(u => `\n        <div class="q-item">\n          <span>@${u.username} <span style="color:#71717a;">(${u.first_name})</span></span>\n          <span class="st-${u.status}">${u.status}</span>\n        </div>\n      `).join(\'\');\n\n    const logs = w.logs || [];\n    if (logs.length) {\n      document.getElementById(\'logBox\').innerHTML = logs.map(l =>\n        `<div class="log-row log-${l.level}">[${l.ts}] ${l.msg}</div>`\n      ).join(\'\');\n    }\n  } catch (e) {}\n}\n\nrenderTemplates();\nsyncStatus();\nloadGroups();\nsetInterval(syncStatus, 2000);\n</script>\n</body>\n</html>'

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=PORT, debug=False)
