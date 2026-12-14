#!/usr/bin/env python3
"""
NexaDM Studio v3 — 2-Stage Contact Sync + Outreach Engine
- Dedicated Full-Screen Login Gate: shows clean Login Screen first; unlocks full Studio Workspace only after Telegram authorization
- Two-Stage Execution Pipeline:
  1. Stage 1 (Auto-Add to Contacts): Picks up to 100 genuine active users (excluding bots & admins) from selected GCs and adds each one to Telegram Contacts (`AddContactRequest`) with live queue tracking
  2. Stage 2 (1-Minute Interval Messaging): Messages those added contacts sequentially with a 1-minute (configurable) interval and human typing indicator
- Sleek glassmorphic studio UI matching the earlier channel forwarder aesthetic, zero browser alerts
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
from telethon.tl.functions.contacts import AddContactRequest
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
DB_PATH = str(DATA_DIR / "dm_studio_v3.db")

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
            contact_added INTEGER DEFAULT 0,
            status TEXT DEFAULT 'PICKED',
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
            "INSERT INTO campaign_queue (user_id, username, first_name, source_gc, contact_added, status, detail) VALUES (?, ?, ?, ?, 0, 'PICKED', 'Ready')",
            (u["user_id"], u["username"], u["first_name"], source_gc),
        )
    conn.commit()
    conn.close()


def db_update_queue_item(user_id: int, status: str, detail: str, contact_added: int | None = None):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if contact_added is not None:
        c.execute(
            "UPDATE campaign_queue SET status = ?, detail = ?, contact_added = ? WHERE user_id = ?",
            (status, detail, contact_added, user_id),
        )
    else:
        c.execute(
            "UPDATE campaign_queue SET status = ?, detail = ? WHERE user_id = ?",
            (status, detail, user_id),
        )
    conn.commit()
    conn.close()


def db_get_queue(limit: int = 200) -> list[dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "SELECT user_id, username, first_name, source_gc, contact_added, status, detail FROM campaign_queue ORDER BY id ASC LIMIT ?",
        (limit,),
    )
    rows = [
        {
            "user_id": r[0],
            "username": r[1],
            "first_name": r[2],
            "source_gc": r[3],
            "contact_added": bool(r[4]),
            "status": r[5],
            "detail": r[6],
        }
        for r in c.fetchall()
    ]
    conn.close()
    return rows


def db_stats() -> dict:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM messaged_users")
    ever_sent = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue WHERE contact_added = 1")
    contacts_added = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue WHERE status = 'SENT'")
    round_sent = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM campaign_queue WHERE status IN ('FAILED', 'SKIPPED')")
    round_err = c.fetchone()[0]
    conn.close()
    return {
        "ever_sent": ever_sent,
        "contacts_added": contacts_added,
        "round_sent": round_sent,
        "round_err": round_err,
    }


# ── Telethon Client & Worker State ────────────────────────────────────────────
client: TelegramClient | None = None
auth_state: dict[str, str] = {}

worker_lock = threading.Lock()
worker_state = {
    "running": False,
    "stop_requested": False,
    "stage": "Idle",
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
        worker_state["logs"] = worker_state["logs"][:220]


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

        fname = (getattr(sender, "first_name", None) or "").strip() or uname
        lname = (getattr(sender, "last_name", None) or "").strip()
        candidates[uid] = {
            "user_id": uid,
            "username": uname,
            "first_name": fname,
            "last_name": lname,
            "entity": sender,
        }

        if len(candidates) >= limit_users * 2:
            break

    pool = list(candidates.values())
    random.shuffle(pool)
    return pool[:limit_users]


async def interruptible_sleep(seconds: float):
    slept = 0.0
    while slept < seconds:
        with worker_lock:
            if worker_state["stop_requested"]:
                break
        step = min(1.0, seconds - slept)
        await asyncio.sleep(step)
        slept += step


async def contact_then_dm_worker(
    group_ids: list[int],
    messages: list[str],
    per_gc_limit: int = 100,
    contact_delay: float = 1.5,
    dm_delay_seconds: float = 60.0,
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
            worker_state["status_text"] = "Starting 2-Stage Pipeline..."

        push_log(f"Started 2-Stage Pipeline across {len(group_ids)} GC(s) | {per_gc_limit} users/GC | DM Gap {dm_delay_seconds:.0f}s", "ok")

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

            # ── STAGE 1: PICK 100 GENUINE USERS & ADD TO CONTACTS ──────────────
            with worker_lock:
                worker_state["stage"] = "Stage 1: Contact Sync"
                worker_state["current_gc"] = gc_title
                worker_state["status_text"] = f"[GC {g_idx}/{len(group_ids)}] Picking genuine users in '{gc_title}'..."

            push_log(f"[GC {g_idx}/{len(group_ids)}] Picking {per_gc_limit} genuine users from '{gc_title}'...", "info")
            already_ids = db_get_messaged_ids()
            picked = await fetch_genuine_users_from_gc(tg, gc_entity, per_gc_limit, already_ids, me_id)

            if not picked:
                push_log(f"No new genuine users left in '{gc_title}'. Moving to next GC...", "warn")
                continue

            db_add_queue_batch(gc_title, picked)
            push_log(f"Stage 1: Adding {len(picked)} picked users to Telegram Contacts...", "info")

            with worker_lock:
                worker_state["progress_current"] = 0
                worker_state["progress_total"] = len(picked)

            added_list = []
            for idx, u in enumerate(picked, start=1):
                with worker_lock:
                    if worker_state["stop_requested"]:
                        break
                    worker_state["progress_current"] = idx
                    worker_state["status_text"] = f"[Stage 1: Contacts] Adding @{u['username']} ({idx}/{len(picked)})"

                try:
                    input_user = await tg.get_input_entity(u["entity"])
                    await tg(
                        AddContactRequest(
                            id=input_user,
                            first_name=u["first_name"],
                            last_name=u["last_name"],
                            phone="",
                            add_phone_privacy_exception=False,
                        )
                    )
                    db_update_queue_item(u["user_id"], "CONTACT_ADDED", "In Contacts", contact_added=1)
                    added_list.append(u)
                    push_log(f"[Contact {idx}/{len(picked)}] Added @{u['username']} to contacts", "ok")
                except errors.FloodWaitError as fw:
                    wait_s = int(fw.seconds) + 3
                    push_log(f"Contact FloodWait {fw.seconds}s -> waiting {wait_s}s...", "warn")
                    await interruptible_sleep(wait_s)
                    added_list.append(u)
                except Exception as c_err:
                    # Keep in list even if already in contacts or restricted so Stage 2 still attempts DM
                    db_update_queue_item(u["user_id"], "CONTACT_ADDED", "Queued for DM", contact_added=1)
                    added_list.append(u)
                    push_log(f"[Contact {idx}/{len(picked)}] @{u['username']} ({str(c_err)[:35]})", "info")

                if idx < len(picked):
                    await interruptible_sleep(max(0.8, contact_delay))

            with worker_lock:
                if worker_state["stop_requested"]:
                    break

            # ── STAGE 2: SEND DMs TO ADDED CONTACTS (1 MIN GAP) ──────────────
            with worker_lock:
                worker_state["stage"] = "Stage 2: Messaging"
                worker_state["progress_current"] = 0
                worker_state["progress_total"] = len(added_list)

            push_log(f"Stage 2: Starting DMs to {len(added_list)} contacts (Gap: {dm_delay_seconds:.0f}s)...", "ok")

            for u_idx, u in enumerate(added_list, start=1):
                with worker_lock:
                    if worker_state["stop_requested"]:
                        push_log("Stopped by user.", "warn")
                        break
                    worker_state["progress_current"] = u_idx
                    worker_state["status_text"] = f"[Stage 2: DM] Messaging @{u['username']} ({u_idx}/{len(added_list)})"

                msg_text = random.choice(messages).replace("{name}", u["first_name"]).replace("{username}", "@" + u["username"])

                try:
                    peer = u["entity"]
                    if typing_sim:
                        async with tg.action(peer, "typing"):
                            await asyncio.sleep(random.uniform(0.8, 1.5))

                    await tg.send_message(peer, msg_text)
                    db_mark_messaged(u["user_id"], u["username"], u["first_name"], gc_title)
                    db_update_queue_item(u["user_id"], "SENT", "Delivered")
                    push_log(f"[DM {u_idx}/{len(added_list)}] Sent -> @{u['username']}", "ok")

                except errors.FloodWaitError as fw:
                    wait_s = int(fw.seconds) + 3
                    db_update_queue_item(u["user_id"], "SKIPPED", f"Wait {fw.seconds}s")
                    push_log(f"Wait {fw.seconds}s -> waiting {wait_s}s and continuing...", "warn")
                    await interruptible_sleep(wait_s)

                except errors.PeerFloodError:
                    db_update_queue_item(u["user_id"], "SKIPPED", "Skipped (limit)")
                    push_log(f"[DM {u_idx}/{len(added_list)}] Skipped @{u['username']} -> continuing...", "warn")

                except (errors.UserPrivacyRestrictedError, errors.UserIsBlockedError, errors.InputUserDeactivatedError):
                    db_update_queue_item(u["user_id"], "SKIPPED", "Privacy/Blocked")
                    push_log(f"[DM {u_idx}/{len(added_list)}] Skipped @{u['username']} (Privacy)", "warn")

                except Exception as e:
                    err_s = str(e)[:55]
                    db_update_queue_item(u["user_id"], "FAILED", err_s)
                    push_log(f"[DM {u_idx}/{len(added_list)}] Failed @{u['username']} -> {err_s}", "err")

                if u_idx < len(added_list):
                    with worker_lock:
                        if worker_state["stop_requested"]:
                            break
                        worker_state["status_text"] = f"Waiting {int(dm_delay_seconds)}s before next contact..."
                    await interruptible_sleep(dm_delay_seconds)

            with worker_lock:
                if worker_state["stop_requested"]:
                    break

            if g_idx < len(group_ids):
                push_log(f"Completed '{gc_title}'. Moving to next GC...", "info")
                await interruptible_sleep(3.0)

    except Exception as fatal:
        push_log(f"Error: {fatal}", "err")
    finally:
        with worker_lock:
            worker_state["running"] = False
            worker_state["stage"] = "Idle"
            if not worker_state["stop_requested"]:
                worker_state["status_text"] = "Completed"
        push_log("Pipeline finished.", "ok")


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

    return jsonify({**auth, "stats": db_stats(), "queue": db_get_queue(200), "worker": w})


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
        return jsonify({"ok": True, "message": "OTP sent to your Telegram"})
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
            return jsonify({"ok": False, "need_2fa": True, "error": "2FA Cloud Password required"}), 400
        push_log("Account authorized.", "ok")
        return jsonify({"ok": True, "message": "Login successful"})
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
    contact_delay = float(data.get("contact_delay") or 1.5)
    delay_val = float(data.get("delay_value") or 1.0)
    delay_unit = (data.get("delay_unit") or "minutes").strip().lower()
    typing_sim = bool(data.get("typing_sim", True))

    if not group_ids:
        return jsonify({"ok": False, "error": "Select at least 1 GC"}), 400
    if not messages:
        return jsonify({"ok": False, "error": "Add at least 1 message"}), 400

    dm_delay_seconds = delay_val * 60.0 if delay_unit == "minutes" else delay_val
    dm_delay_seconds = max(3.0, dm_delay_seconds)

    with worker_lock:
        if worker_state["running"]:
            return jsonify({"ok": False, "error": "Already running"}), 400
        worker_state["running"] = True
        worker_state["stop_requested"] = False

    asyncio.run_coroutine_threadsafe(
        contact_then_dm_worker(
            group_ids=[int(x) for x in group_ids],
            messages=messages,
            per_gc_limit=max(1, min(per_gc_limit, 250)),
            contact_delay=max(0.8, contact_delay),
            dm_delay_seconds=dm_delay_seconds,
            typing_sim=typing_sim,
        ),
        tg_loop,
    )
    return jsonify({"ok": True, "message": f"Started 2-Stage Pipeline ({len(group_ids)} GC)"})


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
    push_log("Cleared seen history.", "info")
    return jsonify({"ok": True, "message": "History cleared"})

HTML_TEMPLATE = '<!DOCTYPE html>\n<html lang="en">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>PulseStream Outreach Studio</title>\n  <style>\n    :root {\n      --bg: #06080d;\n      --surface: rgba(15, 20, 32, 0.9);\n      --surface-2: #0d1320;\n      --border: rgba(148, 163, 184, 0.14);\n      --text: #f8fafc;\n      --muted: #94a3b8;\n      --accent: #6366f1;\n      --accent-2: #22d3ee;\n      --ok: #10b981;\n      --err: #ef4444;\n      --warn: #f59e0b;\n    }\n    * { box-sizing: border-box; margin: 0; padding: 0; font-family: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }\n    body {\n      background: radial-gradient(circle at 12% 8%, rgba(99,102,241,0.16), transparent 38%),\n                  radial-gradient(circle at 88% 12%, rgba(34,211,238,0.12), transparent 40%),\n                  var(--bg);\n      color: var(--text); padding: 16px; max-width: 1120px; margin: 0 auto; min-height: 100vh;\n    }\n    #toastStack {\n      position: fixed; top: 18px; right: 18px; z-index: 9999;\n      display: flex; flex-direction: column; gap: 8px; max-width: 340px;\n    }\n    .toast {\n      padding: 11px 15px; border-radius: 12px; font-size: 0.83rem; font-weight: 500;\n      background: rgba(15, 23, 42, 0.96); border: 1px solid var(--border);\n      box-shadow: 0 12px 30px rgba(0,0,0,0.5); backdrop-filter: blur(12px);\n      animation: fadeIn 0.2s ease;\n    }\n    .toast.ok { border-color: rgba(16,185,129,0.5); color: #6ee7b7; }\n    .toast.err { border-color: rgba(239,68,68,0.5); color: #fca5a5; }\n    .toast.info { border-color: rgba(99,102,241,0.5); color: #c7d2fe; }\n    @keyframes fadeIn { from { opacity: 0; transform: translateY(-6px); } to { opacity: 1; transform: translateY(0); } }\n\n    /* Dedicated Full-Screen Login View */\n    .login-shell {\n      min-height: 86vh; display: flex; align-items: center; justify-content: center; padding: 16px;\n    }\n    .login-card {\n      width: 100%; max-width: 440px; background: var(--surface); border: 1px solid var(--border);\n      border-radius: 20px; padding: 28px; backdrop-filter: blur(16px);\n      box-shadow: 0 24px 60px rgba(0,0,0,0.55);\n    }\n    .login-head { display: flex; align-items: center; gap: 12px; margin-bottom: 18px; }\n    .logo-mark {\n      width: 34px; height: 34px; border-radius: 10px;\n      background: linear-gradient(135deg, var(--accent), var(--accent-2));\n      display: grid; place-items: center; font-weight: 800; font-size: 0.95rem; color: #fff;\n    }\n    .login-title { font-size: 1.2rem; font-weight: 700; }\n    .login-sub { font-size: 0.8rem; color: var(--muted); margin-bottom: 16px; line-height: 1.45; }\n\n    /* Studio Workspace */\n    .nav {\n      display: flex; justify-content: space-between; align-items: center;\n      padding: 14px 18px; border-radius: 16px; background: var(--surface);\n      border: 1px solid var(--border); backdrop-filter: blur(14px); margin-bottom: 16px; flex-wrap: wrap; gap: 10px;\n    }\n    .brand { display: flex; align-items: center; gap: 10px; }\n    .brand-name { font-size: 1.08rem; font-weight: 700; }\n    .badge {\n      padding: 6px 12px; border-radius: 999px; font-size: 0.76rem; font-weight: 600;\n      background: rgba(99,102,241,0.14); border: 1px solid rgba(99,102,241,0.35); color: #c7d2fe;\n    }\n    .badge.ok { background: rgba(16,185,129,0.14); border-color: rgba(16,185,129,0.4); color: #6ee7b7; }\n    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 16px; }\n    .kpi { background: var(--surface); border: 1px solid var(--border); border-radius: 14px; padding: 13px 15px; }\n    .kpi-num { font-size: 1.4rem; font-weight: 800; margin-bottom: 2px; }\n    .kpi-lbl { font-size: 0.74rem; color: var(--muted); }\n    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 14px; margin-bottom: 16px; }\n    .panel { background: var(--surface); border: 1px solid var(--border); border-radius: 16px; padding: 16px; }\n    .panel-hd { display: flex; justify-content: space-between; align-items: center; font-size: 0.96rem; font-weight: 700; margin-bottom: 8px; color: #f1f5f9; gap: 8px; }\n    .hint { font-size: 0.76rem; color: var(--muted); line-height: 1.45; margin-bottom: 10px; }\n    label { display: block; font-size: 0.77rem; color: var(--muted); margin: 9px 0 4px; font-weight: 500; }\n    input, select, textarea {\n      width: 100%; padding: 9px 12px; border-radius: 10px;\n      border: 1px solid rgba(148,163,184,0.2); background: var(--surface-2);\n      color: var(--text); font-size: 0.87rem; outline: none;\n    }\n    input:focus, select:focus, textarea:focus { border-color: var(--accent); }\n    button {\n      margin-top: 10px; padding: 9px 14px; border-radius: 10px; border: none;\n      background: linear-gradient(135deg, var(--accent), #4f46e5); color: #fff;\n      font-weight: 600; font-size: 0.84rem; cursor: pointer;\n    }\n    button:disabled { opacity: 0.45; cursor: not-allowed; }\n    button.ok { background: linear-gradient(135deg, var(--ok), #059669); }\n    button.err { background: linear-gradient(135deg, var(--err), #dc2626); }\n    button.sec { background: rgba(148,163,184,0.12); border: 1px solid var(--border); color: var(--text); }\n    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }\n    .list-box { max-height: 280px; overflow-y: auto; border-radius: 11px; border: 1px solid var(--border); background: var(--surface-2); padding: 8px; }\n    .gc-item {\n      display: flex; align-items: center; justify-content: space-between; gap: 8px;\n      padding: 7px 9px; border-radius: 8px; cursor: pointer; font-size: 0.82rem; margin: 0;\n    }\n    .gc-item:hover { background: rgba(99,102,241,0.1); }\n    .gc-item input { width: auto; accent-color: var(--accent); }\n    .item-row { display: flex; justify-content: space-between; align-items: center; padding: 7px 8px; border-bottom: 1px solid rgba(148,163,184,0.08); font-size: 0.8rem; gap: 8px; }\n    .item-row:last-child { border-bottom: none; }\n    .st-SENT { color: #34d399; font-weight: 700; font-size: 0.73rem; }\n    .st-CONTACT_ADDED { color: #38bdf8; font-weight: 700; font-size: 0.73rem; }\n    .st-SKIPPED { color: #fbbf24; font-weight: 700; font-size: 0.73rem; }\n    .st-FAILED { color: #f87171; font-weight: 700; font-size: 0.73rem; }\n    .st-PICKED { color: #94a3b8; font-weight: 600; font-size: 0.73rem; }\n    .tpl-chip { display: flex; justify-content: space-between; align-items: center; gap: 8px; padding: 8px 10px; border-radius: 9px; background: rgba(99,102,241,0.09); border: 1px solid rgba(99,102,241,0.25); margin-bottom: 6px; font-size: 0.8rem; }\n    .log-line { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.75rem; padding: 4px 2px; border-bottom: 1px solid rgba(148,163,184,0.07); }\n    .log-ok { color: #6ee7b7; }\n    .log-warn { color: #fcd34d; }\n    .log-err { color: #fca5a5; }\n    .log-info { color: #cbd5e1; }\n    .toggle-line { display: flex; align-items: center; gap: 8px; margin-top: 10px; font-size: 0.81rem; color: #cbd5e1; }\n    .toggle-line input { width: auto; accent-color: var(--ok); }\n    .hidden { display: none !important; }\n  </style>\n</head>\n<body>\n  <div id="toastStack"></div>\n\n  <!-- 1. DEDICATED LOGIN VIEW (Visible Only When Logged Out) -->\n  <div id="loginView" class="login-shell">\n    <div class="login-card">\n      <div class="login-head">\n        <div class="logo-mark">PS</div>\n        <div>\n          <div class="login-title">PulseStream Studio</div>\n          <div style="font-size:0.75rem; color:#94a3b8;">Account Authorization Required</div>\n        </div>\n      </div>\n      <div class="login-sub">Apna Telegram account login karein. Login hote hi saare joined GCs, Contact Sync, aur Automated Messaging features khul jayenge.</div>\n\n      <label>Phone Number (with country code)</label>\n      <input id="phoneInp" placeholder="+919876543210" />\n      <button id="sendOtpBtn" style="width:100%;" onclick="sendOtp()">Send OTP Code</button>\n\n      <div style="margin-top:14px; padding-top:14px; border-top:1px solid var(--border);">\n        <label>Verification OTP Code</label>\n        <input id="codeInp" placeholder="Enter Telegram OTP" />\n        <label>2FA Password (Optional)</label>\n        <input id="passInp" type="password" placeholder="2FA Cloud Password" />\n        <button id="verifyOtpBtn" class="ok" style="width:100%;" onclick="verifyOtp()">Verify & Open Studio</button>\n      </div>\n    </div>\n  </div>\n\n  <!-- 2. FULL STUDIO WORKSPACE (Visible Only After Login) -->\n  <div id="studioView" class="hidden">\n    <div class="nav">\n      <div class="brand">\n        <div class="logo-mark">PS</div>\n        <div class="brand-name">PulseStream Outreach Studio</div>\n      </div>\n      <div class="row" style="margin-top:0;">\n        <span id="stageBadge" class="badge">Stage: Idle</span>\n        <span id="sessionBadge" class="badge ok">Connected</span>\n        <button class="err" style="margin-top:0; padding:6px 11px; font-size:0.77rem;" onclick="logoutAccount()">Sign Out</button>\n      </div>\n    </div>\n\n    <div class="kpis">\n      <div class="kpi"><div class="kpi-num" id="kContacts" style="color:#38bdf8;">0</div><div class="kpi-lbl">Added to Contacts</div></div>\n      <div class="kpi"><div class="kpi-num" id="kSent" style="color:#34d399;">0</div><div class="kpi-lbl">Messages Sent (Round)</div></div>\n      <div class="kpi"><div class="kpi-num" id="kEver">0</div><div class="kpi-lbl">Total Messaged (Unique)</div></div>\n      <div class="kpi"><div class="kpi-num" id="kGC" style="color:#fbbf24;">0 / 0</div><div class="kpi-lbl">GC Progress</div></div>\n    </div>\n\n    <div class="grid-2">\n      <!-- Left: Joined GCs Multi-Select -->\n      <div class="panel">\n        <div class="panel-hd">\n          <span>1. Joined Group Chats (<span id="selCount">0</span> selected)</span>\n          <div class="row" style="margin-top:0;">\n            <button class="sec" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="loadGroups()">Refresh</button>\n            <button class="sec" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="selectAllGCs(true)">Select All</button>\n            <button class="sec" style="margin-top:0; padding:5px 10px; font-size:0.75rem;" onclick="selectAllGCs(false)">Clear</button>\n          </div>\n        </div>\n        <div class="hint">Engine pehle har selected GC se <b>100 genuine users</b> (bots & admins ignore karke) utha kar aapke <b>Contacts</b> mein add karega, aur phir unhi contacts ko 1-1 minute ke gap se message bhejega.</div>\n        <div id="gcBox" class="list-box">Loading joined GCs...</div>\n      </div>\n\n      <!-- Right: Message Templates & 2-Stage Timing -->\n      <div class="panel">\n        <div class="panel-hd"><span>2. Message Templates & 2-Stage Timing</span></div>\n        <div class="hint">Alag-alag messages add karein — har contact ko randomly variation jayega. <code>{name}</code> se user ka naam auto-fill hoga.</div>\n\n        <div id="tplContainer" style="max-height:130px; overflow-y:auto; margin-bottom:8px;"></div>\n\n        <textarea id="newTplInp" rows="2" placeholder="Naya message likhein..."></textarea>\n        <button class="sec" style="margin-top:6px; padding:6px 12px; font-size:0.78rem;" onclick="addTemplate()">+ Add Message Variation</button>\n\n        <div style="display:flex; gap:8px; margin-top:8px;">\n          <div style="flex:1;">\n            <label>Users / GC</label>\n            <input id="perGcInp" type="number" value="100" min="1" max="250" />\n          </div>\n          <div style="flex:1;">\n            <label>Contact Add Gap (s)</label>\n            <input id="contactDelayInp" type="number" step="0.5" value="1.5" min="1" />\n          </div>\n          <div style="flex:1;">\n            <label>DM Gap</label>\n            <input id="delayValInp" type="number" step="0.5" value="1" min="1" />\n          </div>\n          <div style="flex:1;">\n            <label>Unit</label>\n            <select id="delayUnitSel">\n              <option value="minutes" selected>Minutes</option>\n              <option value="seconds">Seconds</option>\n            </select>\n          </div>\n        </div>\n\n        <div class="toggle-line">\n          <input type="checkbox" id="typingChk" checked />\n          <label for="typingChk" style="margin:0;">Human Typing Indicator Bypass</label>\n        </div>\n\n        <div class="row">\n          <button id="startBtn" class="ok" onclick="startCampaign()">Start Contact Sync & DM</button>\n          <button id="stopBtn" class="err" onclick="stopCampaign()" disabled>Stop</button>\n          <button class="sec" onclick="resetHistory()">Reset Seen History</button>\n        </div>\n        <div id="liveStatus" style="margin-top:10px; font-size:0.82rem; color:#38bdf8;">Status: Ready</div>\n      </div>\n    </div>\n\n    <div class="grid-2">\n      <div class="panel">\n        <div class="panel-hd"><span>Picked Users & Contact Sync Queue (<span id="qCount">0</span>)</span></div>\n        <div id="queueBox" class="list-box">No users picked yet.</div>\n      </div>\n      <div class="panel">\n        <div class="panel-hd"><span>Live Contact & DM Activity Stream</span></div>\n        <div id="streamBox" class="list-box">Ready.</div>\n      </div>\n    </div>\n  </div>\n\n<script>\nlet templates = [\n  "@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active & Trusted Community!",\n  "Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀"\n];\nlet groupsData = [];\nlet selectedIds = new Set();\nlet wasAuthorized = false;\n\nfunction toast(msg, type = \'info\') {\n  const stack = document.getElementById(\'toastStack\');\n  const el = document.createElement(\'div\');\n  el.className = `toast ${type}`;\n  el.textContent = msg;\n  stack.appendChild(el);\n  setTimeout(() => { el.style.opacity = \'0\'; setTimeout(() => el.remove(), 250); }, 3200);\n}\n\nfunction renderTemplates() {\n  document.getElementById(\'tplContainer\').innerHTML = templates.map((t, i) => `\n    <div class="tpl-chip">\n      <span>${t}</span>\n      <button class="err" style="margin-top:0; padding:3px 7px; font-size:0.7rem;" onclick="delTemplate(${i})">✕</button>\n    </div>\n  `).join(\'\');\n}\n\nfunction addTemplate() {\n  const v = document.getElementById(\'newTplInp\').value.trim();\n  if (!v) { toast(\'Pehle message likhein\', \'err\'); return; }\n  templates.push(v);\n  document.getElementById(\'newTplInp\').value = \'\';\n  renderTemplates();\n  toast(\'Message variation add ho gaya\', \'ok\');\n}\n\nfunction delTemplate(i) {\n  if (templates.length <= 1) { toast(\'Kam se kam 1 message zaroori hai\', \'err\'); return; }\n  templates.splice(i, 1);\n  renderTemplates();\n}\n\nfunction renderGroups() {\n  document.getElementById(\'selCount\').textContent = selectedIds.size;\n  const box = document.getElementById(\'gcBox\');\n  if (!groupsData.length) {\n    box.innerHTML = \'<div style="padding:10px; color:#94a3b8; font-size:0.8rem;">No joined GCs found.</div>\';\n    return;\n  }\n  box.innerHTML = groupsData.map(g => `\n    <label class="gc-item">\n      <span style="display:flex; align-items:center; gap:9px;">\n        <input type="checkbox" ${selectedIds.has(g.id) ? \'checked\' : \'\'} onchange="onToggleGC(${g.id}, this.checked)" />\n        <span><b>${g.title}</b></span>\n      </span>\n      <span style="color:#64748b; font-size:0.74rem;">${g.members_count || \'\'}</span>\n    </label>\n  `).join(\'\');\n}\n\nfunction onToggleGC(id, checked) {\n  if (checked) selectedIds.add(id);\n  else selectedIds.delete(id);\n  document.getElementById(\'selCount\').textContent = selectedIds.size;\n}\n\nfunction selectAllGCs(all) {\n  selectedIds.clear();\n  if (all) groupsData.forEach(g => selectedIds.add(g.id));\n  renderGroups();\n}\n\nasync function loadGroups() {\n  const r = await fetch(\'/api/groups\');\n  const d = await r.json();\n  if (!d.ok) { toast(d.error || \'Failed to load GCs\', \'err\'); return; }\n  groupsData = d.groups || [];\n  renderGroups();\n}\n\nasync function sendOtp() {\n  const phone = document.getElementById(\'phoneInp\').value.trim();\n  const btn = document.getElementById(\'sendOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Sending OTP...\';\n  try {\n    const r = await fetch(\'/api/auth/send_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({phone})\n    });\n    const d = await r.json();\n    toast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  } finally {\n    btn.disabled = false; btn.textContent = \'Send OTP Code\';\n  }\n}\n\nasync function verifyOtp() {\n  const code = document.getElementById(\'codeInp\').value.trim();\n  const password = document.getElementById(\'passInp\').value.trim();\n  const btn = document.getElementById(\'verifyOtpBtn\');\n  btn.disabled = true; btn.textContent = \'Verifying...\';\n  try {\n    const r = await fetch(\'/api/auth/verify_code\', {\n      method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n      body: JSON.stringify({code, password})\n    });\n    const d = await r.json();\n    if (d.ok) {\n      toast(d.message, \'ok\');\n      document.getElementById(\'codeInp\').value = \'\';\n      document.getElementById(\'passInp\').value = \'\';\n      await syncState();\n    } else {\n      toast(d.error, \'err\');\n    }\n  } finally {\n    btn.disabled = false; btn.textContent = \'Verify & Open Studio\';\n  }\n}\n\nasync function logoutAccount() {\n  const r = await fetch(\'/api/auth/logout\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message || \'Signed out\', \'info\');\n  wasAuthorized = false;\n  syncState();\n}\n\nasync function startCampaign() {\n  if (!selectedIds.size) { toast(\'Pehle kam se kam 1 GC select karein\', \'err\'); return; }\n  const r = await fetch(\'/api/start_campaign\', {\n    method: \'POST\', headers: {\'Content-Type\': \'application/json\'},\n    body: JSON.stringify({\n      group_ids: Array.from(selectedIds),\n      messages: templates,\n      per_gc_limit: document.getElementById(\'perGcInp\').value,\n      contact_delay: document.getElementById(\'contactDelayInp\').value,\n      delay_value: document.getElementById(\'delayValInp\').value,\n      delay_unit: document.getElementById(\'delayUnitSel\').value,\n      typing_sim: document.getElementById(\'typingChk\').checked\n    })\n  });\n  const d = await r.json();\n  toast(d.ok ? d.message : d.error, d.ok ? \'ok\' : \'err\');\n  syncState();\n}\n\nasync function stopCampaign() {\n  const r = await fetch(\'/api/stop_campaign\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message, \'info\');\n  syncState();\n}\n\nasync function resetHistory() {\n  const r = await fetch(\'/api/reset_history\', {method: \'POST\'});\n  const d = await r.json();\n  toast(d.message, \'ok\');\n  syncState();\n}\n\nasync function syncState() {\n  try {\n    const r = await fetch(\'/api/status\');\n    const d = await r.json();\n\n    const loginView = document.getElementById(\'loginView\');\n    const studioView = document.getElementById(\'studioView\');\n\n    if (d.authorized) {\n      loginView.classList.add(\'hidden\');\n      studioView.classList.remove(\'hidden\');\n      document.getElementById(\'sessionBadge\').textContent = `${d.user.name || \'Connected\'} (+${d.user.phone})`;\n      if (!wasAuthorized) {\n        wasAuthorized = true;\n        loadGroups();\n      }\n    } else {\n      studioView.classList.add(\'hidden\');\n      loginView.classList.remove(\'hidden\');\n      wasAuthorized = false;\n      return;\n    }\n\n    document.getElementById(\'kContacts\').textContent = d.stats.contacts_added;\n    document.getElementById(\'kSent\').textContent = d.stats.round_sent;\n    document.getElementById(\'kEver\').textContent = d.stats.ever_sent;\n\n    const w = d.worker;\n    document.getElementById(\'kGC\').textContent = `${w.gc_index} / ${w.gc_total}`;\n    document.getElementById(\'stageBadge\').textContent = w.stage || \'Idle\';\n    document.getElementById(\'liveStatus\').textContent = `Status: ${w.status_text}`;\n    document.getElementById(\'startBtn\').disabled = Boolean(w.running);\n    document.getElementById(\'stopBtn\').disabled = !w.running;\n\n    const q = d.queue || [];\n    document.getElementById(\'qCount\').textContent = q.length;\n    document.getElementById(\'queueBox\').innerHTML = !q.length\n      ? \'<div style="padding:10px; color:#94a3b8; font-size:0.8rem;">No users picked yet.</div>\'\n      : q.map((u, idx) => `\n        <div class="item-row">\n          <span>${idx + 1}. <b>@${u.username}</b> <span style="color:#94a3b8;">(${u.first_name})</span></span>\n          <span class="st-${u.status}">${u.status}</span>\n        </div>\n      `).join(\'\');\n\n    const logs = w.logs || [];\n    if (logs.length) {\n      document.getElementById(\'streamBox\').innerHTML = logs.map(l =>\n        `<div class="log-line log-${l.level}">[${l.ts}] ${l.msg}</div>`\n      ).join(\'\');\n    }\n  } catch (e) {}\n}\n\nrenderTemplates();\nsyncState();\nsetInterval(syncState, 2000);\n</script>\n</body>\n</html>'

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=PORT, debug=False)
