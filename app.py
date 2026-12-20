import asyncio
import base64
import io
import os
import random
import sqlite3
import tempfile
import threading
import traceback
from datetime import datetime, timedelta, timezone
from functools import wraps
from pathlib import Path

from telethon import TelegramClient, errors
from telethon.sessions import StringSession
from telethon.tl.functions.channels import GetParticipantsRequest, InviteToChannelRequest
from telethon.tl.functions.contacts import AddContactRequest, GetContactsRequest
from telethon.tl.functions.messages import AddChatUserRequest, SetTypingRequest
from telethon.tl.types import (
    Channel,
    ChannelParticipantsAdmins,
    Chat,
    SendMessageTypingAction,
    User,
)

import qrcode
from qrcode.image.svg import SvgPathImage

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template_string,
    request,
    session,
    url_for,
)

# ── Indian Timezone Engine ────────────────────────────────────
INDIA_TZ = timezone(timedelta(hours=5, minutes=30))


def now_india() -> datetime:
    return datetime.now(INDIA_TZ)


def fmt_ampm(dt: datetime | None) -> str:
    if dt is None:
        return "—"
    return dt.astimezone(INDIA_TZ).strftime("%I:%M:%S %p")


def fmt_full_ampm(dt: datetime | None) -> str:
    if dt is None:
        return "—"
    return dt.astimezone(INDIA_TZ).strftime("%d %b %Y, %I:%M:%S %p")


# ── Persistent Storage ────────────────────────────────────────
def resolve_data_dir() -> str:
    candidates = []
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        candidates.append(env_dir)
    candidates.extend(["/data", os.path.join(os.getcwd(), "tg_data"), tempfile.gettempdir()])
    for path in candidates:
        try:
            os.makedirs(path, exist_ok=True)
            probe = os.path.join(path, ".write_test")
            with open(probe, "w") as f:
                f.write("ok")
            os.remove(probe)
            return path
        except Exception:
            continue
    return tempfile.gettempdir()


DATA_DIR = resolve_data_dir()
DB_PATH = str(Path(DATA_DIR) / "tg_studio_suite_v4.db")


def slot_session_file(slot: int) -> str:
    return str(Path(DATA_DIR) / f".tg_slot_{slot}_session")


def save_slot_session(slot: int, client: TelegramClient):
    try:
        ss = StringSession.save(client.session)
        if ss:
            with open(slot_session_file(slot), "w", encoding="utf-8") as f:
                f.write(ss.strip())
    except Exception:
        pass


def load_slot_session(slot: int) -> str:
    env_ss = (os.environ.get(f"TG_SESSION_SLOT_{slot}") or "").strip()
    if env_ss:
        return env_ss
    if slot == 1:
        legacy_env = (os.environ.get("TG_SESSION_STRING") or "").strip()
        if legacy_env:
            return legacy_env
    try:
        p = slot_session_file(slot)
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                val = f.read().strip()
                if val:
                    return val
    except Exception:
        pass
    return ""


def clear_slot_session(slot: int):
    try:
        p = slot_session_file(slot)
        if os.path.exists(p):
            os.remove(p)
    except Exception:
        pass


def build_tg_client(slot: int, fresh: bool = False) -> TelegramClient:
    saved_ss = "" if fresh else load_slot_session(slot)
    return TelegramClient(
        StringSession(saved_ss),
        _API_ID,
        _API_HASH,
        device_model=f"Samsung SM-S928B-{slot}",
        system_version="Android 14",
        app_version="11.4.2",
    )


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=30000;")
    return conn


def init_db():
    conn = get_db()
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
        CREATE TABLE IF NOT EXISTS added_to_gc_users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            target_gc TEXT,
            added_at TEXT
        )
        """
    )
    conn.commit()
    conn.close()


init_db()


def db_get_messaged_ids() -> set[int]:
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT user_id FROM messaged_users")
    res = {int(r[0]) for r in c.fetchall()}
    conn.close()
    return res


def db_mark_messaged(user_id: int, username: str, first_name: str, source_gc: str):
    conn = get_db()
    c = conn.cursor()
    c.execute(
        "INSERT OR IGNORE INTO messaged_users (user_id, username, first_name, source_gc, sent_at) VALUES (?, ?, ?, ?, ?)",
        (user_id, username, first_name, source_gc, fmt_full_ampm(now_india())),
    )
    conn.commit()
    conn.close()


def db_clear_messaged():
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM messaged_users")
    conn.commit()
    conn.close()


def db_ever_sent_count() -> int:
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM messaged_users")
    val = int(c.fetchone()[0] or 0)
    conn.close()
    return val


def db_mark_added_gc(user_id: int, username: str, target_gc: str):
    conn = get_db()
    c = conn.cursor()
    c.execute(
        "INSERT OR IGNORE INTO added_to_gc_users (user_id, username, target_gc, added_at) VALUES (?, ?, ?, ?)",
        (user_id, username, target_gc, fmt_full_ampm(now_india())),
    )
    conn.commit()
    conn.close()


def db_clear_added_gc():
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM added_to_gc_users")
    conn.commit()
    conn.close()


def db_ever_added_gc_count() -> int:
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM added_to_gc_users")
    val = int(c.fetchone()[0] or 0)
    conn.close()
    return val


def db_get_added_gc_ids(target_gc: str | None = None) -> set[int]:
    conn = get_db()
    c = conn.cursor()
    if target_gc:
        c.execute("SELECT user_id FROM added_to_gc_users WHERE target_gc = ?", (target_gc,))
    else:
        c.execute("SELECT user_id FROM added_to_gc_users")
    res = {int(r[0]) for r in c.fetchall()}
    conn.close()
    return res


async def db_get_already_in_gc_ids(client: TelegramClient, target_gc_entity) -> set[int]:
    """
    Returns user IDs already present in `target_gc_entity` (from live participant roster
    plus local DB record) so already-added users never show up again for that GC.
    """
    ids: set[int] = set()
    try:
        participants = await client.get_participants(target_gc_entity, limit=2000)
        for u in participants:
            if getattr(u, "id", None) is not None:
                ids.add(int(u.id))
    except Exception:
        pass
    return ids

# ── Creds & Flask Setup ───────────────────────────────────────
_API_ID = int(os.environ.get("TG_API_ID", "2040"))
_API_HASH = os.environ.get("TG_API_HASH", "b18441a1ff607e10a989891a5462e627")

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or "tg-liquid-glass-lifetime-suite-2026"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
DASH_PASSWORD = os.environ.get("ADMIN_PASSWORD") or "admin123"


@app.before_request
def make_session_permanent():
    session.permanent = True


# ── Global Asyncio Loop + Dual Clients ────────────────────────
_loop: asyncio.AbstractEventLoop | None = None
_clients: dict[int, TelegramClient | None] = {1: None, 2: None}
_worker_task: asyncio.Task | None = None
_qr_state = {"slot": 1, "status": "idle", "error": None}
_qr_task = None


def get_loop() -> asyncio.AbstractEventLoop:
    global _loop
    if _loop is None or _loop.is_closed():
        _loop = asyncio.new_event_loop()
    return _loop


def start_bg_loop():
    loop = get_loop()
    t = threading.Thread(target=loop.run_forever, daemon=True)
    t.start()


start_bg_loop()


async def ensure_slot_client(slot: int) -> TelegramClient | None:
    c = _clients.get(slot)
    if c is not None:
        try:
            if not c.is_connected():
                await c.connect()
            if await c.is_user_authorized():
                save_slot_session(slot, c)
                return c
        except Exception:
            _clients[slot] = None

    saved_ss = load_slot_session(slot)
    if not saved_ss:
        return None

    try:
        cand = build_tg_client(slot, fresh=False)
        await cand.connect()
        if await cand.is_user_authorized():
            _clients[slot] = cand
            return cand
    except Exception:
        pass
    return None


# ── Polymorphic Anti-Spam Encoder ─────────────────────────────
_ZW = ["\u200b", "\u200c", "\u200d", "\u2060", "\ufeff"]


def zw_salt(min_len: int = 2, max_len: int = 5) -> str:
    return "".join(random.choices(_ZW, k=random.randint(min_len, max_len)))


def apply_antispam_encoding(text: str) -> str:
    if not text:
        return zw_salt(4, 8)
    lines = text.split("\n")
    out = []
    for line in lines:
        if not line.strip():
            out.append(line)
            continue
        buf = [zw_salt(1, 2)]
        for ch in line:
            buf.append(ch)
            if ch.isascii() and ch.isalnum() and random.random() < 0.55:
                buf.append(random.choice(_ZW))
        buf.append(zw_salt(1, 2))
        out.append("".join(buf))
    return "\n".join(out)


def html_escape(s: str) -> str:
    return (
        s.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


# ── Shared Live State ─────────────────────────────────────────
class State:
    def __init__(self):
        self.paused = False
        self.stopped = False
        self.active_tab = "1"
        self.mode_label = "Standby"
        self.stage = "Standby"
        self.active_slot = 1
        self.current_target = "—"
        self.step_index = 0
        self.step_total = 0
        self.next_send_dt: datetime | None = None
        self.users: list[dict] = []
        self.logs: list[dict] = []
        self._lk = threading.Lock()

    def reset(self, active_tab: str, mode_label: str, step_total: int, start_slot: int = 1):
        with self._lk:
            self.paused = False
            self.stopped = False
            self.active_tab = active_tab
            self.mode_label = mode_label
            self.stage = "Initializing"
            self.active_slot = start_slot
            self.current_target = "Starting..."
            self.step_index = 0
            self.step_total = step_total
            self.next_send_dt = None
            self.users = []
            self.logs = []

    def log(self, text: str, level: str = "info"):
        ts = fmt_ampm(now_india())
        with self._lk:
            self.logs.insert(0, {"ts": ts, "text": text, "level": level})
            self.logs = self.logs[:220]

    def set_users(self, items: list[dict]):
        with self._lk:
            self.users = [
                {
                    "uid": u["uid"],
                    "username": u["username"],
                    "name": u["name"],
                    "col1": u.get("col1_init", "Pending"),
                    "col2": u.get("col2_init", "Queued"),
                }
                for u in items
            ]

    def update_user(self, uid: int, col1: str | None = None, col2: str | None = None):
        with self._lk:
            for u in self.users:
                if u["uid"] == uid:
                    if col1 is not None:
                        u["col1"] = col1
                    if col2 is not None:
                        u["col2"] = col2
                    break

    def snap(self):
        with self._lk:
            done_c2 = sum(1 for u in self.users if u["col2"] in ("Sent", "Added to GC", "Reply Tagged"))
            return {
                "paused": self.paused,
                "stopped": self.stopped,
                "active_tab": self.active_tab,
                "mode_label": self.mode_label,
                "stage": self.stage,
                "active_slot": self.active_slot,
                "current_target": self.current_target,
                "next_send_str": fmt_ampm(self.next_send_dt) if self.next_send_dt else "—",
                "done_c2": done_c2,
                "round_total": len(self.users),
                "ever_sent": db_ever_sent_count(),
                "ever_added_gc": db_ever_added_gc_count(),
                "users": list(self.users),
                "logs": list(self.logs),
            }


ST = State()


def resolve_name(entity) -> str:
    if entity is None:
        return "Unknown"
    if hasattr(entity, "title") and entity.title:
        return entity.title.strip()
    parts = [p for p in [getattr(entity, "first_name", None), getattr(entity, "last_name", None)] if p]
    return " ".join(parts).strip() or f"ID:{entity.id}"


async def fetch_groups(client: TelegramClient) -> list:
    dialogs = await client.get_dialogs(limit=None)
    result = []
    for d in dialogs:
        entity = d.entity
        name = resolve_name(entity)
        if isinstance(entity, Chat):
            if getattr(entity, "deactivated", False):
                continue
            result.append({"id": entity.id, "name": name, "type": "group", "entity": entity})
        elif isinstance(entity, Channel):
            if getattr(entity, "megagroup", False) and not getattr(entity, "broadcast", False):
                result.append({"id": entity.id, "name": name, "type": "supergroup", "entity": entity})
    return result


async def fetch_saved_contacts_list(client: TelegramClient) -> list[dict]:
    res = await client(GetContactsRequest(hash=0))
    already_ids = db_get_messaged_ids()
    contacts = []
    for u in getattr(res, "users", []):
        if not isinstance(u, User):
            continue
        if getattr(u, "bot", False) or getattr(u, "deleted", False) or getattr(u, "is_self", False):
            continue
        uname = (getattr(u, "username", None) or "").strip()
        if not uname:
            continue
        fname = (getattr(u, "first_name", None) or "").strip() or uname
        lname = (getattr(u, "last_name", None) or "").strip()
        uid = int(u.id)
        contacts.append(
            {
                "uid": uid,
                "username": uname,
                "name": f"{fname} {lname}".strip(),
                "first_name": fname,
                "last_name": lname,
                "already_sent": uid in already_ids,
                "mutual": bool(getattr(u, "mutual_contact", False)),
                "entity": u,
            }
        )
    return contacts


async def fetch_lifetime_dm_chat_users(
    client: TelegramClient,
    target_gc: str | None = None,
    target_gc_entity=None,
) -> list[dict]:
    """
    Fetches ALL lifetime private DM chats (limit=None) in exact most-recent-chat order
    so every person you have ever chatted with in DMs appears in the list according to
    your recent chats, excluding users already in the DB added list / target GC.
    """
    dialogs = await client.get_dialogs(limit=None)
    # Sort strictly by most recent chat message date (newest first)
    dialogs = sorted(
        dialogs,
        key=lambda d: d.date.timestamp() if getattr(d, "date", None) else 0,
        reverse=True,
    )
    added_ids = db_get_added_gc_ids(target_gc)
    if target_gc_entity is not None:
        live_member_ids = await db_get_already_in_gc_ids(client, target_gc_entity)
        added_ids = added_ids | live_member_ids
    dm_users = []
    seen_uids: set[int] = set()
    for d in dialogs:
        ent = d.entity
        if not isinstance(ent, User):
            continue
        if getattr(ent, "bot", False) or getattr(ent, "deleted", False) or getattr(ent, "is_self", False):
            continue
        uid = int(ent.id)
        if uid in seen_uids or uid in added_ids:
            continue
        seen_uids.add(uid)
        uname = (getattr(ent, "username", None) or "").strip()
        fname = (getattr(ent, "first_name", None) or "").strip() or uname or f"User_{uid}"
        lname = (getattr(ent, "last_name", None) or "").strip()
        is_mutual = bool(getattr(ent, "mutual_contact", False))
        dm_users.append(
            {
                "uid": uid,
                "username": uname or f"id_{uid}",
                "has_username": bool(uname),
                "name": f"{fname} {lname}".strip(),
                "first_name": fname,
                "last_name": lname,
                "mutual": is_mutual,
                "badge": "Mutual" if is_mutual else "Lifetime Chat",
                "entity": ent,
            }
        )
    return dm_users


async def fetch_genuine_users(client: TelegramClient, group: dict, limit_users: int, me_id: int) -> list[dict]:
    entity = group["entity"]
    gname = group["name"]
    already_ids = db_get_messaged_ids()
    admin_ids: set[int] = {me_id}

    if isinstance(entity, Channel):
        try:
            adm = await client(
                GetParticipantsRequest(channel=entity, filter=ChannelParticipantsAdmins(), offset=0, limit=100, hash=0)
            )
            for u in getattr(adm, "users", []):
                admin_ids.add(int(u.id))
        except Exception:
            pass

    candidates: dict[int, dict] = {}
    scan_limit = max(1500, limit_users * 20)

    async for msg in client.iter_messages(entity, limit=scan_limit):
        if ST.stopped:
            break
        sender = getattr(msg, "sender", None)
        if sender is None:
            try:
                sender = await msg.get_sender()
            except Exception:
                sender = None

        if not isinstance(sender, User):
            continue
        if (
            getattr(sender, "bot", False)
            or getattr(sender, "deleted", False)
            or getattr(sender, "scam", False)
            or getattr(sender, "fake", False)
        ):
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
            "uid": uid,
            "username": uname,
            "name": f"{fname} {lname}".strip(),
            "first_name": fname,
            "last_name": lname,
            "gc": gname,
            "col1_init": "Pending",
            "col2_init": "Queued",
            "entity": sender,
        }
        if len(candidates) >= limit_users * 2:
            break

    pool = list(candidates.values())
    random.shuffle(pool)
    return pool[:limit_users]


async def fetch_random_gc_members_and_reply_target(
    client: TelegramClient, group: dict, count: int, me_id: int
) -> tuple[list[dict], int | None]:
    entity = group["entity"]
    admin_ids: set[int] = {me_id}
    pool_map: dict[int, dict] = {}
    reply_msg_id: int | None = None

    try:
        async for m in client.iter_messages(entity, limit=25):
            if getattr(m, "id", None) and getattr(m, "message", None):
                sid = getattr(m, "sender_id", None)
                if sid != me_id:
                    reply_msg_id = int(m.id)
                    break
        if reply_msg_id is None:
            async for m in client.iter_messages(entity, limit=5):
                if getattr(m, "id", None):
                    reply_msg_id = int(m.id)
                    break
    except Exception:
        pass

    if isinstance(entity, Channel):
        try:
            adm = await client(
                GetParticipantsRequest(channel=entity, filter=ChannelParticipantsAdmins(), offset=0, limit=100, hash=0)
            )
            for u in getattr(adm, "users", []):
                admin_ids.add(int(u.id))
        except Exception:
            pass

        try:
            participants = await client.get_participants(entity, limit=400)
            for u in participants:
                if not isinstance(u, User):
                    continue
                if getattr(u, "bot", False) or getattr(u, "deleted", False) or getattr(u, "scam", False) or getattr(u, "fake", False):
                    continue
                uid = int(u.id)
                if uid in admin_ids:
                    continue
                uname = (getattr(u, "username", None) or "").strip()
                fname = (getattr(u, "first_name", None) or "").strip() or uname or "Member"
                pool_map[uid] = {
                    "uid": uid,
                    "username": uname,
                    "first_name": fname,
                    "name": f"{fname} {(getattr(u, 'last_name', None) or '').strip()}".strip(),
                }
        except Exception:
            pass

    if len(pool_map) < count * 3:
        try:
            async for msg in client.iter_messages(entity, limit=2000):
                if ST.stopped:
                    break
                sender = getattr(msg, "sender", None)
                if sender is None:
                    try:
                        sender = await msg.get_sender()
                    except Exception:
                        sender = None
                if not isinstance(sender, User):
                    continue
                if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
                    continue
                uid = int(sender.id)
                if uid in admin_ids or uid in pool_map:
                    continue
                uname = (getattr(sender, "username", None) or "").strip()
                fname = (getattr(sender, "first_name", None) or "").strip() or uname or "Member"
                pool_map[uid] = {
                    "uid": uid,
                    "username": uname,
                    "first_name": fname,
                    "name": f"{fname} {(getattr(sender, 'last_name', None) or '').strip()}".strip(),
                }
                if len(pool_map) >= 400:
                    break
        except Exception:
            pass

    all_members = list(pool_map.values())
    random.shuffle(all_members)
    return all_members[:count], reply_msg_id


async def wait_interruptible(seconds: float):
    end_ts = asyncio.get_event_loop().time() + seconds
    while True:
        if ST.stopped:
            return
        while ST.paused and not ST.stopped:
            await asyncio.sleep(0.5)
        rem = end_ts - asyncio.get_event_loop().time()
        if rem <= 0:
            break
        await asyncio.sleep(min(0.5, rem))


def get_other_connected_slot(current_slot: int) -> tuple[int, TelegramClient] | None:
    other = 2 if current_slot == 1 else 1
    c = _clients.get(other)
    if c is not None and c.is_connected():
        return other, c
    return None


async def send_dm_batch_with_failover(
    active_slot: int,
    active_client: TelegramClient,
    targets: list[dict],
    messages: list[str],
    dm_gap_sec: int,
    use_typing: bool,
    use_polymorphic: bool,
    source_label: str,
) -> tuple[int, TelegramClient]:
    cur_slot = active_slot
    cur_client = active_client

    for idx, u in enumerate(targets, start=1):
        if ST.stopped:
            break
        while ST.paused and not ST.stopped:
            await asyncio.sleep(0.5)

        uname_tag = ("@" + u["username"]) if u.get("has_username", True) and not str(u["username"]).startswith("id_") else u["first_name"]
        raw_msg = random.choice(messages).replace("{name}", u["first_name"]).replace("{username}", uname_tag)
        final_msg = apply_antispam_encoding(raw_msg) if use_polymorphic else raw_msg

        for attempt in range(2):
            try:
                if cur_slot == active_slot and "entity" in u:
                    peer = u["entity"]
                elif u.get("has_username", True) and not str(u["username"]).startswith("id_"):
                    peer = await cur_client.get_input_entity("@" + u["username"])
                else:
                    peer = await cur_client.get_input_entity(int(u["uid"]))

                if use_typing:
                    try:
                        await cur_client(SetTypingRequest(peer=peer, action=SendMessageTypingAction()))
                        await wait_interruptible(random.uniform(1.0, 2.0))
                    except Exception:
                        pass

                if ST.stopped:
                    break

                await cur_client.send_message(peer, final_msg, link_preview=False)
                db_mark_messaged(u["uid"], u["username"], u["first_name"], source_label)
                ST.update_user(u["uid"], col2="Sent")
                ST.log(f"[Acc #{cur_slot} | DM {idx}/{len(targets)}] Sent -> {uname_tag}", "ok")
                break

            except (errors.FloodWaitError, errors.PeerFloodError) as lim_err:
                wait_sec = getattr(lim_err, "seconds", 0)
                alt = get_other_connected_slot(cur_slot)
                if alt is not None and attempt == 0:
                    new_slot, new_client = alt
                    ST.log(f"Acc #{cur_slot} limit -> Switched to Account #{new_slot}!", "warn")
                    cur_slot, cur_client = new_slot, new_client
                    with ST._lk:
                        ST.active_slot = cur_slot
                    continue

                if isinstance(lim_err, errors.FloodWaitError) and wait_sec > 0:
                    w = int(wait_sec) + 4
                    ST.update_user(u["uid"], col2="Skipped")
                    ST.log(f"FloodWait ({wait_sec}s) — waiting {w}s...", "warn")
                    await wait_interruptible(w)
                else:
                    ST.update_user(u["uid"], col2="Skipped")
                    ST.log(f"[Acc #{cur_slot} | DM {idx}/{len(targets)}] Skipped {uname_tag} (limit)", "warn")
                break

            except (errors.UserPrivacyRestrictedError, errors.UserIsBlockedError, errors.InputUserDeactivatedError):
                ST.update_user(u["uid"], col2="Skipped")
                ST.log(f"[Acc #{cur_slot} | DM {idx}/{len(targets)}] Skipped {uname_tag} (Privacy)", "warn")
                break

            except Exception as dex:
                ST.update_user(u["uid"], col2="Failed")
                ST.log(f"[Acc #{cur_slot} | DM {idx}/{len(targets)}] Failed {uname_tag}: {str(dex)[:50]}", "err")
                break

        if idx < len(targets) and not ST.stopped:
            with ST._lk:
                ST.next_send_dt = now_india() + timedelta(seconds=dm_gap_sec)
            await wait_interruptible(dm_gap_sec)
            with ST._lk:
                ST.next_send_dt = None

    return cur_slot, cur_client


async def fetch_10_random_chat_messages_for_reply(
    client: TelegramClient, group: dict, count: int, me_id: int
) -> list[dict]:
    """
    Scans recent/historical chat messages in `group`, picks up to `count` (default 10)
    random genuine users (excluding bots, deleted accounts, admins, and self) along
    with each user's specific chat message ID so we can reply 1-by-1 to their chat.
    """
    entity = group["entity"]
    admin_ids: set[int] = {me_id}

    if isinstance(entity, Channel):
        try:
            adm = await client(
                GetParticipantsRequest(channel=entity, filter=ChannelParticipantsAdmins(), offset=0, limit=100, hash=0)
            )
            for u in getattr(adm, "users", []):
                admin_ids.add(int(u.id))
        except Exception:
            pass

    by_user: dict[int, dict] = {}
    async for msg in client.iter_messages(entity, limit=1200):
        if ST.stopped:
            break
        if not getattr(msg, "id", None):
            continue
        sender = getattr(msg, "sender", None)
        if sender is None:
            try:
                sender = await msg.get_sender()
            except Exception:
                sender = None
        if not isinstance(sender, User):
            continue
        if (
            getattr(sender, "bot", False)
            or getattr(sender, "deleted", False)
            or getattr(sender, "scam", False)
            or getattr(sender, "fake", False)
        ):
            continue
        uid = int(sender.id)
        if uid in admin_ids or uid in by_user:
            continue
        uname = (getattr(sender, "username", None) or "").strip()
        fname = (getattr(sender, "first_name", None) or "").strip() or uname or f"User_{uid}"
        by_user[uid] = {
            "uid": uid,
            "username": uname or f"id_{uid}",
            "first_name": fname,
            "name": f"{fname} {(getattr(sender, 'last_name', None) or '').strip()}".strip(),
            "msg_id": int(msg.id),
            "snippet": (getattr(msg, "message", None) or "").strip()[:36],
        }
        if len(by_user) >= count * 4:
            break

    pool = list(by_user.values())
    random.shuffle(pool)
    return pool[:count]


async def run_multi_gc_tagger_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    selected_groups: list[dict],
    base_message: str,
    tag_count: int,
    gc_gap_sec: int,
    loop_forever: bool,
    use_typing: bool,
):
    cur_slot = start_slot
    cur_client = start_client
    round_num = 0

    per_reply_wait_sec = 30
    try:
        me = await cur_client.get_me()
        me_id = int(me.id)

        while not ST.stopped:
            round_num += 1
            for g_idx, grp in enumerate(selected_groups, start=1):
                if ST.stopped:
                    break
                while ST.paused and not ST.stopped:
                    await asyncio.sleep(0.5)

                gname = grp["name"]
                g_ent = grp["entity"]
                with ST._lk:
                    ST.step_index = g_idx
                    ST.step_total = len(selected_groups)
                    ST.current_target = gname
                    ST.stage = f"Round #{round_num}: Replying 1-by-1 in {gname}"

                picked = await fetch_10_random_chat_messages_for_reply(cur_client, grp, tag_count, me_id)

                if ST.stopped:
                    break
                if not picked:
                    ST.log(f"No chat users found in '{gname}'. Next GC...", "warn")
                    continue

                ST.set_users(
                    [
                        {
                            "uid": m["uid"],
                            "username": m["username"],
                            "name": m["name"],
                            "col1_init": f"Msg #{m['msg_id']}",
                            "col2_init": "Queued",
                        }
                        for m in picked
                    ]
                )

                for r_idx, m in enumerate(picked, start=1):
                    if ST.stopped:
                        break
                    while ST.paused and not ST.stopped:
                        await asyncio.sleep(0.5)

                    reply_text = (
                        base_message.replace("{name}", m["first_name"])
                        .replace("{username}", "@" + m["username"] if not m["username"].startswith("id_") else m["first_name"])
                    )

                    for attempt in range(2):
                        try:
                            if use_typing:
                                try:
                                    await cur_client(SetTypingRequest(peer=g_ent, action=SendMessageTypingAction()))
                                    await wait_interruptible(random.uniform(0.8, 1.5))
                                except Exception:
                                    pass

                            if ST.stopped:
                                break

                            await cur_client.send_message(
                                g_ent,
                                reply_text,
                                reply_to=m["msg_id"],
                                link_preview=False,
                            )
                            ST.update_user(m["uid"], col2="Replied")
                            ST.log(
                                f"[Acc #{cur_slot} | {gname} | Reply {r_idx}/{len(picked)}] Replied to @{m['username']}'s chat",
                                "ok",
                            )
                            break

                        except (errors.FloodWaitError, errors.PeerFloodError) as lim_err:
                            wait_s = getattr(lim_err, "seconds", 0)
                            alt = get_other_connected_slot(cur_slot)
                            if alt is not None and attempt == 0:
                                cur_slot, cur_client = alt
                                with ST._lk:
                                    ST.active_slot = cur_slot
                                ST.log(f"Limit hit -> Switched to Account #{cur_slot}!", "warn")
                                continue
                            if isinstance(lim_err, errors.FloodWaitError) and wait_s > 0:
                                w = int(wait_s) + 4
                                ST.update_user(m["uid"], col2="Skipped")
                                ST.log(f"FloodWait ({wait_s}s) — waiting {w}s...", "warn")
                                await wait_interruptible(w)
                            else:
                                ST.update_user(m["uid"], col2="Skipped")
                                ST.log(f"Skipped reply to @{m['username']} (rate limit).", "warn")
                            break

                        except (errors.ChatWriteForbiddenError, errors.UserBannedInChannelError, errors.ChatRestrictedError):
                            ST.update_user(m["uid"], col2="Skipped")
                            ST.log(f"Skipped '{gname}' (Chat write restricted).", "warn")
                            break

                        except Exception as ex:
                            ST.update_user(m["uid"], col2="Failed")
                            ST.log(f"Reply failed @{m['username']}: {str(ex)[:55]}", "err")
                            break

                    if ST.stopped:
                        break

                    # Wait 30 seconds after every individual reply
                    if r_idx < len(picked):
                        with ST._lk:
                            ST.next_send_dt = now_india() + timedelta(seconds=per_reply_wait_sec)
                        ST.log(f"Waiting {per_reply_wait_sec}s before next reply in '{gname}'...", "info")
                        await wait_interruptible(per_reply_wait_sec)
                        with ST._lk:
                            ST.next_send_dt = None

                if ST.stopped:
                    break

                has_more = (g_idx < len(selected_groups)) or loop_forever
                if has_more:
                    with ST._lk:
                        ST.next_send_dt = now_india() + timedelta(seconds=gc_gap_sec)
                    await wait_interruptible(gc_gap_sec)
                    with ST._lk:
                        ST.next_send_dt = None

            if not loop_forever:
                break

    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None


async def run_direct_broadcast_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    targets: list[dict],
    messages: list[str],
    dm_gap_sec: int,
    use_typing: bool,
    use_polymorphic: bool,
    label: str,
):
    try:
        for t in targets:
            t["col1_init"] = t.get("badge", "Ready")
            t["col2_init"] = "Queued"
        ST.set_users(targets)
        with ST._lk:
            ST.step_index = 1
            ST.step_total = 1
            ST.current_target = label
            ST.stage = f"{label} (Acc #{start_slot})"

        await send_dm_batch_with_failover(
            active_slot=start_slot,
            active_client=start_client,
            targets=targets,
            messages=messages,
            dm_gap_sec=dm_gap_sec,
            use_typing=use_typing,
            use_polymorphic=use_polymorphic,
            source_label=label,
        )
    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None


async def run_gc_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    selected_groups: list[dict],
    messages: list[str],
    per_gc_limit: int,
    contact_gap_sec: int,
    dm_gap_sec: int,
    use_typing: bool,
    use_polymorphic: bool,
):
    cur_slot = start_slot
    cur_client = start_client
    try:
        me = await cur_client.get_me()
        me_id = int(me.id)

        for g_idx, grp in enumerate(selected_groups, start=1):
            if ST.stopped:
                break
            while ST.paused and not ST.stopped:
                await asyncio.sleep(0.5)

            gname = grp["name"]
            with ST._lk:
                ST.step_index = g_idx
                ST.current_target = gname
                ST.stage = "Scanning Genuine Users"

            picked = await fetch_genuine_users(cur_client, grp, per_gc_limit, me_id)
            if ST.stopped:
                break
            if not picked:
                continue

            ST.set_users(picked)
            with ST._lk:
                ST.stage = f"Adding Contacts (Acc #{cur_slot})"

            for idx, u in enumerate(picked, start=1):
                if ST.stopped:
                    break
                while ST.paused and not ST.stopped:
                    await asyncio.sleep(0.5)

                for attempt in range(2):
                    try:
                        inp_user = await cur_client.get_input_entity("@" + u["username"])
                        await cur_client(
                            AddContactRequest(
                                id=inp_user,
                                first_name=u["first_name"],
                                last_name=u["last_name"],
                                phone="",
                                add_phone_privacy_exception=False,
                            )
                        )
                        ST.update_user(u["uid"], col1="Added")
                        ST.log(f"[Acc #{cur_slot} | Contact {idx}/{len(picked)}] Added @{u['username']}", "ok")
                        break
                    except errors.FloodWaitError as fw:
                        alt = get_other_connected_slot(cur_slot)
                        if alt is not None and attempt == 0:
                            cur_slot, cur_client = alt
                            with ST._lk:
                                ST.active_slot = cur_slot
                            ST.log(f"Contact FloodWait -> Switched to Account #{cur_slot}!", "warn")
                            continue
                        w = int(fw.seconds) + 3
                        await wait_interruptible(w)
                        ST.update_user(u["uid"], col1="Added")
                        break
                    except Exception:
                        ST.update_user(u["uid"], col1="Added")
                        break

                if idx < len(picked) and not ST.stopped:
                    await wait_interruptible(max(1, contact_gap_sec))

            if ST.stopped:
                break

            with ST._lk:
                ST.stage = f"Messaging Contacts (Acc #{cur_slot})"

            cur_slot, cur_client = await send_dm_batch_with_failover(
                active_slot=cur_slot,
                active_client=cur_client,
                targets=picked,
                messages=messages,
                dm_gap_sec=dm_gap_sec,
                use_typing=use_typing,
                use_polymorphic=use_polymorphic,
                source_label=gname,
            )

            if ST.stopped:
                break
            if g_idx < len(selected_groups):
                await wait_interruptible(4)

    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None


async def run_chat_users_to_gc_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    target_group: dict,
    chat_targets: list[dict],
    add_gap_sec: int,
    fallback_invite_msg: str,
):
    try:
        g_ent = target_group["entity"]
        g_name = target_group["name"]
        is_channel = isinstance(g_ent, Channel)

        for t in chat_targets:
            t["col1_init"] = t.get("badge", "Lifetime Chat")
            t["col2_init"] = "Queued"
        ST.set_users(chat_targets)

        with ST._lk:
            ST.step_index = 1
            ST.step_total = len(chat_targets)
            ST.current_target = g_name
            ST.stage = f"Adding Chat Users -> {g_name}"

        already_added_for_gc = db_get_added_gc_ids(g_name)
        for idx, u in enumerate(chat_targets, start=1):
            if ST.stopped:
                break
            while ST.paused and not ST.stopped:
                await asyncio.sleep(0.5)
            if int(u["uid"]) in already_added_for_gc:
                ST.update_user(u["uid"], col2="Added to GC")
                continue

            try:
                user_peer = u["entity"]
                if is_channel:
                    await start_client(InviteToChannelRequest(channel=g_ent, users=[user_peer]))
                else:
                    await start_client(AddChatUserRequest(chat_id=g_ent.id, user_id=user_peer, fwd_limit=20))

                db_mark_added_gc(u["uid"], u["username"], g_name)
                ST.update_user(u["uid"], col2="Added to GC")
                ST.log(f"[{idx}/{len(chat_targets)}] Added @{u['username']} into '{g_name}'!", "ok")

            except errors.UserAlreadyParticipantError:
                ST.update_user(u["uid"], col2="Added to GC")
            except (errors.UserPrivacyRestrictedError, errors.UserNotMutualContactError):
                ST.update_user(u["uid"], col2="Privacy Block")
                if fallback_invite_msg:
                    try:
                        txt = fallback_invite_msg.replace("{name}", u["first_name"])
                        await start_client.send_message(u["entity"], txt, link_preview=False)
                        ST.update_user(u["uid"], col2="Invite Sent")
                        ST.log(f"[{idx}/{len(chat_targets)}] @{u['username']} privacy block -> Sent invite DM!", "warn")
                    except Exception:
                        pass
            except errors.PeerFloodError:
                ST.update_user(u["uid"], col2="Skipped")
                ST.log("Temporary PeerFlood limit hit. Paused safely.", "err")
                ST.paused = True
            except errors.FloodWaitError as fw:
                w = int(fw.seconds) + 4
                await wait_interruptible(w)
            except Exception as ex:
                ST.update_user(u["uid"], col2="Failed")
                ST.log(f"[{idx}/{len(chat_targets)}] Failed @{u['username']}: {str(ex)[:50]}", "err")

            if idx < len(chat_targets) and not ST.stopped:
                with ST._lk:
                    ST.next_send_dt = now_india() + timedelta(seconds=add_gap_sec)
                await wait_interruptible(add_gap_sec)
                with ST._lk:
                    ST.next_send_dt = None

    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None


# ── Phone-Aligned Liquid Glass HTML Templates ─────────────────
BASE_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0">
<meta name="theme-color" content="#070a12">
<title>TELEGRAM STUDIO</title>
<style>
:root{
  color-scheme:dark;
  --bg:#060911;
  --glass-bg:linear-gradient(155deg,rgba(255,255,255,.09) 0%,rgba(255,255,255,.035) 55%,rgba(255,255,255,.06) 100%);
  --glass-border:rgba(255,255,255,.15);
  --text:#f5f7fc;
  --muted:#9aa4b8;
  --blue:#7cb4ff;
  --cyan:#6ce5e8;
  --green:#6ee7b7;
  --red:#ff8a95;
  --gold:#ffd67a;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{width:100%;max-width:100vw;overflow-x:hidden;background:var(--bg);color:var(--text)}
body{
  min-height:100vh;
  font:13.5px/1.5 -apple-system,BlinkMacSystemFont,"SF Pro Display","Segoe UI",Roboto,sans-serif;
  background:
    radial-gradient(circle at 12% 6%, rgba(82,145,255,.22), transparent 42%),
    radial-gradient(circle at 88% 12%, rgba(165,110,255,.16), transparent 40%),
    linear-gradient(160deg,#070a12 0%,#0d1322 55%,#060911 100%);
}
a{color:#9cc4ff;text-decoration:none}

.shell{width:100%;max-width:1160px;margin:0 auto;padding:12px 12px 48px}

.mast{
  display:flex;align-items:center;justify-content:space-between;gap:10px;
  padding:11px 14px;margin-bottom:12px;
  border:1px solid var(--glass-border);border-radius:18px;
  background:rgba(18,25,40,.86);backdrop-filter:blur(16px);
}
.brand{display:flex;align-items:center;gap:10px;min-width:0}
.glass-orb{
  width:30px;height:30px;border-radius:10px;flex-shrink:0;
  border:1px solid rgba(255,255,255,.3);display:grid;place-items:center;
  background:linear-gradient(145deg,rgba(140,195,255,.35),rgba(175,130,255,.18));
}
.glass-orb::after{content:"";width:9px;height:9px;border-radius:50%;background:#dff0ff;box-shadow:0 0 10px #9cc8ff}
.brand-title{font-size:14.5px;font-weight:800;letter-spacing:-.2px;white-space:nowrap}
.brand-sub{display:block;color:var(--muted);font-size:9.5px;font-weight:600;letter-spacing:1px}
.top-right{display:flex;align-items:center;gap:8px;flex-shrink:0}
.time-box{text-align:right;padding:4px 9px;border-radius:11px;border:1px solid rgba(255,255,255,.12);background:rgba(0,0,0,.28)}
.clock{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;font-weight:700;color:#fff}
.date-sub{font-size:9.5px;color:var(--muted)}
.logout{border:1px solid var(--glass-border);border-radius:11px;padding:7px 11px;color:#f0f4ff;background:rgba(255,255,255,.08);font-weight:600;font-size:11.5px}

.workspace{display:grid;grid-template-columns:250px minmax(0,1fr);gap:14px;align-items:start}
.sidebar{
  background:var(--glass-bg);border:1px solid var(--glass-border);
  border-radius:20px;padding:12px;
}
.sb-label{font-size:10px;font-weight:700;letter-spacing:1.3px;color:var(--muted);padding:4px 8px 8px;text-transform:uppercase}
.nav-item{
  width:100%;display:flex;align-items:center;gap:10px;text-align:left;
  padding:10px 11px;margin-bottom:6px;border-radius:13px;
  border:1px solid rgba(255,255,255,.06);background:rgba(255,255,255,.02);
  color:#cfd8ea;font:650 12.5px -apple-system,BlinkMacSystemFont,sans-serif;cursor:pointer;
}
.nav-item:last-child{margin-bottom:0}
.nav-item.active{
  background:linear-gradient(145deg,rgba(124,180,255,.26),rgba(108,229,232,.12));
  border-color:rgba(124,180,255,.5);color:#ffffff;
}
.nav-num{
  width:22px;height:22px;border-radius:7px;display:grid;place-items:center;flex-shrink:0;
  font-size:11px;font-weight:800;background:rgba(255,255,255,.12);color:var(--cyan);
}
.nav-item.active .nav-num{background:var(--cyan);color:#060911}
.nav-meta{display:flex;flex-direction:column;min-width:0}
.nav-title{font-size:12.5px;font-weight:700;line-height:1.2;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.nav-sub{font-size:10px;color:var(--muted);margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}

.kpi-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:9px;margin-bottom:12px}
.kpi-card{
  padding:11px 12px;border-radius:16px;min-width:0;
  border:1px solid var(--glass-border);background:var(--glass-bg);
}
.kpi-title{font-size:9.5px;font-weight:700;letter-spacing:.8px;color:var(--muted);text-transform:uppercase}
.kpi-val{font-size:19px;font-weight:800;letter-spacing:-.4px;margin:3px 0 1px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.kpi-sub{font-size:10.5px;color:var(--muted);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}

.card{
  background:var(--glass-bg);border:1px solid var(--glass-border);
  border-radius:20px;padding:16px;margin-bottom:12px;width:100%;min-width:0;
}
h2{margin:0 0 8px;font-size:17px;font-weight:750;letter-spacing:-.2px;line-height:1.3}
.section-tag{color:#b7d4ff;font-size:9.5px;font-weight:700;letter-spacing:1.4px;margin-bottom:5px;text-transform:uppercase}
label{display:block;color:#dbe3f4;font-size:11.5px;font-weight:600;margin:10px 0 5px}
input,textarea,select{
  width:100%;min-width:0;padding:10px 12px;
  border:1px solid rgba(255,255,255,.16);border-radius:12px;
  background:rgba(6,10,18,.6);color:var(--text);
  font:13.5px -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;
  outline:none;
}
input:focus,textarea:focus,select:focus{border-color:rgba(140,195,255,.85)}
textarea{resize:vertical;min-height:78px;line-height:1.45}

.btn{
  display:inline-flex;align-items:center;justify-content:center;gap:6px;
  padding:10px 14px;border:1px solid rgba(195,220,255,.32);border-radius:12px;
  background:linear-gradient(145deg,rgba(145,190,255,.32),rgba(95,140,235,.15));
  color:#f7faff;font:650 12.5px -apple-system,BlinkMacSystemFont,sans-serif;cursor:pointer;
}
.btn:active{transform:scale(.98)}
.btn-green{border-color:rgba(110,231,183,.38);background:linear-gradient(145deg,rgba(52,185,130,.38),rgba(32,125,90,.2));color:#dcfff0}
.btn-cyan{border-color:rgba(108,229,232,.4);background:linear-gradient(145deg,rgba(34,211,238,.34),rgba(14,116,144,.22));color:#cffafe}
.btn-purple{border-color:rgba(192,132,252,.4);background:linear-gradient(145deg,rgba(168,85,247,.34),rgba(107,33,168,.22));color:#f3e8ff}
.btn-gold{border-color:rgba(255,214,122,.42);background:linear-gradient(145deg,rgba(245,158,11,.34),rgba(180,83,9,.22));color:#fef3c7}
.btn-red{border-color:rgba(255,138,149,.35);background:linear-gradient(145deg,rgba(205,65,85,.3),rgba(140,40,55,.18));color:#ffd0d5}
.btn-yellow{border-color:rgba(255,214,122,.35);background:linear-gradient(145deg,rgba(205,150,45,.3),rgba(145,100,25,.18));color:#ffebb8}
.btn-ghost{border-color:rgba(255,255,255,.15);background:rgba(255,255,255,.06);color:#dce4f5}
.btn-sm{padding:6px 10px;font-size:11px;border-radius:10px}
.btn:disabled{opacity:.4;cursor:not-allowed}

.row{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.status-bar{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:12px}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;flex-shrink:0}
.dot-green{background:var(--green)}
.dot-yellow{background:var(--gold)}
.ok{color:var(--green)}.err{color:var(--red)}.info{color:var(--blue)}.gold{color:var(--gold)}.muted{color:var(--muted)}

.alert{padding:11px 13px;margin:10px 0;border:1px solid rgba(255,138,149,.32);border-radius:13px;background:rgba(190,60,80,.16);color:#ffccd0;font-size:12.5px}

.acc-grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.acc-box{
  border:1px solid rgba(255,255,255,.15);border-radius:15px;padding:13px;
  background:rgba(255,255,255,.04);display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;
}
.acc-box.active-acc{border-color:rgba(110,231,183,.5);background:rgba(110,231,183,.07)}

.gc-toolbar{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:10px}
.gc-search{flex:1;min-width:140px;padding:8px 11px;font-size:12px}
.gc-list{
  display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));
  gap:8px;max-height:310px;overflow-y:auto;padding:2px;
}
.gc-card{
  display:flex;align-items:center;border:1px solid rgba(255,255,255,.14);
  border-radius:13px;background:rgba(255,255,255,.04);padding:9px 11px;min-width:0;
}
.gc-card.selected{border-color:rgba(110,231,183,.58);background:rgba(110,231,183,.08)}
.gc-left{display:flex;align-items:center;gap:9px;min-width:0;width:100%;cursor:pointer;margin:0}
.gc-left input[type=checkbox]{width:17px;height:17px;margin:0;accent-color:#6ee7b7;flex-shrink:0}
.gc-info{min-width:0;flex:1}
.gc-title{font-weight:650;font-size:12.5px;color:#f3f6ff;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.gc-type{font-size:9.5px;color:#a5b4cc;letter-spacing:.4px;text-transform:uppercase}

.scroll-pane{
  max-height:290px;overflow-y:auto;border-radius:14px;
  border:1px solid rgba(255,255,255,.12);background:rgba(6,10,18,.6);padding:6px;
}
.u-row{
  display:flex;align-items:center;justify-content:space-between;gap:6px;
  padding:6px 8px;border-bottom:1px solid rgba(255,255,255,.07);font-size:12px;
}
.u-row:last-child{border-bottom:none}
.pill-tag{
  display:inline-block;padding:2px 7px;border-radius:999px;font-size:10px;font-weight:700;
  background:rgba(124,180,255,.15);border:1px solid rgba(124,180,255,.3);color:#cbe2ff;white-space:nowrap;
}
.pill-ok{background:rgba(110,231,183,.15);border-color:rgba(110,231,183,.35);color:#c8ffea}
.pill-warn{background:rgba(255,214,122,.15);border-color:rgba(255,214,122,.35);color:#ffe9b3}
.pill-err{background:rgba(255,138,149,.15);border-color:rgba(255,138,149,.35);color:#ffd0d5}

.log-row{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11px;padding:4px 6px;border-bottom:1px solid rgba(255,255,255,.06);word-break:break-word}
.field-grid-3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}
.field-grid-2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.hint{color:var(--muted);font-size:11.5px;margin-top:4px;line-height:1.45}
.footnote{color:#788399;font-size:10px;text-align:center;padding:18px 8px}
.rule{height:1px;background:linear-gradient(90deg,transparent,rgba(255,255,255,.18),transparent);margin:14px 0}

.auth-switch{display:flex;gap:6px;padding:4px;border:1px solid var(--glass-border);border-radius:13px;background:rgba(0,0,0,.25);margin:12px 0 14px}
.auth-switch button{flex:1;border:0;border-radius:10px;padding:9px;background:transparent;color:var(--muted);font:600 12px sans-serif;cursor:pointer}
.auth-switch button.active{color:#f5f7ff;background:rgba(255,255,255,.15)}
.qr-panel{text-align:center;padding:10px 0 2px}
.qr-frame{display:inline-grid;place-items:center;padding:12px;border:1px solid rgba(255,255,255,.25);border-radius:18px;background:#fff;min-width:210px;min-height:210px}
.qr-frame img{width:190px;height:190px;display:block}
.qr-placeholder{width:190px;height:190px;display:grid;place-items:center;color:#596273;font-size:12px}
.qr-note{color:var(--muted);font-size:11.5px;margin:11px auto;max-width:320px}
.hidden{display:none!important}

@media(max-width:860px){
  .workspace{grid-template-columns:1fr;gap:12px}
  .sidebar{
    display:flex;overflow-x:auto;gap:8px;padding:10px;border-radius:18px;
    scrollbar-width:none;-webkit-overflow-scrolling:touch;
  }
  .sidebar::-webkit-scrollbar{display:none}
  .sb-label{display:none}
  .nav-item{width:auto;flex-shrink:0;margin-bottom:0;padding:9px 12px;border-radius:13px}
  .nav-sub{display:none}
  .kpi-grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
  .field-grid-3,.field-grid-2,.acc-grid{grid-template-columns:1fr}
  .gc-list{grid-template-columns:1fr}
}
</style>
</head>
<body>

<div class="shell">
<header class="mast">
  <div class="brand">
    <span class="glass-orb"></span>
    <div>
      <span class="brand-title">TELEGRAM STUDIO</span>
      <span class="brand-sub">LIQUID GLASS SUITE</span>
    </div>
  </div>
  <div class="top-right">
    <div class="time-box">
      <div class="clock" id="liveClock">--:--:-- AM</div>
      <div class="date-sub" id="liveDate">Loading...</div>
    </div>
    {% if request.endpoint != 'dash_login' %}<a class="logout" href="/logout">Log out</a>{% endif %}
  </div>
</header>
{% block content %}{% endblock %}
<div class="footnote">TELEGRAM STUDIO · MOBILE &amp; DESKTOP CONTROL PANEL</div>
</div>

<script>
(()=>{
  const clockEl = document.getElementById('liveClock');
  const dateEl = document.getElementById('liveDate');
  const tickClock = () => {
    const now = new Date();
    if (clockEl) {
      clockEl.textContent = new Intl.DateTimeFormat('en-IN', {
        timeZone: 'Asia/Kolkata',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: true
      }).format(now).toUpperCase();
    }
    if (dateEl) {
      dateEl.textContent = new Intl.DateTimeFormat('en-IN', {
        timeZone: 'Asia/Kolkata',
        day: '2-digit',
        month: 'short',
        year: 'numeric'
      }).format(now);
    }
  };
  tickClock();
  setInterval(tickClock, 1000);
})();
</script>
{% block scripts %}{% endblock %}
</body>
</html>
"""

LOGIN_HTML = BASE_HTML.replace(
    "{% block content %}{% endblock %}",
    """
<div class="card" style="max-width:440px;margin:28px auto"><div class="section-tag">IDENTITY VERIFICATION</div><h2>Admin authentication</h2>
<p class="hint" style="margin-bottom:12px">Unlock the Telegram Outreach Studio.</p>
{% if error %}<div class="alert">{{ error }}</div>{% endif %}<form method="post"><label>ACCESS PASSWORD</label><input type="password" name="password" placeholder="Enter dashboard password" autofocus required><button class="btn" style="width:100%;margin-top:16px">Unlock Studio →</button></form></div>
""",
).replace("{% block scripts %}{% endblock %}", "")

TG_LOGIN_HTML = BASE_HTML.replace(
    "{% block content %}{% endblock %}",
    """
<div class="card" style="max-width:480px;margin:20px auto"><div class="section-tag">TELEGRAM ACCOUNT SLOT #{{ slot }}</div><h2>Connect Account #{{ slot }}</h2>{% if error %}<div class="alert">{{ error }}</div>{% endif %}
<div class="auth-switch"><button type="button" id="otpTab" class="active" onclick="showAuth('otp')">Phone number</button><button type="button" id="qrTab" onclick="showAuth('qr')">QR code</button></div>
<div id="otpPanel">{% if step == 'phone' %}<form method="post" action="/tg/phone"><input type="hidden" name="slot" value="{{ slot }}"><label>PHONE NUMBER</label><input type="tel" name="phone" placeholder="+91XXXXXXXXXX" autofocus required><button class="btn" style="width:100%;margin-top:14px">Continue</button></form>{% endif %}
{% if step == 'otp' %}<form method="post" action="/tg/otp"><input type="hidden" name="slot" value="{{ slot }}"><label>LOGIN CODE (DO NOT PASTE IN TELEGRAM CHAT)</label><input type="text" name="otp" inputmode="numeric" placeholder="Enter fresh 5-digit code" required><button class="btn" style="width:100%;margin-top:14px">Verify code</button></form><div style="margin-top:10px;text-align:center"><a href="/tg/login?slot={{ slot }}&step=phone" class="muted" style="font-size:12px">Code expired? Request fresh OTP →</a></div>{% endif %}</div>
<div id="qrPanel" class="hidden"><div class="qr-panel"><div class="qr-frame"><div id="qrPlaceholder" class="qr-placeholder">Tap below to generate QR</div><img id="qrImage" class="hidden" alt="Telegram login QR code"></div><p id="qrStatus" class="qr-note">Open Telegram → Settings → Devices → Link Desktop Device.</p><button class="btn" type="button" id="qrStart" onclick="startQR()">Generate QR code</button></div></div>
{% if step == '2fa' %}<div class="rule"></div><form method="post" action="/tg/2fa"><input type="hidden" name="slot" value="{{ slot }}"><label>TWO-STEP VERIFICATION PASSWORD</label><input type="password" name="pw" autofocus required><button class="btn" style="width:100%;margin-top:14px">Verify account</button></form>{% endif %}
<div style="margin-top:14px;text-align:center"><a href="/dashboard?tab=5" class="muted" style="font-size:12px">← Back to Studio</a></div>
</div>
""",
).replace(
    "{% block scripts %}{% endblock %}",
    """
<script>
const SLOT = {{ slot }};
function showAuth(which){const qr=which==='qr';document.getElementById('otpPanel').classList.toggle('hidden',qr);document.getElementById('qrPanel').classList.toggle('hidden',!qr);document.getElementById('otpTab').classList.toggle('active',!qr);document.getElementById('qrTab').classList.toggle('active',qr);if(qr&&!document.getElementById('qrImage').src)startQR();}
let qrPoll=null;
async function startQR(){const btn=document.getElementById('qrStart'),status=document.getElementById('qrStatus'),img=document.getElementById('qrImage'),placeholder=document.getElementById('qrPlaceholder');btn.disabled=true;btn.textContent='Generating…';status.textContent='Creating a secure login QR…';img.classList.add('hidden');placeholder.classList.remove('hidden');try{const r=await fetch('/tg/qr/start?slot='+SLOT,{method:'POST'}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Could not create QR code');img.src=d.image;img.classList.remove('hidden');placeholder.classList.add('hidden');status.textContent='Scan from Telegram → Settings → Devices.';if(qrPoll)clearInterval(qrPoll);qrPoll=setInterval(checkQR,1800);}catch(e){status.textContent=e.message;btn.disabled=false;btn.textContent='Try again';}}
async function checkQR(){try{const r=await fetch('/tg/qr/status'),d=await r.json(),status=document.getElementById('qrStatus');if(d.status==='authorized'){clearInterval(qrPoll);status.textContent='Connected. Opening dashboard…';location.href='/dashboard';}else if(d.status==='2fa'){clearInterval(qrPoll);location.href='/tg/login?slot='+SLOT+'&step=2fa';}else if(d.status==='expired'||d.status==='error'){clearInterval(qrPoll);status.textContent=d.error||'QR expired. Generate a new one.';const b=document.getElementById('qrStart');b.disabled=false;b.textContent='Generate new QR';}else if(d.status==='pending'){status.textContent='Waiting for Telegram confirmation…';}}catch(e){}}
if(new URLSearchParams(location.search).get('step')==='2fa'){document.getElementById('qrPanel').classList.add('hidden');document.getElementById('otpPanel').classList.remove('hidden');document.getElementById('otpTab').classList.add('active');document.getElementById('qrTab').classList.remove('active');}
</script>
""",
)

DASHBOARD_HTML = BASE_HTML.replace(
    "{% block content %}{% endblock %}",
    """
<div class="workspace">
  <aside class="sidebar">
    <div class="sb-label">TOOLS MENU</div>

    <button type="button" class="nav-item {{ 'active' if active_tab == '1' else '' }}" id="navBtn1" onclick="openTab('1')">
      <span class="nav-num">1</span>
      <span class="nav-meta">
        <span class="nav-title">Reply Tagger (10/GC)</span>
        <span class="nav-sub">Reply &amp; tag random members</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '2' else '' }}" id="navBtn2" onclick="openTab('2')">
      <span class="nav-num">2</span>
      <span class="nav-meta">
        <span class="nav-title">All Chats ({{ dm_users|length }})</span>
        <span class="nav-sub">Lifetime chats · 1-Click</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '3' else '' }}" id="navBtn3" onclick="openTab('3')">
      <span class="nav-num">3</span>
      <span class="nav-meta">
        <span class="nav-title">Contacts ({{ contacts|length }})</span>
        <span class="nav-sub">1-Click contact broadcast</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '4' else '' }}" id="navBtn4" onclick="openTab('4')">
      <span class="nav-num">4</span>
      <span class="nav-meta">
        <span class="nav-title">GC -> Contact -> DM</span>
        <span class="nav-sub">100 genuine users / GC</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '5' else '' }}" id="navBtn5" onclick="openTab('5')">
      <span class="nav-num">5</span>
      <span class="nav-meta">
        <span class="nav-title">Accounts &amp; Chat->GC</span>
        <span class="nav-sub">Slot #1 &amp; Slot #2</span>
      </span>
    </button>
  </aside>

  <main style="min-width:0">
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-title">Active Account</div>
        <div class="kpi-val gold" id="kpiSlot">Acc #{{ snap.active_slot }}</div>
        <div class="kpi-sub">{{ me1 or me2 or 'Not Connected' }}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Lifetime Chats / Contacts</div>
        <div class="kpi-val info">{{ dm_users|length }} / {{ contacts|length }}</div>
        <div class="kpi-sub">All Chats / Saved</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Progress</div>
        <div class="kpi-val ok" id="kpiProgress">{{ snap.done_c2 }} / {{ snap.round_total }}</div>
        <div class="kpi-sub" id="kpiStage">{{ snap.stage }}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Next Action</div>
        <div class="kpi-val" style="font-size:15px;padding-top:2px" id="kpiNext">{{ snap.next_send_str }}</div>
        <div class="kpi-sub" id="kpiCurrTarget">{{ snap.current_target }}</div>
      </div>
    </div>

    {% if error %}<div class="alert">{{ error }}</div>{% endif %}

    {% if running %}
    <div class="card">
      <div class="section-tag">LIVE EXECUTION · {{ snap.mode_label }}</div>
      <div class="status-bar">
        {% if paused %}
          <span class="dot dot-yellow"></span><b class="gold">PAUSED</b>
        {% else %}
          <span class="dot dot-green"></span><b class="ok" id="liveStageTxt">{{ snap.stage }}</b>
        {% endif %}
        <span class="pill-tag">{{ snap.current_target }}</span>
        <div class="row" style="margin-left:auto">
          {% if paused %}
            <form method="post" action="/dm/resume"><button class="btn btn-green btn-sm">Resume</button></form>
          {% else %}
            <form method="post" action="/dm/pause"><button class="btn btn-yellow btn-sm">Pause</button></form>
          {% endif %}
          <form method="post" action="/dm/stop"><button class="btn btn-red btn-sm">Stop</button></form>
        </div>
      </div>

      <div class="field-grid-2">
        <div>
          <label style="margin-top:0">QUEUE (<span id="liveUserCount">{{ snap.round_total }}</span>)</label>
          <div class="scroll-pane" id="liveUsersBox">
            {% for u in snap.users %}
            <div class="u-row">
              <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap"><b>@{{ u.username }}</b> <span class="muted">({{ u.name }})</span></span>
              <span style="flex-shrink:0">
                <span class="pill-tag {{ 'pill-ok' if u.col1 in ['Added','Mutual','Reply Tag'] else '' }}">{{ u.col1 }}</span>
                <span class="pill-tag {{ 'pill-ok' if u.col2 in ['Sent','Added to GC','Replied'] else ('pill-warn' if u.col2 in ['Skipped','Privacy Block','Invite Sent'] else ('pill-err' if u.col2 == 'Failed' else '')) }}">{{ u.col2 }}</span>
              </span>
            </div>
            {% endfor %}
          </div>
        </div>
        <div>
          <label style="margin-top:0">ACTIVITY LOGS</label>
          <div class="scroll-pane" id="liveLogsBox">
            {% for l in snap.logs %}
            <div class="log-row"><span class="muted">[{{ l.ts }}]</span> {{ l.text }}</div>
            {% endfor %}
          </div>
        </div>
      </div>
    </div>
    {% endif %}

    <!-- TOOL 1: MULTI-GC REPLY-TAGGER -->
    <section id="view1" class="{{ '' if active_tab == '1' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 01 · MULTI-GC REPLY TAGGER</div>
        <h2>Reply 1-by-1 to 10 Random Chat Users Per Group (30s Gap)</h2>
        <p class="hint" style="margin-bottom:10px">Har selected GC ke 10 random users ki chat par <b>1/1 Reply</b> karega (har reply ke baad <b>30s wait</b>), phir agli GC mein jayega.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Tab <b>5. Accounts</b> mein Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="multi_gc_tagger">
          <input type="hidden" name="tab" value="1">

          <label style="margin-top:0">MESSAGE TO POST (AS REPLY WITH TAGS)</label>
          <textarea name="tag_message" rows="2" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣</textarea>

          <div class="field-grid-3">
            <div>
              <label>ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>MEMBERS PER GC</label>
              <input type="number" name="tag_count" value="10" min="1" max="30" required>
            </div>
            <div>
              <label>GAP BETWEEN GCs</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:110px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">TARGET GCs (<span id="tagGcSelCount">0</span> / {{ groups|length }})</label>
            <div class="row">
              <input type="text" id="tagGcSearch" class="gc-search" placeholder="Search GCs..." oninput="filterList('tagGcSearch', '.tag-gc-item')">
              <button type="button" class="btn btn-gold btn-sm" onclick="toggleBoxes('.tag-gc-item', 'gids', true, updateTagGC)">All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.tag-gc-item', 'gids', false, updateTagGC)">Clear</button>
              <a href="/dm/refresh?tab=1" class="btn btn-ghost btn-sm">Refresh</a>
            </div>
          </div>

          <div class="gc-list">
            {% for g in groups %}
            <div class="gc-card tag-gc-item" data-name="{{ g.name|lower }}" id="card_tg_{{ g.id }}">
              <label class="gc-left">
                <input type="checkbox" name="gids" value="{{ g.id }}" onchange="updateTagGC()">
                <div class="gc-info">
                  <div class="gc-title">{{ g.name }}</div>
                  <div class="gc-type">{{ g.type }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="rule"></div>

          <div class="row">
            <label style="display:flex;align-items:center;gap:7px;margin:0;cursor:pointer">
              <input type="checkbox" name="loop_forever" value="1" checked style="width:16px;height:16px;accent-color:#ffd67a">
              <span>Continuous Loop</span>
            </label>
            <label style="display:flex;align-items:center;gap:7px;margin:0 0 0 10px;cursor:pointer">
              <input type="checkbox" name="use_typing" value="1" checked style="width:16px;height:16px;accent-color:#6ee7b7">
              <span>Typing Indicator</span>
            </label>
          </div>

          <div class="row" style="margin-top:14px">
            <button class="btn btn-gold" style="width:100%" {% if not groups %}disabled{% endif %}>Start 1-by-1 Reply →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- TOOL 2: LIFETIME DM CHATS 1-CLICK BROADCAST -->
    <section id="view2" class="{{ '' if active_tab == '2' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 02 · LIFETIME DM CHATS BROADCAST</div>
        <h2>Total Lifetime Chats: <span class="info">{{ dm_users|length }}</span></h2>
        <p class="hint" style="margin-bottom:10px">Aapke account ki <b>recent chat ke hisab se</b> poori lifetime ki sabhi private DM chats yahan load hain. Ek click mein sabko message bhej sakte hain.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Tab <b>5. Accounts</b> mein Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="chat_broadcast">
          <input type="hidden" name="tab" value="2">

          <label style="margin-top:0">BROADCAST MESSAGE (1 PER LINE)</label>
          <textarea name="messages_raw" rows="2" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>GAP</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="5" min="3" max="1440" required>
                <select name="dm_gap_unit" style="max-width:110px">
                  <option value="seconds" selected>Seconds</option>
                  <option value="minutes">Minutes</option>
                </select>
              </div>
            </div>
            <div>
              <label>1-CLICK BROADCAST</label>
              <button type="submit" name="send_all_chats" value="1" class="btn btn-cyan" style="width:100%" {% if not dm_users %}disabled{% endif %}>Send All ({{ dm_users|length }}) →</button>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">LIFETIME CHATS (<span id="dmChatSelCount">0</span> / {{ dm_users|length }})</label>
            <div class="row">
              <input type="text" id="dmChatSearch" class="gc-search" placeholder="Search chat..." oninput="filterList('dmChatSearch', '.dm-item')">
              <button type="button" class="btn btn-cyan btn-sm" onclick="toggleBoxes('.dm-item', 'dmuids', true, updateDMChat)">All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.dm-item', 'dmuids', false, updateDMChat)">Clear</button>
            </div>
          </div>

          <div class="gc-list">
            {% for u in dm_users %}
            <div class="gc-card dm-item" data-name="{{ (u.username + ' ' + u.name)|lower }}" id="card_dm_{{ u.uid }}">
              <label class="gc-left">
                <input type="checkbox" name="dmuids" value="{{ u.uid }}" checked onchange="updateDMChat()">
                <div class="gc-info">
                  <div class="gc-title">{{ ('@' + u.username) if u.has_username else u.name }}</div>
                  <div class="gc-type">{{ 'MUTUAL' if u.mutual else 'LIFETIME CHAT' }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:14px">
            <button type="submit" class="btn btn-green" style="width:100%" {% if not dm_users %}disabled{% endif %}>Send to Selected Chats →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- TOOL 3: SAVED CONTACTS 1-CLICK BROADCAST -->
    <section id="view3" class="{{ '' if active_tab == '3' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 03 · SAVED CONTACTS BROADCAST</div>
        <h2>Total Contacts: <span class="ok">{{ contacts|length }}</span></h2>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Tab <b>5. Accounts</b> mein Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="direct_contacts">
          <input type="hidden" name="tab" value="3">

          <label style="margin-top:0">CONTACT MESSAGE (1 PER LINE)</label>
          <textarea name="messages_raw" rows="2" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>GAP</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:110px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
            <div>
              <label>1-CLICK BROADCAST</label>
              <button type="submit" name="send_all_contacts" value="1" class="btn btn-green" style="width:100%" {% if not contacts %}disabled{% endif %}>Send All ({{ contacts|length }}) →</button>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">CONTACTS (<span id="contactSelCount">0</span> / {{ contacts|length }})</label>
            <div class="row">
              <input type="text" id="contactSearch" class="gc-search" placeholder="Search @username..." oninput="filterList('contactSearch', '.ct-item')">
              <button type="button" class="btn btn-green btn-sm" onclick="toggleBoxes('.ct-item', 'cuids', true, updateCT)">All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.ct-item', 'cuids', false, updateCT)">Clear</button>
            </div>
          </div>

          <div class="gc-list">
            {% for c in contacts %}
            <div class="gc-card ct-item" data-name="{{ (c.username + ' ' + c.name)|lower }}" id="card_c_{{ c.uid }}">
              <label class="gc-left">
                <input type="checkbox" name="cuids" value="{{ c.uid }}" checked onchange="updateCT()">
                <div class="gc-info">
                  <div class="gc-title">@{{ c.username }} <span class="muted">({{ c.name }})</span></div>
                  <div class="gc-type">{{ 'MESSAGED' if c.already_sent else 'SAVED CONTACT' }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:14px">
            <button type="submit" class="btn btn-cyan" style="width:100%" {% if not contacts %}disabled{% endif %}>Send to Selected Contacts →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- TOOL 4: GC -> CONTACTS -> DM -->
    <section id="view4" class="{{ '' if active_tab == '4' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 04 · GC -> CONTACTS -> DM</div>
        <h2>Pick 100 Genuine Members, Save &amp; DM</h2>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Tab <b>5. Accounts</b> mein Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="gc_pipeline">
          <input type="hidden" name="tab" value="4">

          <label style="margin-top:0">DM MESSAGE VARIATIONS (1 PER LINE)</label>
          <textarea name="messages_raw" rows="2" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>USERS / GC &amp; ADD GAP (S)</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="per_gc_limit" value="100" min="1" max="250" required>
                <input type="number" name="contact_gap_sec" value="4" min="1" max="60" required>
              </div>
            </div>
            <div>
              <label>DM GAP</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:110px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">SELECT GCs (<span id="selectedCount">0</span> / {{ groups|length }})</label>
            <div class="row">
              <input type="text" id="gcSearch" class="gc-search" placeholder="Search GCs..." oninput="filterList('gcSearch', '.gc-item')">
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.gc-item', 'gids', true, updateGC)">All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.gc-item', 'gids', false, updateGC)">Clear</button>
            </div>
          </div>

          <div class="gc-list">
            {% for g in groups %}
            <div class="gc-card gc-item" data-name="{{ g.name|lower }}" id="card_g_{{ g.id }}">
              <label class="gc-left">
                <input type="checkbox" name="gids" value="{{ g.id }}" onchange="updateGC()">
                <div class="gc-info">
                  <div class="gc-title">{{ g.name }}</div>
                  <div class="gc-type">{{ g.type }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:14px">
            <button class="btn btn-green" style="flex:1" {% if not groups %}disabled{% endif %}>Start Contact Sync &amp; DM →</button>
            <button type="submit" formaction="/dm/reset-history?tab=4" formnovalidate class="btn btn-ghost btn-sm">Reset ({{ snap.ever_sent }})</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- TOOL 5: ACCOUNTS & LIFETIME CHAT-TO-GC -->
    <section id="view5" class="{{ '' if active_tab == '5' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 05A · DUAL ACCOUNTS &amp; FAILOVER</div>
        <h2>Connected Accounts</h2>

        <div class="acc-grid">
          <div class="acc-box {{ 'active-acc' if me1 else '' }}">
            <div>
              <div class="section-tag" style="margin-bottom:2px">SLOT #1 · PRIMARY</div>
              {% if me1 %}<div class="ok" style="font-weight:700">● {{ me1 }}</div>{% else %}<div class="muted">Not connected</div>{% endif %}
            </div>
            <div class="row">
              {% if me1 %}<a href="/tg/logout?slot=1" class="btn btn-ghost btn-sm">Disconnect</a>{% else %}<a href="/tg/login?slot=1" class="btn btn-green btn-sm">Connect #1</a>{% endif %}
            </div>
          </div>

          <div class="acc-box {{ 'active-acc' if me2 else '' }}">
            <div>
              <div class="section-tag" style="margin-bottom:2px">SLOT #2 · BACKUP</div>
              {% if me2 %}<div class="ok" style="font-weight:700">● {{ me2 }}</div>{% else %}<div class="muted">Not connected</div>{% endif %}
            </div>
            <div class="row">
              {% if me2 %}<a href="/tg/logout?slot=2" class="btn btn-ghost btn-sm">Disconnect</a>{% else %}<a href="/tg/login?slot=2" class="btn btn-cyan btn-sm">Connect #2</a>{% endif %}
            </div>
          </div>
        </div>
      </div>

      {% if (me1 or me2) and not running %}
      <div class="card">
        <div class="section-tag">TOOL 05B · LIFETIME DM CHATS -> ADD TO GC</div>
        <h2>Add Lifetime DM Chat Users Into Target Group</h2>
        <p class="hint" style="margin-bottom:10px">Recent chat ke hisab se poori lifetime ki saari DM chats ({{ dm_users|length }} users) read ho rahi hain. Reset button dabane par saved add history clear ho jayegi aur sabko dobara add kar payenge.</p>
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="chat_to_gc">
          <input type="hidden" name="tab" value="5">

          <div class="field-grid-3">
            <div>
              <label style="margin-top:0">ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label style="margin-top:0">TARGET GROUP</label>
              <select name="target_gid" required>
                {% for g in groups %}<option value="{{ g.id }}">{{ g.name }}</option>{% endfor %}
              </select>
            </div>
            <div>
              <label style="margin-top:0">ADD GAP (SECONDS)</label>
              <input type="number" name="add_gap_sec" value="25" min="5" max="300" required>
            </div>
          </div>

          <label>FALLBACK INVITE DM (IF PRIVACY BLOCKS ADD)</label>
          <input type="text" name="fallback_invite_msg" value="Hey {name}, join our active group: @tosifnetworkgc 🚀">

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">LIFETIME CHATS (<span id="addGcSelCount">0</span> / {{ dm_users|length }})</label>
            <div class="row">
              <button type="button" class="btn btn-purple btn-sm" onclick="toggleBoxes('.add-gc-item', 'dmuids', true, updateAddGC)">All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.add-gc-item', 'dmuids', false, updateAddGC)">Clear</button>
            </div>
          </div>

          <div class="gc-list">
            {% for u in dm_users %}
            <div class="gc-card add-gc-item" id="card_agc_{{ u.uid }}">
              <label class="gc-left">
                <input type="checkbox" name="dmuids" value="{{ u.uid }}" {{ 'checked' if u.mutual else '' }} onchange="updateAddGC()">
                <div class="gc-info">
                  <div class="gc-title">{{ ('@' + u.username) if u.has_username else u.name }}</div>
                  <div class="gc-type">{{ 'MUTUAL' if u.mutual else 'LIFETIME CHAT' }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:14px">
            <button class="btn btn-purple" style="flex:1" {% if not dm_users or not groups %}disabled{% endif %}>Add Selected Users to GC →</button>
            <button type="submit" formaction="/dm/reset-gc-history?tab=5" formnovalidate class="btn btn-ghost btn-sm">Reset Added ({{ snap.ever_added_gc }})</button>
          </div>
        </form>
      </div>
      {% endif %}
    </section>
  </main>
</div>
""",
).replace(
    "{% block scripts %}{% endblock %}",
    """
<script>
function openTab(tabId){
  ['1','2','3','4','5'].forEach(id => {
    const view = document.getElementById('view' + id);
    const btn = document.getElementById('navBtn' + id);
    if (view) view.classList.toggle('hidden', id !== tabId);
    if (btn) btn.classList.toggle('active', id === tabId);
  });
  const url = new URL(window.location);
  url.searchParams.set('tab', tabId);
  window.history.replaceState({}, '', url);
}

function updateTagGC(){
  let c = 0;
  document.querySelectorAll('.tag-gc-item input[name="gids"]').forEach(b => {
    const card = document.getElementById('card_tg_' + b.value);
    if (b.checked) { c++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('tagGcSelCount');
  if (el) el.textContent = c;
}

function updateGC(){
  let c = 0;
  document.querySelectorAll('.gc-item input[name="gids"]').forEach(b => {
    const card = document.getElementById('card_g_' + b.value);
    if (b.checked) { c++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('selectedCount');
  if (el) el.textContent = c;
}

function updateCT(){
  let c = 0;
  document.querySelectorAll('.ct-item input[name="cuids"]').forEach(b => {
    const card = document.getElementById('card_c_' + b.value);
    if (b.checked) { c++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('contactSelCount');
  if (el) el.textContent = c;
}

function updateDMChat(){
  let c = 0;
  document.querySelectorAll('.dm-item input[name="dmuids"]').forEach(b => {
    const card = document.getElementById('card_dm_' + b.value);
    if (b.checked) { c++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('dmChatSelCount');
  if (el) el.textContent = c;
}

function updateAddGC(){
  let c = 0;
  document.querySelectorAll('.add-gc-item input[name="dmuids"]').forEach(b => {
    const card = document.getElementById('card_agc_' + b.value);
    if (b.checked) { c++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('addGcSelCount');
  if (el) el.textContent = c;
}

function toggleBoxes(cardSelector, inputName, state, cbFn){
  document.querySelectorAll(cardSelector).forEach(card => {
    if (card.style.display === 'none') return;
    const cb = card.querySelector(`input[name="${inputName}"]`);
    if (cb) cb.checked = state;
  });
  cbFn();
}

function filterList(inputId, cardSelector){
  const q = (document.getElementById(inputId)?.value || '').toLowerCase().trim();
  document.querySelectorAll(cardSelector).forEach(card => {
    const name = card.getAttribute('data-name') || '';
    card.style.display = name.includes(q) ? '' : 'none';
  });
}

updateTagGC();
updateGC();
updateCT();
updateDMChat();
updateAddGC();

{% if running %}
setInterval(async () => {
  try {
    const r = await fetch('/dm/status');
    const d = await r.json();
    if (!d.running) {
      location.href = '/dashboard?tab=' + (d.snap?.active_tab || '1');
      return;
    }
    const s = d.snap || {};
    document.getElementById('kpiSlot').textContent = 'Acc #' + (s.active_slot ?? 1);
    document.getElementById('kpiProgress').textContent = `${s.done_c2 ?? 0} / ${s.round_total ?? 0}`;
    document.getElementById('kpiStage').textContent = s.stage || '';
    document.getElementById('kpiNext').textContent = s.next_send_str || '—';
    document.getElementById('kpiCurrTarget').textContent = s.current_target || '';
    const stEl = document.getElementById('liveStageTxt');
    if (stEl) stEl.textContent = s.stage || '';

    const uBox = document.getElementById('liveUsersBox');
    if (uBox && s.users) {
      document.getElementById('liveUserCount').textContent = s.users.length;
      uBox.innerHTML = s.users.map(u => {
        const c1Cls = ['Added','Mutual','Reply Tag'].includes(u.col1) ? 'pill-ok' : '';
        const c2Cls = ['Sent','Added to GC','Replied'].includes(u.col2) ? 'pill-ok' : (['Skipped','Privacy Block','Invite Sent'].includes(u.col2) ? 'pill-warn' : (u.col2 === 'Failed' ? 'pill-err' : ''));
        return `<div class="u-row"><span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap"><b>@${u.username}</b> <span class="muted">(${u.name})</span></span><span style="flex-shrink:0"><span class="pill-tag ${c1Cls}">${u.col1}</span> <span class="pill-tag ${c2Cls}">${u.col2}</span></span></div>`;
      }).join('');
    }

    const lBox = document.getElementById('liveLogsBox');
    if (lBox && s.logs) {
      lBox.innerHTML = s.logs.map(l => `<div class="log-row"><span class="muted">[${l.ts}]</span> ${l.text}</div>`).join('');
    }
  } catch (e) {}
}, 2500);
{% endif %}
</script>
""",
)


# ── Helpers & Error Handler ───────────────────────────────────
def require_login(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("authed"):
            return redirect(url_for("dash_login"))
        return f(*args, **kwargs)

    return decorated


async def _get_me(client):
    try:
        me = await client.get_me()
        if not me:
            return None
        return f"{me.first_name or ''} (+{me.phone})"
    except Exception:
        return None


@app.errorhandler(Exception)
def handle_unexpected_error(err):
    traceback.print_exc()
    msg = str(err)[:140] or "Action redirected"
    if session.get("authed"):
        return redirect(url_for("dashboard") + f"?error={msg.replace(' ', '+')}")
    return render_template_string(LOGIN_HTML, error=msg), 200


# ── Routes: Dashboard Login ───────────────────────────────────
@app.route("/", methods=["GET"])
@require_login
def index():
    return redirect(url_for("dashboard"))


@app.route("/login", methods=["GET", "POST"])
def dash_login():
    if session.get("authed"):
        return redirect(url_for("dashboard"))
    error = None
    if request.method == "POST":
        pw = request.form.get("password", "")
        if pw == DASH_PASSWORD:
            session.permanent = True
            session["authed"] = True
            return redirect(url_for("dashboard"))
        error = "Wrong password."
    return render_template_string(LOGIN_HTML, error=error)


@app.route("/logout")
def dash_logout():
    session.clear()
    return redirect(url_for("dash_login"))


# ── Routes: Dual-Account Telegram Connect ─────────────────────
@app.route("/tg/login", methods=["GET"])
@require_login
def tg_login():
    slot = 2 if int(request.args.get("slot", 1)) == 2 else 1
    return render_template_string(TG_LOGIN_HTML, slot=slot, step=request.args.get("step", "phone"), error=None)


@app.route("/tg/phone", methods=["POST"])
@require_login
def tg_phone():
    slot = 2 if int(request.form.get("slot", 1)) == 2 else 1
    phone = request.form.get("phone", "").strip()
    try:
        loop = get_loop()

        async def _send_code():
            old = _clients.get(slot)
            if old is not None:
                try:
                    await old.disconnect()
                except Exception:
                    pass
                _clients[slot] = None
            c = build_tg_client(slot, fresh=True)
            await c.connect()
            result = await c.send_code_request(phone)
            _clients[slot] = c
            return result.phone_code_hash

        ph = asyncio.run_coroutine_threadsafe(_send_code(), loop).result(timeout=20)
        session[f"tg_phone_{slot}"] = phone
        session[f"tg_ph_{slot}"] = ph
        return render_template_string(TG_LOGIN_HTML, slot=slot, step="otp", error=None)
    except Exception as e:
        return render_template_string(TG_LOGIN_HTML, slot=slot, step="phone", error=str(e))


@app.route("/tg/qr/start", methods=["POST"])
@require_login
def tg_qr_start():
    global _qr_task, _qr_state
    slot = 2 if int(request.args.get("slot", 1)) == 2 else 1
    try:

        async def _begin_qr():
            global _qr_task, _qr_state
            old = _clients.get(slot)
            if old is not None:
                try:
                    await old.disconnect()
                except Exception:
                    pass
                _clients[slot] = None
            c = build_tg_client(slot, fresh=True)
            await c.connect()
            qr_login = await c.qr_login()
            _clients[slot] = c
            _qr_state = {"slot": slot, "status": "pending", "error": None}

            async def _wait_for_scan():
                global _qr_state
                try:
                    await qr_login.wait(timeout=180)
                    save_slot_session(slot, c)
                    _qr_state = {"slot": slot, "status": "authorized", "error": None}
                except errors.SessionPasswordNeededError:
                    _qr_state = {"slot": slot, "status": "2fa", "error": None}
                except (asyncio.TimeoutError, TimeoutError):
                    _qr_state = {"slot": slot, "status": "expired", "error": "QR code expired. Generate a new one."}
                except Exception as exc:
                    _qr_state = {"slot": slot, "status": "error", "error": str(exc)[:180]}

            _qr_task = asyncio.create_task(_wait_for_scan())
            return qr_login.url

        qr_url = asyncio.run_coroutine_threadsafe(_begin_qr(), get_loop()).result(timeout=25)
        qr = qrcode.QRCode(border=2, box_size=8, error_correction=qrcode.constants.ERROR_CORRECT_M)
        qr.add_data(qr_url)
        qr.make(fit=True)
        svg = qr.make_image(image_factory=SvgPathImage)
        output = io.BytesIO()
        svg.save(output)
        image_data = base64.b64encode(output.getvalue()).decode("ascii")
        return jsonify({"ok": True, "image": "data:image/svg+xml;base64," + image_data})
    except Exception as exc:
        _qr_state = {"slot": slot, "status": "error", "error": str(exc)[:180]}
        return jsonify({"ok": False, "error": str(exc)[:180]}), 500


@app.route("/tg/qr/status", methods=["GET"])
@require_login
def tg_qr_status():
    return jsonify(_qr_state)


@app.route("/tg/otp", methods=["POST"])
@require_login
def tg_otp():
    slot = 2 if int(request.form.get("slot", 1)) == 2 else 1
    otp = request.form.get("otp", "").strip()
    phone = session.get(f"tg_phone_{slot}")
    ph = session.get(f"tg_ph_{slot}")
    c = _clients.get(slot)
    if not c:
        return redirect(url_for("tg_login", slot=slot))
    try:

        async def _sign_in():
            await c.sign_in(phone=phone, code=otp, phone_code_hash=ph)
            save_slot_session(slot, c)

        asyncio.run_coroutine_threadsafe(_sign_in(), get_loop()).result(timeout=20)
        return redirect(url_for("dashboard", tab="1"))
    except errors.SessionPasswordNeededError:
        return render_template_string(TG_LOGIN_HTML, slot=slot, step="2fa", error=None)
    except Exception as e:
        return render_template_string(TG_LOGIN_HTML, slot=slot, step="otp", error=str(e))


@app.route("/tg/2fa", methods=["POST"])
@require_login
def tg_2fa():
    slot = 2 if int(request.form.get("slot", 1)) == 2 else 1
    pw = request.form.get("pw", "").strip()
    c = _clients.get(slot)
    if not c:
        return redirect(url_for("tg_login", slot=slot))
    try:

        async def _sign_2fa():
            await c.sign_in(password=pw)
            save_slot_session(slot, c)

        asyncio.run_coroutine_threadsafe(_sign_2fa(), get_loop()).result(timeout=20)
        return redirect(url_for("dashboard", tab="1"))
    except Exception as e:
        return render_template_string(TG_LOGIN_HTML, slot=slot, step="2fa", error=str(e))


@app.route("/tg/logout")
@require_login
def tg_logout_route():
    slot = 2 if int(request.args.get("slot", 1)) == 2 else 1
    c = _clients.get(slot)
    if c:
        try:
            asyncio.run_coroutine_threadsafe(c.log_out(), get_loop()).result(timeout=10)
        except Exception:
            pass
        _clients[slot] = None
    clear_slot_session(slot)
    return redirect(url_for("dashboard", tab="5"))


# ── Routes: Dashboard & Controls ──────────────────────────────
def is_worker_running() -> bool:
    return _worker_task is not None and not _worker_task.done() and not ST.stopped


@app.route("/dashboard")
@require_login
def dashboard():
    me1 = None
    me2 = None
    groups = []
    contacts = []
    dm_users = []
    running = is_worker_running()
    active_tab = request.args.get("tab") or (ST.active_tab if running else "1")
    if active_tab not in ("1", "2", "3", "4", "5"):
        active_tab = "1"
    error = request.args.get("error")

    try:
        loop = get_loop()
        c1 = asyncio.run_coroutine_threadsafe(ensure_slot_client(1), loop).result(timeout=20)
        c2 = asyncio.run_coroutine_threadsafe(ensure_slot_client(2), loop).result(timeout=20)

        if c1:
            me1 = asyncio.run_coroutine_threadsafe(_get_me(c1), loop).result(timeout=10)
        if c2:
            me2 = asyncio.run_coroutine_threadsafe(_get_me(c2), loop).result(timeout=10)

        if not (me1 or me2) and not request.args.get("tab"):
            active_tab = "5"

        primary_c = c1 or c2
        if primary_c and not running:
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(primary_c), loop).result(timeout=45)
            groups = [{"id": g["id"], "name": g["name"], "type": g["type"]} for g in raw_g]
            app.config["_groups_cache"] = {g["id"]: g for g in raw_g}

            raw_c = asyncio.run_coroutine_threadsafe(fetch_saved_contacts_list(primary_c), loop).result(timeout=45)
            contacts = [
                {
                    "uid": x["uid"],
                    "username": x["username"],
                    "name": x["name"],
                    "already_sent": x["already_sent"],
                    "mutual": x["mutual"],
                }
                for x in raw_c
            ]
            app.config["_contacts_cache"] = {x["uid"]: x for x in raw_c}

            default_target_gc = raw_g[0] if raw_g else None
            raw_dm = asyncio.run_coroutine_threadsafe(
                fetch_lifetime_dm_chat_users(
                    primary_c,
                    default_target_gc["name"] if default_target_gc else None,
                    default_target_gc["entity"] if default_target_gc else None,
                ),
                loop,
            ).result(timeout=60)
            dm_users = [
                {
                    "uid": x["uid"],
                    "username": x["username"],
                    "has_username": x["has_username"],
                    "name": x["name"],
                    "mutual": x["mutual"],
                }
                for x in raw_dm
            ]
            app.config["_dm_users_cache"] = {x["uid"]: x for x in raw_dm}
    except Exception as e:
        error = str(e)

    return render_template_string(
        DASHBOARD_HTML,
        active_tab=active_tab,
        me1=me1,
        me2=me2,
        groups=groups,
        contacts=contacts,
        dm_users=dm_users,
        running=running,
        paused=ST.paused,
        snap=ST.snap(),
        error=error,
    )


@app.route("/dm/refresh")
@require_login
def dm_refresh():
    tab = request.args.get("tab", "1")
    return redirect(url_for("dashboard", tab=tab))


@app.route("/dm/start", methods=["GET", "POST"])
@require_login
def dm_start():
    if request.method == "GET":
        return redirect(url_for("dashboard"))

    global _worker_task
    loop = get_loop()

    run_type = request.form.get("run_type", "multi_gc_tagger").strip()
    tab = request.form.get("tab", "1").strip()
    start_slot = 2 if int(request.form.get("start_slot", 1)) == 2 else 1

    c_start = asyncio.run_coroutine_threadsafe(ensure_slot_client(start_slot), loop).result(timeout=20)
    await_other = asyncio.run_coroutine_threadsafe(ensure_slot_client(2 if start_slot == 1 else 1), loop).result(timeout=20)
    if not c_start and await_other:
        start_slot = 2 if start_slot == 1 else 1
        c_start = await_other
    if not c_start:
        return redirect(url_for("dashboard", tab="5") + "&error=Connect+at+least+one+Telegram+account+first")

    if is_worker_running() and _worker_task is not None:
        ST.stopped = True
        loop.call_soon_threadsafe(_worker_task.cancel)

    if run_type == "multi_gc_tagger":
        gids = request.form.getlist("gids")
        tag_message = request.form.get("tag_message", "").strip()
        if not gids:
            return redirect(url_for("dashboard", tab="1") + "&error=Select+at+least+one+GC")
        if not tag_message:
            return redirect(url_for("dashboard", tab="1") + "&error=Enter+message+to+post")

        tag_count = max(1, min(30, int(request.form.get("tag_count", 10))))
        dm_gap_val = max(1, int(request.form.get("dm_gap_val", 1)))
        dm_gap_unit = request.form.get("dm_gap_unit", "minutes").strip()
        gc_gap_sec = dm_gap_val * 60 if dm_gap_unit == "minutes" else max(5, dm_gap_val)
        loop_forever = bool(request.form.get("loop_forever"))
        use_typing = bool(request.form.get("use_typing"))

        gcache = app.config.get("_groups_cache", {})
        if not gcache:
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=45)
            gcache = {g["id"]: g for g in raw_g}
            app.config["_groups_cache"] = gcache

        selected_groups = [gcache[int(g)] for g in gids if int(g) in gcache]
        ST.reset(active_tab="1", mode_label="Reply Tagger (10/GC)", step_total=len(selected_groups), start_slot=start_slot)

        async def _launch_tagger():
            return asyncio.create_task(
                run_multi_gc_tagger_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    selected_groups=selected_groups,
                    base_message=tag_message,
                    tag_count=tag_count,
                    gc_gap_sec=gc_gap_sec,
                    loop_forever=loop_forever,
                    use_typing=use_typing,
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_tagger(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="1"))

    if run_type == "chat_to_gc":
        dmuids = request.form.getlist("dmuids")
        target_gid = request.form.get("target_gid", "").strip()
        add_gap_sec = max(5, min(300, int(request.form.get("add_gap_sec", 25))))
        fallback_invite_msg = request.form.get("fallback_invite_msg", "").strip()

        if not dmuids:
            return redirect(url_for("dashboard", tab="5") + "&error=Select+at+least+one+chat+user")
        if not target_gid:
            return redirect(url_for("dashboard", tab="5") + "&error=Select+target+GC")

        gcache = app.config.get("_groups_cache", {})
        if not gcache:
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=45)
            gcache = {g["id"]: g for g in raw_g}
            app.config["_groups_cache"] = gcache
        target_grp = gcache.get(int(target_gid))
        if not target_grp:
            return redirect(url_for("dashboard", tab="5") + "&error=Target+GC+not+found")

        raw_dm = asyncio.run_coroutine_threadsafe(
            fetch_lifetime_dm_chat_users(c_start, target_grp["name"], target_grp["entity"]),
            loop,
        ).result(timeout=60)
        dmcache = {x["uid"]: x for x in raw_dm}
        app.config["_dm_users_cache"] = dmcache

        selected_chat_users = [dict(dmcache[int(uid)]) for uid in dmuids if int(uid) in dmcache]
        ST.reset(active_tab="5", mode_label="DM Chats -> Add to GC", step_total=len(selected_chat_users), start_slot=start_slot)

        async def _launch_chat_gc():
            return asyncio.create_task(
                run_chat_users_to_gc_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    target_group=target_grp,
                    chat_targets=selected_chat_users,
                    add_gap_sec=add_gap_sec,
                    fallback_invite_msg=fallback_invite_msg,
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_chat_gc(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="5"))

    messages_raw = request.form.get("messages_raw", "")
    messages = [line.strip() for line in messages_raw.splitlines() if line.strip()]
    if not messages:
        return redirect(url_for("dashboard", tab=tab) + "&error=Enter+at+least+one+message")

    dm_gap_val = max(1, int(request.form.get("dm_gap_val", 1)))
    dm_gap_unit = request.form.get("dm_gap_unit", "minutes").strip()
    dm_gap_sec = dm_gap_val * 60 if dm_gap_unit == "minutes" else max(3, dm_gap_val)
    use_typing = bool(request.form.get("use_typing", True))
    use_polymorphic = bool(request.form.get("use_polymorphic", True))

    if run_type == "chat_broadcast":
        dmcache = app.config.get("_dm_users_cache", {})
        if not dmcache:
            raw_dm = asyncio.run_coroutine_threadsafe(fetch_lifetime_dm_chat_users(c_start), loop).result(timeout=60)
            dmcache = {x["uid"]: x for x in raw_dm}
            app.config["_dm_users_cache"] = dmcache

        if request.form.get("send_all_chats") == "1":
            selected_chats = [dict(v) for v in dmcache.values()]
        else:
            dmuids = request.form.getlist("dmuids")
            selected_chats = [dict(dmcache[int(uid)]) for uid in dmuids if int(uid) in dmcache]

        if not selected_chats:
            return redirect(url_for("dashboard", tab="2") + "&error=No+chats+selected")

        ST.reset(active_tab="2", mode_label="Lifetime Chats Broadcast", step_total=1, start_slot=start_slot)

        async def _launch_chat_bc():
            return asyncio.create_task(
                run_direct_broadcast_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    targets=selected_chats,
                    messages=messages,
                    dm_gap_sec=dm_gap_sec,
                    use_typing=use_typing,
                    use_polymorphic=use_polymorphic,
                    label="Lifetime Chats Broadcast",
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_chat_bc(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="2"))

    if run_type == "direct_contacts":
        ccache = app.config.get("_contacts_cache", {})
        if not ccache:
            raw_c = asyncio.run_coroutine_threadsafe(fetch_saved_contacts_list(c_start), loop).result(timeout=45)
            ccache = {x["uid"]: x for x in raw_c}
            app.config["_contacts_cache"] = ccache

        if request.form.get("send_all_contacts") == "1":
            selected_contacts = [dict(v) for v in ccache.values()]
        else:
            cuids = request.form.getlist("cuids")
            selected_contacts = [dict(ccache[int(uid)]) for uid in cuids if int(uid) in ccache]

        if not selected_contacts:
            return redirect(url_for("dashboard", tab="3") + "&error=No+contacts+selected")

        ST.reset(active_tab="3", mode_label="Saved Contacts Broadcast", step_total=1, start_slot=start_slot)

        async def _launch_contacts():
            return asyncio.create_task(
                run_direct_broadcast_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    targets=selected_contacts,
                    messages=messages,
                    dm_gap_sec=dm_gap_sec,
                    use_typing=use_typing,
                    use_polymorphic=use_polymorphic,
                    label="Saved Contacts Broadcast",
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_contacts(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="3"))

    gids = request.form.getlist("gids")
    if not gids:
        return redirect(url_for("dashboard", tab="4") + "&error=Select+at+least+one+GC")

    per_gc_limit = max(1, min(250, int(request.form.get("per_gc_limit", 100))))
    contact_gap_sec = max(1, min(60, int(request.form.get("contact_gap_sec", 4))))

    gcache = app.config.get("_groups_cache", {})
    if not gcache:
        raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=45)
        gcache = {g["id"]: g for g in raw_g}
        app.config["_groups_cache"] = gcache

    selected_groups = [gcache[int(g)] for g in gids if int(g) in gcache]
    ST.reset(active_tab="4", mode_label="GC -> Contacts -> DM", step_total=len(selected_groups), start_slot=start_slot)

    async def _launch_gc():
        return asyncio.create_task(
            run_gc_pipeline(
                start_slot=start_slot,
                start_client=c_start,
                selected_groups=selected_groups,
                messages=messages,
                per_gc_limit=per_gc_limit,
                contact_gap_sec=contact_gap_sec,
                dm_gap_sec=dm_gap_sec,
                use_typing=use_typing,
                use_polymorphic=use_polymorphic,
            )
        )

    _worker_task = asyncio.run_coroutine_threadsafe(_launch_gc(), loop).result(timeout=10)
    return redirect(url_for("dashboard", tab="4"))


@app.route("/dm/pause", methods=["GET", "POST"])
@require_login
def dm_pause():
    ST.paused = True
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/resume", methods=["GET", "POST"])
@require_login
def dm_resume():
    ST.paused = False
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/stop", methods=["GET", "POST"])
@require_login
def dm_stop():
    global _worker_task
    ST.stopped = True
    ST.paused = False
    if _worker_task is not None and not _worker_task.done():
        get_loop().call_soon_threadsafe(_worker_task.cancel)
    _worker_task = None
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/reset-history", methods=["GET", "POST"])
@require_login
def dm_reset_history():
    tab = request.args.get("tab", "4")
    db_clear_messaged()
    return redirect(url_for("dashboard", tab=tab))


@app.route("/dm/reset-gc-history", methods=["GET", "POST"])
@require_login
def dm_reset_gc_history():
    tab = request.args.get("tab", "5")
    db_clear_added_gc()
    return redirect(url_for("dashboard", tab=tab))


@app.route("/dm/status")
@require_login
def dm_status():
    return jsonify(
        {
            "running": is_worker_running(),
            "paused": ST.paused,
            "snap": ST.snap(),
        }
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
