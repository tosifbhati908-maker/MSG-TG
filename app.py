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
    ChannelParticipantsRecent,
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


# ── Persistent Storage (Dual-Account + SQLite WAL) ────────────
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
DB_PATH = str(Path(DATA_DIR) / "tg_studio_suite_v2.db")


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


def db_ever_added_gc_count() -> int:
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM added_to_gc_users")
    val = int(c.fetchone()[0] or 0)
    conn.close()
    return val


# ── Creds & Flask Setup ───────────────────────────────────────
_API_ID = int(os.environ.get("TG_API_ID", "2040"))
_API_HASH = os.environ.get("TG_API_HASH", "b18441a1ff607e10a989891a5462e627")

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY") or "tg-liquid-glass-sidebar-suite-2026"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
DASH_PASSWORD = os.environ.get("ADMIN_PASSWORD") or "admin123"


@app.before_request
def make_session_permanent():
    session.permanent = True


# ── Global Asyncio Loop + Dual Clients (Slot 1 & Slot 2) ──────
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
            self.logs = self.logs[:240]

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
            done_c1 = sum(1 for u in self.users if u["col1"] in ("Added", "Mutual", "Warm"))
            done_c2 = sum(1 for u in self.users if u["col2"] in ("Sent", "Added to GC", "Tagged"))
            err_c2 = sum(1 for u in self.users if u["col2"] in ("Skipped", "Failed", "Privacy Block"))
            return {
                "paused": self.paused,
                "stopped": self.stopped,
                "active_tab": self.active_tab,
                "mode_label": self.mode_label,
                "stage": self.stage,
                "active_slot": self.active_slot,
                "current_target": self.current_target,
                "step_index": self.step_index,
                "step_total": self.step_total,
                "next_send_str": fmt_ampm(self.next_send_dt) if self.next_send_dt else "—",
                "done_c1": done_c1,
                "done_c2": done_c2,
                "err_c2": err_c2,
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


async def fetch_dm_chat_users(client: TelegramClient, limit_dialogs: int = 200) -> list[dict]:
    """
    Fetches ALL private DM chat users (everyone you have chatted with),
    whether or not they have a public @username (uses peer entity for direct DM broadcast).
    """
    dialogs = await client.get_dialogs(limit=limit_dialogs)
    already_ids = db_get_messaged_ids()
    dm_users = []
    for d in dialogs:
        ent = d.entity
        if not isinstance(ent, User):
            continue
        if getattr(ent, "bot", False) or getattr(ent, "deleted", False) or getattr(ent, "is_self", False):
            continue
        uname = (getattr(ent, "username", None) or "").strip()
        fname = (getattr(ent, "first_name", None) or "").strip() or uname or f"User_{ent.id}"
        lname = (getattr(ent, "last_name", None) or "").strip()
        uid = int(ent.id)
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
                "already_sent": uid in already_ids,
                "badge": "Mutual" if is_mutual else "Chat User",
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


async def fetch_random_gc_members_for_tagging(client: TelegramClient, group: dict, count: int, me_id: int) -> list[dict]:
    """
    Collects a broad pool of group members—both from the full participant list (including old/quiet members)
    AND recent message history—excludes bots, deleted accounts, admins, and self, then picks `count` (default 10) at random.
    """
    entity = group["entity"]
    admin_ids: set[int] = {me_id}
    pool_map: dict[int, dict] = {}

    if isinstance(entity, Channel):
        try:
            adm = await client(
                GetParticipantsRequest(channel=entity, filter=ChannelParticipantsAdmins(), offset=0, limit=100, hash=0)
            )
            for u in getattr(adm, "users", []):
                admin_ids.add(int(u.id))
        except Exception:
            pass

        # 1. Pull up to 400 members from participant roster (includes old/inactive members)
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

    # 2. Also scan up to 2500 historical messages to pick up older chatters if participant list is hidden
    if len(pool_map) < count * 3:
        try:
            async for msg in client.iter_messages(entity, limit=2500):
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
    return all_members[:count]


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
                    ST.log(
                        f"Acc #{cur_slot} hit limit ({type(lim_err).__name__}) -> Switched to Account #{new_slot}!",
                        "warn",
                    )
                    cur_slot, cur_client = new_slot, new_client
                    with ST._lk:
                        ST.active_slot = cur_slot
                    continue

                if isinstance(lim_err, errors.FloodWaitError) and wait_sec > 0:
                    w = int(wait_sec) + 4
                    ST.update_user(u["uid"], col2="Skipped")
                    ST.log(f"Acc #{cur_slot} FloodWait ({wait_sec}s) — waiting {w}s...", "warn")
                    await wait_interruptible(w)
                else:
                    ST.update_user(u["uid"], col2="Skipped")
                    ST.log(f"[Acc #{cur_slot} | DM {idx}/{len(targets)}] Skipped {uname_tag} (limit)", "warn")
                break

            except (
                errors.UserPrivacyRestrictedError,
                errors.UserIsBlockedError,
                errors.InputUserDeactivatedError,
            ):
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


# ── Worker 1: GC -> Add Contacts -> DM ────────────────────────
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

            ST.log(f"[GC {g_idx}/{len(selected_groups)}] Scanning '{gname}' for {per_gc_limit} genuine users...", "info")
            picked = await fetch_genuine_users(cur_client, grp, per_gc_limit, me_id)

            if ST.stopped:
                break
            if not picked:
                ST.log(f"No new genuine users found in '{gname}'. Next GC...", "warn")
                continue

            ST.set_users(picked)
            ST.log(f"Picked {len(picked)} genuine users from '{gname}'.", "ok")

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
                                ST.stage = f"Adding Contacts (Acc #{cur_slot})"
                            ST.log(f"Contact FloodWait ({fw.seconds}s) -> Switched to Account #{cur_slot}!", "warn")
                            continue
                        w = int(fw.seconds) + 3
                        ST.log(f"Contact FloodWait ({fw.seconds}s) — waiting {w}s...", "warn")
                        await wait_interruptible(w)
                        ST.update_user(u["uid"], col1="Added")
                        break
                    except Exception as cex:
                        ST.update_user(u["uid"], col1="Added")
                        ST.log(f"[Contact {idx}/{len(picked)}] @{u['username']} ({str(cex)[:32]})", "info")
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
                ST.log(f"Completed '{gname}'. Next GC in 4s...", "info")
                await wait_interruptible(4)

    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None
        ST.log("Run finished.", "info")


# ── Worker 2: Direct Saved Contacts Broadcast ─────────────────
async def run_direct_contacts_dm_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    contact_targets: list[dict],
    messages: list[str],
    dm_gap_sec: int,
    use_typing: bool,
    use_polymorphic: bool,
):
    try:
        for t in contact_targets:
            t["col1_init"] = "Added"
            t["col2_init"] = "Queued"
        ST.set_users(contact_targets)
        with ST._lk:
            ST.step_index = 1
            ST.step_total = 1
            ST.current_target = "Saved Contacts"
            ST.stage = f"Saved Contacts Broadcast (Acc #{start_slot})"

        ST.log(f"Broadcasting to {len(contact_targets)} saved contacts (Gap: {dm_gap_sec}s)...", "ok")
        await send_dm_batch_with_failover(
            active_slot=start_slot,
            active_client=start_client,
            targets=contact_targets,
            messages=messages,
            dm_gap_sec=dm_gap_sec,
            use_typing=use_typing,
            use_polymorphic=use_polymorphic,
            source_label="Saved Contacts",
        )
    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None
        ST.log("Saved Contacts broadcast finished.", "info")


# ── Worker 3A: Broadcast Message to All DM Chat Users ─────────
async def run_chat_users_broadcast_pipeline(
    start_slot: int,
    start_client: TelegramClient,
    chat_targets: list[dict],
    messages: list[str],
    dm_gap_sec: int,
    use_typing: bool,
    use_polymorphic: bool,
):
    try:
        for t in chat_targets:
            t["col1_init"] = t.get("badge", "Chat User")
            t["col2_init"] = "Queued"
        ST.set_users(chat_targets)
        with ST._lk:
            ST.step_index = 1
            ST.step_total = 1
            ST.current_target = "All Chat Users"
            ST.stage = f"Chat Broadcast (Acc #{start_slot})"

        ST.log(f"Broadcasting message to {len(chat_targets)} DM chat users (Gap: {dm_gap_sec}s)...", "ok")
        await send_dm_batch_with_failover(
            active_slot=start_slot,
            active_client=start_client,
            targets=chat_targets,
            messages=messages,
            dm_gap_sec=dm_gap_sec,
            use_typing=use_typing,
            use_polymorphic=use_polymorphic,
            source_label="DM Chat Broadcast",
        )
    except asyncio.CancelledError:
        ST.log("Stopped immediately.", "warn")
    except Exception as fatal:
        ST.log(f"Error: {fatal}", "err")
    finally:
        with ST._lk:
            ST.stage = "Stopped" if ST.stopped else "Completed"
            ST.next_send_dt = None
        ST.log("DM Chat broadcast finished.", "info")


# ── Worker 3B: Add DM Chat Users into Target GC ───────────────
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
            t["col1_init"] = t.get("badge", "Chat User")
            t["col2_init"] = "Queued"
        ST.set_users(chat_targets)

        with ST._lk:
            ST.step_index = 1
            ST.step_total = len(chat_targets)
            ST.current_target = g_name
            ST.stage = f"Adding Chat Users -> {g_name}"

        ST.log(f"Adding {len(chat_targets)} DM chat users into '{g_name}' (Gap: {add_gap_sec}s)...", "ok")

        for idx, u in enumerate(chat_targets, start=1):
            if ST.stopped:
                break
            while ST.paused and not ST.stopped:
                await asyncio.sleep(0.5)

            with ST._lk:
                ST.step_index = idx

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
                ST.log(f"[{idx}/{len(chat_targets)}] @{u['username']} already in '{g_name}'.", "info")

            except (errors.UserPrivacyRestrictedError, errors.UserNotMutualContactError) as priv_err:
                ST.update_user(u["uid"], col2="Privacy Block")
                if fallback_invite_msg:
                    try:
                        txt = fallback_invite_msg.replace("{name}", u["first_name"])
                        await start_client.send_message(u["entity"], txt, link_preview=False)
                        ST.update_user(u["uid"], col2="Invite Sent")
                        ST.log(f"[{idx}/{len(chat_targets)}] @{u['username']} add blocked -> Sent GC invite in DM!", "warn")
                    except Exception:
                        ST.log(f"[{idx}/{len(chat_targets)}] @{u['username']} blocked by privacy/mutual rule.", "warn")
                else:
                    ST.log(f"[{idx}/{len(chat_targets)}] @{u['username']} skipped ({type(priv_err).__name__}).", "warn")

            except errors.PeerFloodError:
                ST.update_user(u["uid"], col2="Skipped")
                ST.log("Temporary PeerFlood limit hit on group-add. Pausing safely...", "err")
                ST.paused = True

            except errors.FloodWaitError as fw:
                w = int(fw.seconds) + 4
                ST.log(f"FloodWait ({fw.seconds}s) — waiting {w}s...", "warn")
                await wait_interruptible(w)

            except Exception as ex:
                ST.update_user(u["uid"], col2="Failed")
                ST.log(f"[{idx}/{len(chat_targets)}] Failed @{u['username']}: {str(ex)[:55]}", "err")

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
        ST.log("Chat-to-GC run finished.", "info")


# ── Worker 4: Multi-GC Random 10-Member Mass Tag Poster ───────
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
    """
    Posts `base_message` into each selected GC while tagging `tag_count` (default 10)
    randomly chosen members (both active and older/quiet members) using HTML mentions
    (`<a href="tg://user?id=...">@username</a>`), then waits `gc_gap_sec` (default 60s)
    before moving to the next GC.
    """
    cur_slot = start_slot
    cur_client = start_client
    round_num = 0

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
                    ST.stage = f"Round #{round_num}: Tagging in {gname}"

                ST.log(f"[Round {round_num} | GC {g_idx}/{len(selected_groups)}] Fetching {tag_count} random members in '{gname}'...", "info")
                picked = await fetch_random_gc_members_for_tagging(cur_client, grp, tag_count, me_id)

                if ST.stopped:
                    break
                if not picked:
                    ST.log(f"No taggable members found in '{gname}'. Moving to next GC...", "warn")
                    continue

                ST.set_users(
                    [
                        {
                            "uid": m["uid"],
                            "username": m["username"] or f"id_{m['uid']}",
                            "name": m["name"],
                            "col1_init": "Random Pick",
                            "col2_init": "Queued",
                        }
                        for m in picked
                    ]
                )

                # Build HTML mention string so BOTH @username users AND non-username users get real Telegram notifications
                mention_tags = []
                for m in picked:
                    label = ("@" + m["username"]) if m["username"] else html_escape(m["first_name"])
                    mention_tags.append(f'<a href="tg://user?id={m["uid"]}">{label}</a>')

                safe_body = html_escape(base_message)
                full_html_msg = f"{safe_body}\n\n{' '.join(mention_tags)}"

                for attempt in range(2):
                    try:
                        if use_typing:
                            try:
                                await cur_client(SetTypingRequest(peer=g_ent, action=SendMessageTypingAction()))
                                await wait_interruptible(random.uniform(1.0, 2.0))
                            except Exception:
                                pass

                        if ST.stopped:
                            break

                        await cur_client.send_message(
                            g_ent,
                            full_html_msg,
                            parse_mode="html",
                            link_preview=False,
                        )
                        for m in picked:
                            ST.update_user(m["uid"], col2="Tagged")
                        ST.log(
                            f"[Acc #{cur_slot} | GC {g_idx}/{len(selected_groups)}] Tagged {len(picked)} random members in '{gname}'!",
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
                            ST.log(f"FloodWait ({wait_s}s) in '{gname}' — waiting {w}s...", "warn")
                            await wait_interruptible(w)
                        else:
                            ST.log(f"Skipped '{gname}' due to rate limit.", "warn")
                        break

                    except (
                        errors.ChatWriteForbiddenError,
                        errors.UserBannedInChannelError,
                        errors.ChatRestrictedError,
                    ):
                        for m in picked:
                            ST.update_user(m["uid"], col2="Skipped")
                        ST.log(f"Skipped '{gname}' (Chat muted / write restricted).", "warn")
                        break

                    except Exception as ex:
                        for m in picked:
                            ST.update_user(m["uid"], col2="Failed")
                        ST.log(f"Error in '{gname}': {str(ex)[:60]}", "err")
                        break

                if ST.stopped:
                    break

                has_more = (g_idx < len(selected_groups)) or loop_forever
                if has_more:
                    with ST._lk:
                        ST.next_send_dt = now_india() + timedelta(seconds=gc_gap_sec)
                    ST.log(f"Waiting {gc_gap_sec}s before next GC...", "info")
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
        ST.log("Multi-GC Tagger finished.", "info")


# ── Apple Liquid Glass Sidebar + 5-Feature HTML Templates ─────
BASE_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="theme-color" content="#070a12">
<title>TELEGRAM // Liquid Glass Command Suite</title>
<style>
:root{
  color-scheme:dark;
  --bg:#060911;
  --glass-bg:linear-gradient(155deg,rgba(255,255,255,.10) 0%,rgba(255,255,255,.04) 55%,rgba(255,255,255,.065) 100%);
  --glass-border:rgba(255,255,255,.16);
  --text:#f5f7fc;
  --muted:#9aa4b8;
  --blue:#7cb4ff;
  --cyan:#6ce5e8;
  --green:#6ee7b7;
  --red:#ff8a95;
  --gold:#ffd67a;
  --shadow:0 18px 48px rgba(0,0,0,.42), inset 0 1px 0 rgba(255,255,255,.18);
}
*{box-sizing:border-box}
html{min-height:100%;background:var(--bg)}
body{
  margin:0;
  min-height:100vh;
  color:var(--text);
  font:14px/1.55 -apple-system,BlinkMacSystemFont,"SF Pro Display","Segoe UI",Roboto,sans-serif;
  background:
    radial-gradient(circle at 12% 8%, rgba(82,145,255,.24), transparent 40%),
    radial-gradient(circle at 88% 14%, rgba(165,110,255,.18), transparent 38%),
    linear-gradient(160deg,#070a12 0%,#0d1322 52%,#060911 100%);
  overflow-x:hidden;
}
a{color:#9cc4ff;text-decoration:none}

.shell{max-width:1240px;margin:0 auto;padding:16px 14px 56px}

.mast{
  display:flex;align-items:center;justify-content:space-between;gap:14px;
  padding:13px 18px;margin-bottom:18px;
  border:1px solid var(--glass-border);
  border-radius:24px;
  background:rgba(22,30,48,.82);
  backdrop-filter:blur(18px);
  -webkit-backdrop-filter:blur(18px);
  box-shadow:var(--shadow);
}
.brand{display:flex;align-items:center;gap:12px;font-size:16px;font-weight:800;letter-spacing:-.2px}
.glass-orb{
  width:36px;height:36px;border-radius:13px;
  border:1px solid rgba(255,255,255,.32);
  display:grid;place-items:center;
  background:linear-gradient(145deg,rgba(140,195,255,.35),rgba(175,130,255,.18));
  box-shadow:inset 0 1px 1px rgba(255,255,255,.5);
}
.glass-orb::after{
  content:"";width:11px;height:11px;border-radius:50%;
  background:#dff0ff;box-shadow:0 0 12px #9cc8ff;
}
.brand small{display:block;color:var(--muted);font-size:10px;font-weight:600;letter-spacing:1.3px;margin-top:1px}
.top-right{display:flex;align-items:center;gap:10px}
.time-box{
  text-align:right;padding:5px 12px;border-radius:14px;
  border:1px solid rgba(255,255,255,.14);background:rgba(0,0,0,.25);
}
.time-label{font-size:9px;font-weight:700;letter-spacing:1.2px;color:var(--cyan)}
.clock{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:14px;font-weight:700;color:#ffffff}
.date-sub{font-size:10px;color:var(--muted)}
.logout{
  border:1px solid var(--glass-border);border-radius:13px;padding:8px 13px;
  color:#f0f4ff;background:rgba(255,255,255,.08);font-weight:600;font-size:12px;
}

.workspace{display:grid;grid-template-columns:265px 1fr;gap:18px;align-items:start}
.sidebar{
  background:var(--glass-bg);border:1px solid var(--glass-border);
  border-radius:24px;padding:14px;box-shadow:var(--shadow);
  position:sticky;top:16px;
}
.sb-label{font-size:10px;font-weight:700;letter-spacing:1.4px;color:var(--muted);padding:6px 10px 8px;text-transform:uppercase}
.nav-item{
  width:100%;display:flex;align-items:center;gap:11px;text-align:left;
  padding:11px 12px;margin-bottom:7px;border-radius:16px;
  border:1px solid transparent;background:transparent;
  color:#cfd8ea;font:650 13px -apple-system,BlinkMacSystemFont,sans-serif;cursor:pointer;
  transition:all .16s ease;
}
.nav-item:hover{background:rgba(255,255,255,.07);color:#fff}
.nav-item.active{
  background:linear-gradient(145deg,rgba(124,180,255,.25),rgba(108,229,232,.12));
  border-color:rgba(124,180,255,.45);color:#ffffff;
  box-shadow:inset 0 1px 0 rgba(255,255,255,.22);
}
.nav-num{
  width:24px;height:24px;border-radius:8px;display:grid;place-items:center;flex-shrink:0;
  font-size:11.5px;font-weight:800;background:rgba(255,255,255,.1);color:var(--cyan);
}
.nav-item.active .nav-num{background:var(--cyan);color:#060911}
.nav-meta{display:flex;flex-direction:column;min-width:0}
.nav-title{font-size:13px;font-weight:700;line-height:1.25}
.nav-sub{font-size:10.5px;color:var(--muted);margin-top:2px}

.kpi-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:11px;margin-bottom:14px}
.kpi-card{
  padding:14px 15px;border-radius:20px;
  border:1px solid var(--glass-border);background:var(--glass-bg);
  box-shadow:0 12px 30px rgba(0,0,0,.25), inset 0 1px 0 rgba(255,255,255,.16);
}
.kpi-title{font-size:10px;font-weight:700;letter-spacing:1px;color:var(--muted);text-transform:uppercase}
.kpi-val{font-size:22px;font-weight:800;letter-spacing:-.6px;margin:4px 0 2px;font-variant-numeric:tabular-nums}
.kpi-sub{font-size:11px;color:var(--muted);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}

.card{
  background:var(--glass-bg);border:1px solid var(--glass-border);
  border-radius:26px;padding:22px;margin-bottom:14px;
  box-shadow:var(--shadow);
}
h2{margin:0 0 10px;font-size:19px;font-weight:750;letter-spacing:-.3px}
.section-tag{color:#b7d4ff;font-size:10px;font-weight:700;letter-spacing:1.5px;margin-bottom:6px;text-transform:uppercase}
label{display:block;color:#dbe3f4;font-size:12px;font-weight:600;margin:11px 0 6px}
input,textarea,select{
  width:100%;padding:11px 13px;
  border:1px solid rgba(255,255,255,.16);border-radius:14px;
  background:rgba(6,10,18,.52);color:var(--text);
  font:13.5px -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;
  outline:none;
}
input:focus,textarea:focus,select:focus{border-color:rgba(140,195,255,.8);background:rgba(10,16,30,.78)}
textarea{resize:vertical;min-height:86px;line-height:1.5}

.btn{
  display:inline-flex;align-items:center;justify-content:center;gap:8px;
  padding:11px 17px;border:1px solid rgba(195,220,255,.32);border-radius:14px;
  background:linear-gradient(145deg,rgba(145,190,255,.32),rgba(95,140,235,.15));
  color:#f7faff;font:650 12.5px -apple-system,BlinkMacSystemFont,sans-serif;cursor:pointer;
  box-shadow:inset 0 1px 0 rgba(255,255,255,.22);
}
.btn:active{transform:scale(.98)}
.btn-green{border-color:rgba(110,231,183,.38);background:linear-gradient(145deg,rgba(52,185,130,.38),rgba(32,125,90,.2));color:#dcfff0}
.btn-cyan{border-color:rgba(108,229,232,.4);background:linear-gradient(145deg,rgba(34,211,238,.34),rgba(14,116,144,.22));color:#cffafe}
.btn-purple{border-color:rgba(192,132,252,.4);background:linear-gradient(145deg,rgba(168,85,247,.34),rgba(107,33,168,.22));color:#f3e8ff}
.btn-gold{border-color:rgba(255,214,122,.42);background:linear-gradient(145deg,rgba(245,158,11,.34),rgba(180,83,9,.22));color:#fef3c7}
.btn-red{border-color:rgba(255,138,149,.35);background:linear-gradient(145deg,rgba(205,65,85,.3),rgba(140,40,55,.18));color:#ffd0d5}
.btn-yellow{border-color:rgba(255,214,122,.35);background:linear-gradient(145deg,rgba(205,150,45,.3),rgba(145,100,25,.18));color:#ffebb8}
.btn-ghost{border-color:rgba(255,255,255,.15);background:rgba(255,255,255,.06);color:#dce4f5}
.btn-sm{padding:7px 12px;font-size:11.5px;border-radius:12px}
.btn:disabled{opacity:.4;cursor:not-allowed}

.row{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
.status-bar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:14px}
.dot{width:9px;height:9px;border-radius:50%;display:inline-block}
.dot-green{background:var(--green)}
.dot-yellow{background:var(--gold)}
.ok{color:var(--green)}.err{color:var(--red)}.info{color:var(--blue)}.gold{color:var(--gold)}.muted{color:var(--muted)}

.alert{padding:12px 15px;margin:12px 0;border:1px solid rgba(255,138,149,.3);border-radius:15px;background:rgba(190,60,80,.16);color:#ffccd0}

.acc-grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.acc-box{
  border:1px solid rgba(255,255,255,.15);border-radius:18px;padding:15px 16px;
  background:rgba(255,255,255,.04);display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;
}
.acc-box.active-acc{border-color:rgba(110,231,183,.5);background:rgba(110,231,183,.07)}

.gc-toolbar{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:12px}
.gc-search{max-width:250px;padding:9px 12px;font-size:12.5px}
.gc-list{
  display:grid;
  grid-template-columns:repeat(auto-fit,minmax(265px,1fr));
  gap:9px;
  max-height:340px;
  overflow-y:auto;
  padding:2px;
}
.gc-card{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:10px;
  border:1px solid rgba(255,255,255,.14);
  border-radius:15px;
  background:rgba(255,255,255,.04);
  padding:10px 12px;
}
.gc-card.selected{border-color:rgba(110,231,183,.58);background:rgba(110,231,183,.08)}
.gc-left{
  display:flex;
  align-items:center;
  gap:10px;
  min-width:0;
  flex:1;
  cursor:pointer;
  margin:0;
}
.gc-left input[type=checkbox]{width:18px;height:18px;margin:0;accent-color:#6ee7b7;flex-shrink:0}
.gc-info{min-width:0}
.gc-title{font-weight:650;font-size:13px;color:#f3f6ff;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.gc-type{font-size:10px;color:#a5b4cc;letter-spacing:.5px;text-transform:uppercase}

.scroll-pane{
  max-height:330px;overflow-y:auto;border-radius:16px;
  border:1px solid rgba(255,255,255,.12);background:rgba(6,10,18,.55);padding:8px;
}
.u-row{
  display:flex;align-items:center;justify-content:space-between;gap:8px;
  padding:7px 10px;border-bottom:1px solid rgba(255,255,255,.07);font-size:12.5px;
}
.u-row:last-child{border-bottom:none}
.pill-tag{
  display:inline-block;padding:2px 8px;border-radius:999px;font-size:10.5px;font-weight:700;
  background:rgba(124,180,255,.15);border:1px solid rgba(124,180,255,.3);color:#cbe2ff;
}
.pill-ok{background:rgba(110,231,183,.15);border-color:rgba(110,231,183,.35);color:#c8ffea}
.pill-warn{background:rgba(255,214,122,.15);border-color:rgba(255,214,122,.35);color:#ffe9b3}
.pill-err{background:rgba(255,138,149,.15);border-color:rgba(255,138,149,.35);color:#ffd0d5}

.log-row{
  font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11.5px;
  padding:5px 7px;border-bottom:1px solid rgba(255,255,255,.06);
}
.field-grid-3{display:grid;grid-template-columns:repeat(3,1fr);gap:13px}
.field-grid-2{display:grid;grid-template-columns:1fr 1fr;gap:13px}
.hint{color:var(--muted);font-size:11.5px;margin-top:5px}
.footnote{color:#788399;font-size:10.5px;text-align:center;padding:22px 8px}
.rule{height:1px;background:linear-gradient(90deg,transparent,rgba(255,255,255,.18),transparent);margin:16px 0}

.auth-switch{display:flex;gap:7px;padding:5px;border:1px solid var(--glass-border);border-radius:15px;background:rgba(0,0,0,.24);margin:14px 0 18px}
.auth-switch button{flex:1;border:0;border-radius:11px;padding:10px;background:transparent;color:var(--muted);font:600 12px sans-serif;cursor:pointer}
.auth-switch button.active{color:#f5f7ff;background:rgba(255,255,255,.15)}
.qr-panel{text-align:center;padding:12px 0 2px}
.qr-frame{display:inline-grid;place-items:center;padding:14px;border:1px solid rgba(255,255,255,.25);border-radius:20px;background:#fff;min-width:230px;min-height:230px}
.qr-frame img{width:200px;height:200px;display:block}
.qr-placeholder{width:200px;height:200px;display:grid;place-items:center;color:#596273;font-size:12px}
.qr-note{color:var(--muted);font-size:12px;margin:13px auto;max-width:340px}
.hidden{display:none!important}

@media(max-width:940px){
  .workspace{grid-template-columns:1fr}
  .sidebar{position:static;display:grid;grid-template-columns:repeat(2,1fr);gap:8px;padding:12px}
  .sb-label{grid-column:1/-1;padding-bottom:2px}
  .nav-item{margin-bottom:0}
  .kpi-grid{grid-template-columns:repeat(2,1fr)}
  .field-grid-3,.acc-grid{grid-template-columns:1fr}
}
@media(max-width:600px){
  .sidebar{grid-template-columns:1fr}
  .field-grid-2{grid-template-columns:1fr}
  .card{padding:16px;border-radius:20px}
}
</style>
</head>
<body>

<div class="shell">
<header class="mast">
  <div class="brand">
    <span class="glass-orb"></span>
    <span>TELEGRAM STUDIO<small>5-TOOL SIDEBAR · LIQUID GLASS SUITE</small></span>
  </div>
  <div class="top-right">
    <div class="time-box">
      <div class="time-label">CURRENT TIME</div>
      <div class="clock" id="liveClock">--:--:-- AM</div>
      <div class="date-sub" id="liveDate">Loading...</div>
    </div>
    {% if request.endpoint != 'dash_login' %}<a class="logout" href="/logout">Log out</a>{% endif %}
  </div>
</header>
{% block content %}{% endblock %}
<div class="footnote">TELEGRAM STUDIO · LIQUID GLASS CONTROL PANEL</div>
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
        weekday: 'short',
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
<div class="card" style="max-width:460px;margin:34px auto"><div class="section-tag">IDENTITY VERIFICATION</div><h2>Admin authentication</h2>
<p class="hint" style="margin-bottom:14px">Unlock the Liquid Glass Telegram Workspace.</p>
{% if error %}<div class="alert">{{ error }}</div>{% endif %}<form method="post"><label>ACCESS PASSWORD</label><input type="password" name="password" placeholder="Enter dashboard password" autofocus required><button class="btn" style="width:100%;margin-top:18px">Unlock Studio →</button></form></div>
""",
).replace("{% block scripts %}{% endblock %}", "")

TG_LOGIN_HTML = BASE_HTML.replace(
    "{% block content %}{% endblock %}",
    """
<div class="card" style="max-width:520px;margin:24px auto"><div class="section-tag">TELEGRAM ACCOUNT SLOT #{{ slot }}</div><h2>Connect Account #{{ slot }}</h2>{% if error %}<div class="alert">{{ error }}</div>{% endif %}
<div class="auth-switch"><button type="button" id="otpTab" class="active" onclick="showAuth('otp')">Phone number</button><button type="button" id="qrTab" onclick="showAuth('qr')">QR code</button></div>
<div id="otpPanel">{% if step == 'phone' %}<form method="post" action="/tg/phone"><input type="hidden" name="slot" value="{{ slot }}"><label>PHONE NUMBER</label><input type="tel" name="phone" placeholder="+91XXXXXXXXXX" autofocus required><button class="btn" style="width:100%;margin-top:16px">Continue</button></form>{% endif %}
{% if step == 'otp' %}<form method="post" action="/tg/otp"><input type="hidden" name="slot" value="{{ slot }}"><label>LOGIN CODE (DO NOT PASTE IN TELEGRAM CHAT)</label><input type="text" name="otp" inputmode="numeric" placeholder="Enter fresh 5-digit code" required><button class="btn" style="width:100%;margin-top:14px">Verify code</button></form><div style="margin-top:10px;text-align:center"><a href="/tg/login?slot={{ slot }}&step=phone" class="muted" style="font-size:12px">Code expired? Request fresh OTP →</a></div>{% endif %}</div>
<div id="qrPanel" class="hidden"><div class="qr-panel"><div class="qr-frame"><div id="qrPlaceholder" class="qr-placeholder">Tap below to generate QR</div><img id="qrImage" class="hidden" alt="Telegram login QR code"></div><p id="qrStatus" class="qr-note">Open Telegram on your phone, then scan from Settings → Devices.</p><button class="btn" type="button" id="qrStart" onclick="startQR()">Generate QR code</button></div></div>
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
async function startQR(){const btn=document.getElementById('qrStart'),status=document.getElementById('qrStatus'),img=document.getElementById('qrImage'),placeholder=document.getElementById('qrPlaceholder');btn.disabled=true;btn.textContent='Generating…';status.textContent='Creating a secure login QR…';img.classList.add('hidden');placeholder.classList.remove('hidden');try{const r=await fetch('/tg/qr/start?slot='+SLOT,{method:'POST'}),d=await r.json();if(!r.ok||!d.ok)throw new Error(d.error||'Could not create QR code');img.src=d.image;img.classList.remove('hidden');placeholder.classList.add('hidden');status.textContent='Open Telegram → Settings → Devices → Link Desktop Device, then scan.';if(qrPoll)clearInterval(qrPoll);qrPoll=setInterval(checkQR,1800);}catch(e){status.textContent=e.message;btn.disabled=false;btn.textContent='Try again';}}
async function checkQR(){try{const r=await fetch('/tg/qr/status'),d=await r.json(),status=document.getElementById('qrStatus');if(d.status==='authorized'){clearInterval(qrPoll);status.textContent='Connected. Opening dashboard…';location.href='/dashboard';}else if(d.status==='2fa'){clearInterval(qrPoll);location.href='/tg/login?slot='+SLOT+'&step=2fa';}else if(d.status==='expired'||d.status==='error'){clearInterval(qrPoll);status.textContent=d.error||'QR expired. Generate a new one.';const b=document.getElementById('qrStart');b.disabled=false;b.textContent='Generate new QR';}else if(d.status==='pending'){status.textContent='Waiting for Telegram confirmation…';}}catch(e){}}
if(new URLSearchParams(location.search).get('step')==='2fa'){document.getElementById('qrPanel').classList.add('hidden');document.getElementById('otpPanel').classList.remove('hidden');document.getElementById('otpTab').classList.add('active');document.getElementById('qrTab').classList.remove('active');}
</script>
""",
)

DASHBOARD_HTML = BASE_HTML.replace(
    "{% block content %}{% endblock %}",
    """
<div class="workspace">
  <!-- LEFT SIDEBAR NAVIGATION (1, 2, 3, 4, 5) -->
  <aside class="sidebar">
    <div class="sb-label">TOOLS MENU</div>

    <button type="button" class="nav-item {{ 'active' if active_tab == '1' else '' }}" id="navBtn1" onclick="openTab('1')">
      <span class="nav-num">1</span>
      <span class="nav-meta">
        <span class="nav-title">Multi-GC Random Tagger</span>
        <span class="nav-sub">Tag 10 random members / GC</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '2' else '' }}" id="navBtn2" onclick="openTab('2')">
      <span class="nav-num">2</span>
      <span class="nav-meta">
        <span class="nav-title">All DM Chats Broadcast</span>
        <span class="nav-sub">Total {{ dm_users|length }} chats · 1-Click</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '3' else '' }}" id="navBtn3" onclick="openTab('3')">
      <span class="nav-num">3</span>
      <span class="nav-meta">
        <span class="nav-title">Saved Contacts Broadcast</span>
        <span class="nav-sub">Total {{ contacts|length }} contacts · 1-Click</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '4' else '' }}" id="navBtn4" onclick="openTab('4')">
      <span class="nav-num">4</span>
      <span class="nav-meta">
        <span class="nav-title">GC -> Contacts -> DM</span>
        <span class="nav-sub">100 genuine users / GC</span>
      </span>
    </button>

    <button type="button" class="nav-item {{ 'active' if active_tab == '5' else '' }}" id="navBtn5" onclick="openTab('5')">
      <span class="nav-num">5</span>
      <span class="nav-meta">
        <span class="nav-title">Accounts &amp; Chat->GC</span>
        <span class="nav-sub">{{ '2 Connected' if (me1 and me2) else ('1 Connected' if (me1 or me2) else 'Connect Account') }}</span>
      </span>
    </button>
  </aside>

  <!-- RIGHT MAIN PANEL -->
  <main>
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-title">Active Account</div>
        <div class="kpi-val gold" id="kpiSlot">Acc #{{ snap.active_slot }}</div>
        <div class="kpi-sub">{{ me1 or me2 or 'Not Connected' }}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Total Chats / Contacts</div>
        <div class="kpi-val info">{{ dm_users|length }} / {{ contacts|length }}</div>
        <div class="kpi-sub">DM Inbox / Saved Contacts</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Round Progress</div>
        <div class="kpi-val ok" id="kpiProgress">{{ snap.done_c2 }} / {{ snap.round_total }}</div>
        <div class="kpi-sub" id="kpiStage">{{ snap.stage }}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-title">Next Action Time</div>
        <div class="kpi-val" style="font-size:17px;padding-top:3px" id="kpiNext">{{ snap.next_send_str }}</div>
        <div class="kpi-sub" id="kpiCurrTarget">{{ snap.current_target[:22] }}</div>
      </div>
    </div>

    {% if error %}<div class="alert">{{ error }}</div>{% endif %}

    <!-- LIVE EXECUTION MONITOR -->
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
          <label style="margin-top:0">QUEUE &amp; STATUS (<span id="liveUserCount">{{ snap.round_total }}</span>)</label>
          <div class="scroll-pane" id="liveUsersBox">
            {% for u in snap.users %}
            <div class="u-row">
              <span><b>@{{ u.username }}</b> <span class="muted">({{ u.name }})</span></span>
              <span>
                <span class="pill-tag {{ 'pill-ok' if u.col1 in ['Added','Mutual','Random Pick'] else '' }}">{{ u.col1 }}</span>
                <span class="pill-tag {{ 'pill-ok' if u.col2 in ['Sent','Added to GC','Tagged'] else ('pill-warn' if u.col2 in ['Skipped','Privacy Block','Invite Sent'] else ('pill-err' if u.col2 == 'Failed' else '')) }}">{{ u.col2 }}</span>
              </span>
            </div>
            {% endfor %}
          </div>
        </div>
        <div>
          <label style="margin-top:0">LIVE ACTIVITY STREAM</label>
          <div class="scroll-pane" id="liveLogsBox">
            {% for l in snap.logs %}
            <div class="log-row"><span class="muted">[{{ l.ts }}]</span> {{ l.text }}</div>
            {% endfor %}
          </div>
        </div>
      </div>
    </div>
    {% endif %}

    <!-- ═══════════════════════════════════════════════════════ -->
    <!-- FEATURE 1: MULTI-GC RANDOM 10-MEMBER TAGGER             -->
    <!-- ═══════════════════════════════════════════════════════ -->
    <section id="view1" class="{{ '' if active_tab == '1' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 01 · MULTI-GC RANDOM MEMBER TAGGER</div>
        <h2>Tag 10 Random Members Per Group (1 Min Gap)</h2>
        <p class="hint" style="margin-bottom:10px">Har selected GC mein se <b>10 random members</b> (purane quiet members aur active members dono mein se, bots/admins ignore karke) uthakar aapka message post karega aur sabko tag karega. Phir 1 minute baad agli GC mein 10 random logon ko tag karega.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Sidebar mein <b>5. Accounts &amp; Chat->GC</b> khol kar Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="multi_gc_tagger">
          <input type="hidden" name="tab" value="1">

          <label style="margin-top:0">MESSAGE TO POST WITH TAGS</label>
          <textarea name="tag_message" rows="3" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣</textarea>

          <div class="field-grid-3">
            <div>
              <label>SEND USING ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>RANDOM MEMBERS PER GC</label>
              <input type="number" name="tag_count" value="10" min="1" max="30" required>
            </div>
            <div>
              <label>GAP BETWEEN GROUPS</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:115px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">SELECT TARGET GCs (<span id="tagGcSelCount">0</span> / {{ groups|length }})</label>
            <div class="row">
              <input type="text" id="tagGcSearch" class="gc-search" placeholder="Search GCs..." oninput="filterList('tagGcSearch', '.tag-gc-item')">
              <button type="button" class="btn btn-gold btn-sm" onclick="toggleBoxes('.tag-gc-item', 'gids', true, updateTagGC)">Select All</button>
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
                  <div class="gc-title" title="{{ g.name }}">{{ g.name }}</div>
                  <div class="gc-type">{{ g.type }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="rule"></div>

          <div class="row">
            <label style="display:flex;align-items:center;gap:8px;margin:0;cursor:pointer">
              <input type="checkbox" name="loop_forever" value="1" checked style="width:17px;height:17px;accent-color:#ffd67a">
              <span>Continuous Loop (Sabhi GCs ke baad phir Round #2 repeat kare)</span>
            </label>
            <label style="display:flex;align-items:center;gap:8px;margin:0 0 0 14px;cursor:pointer">
              <input type="checkbox" name="use_typing" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Typing Indicator</span>
            </label>
          </div>

          <div class="row" style="margin-top:16px">
            <button class="btn btn-gold" {% if not groups %}disabled{% endif %}>Start Multi-GC Random Tagger →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- ═══════════════════════════════════════════════════════ -->
    <!-- FEATURE 2: ALL DM CHATS 1-CLICK BROADCAST               -->
    <!-- ═══════════════════════════════════════════════════════ -->
    <section id="view2" class="{{ '' if active_tab == '2' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 02 · DM INBOX BROADCAST</div>
        <h2>Total DM Chats: <span class="info">{{ dm_users|length }}</span> — 1-Click Broadcast</h2>
        <p class="hint" style="margin-bottom:10px">Aapke DM inbox ke saare <b>{{ dm_users|length }}</b> chat users yahan dikh rahe hain. Ek hi click mein sabko broadcast message bhej sakte hain.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Sidebar mein <b>5. Accounts &amp; Chat->GC</b> khol kar Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="chat_broadcast">
          <input type="hidden" name="tab" value="2">

          <label style="margin-top:0">BROADCAST MESSAGE VARIATIONS (1 PER LINE)</label>
          <textarea name="messages_raw" rows="3" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>SEND USING ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>GAP BETWEEN CHATS</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="5" min="3" max="1440" required>
                <select name="dm_gap_unit" style="max-width:115px">
                  <option value="seconds" selected>Seconds</option>
                  <option value="minutes">Minutes</option>
                </select>
              </div>
            </div>
            <div>
              <label>QUICK ACTION</label>
              <button type="submit" name="send_all_chats" value="1" class="btn btn-cyan" style="width:100%" {% if not dm_users %}disabled{% endif %}>1-Click Send to All {{ dm_users|length }} Chats →</button>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">ALL CHATTED USERS (<span id="dmChatSelCount">0</span> / {{ dm_users|length }} SELECTED)</label>
            <div class="row">
              <input type="text" id="dmChatSearch" class="gc-search" placeholder="Search chat user..." oninput="filterList('dmChatSearch', '.dm-item')">
              <button type="button" class="btn btn-cyan btn-sm" onclick="toggleBoxes('.dm-item', 'dmuids', true, updateDMChat)">Select All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.dm-item', 'dmuids', false, updateDMChat)">Clear</button>
              <a href="/dm/refresh?tab=2" class="btn btn-ghost btn-sm">Refresh</a>
            </div>
          </div>

          <div class="gc-list">
            {% for u in dm_users %}
            <div class="gc-card dm-item" data-name="{{ (u.username + ' ' + u.name)|lower }}" id="card_dm_{{ u.uid }}">
              <label class="gc-left">
                <input type="checkbox" name="dmuids" value="{{ u.uid }}" checked onchange="updateDMChat()">
                <div class="gc-info">
                  <div class="gc-title">{{ ('@' + u.username) if u.has_username else u.name }} <span class="muted">({{ u.name }})</span></div>
                  <div class="gc-type">{{ 'MUTUAL CHAT' if u.mutual else 'DM CHAT USER' }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:16px">
            <label style="display:flex;align-items:center;gap:8px;margin:0;cursor:pointer">
              <input type="checkbox" name="use_typing" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Typing Indicator</span>
            </label>
            <label style="display:flex;align-items:center;gap:8px;margin:0 0 0 14px;cursor:pointer">
              <input type="checkbox" name="use_polymorphic" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Unique Hash Salt</span>
            </label>
            <button type="submit" class="btn btn-green" style="margin-left:auto" {% if not dm_users %}disabled{% endif %}>Send to Selected Chats →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- ═══════════════════════════════════════════════════════ -->
    <!-- FEATURE 3: SAVED CONTACTS 1-CLICK BROADCAST             -->
    <!-- ═══════════════════════════════════════════════════════ -->
    <section id="view3" class="{{ '' if active_tab == '3' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 03 · SAVED CONTACTS 1-CLICK BROADCAST</div>
        <h2>Total Saved Contacts: <span class="ok">{{ contacts|length }}</span> — 1-Click Broadcast</h2>
        <p class="hint" style="margin-bottom:10px">Saare saved contacts unke <code>@username</code> ke saath niche list hain. Ek click mein sabhi contacts ko message bhej sakte hain.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Sidebar mein <b>5. Accounts &amp; Chat->GC</b> khol kar Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="direct_contacts">
          <input type="hidden" name="tab" value="3">

          <label style="margin-top:0">CONTACT BROADCAST MESSAGE (1 PER LINE)</label>
          <textarea name="messages_raw" rows="3" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>SEND USING ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>GAP BETWEEN CONTACTS</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:115px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
            <div>
              <label>QUICK ACTION</label>
              <button type="submit" name="send_all_contacts" value="1" class="btn btn-green" style="width:100%" {% if not contacts %}disabled{% endif %}>1-Click Send to All {{ contacts|length }} Contacts →</button>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">SAVED CONTACTS (<span id="contactSelCount">0</span> / {{ contacts|length }} SELECTED)</label>
            <div class="row">
              <input type="text" id="contactSearch" class="gc-search" placeholder="Search @username..." oninput="filterList('contactSearch', '.ct-item')">
              <button type="button" class="btn btn-green btn-sm" onclick="toggleBoxes('.ct-item', 'cuids', true, updateCT)">Select All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.ct-item', 'cuids', false, updateCT)">Clear</button>
              <a href="/dm/refresh?tab=3" class="btn btn-ghost btn-sm">Refresh</a>
            </div>
          </div>

          <div class="gc-list">
            {% for c in contacts %}
            <div class="gc-card ct-item" data-name="{{ (c.username + ' ' + c.name)|lower }}" id="card_c_{{ c.uid }}">
              <label class="gc-left">
                <input type="checkbox" name="cuids" value="{{ c.uid }}" checked onchange="updateCT()">
                <div class="gc-info">
                  <div class="gc-title">@{{ c.username }} <span class="muted">({{ c.name }})</span></div>
                  <div class="gc-type">{{ 'ALREADY MESSAGED' if c.already_sent else ('MUTUAL CONTACT' if c.mutual else 'SAVED CONTACT') }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:16px">
            <label style="display:flex;align-items:center;gap:8px;margin:0;cursor:pointer">
              <input type="checkbox" name="use_typing" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Typing Indicator</span>
            </label>
            <label style="display:flex;align-items:center;gap:8px;margin:0 0 0 14px;cursor:pointer">
              <input type="checkbox" name="use_polymorphic" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Unique Hash Salt</span>
            </label>
            <button type="submit" class="btn btn-cyan" style="margin-left:auto" {% if not contacts %}disabled{% endif %}>Send to Selected Contacts →</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- ═══════════════════════════════════════════════════════ -->
    <!-- FEATURE 4: GC SCRAPE -> ADD CONTACTS -> DM              -->
    <!-- ═══════════════════════════════════════════════════════ -->
    <section id="view4" class="{{ '' if active_tab == '4' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 04 · GC -> CONTACTS -> MESSAGE</div>
        <h2>Pick 100 Genuine Members, Save to Contacts &amp; DM</h2>
        <p class="hint" style="margin-bottom:10px">Selected GCs mein se bots aur admins ko ignore karke 100 genuine active users uthata hai, Contacts mein add karta hai, aur 1-1 minute ke gap se DM bhejta hai.</p>

        {% if not (me1 or me2) %}
          <div class="alert">Pehle Sidebar mein <b>5. Accounts &amp; Chat->GC</b> khol kar Telegram account connect karein.</div>
        {% elif not running %}
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="gc_pipeline">
          <input type="hidden" name="tab" value="4">

          <label style="margin-top:0">DM MESSAGE VARIATIONS (1 PER LINE)</label>
          <textarea name="messages_raw" rows="3" required>@tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🔥 Active &amp; Trusted Community!
Hey {name}, @tosifnetworkgc 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗧 𝗚𝗥𝗢𝗨𝗣 🚀</textarea>

          <div class="field-grid-3">
            <div>
              <label>START ACCOUNT</label>
              <select name="start_slot">
                {% if me1 %}<option value="1">Account #1 ({{ me1 }})</option>{% endif %}
                {% if me2 %}<option value="2">Account #2 ({{ me2 }})</option>{% endif %}
              </select>
            </div>
            <div>
              <label>USERS / GC &amp; CONTACT GAP (S)</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="per_gc_limit" value="100" min="1" max="250" required>
                <input type="number" name="contact_gap_sec" value="4" min="1" max="60" required>
              </div>
            </div>
            <div>
              <label>DM GAP INTERVAL</label>
              <div class="row" style="flex-wrap:nowrap">
                <input type="number" name="dm_gap_val" value="1" min="1" max="1440" required>
                <select name="dm_gap_unit" style="max-width:115px">
                  <option value="minutes" selected>Minutes</option>
                  <option value="seconds">Seconds</option>
                </select>
              </div>
            </div>
          </div>

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">SELECT JOINED GCs (<span id="selectedCount">0</span> / {{ groups|length }})</label>
            <div class="row">
              <input type="text" id="gcSearch" class="gc-search" placeholder="Search GCs..." oninput="filterList('gcSearch', '.gc-item')">
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.gc-item', 'gids', true, updateGC)">Select All</button>
              <button type="button" class="btn btn-ghost btn-sm" onclick="toggleBoxes('.gc-item', 'gids', false, updateGC)">Clear</button>
              <a href="/dm/refresh?tab=4" class="btn btn-ghost btn-sm">Refresh</a>
            </div>
          </div>

          <div class="gc-list">
            {% for g in groups %}
            <div class="gc-card gc-item" data-name="{{ g.name|lower }}" id="card_g_{{ g.id }}">
              <label class="gc-left">
                <input type="checkbox" name="gids" value="{{ g.id }}" onchange="updateGC()">
                <div class="gc-info">
                  <div class="gc-title" title="{{ g.name }}">{{ g.name }}</div>
                  <div class="gc-type">{{ g.type }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="rule"></div>

          <div class="row">
            <label style="display:flex;align-items:center;gap:8px;margin:0;cursor:pointer">
              <input type="checkbox" name="use_typing" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Typing Indicator</span>
            </label>
            <label style="display:flex;align-items:center;gap:8px;margin:0 0 0 14px;cursor:pointer">
              <input type="checkbox" name="use_polymorphic" value="1" checked style="width:17px;height:17px;accent-color:#6ee7b7">
              <span>Unique Hash Salt</span>
            </label>
          </div>

          <div class="row" style="margin-top:16px">
            <button class="btn btn-green" {% if not groups %}disabled{% endif %}>Start Contact Sync &amp; DM →</button>
            <button type="submit" formaction="/dm/reset-history?tab=4" formnovalidate class="btn btn-ghost btn-sm">Reset History ({{ snap.ever_sent }})</button>
          </div>
        </form>
        {% endif %}
      </div>
    </section>

    <!-- ═══════════════════════════════════════════════════════ -->
    <!-- FEATURE 5: ACCOUNTS & CHAT-TO-GC ADDER                  -->
    <!-- ═══════════════════════════════════════════════════════ -->
    <section id="view5" class="{{ '' if active_tab == '5' else 'hidden' }}">
      <div class="card">
        <div class="section-tag">TOOL 05A · DUAL-ACCOUNT &amp; AUTO-FAILOVER</div>
        <h2>Connected Telegram Accounts</h2>
        <p class="hint" style="margin-bottom:14px">2 alag-alag Telegram accounts connect kar sakte hain. Ek par limit aate hi engine automatically doosre account par switch ho jaata hai.</p>

        <div class="acc-grid">
          <div class="acc-box {{ 'active-acc' if me1 else '' }}">
            <div>
              <div class="section-tag" style="margin-bottom:2px">PRIMARY ACCOUNT · SLOT #1</div>
              {% if me1 %}<div class="ok" style="font-weight:700">● {{ me1 }}</div>{% else %}<div class="muted">Not connected</div>{% endif %}
            </div>
            <div class="row">
              {% if me1 %}<a href="/tg/logout?slot=1" class="btn btn-ghost btn-sm">Disconnect</a>{% else %}<a href="/tg/login?slot=1" class="btn btn-green btn-sm">Connect Acc #1</a>{% endif %}
            </div>
          </div>

          <div class="acc-box {{ 'active-acc' if me2 else '' }}">
            <div>
              <div class="section-tag" style="margin-bottom:2px">BACKUP / FAILOVER ACCOUNT · SLOT #2</div>
              {% if me2 %}<div class="ok" style="font-weight:700">● {{ me2 }}</div>{% else %}<div class="muted">Optional failover account</div>{% endif %}
            </div>
            <div class="row">
              {% if me2 %}<a href="/tg/logout?slot=2" class="btn btn-ghost btn-sm">Disconnect</a>{% else %}<a href="/tg/login?slot=2" class="btn btn-cyan btn-sm">Connect Acc #2</a>{% endif %}
            </div>
          </div>
        </div>
      </div>

      {% if (me1 or me2) and not running %}
      <div class="card">
        <div class="section-tag">TOOL 05B · ADD CHATTED USERS TO YOUR GC</div>
        <h2>Add Existing DM Chat Users Into Target Group</h2>
        <form method="post" action="/dm/start">
          <input type="hidden" name="run_type" value="chat_to_gc">
          <input type="hidden" name="tab" value="5">

          <div class="field-grid-3">
            <div>
              <label style="margin-top:0">USING ACCOUNT</label>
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
              <input type="number" name="add_gap_sec" value="15" min="3" max="300" required>
            </div>
          </div>

          <label>FALLBACK INVITE DM (IF PRIVACY BLOCKS GROUP ADD)</label>
          <input type="text" name="fallback_invite_msg" value="Hey {name}, join our active group: @tosifnetworkgc 🚀">

          <div class="rule"></div>

          <div class="gc-toolbar">
            <label style="margin:0">SELECT CHATTED USERS (<span id="addGcSelCount">0</span> / {{ dm_users|length }})</label>
            <div class="row">
              <button type="button" class="btn btn-purple btn-sm" onclick="toggleBoxes('.add-gc-item', 'dmuids', true, updateAddGC)">Select All</button>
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
                  <div class="gc-type">{{ 'MUTUAL CHAT' if u.mutual else 'DM CHAT' }}</div>
                </div>
              </label>
            </div>
            {% endfor %}
          </div>

          <div class="row" style="margin-top:16px">
            <button class="btn btn-purple" {% if not dm_users or not groups %}disabled{% endif %}>Add Selected Chat Users to GC →</button>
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
  let count = 0;
  document.querySelectorAll('.tag-gc-item input[name="gids"]').forEach(b => {
    const card = document.getElementById('card_tg_' + b.value);
    if (b.checked) { count++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('tagGcSelCount');
  if (el) el.textContent = count;
}

function updateGC(){
  let count = 0;
  document.querySelectorAll('.gc-item input[name="gids"]').forEach(b => {
    const card = document.getElementById('card_g_' + b.value);
    if (b.checked) { count++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('selectedCount');
  if (el) el.textContent = count;
}

function updateCT(){
  let count = 0;
  document.querySelectorAll('.ct-item input[name="cuids"]').forEach(b => {
    const card = document.getElementById('card_c_' + b.value);
    if (b.checked) { count++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('contactSelCount');
  if (el) el.textContent = count;
}

function updateDMChat(){
  let count = 0;
  document.querySelectorAll('.dm-item input[name="dmuids"]').forEach(b => {
    const card = document.getElementById('card_dm_' + b.value);
    if (b.checked) { count++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('dmChatSelCount');
  if (el) el.textContent = count;
}

function updateAddGC(){
  let count = 0;
  document.querySelectorAll('.add-gc-item input[name="dmuids"]').forEach(b => {
    const card = document.getElementById('card_agc_' + b.value);
    if (b.checked) { count++; if (card) card.classList.add('selected'); }
    else { if (card) card.classList.remove('selected'); }
  });
  const el = document.getElementById('addGcSelCount');
  if (el) el.textContent = count;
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
      location.reload();
      return;
    }
    const s = d.snap || {};
    document.getElementById('kpiSlot').textContent = 'Acc #' + (s.active_slot ?? 1);
    document.getElementById('kpiProgress').textContent = `${s.done_c2 ?? 0} / ${s.round_total ?? 0}`;
    document.getElementById('kpiStage').textContent = s.stage || '';
    document.getElementById('kpiNext').textContent = s.next_send_str || '—';
    document.getElementById('kpiCurrTarget').textContent = (s.current_target || '').slice(0, 22);
    const stEl = document.getElementById('liveStageTxt');
    if (stEl) stEl.textContent = s.stage || '';

    const uBox = document.getElementById('liveUsersBox');
    if (uBox && s.users) {
      document.getElementById('liveUserCount').textContent = s.users.length;
      uBox.innerHTML = s.users.map(u => {
        const c1Cls = ['Added','Mutual','Random Pick'].includes(u.col1) ? 'pill-ok' : '';
        const c2Cls = ['Sent','Added to GC','Tagged'].includes(u.col2) ? 'pill-ok' : (['Skipped','Privacy Block','Invite Sent'].includes(u.col2) ? 'pill-warn' : (u.col2 === 'Failed' ? 'pill-err' : ''));
        return `<div class="u-row"><span><b>@${u.username}</b> <span class="muted">(${u.name})</span></span><span><span class="pill-tag ${c1Cls}">${u.col1}</span> <span class="pill-tag ${c2Cls}">${u.col2}</span></span></div>`;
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
    msg = str(err)[:180] or "Unexpected server error"
    if session.get("authed"):
        return (
            render_template_string(
                DASHBOARD_HTML,
                active_tab="1",
                me1=None,
                me2=None,
                groups=[],
                contacts=[],
                dm_users=[],
                running=False,
                paused=False,
                snap=ST.snap(),
                error=f"Handled Error: {msg}",
            ),
            200,
        )
    return render_template_string(LOGIN_HTML, error=f"Handled Error: {msg}"), 200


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


# ── Routes: Dual-Account Telegram Connect (Slot 1 & Slot 2) ───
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
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(primary_c), loop).result(timeout=30)
            groups = [{"id": g["id"], "name": g["name"], "type": g["type"]} for g in raw_g]
            app.config["_groups_cache"] = {g["id"]: g for g in raw_g}

            raw_c = asyncio.run_coroutine_threadsafe(fetch_saved_contacts_list(primary_c), loop).result(timeout=30)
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

            raw_dm = asyncio.run_coroutine_threadsafe(fetch_dm_chat_users(primary_c), loop).result(timeout=30)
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


@app.route("/dm/start", methods=["POST"])
@require_login
def dm_start():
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

    # ── TOOL 1: MULTI-GC RANDOM 10-MEMBER TAGGER ──────────────
    if run_type == "multi_gc_tagger":
        gids = request.form.getlist("gids")
        tag_message = request.form.get("tag_message", "").strip()
        if not gids:
            return redirect(url_for("dashboard", tab="1") + "&error=Select+at+least+one+GC+to+tag")
        if not tag_message:
            return redirect(url_for("dashboard", tab="1") + "&error=Enter+the+message+to+post")

        tag_count = max(1, min(30, int(request.form.get("tag_count", 10))))
        dm_gap_val = max(1, int(request.form.get("dm_gap_val", 1)))
        dm_gap_unit = request.form.get("dm_gap_unit", "minutes").strip()
        gc_gap_sec = dm_gap_val * 60 if dm_gap_unit == "minutes" else max(5, dm_gap_val)
        loop_forever = bool(request.form.get("loop_forever"))
        use_typing = bool(request.form.get("use_typing"))

        gcache = app.config.get("_groups_cache", {})
        if not gcache:
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=30)
            gcache = {g["id"]: g for g in raw_g}
            app.config["_groups_cache"] = gcache

        selected_groups = [gcache[int(g)] for g in gids if int(g) in gcache]
        if not selected_groups:
            return redirect(url_for("dashboard", tab="1") + "&error=Selected+GCs+expired,+please+refresh")

        ST.reset(active_tab="1", mode_label="Multi-GC Random Tagger", step_total=len(selected_groups), start_slot=start_slot)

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

    # ── TOOL 5B: EXISTING DM CHATS -> ADD TO GC ───────────────
    if run_type == "chat_to_gc":
        dmuids = request.form.getlist("dmuids")
        target_gid = request.form.get("target_gid", "").strip()
        add_gap_sec = max(3, min(300, int(request.form.get("add_gap_sec", 15))))
        fallback_invite_msg = request.form.get("fallback_invite_msg", "").strip()

        if not dmuids:
            return redirect(url_for("dashboard", tab="5") + "&error=Select+at+least+one+chatted+DM+user")
        if not target_gid:
            return redirect(url_for("dashboard", tab="5") + "&error=Select+a+target+GC")

        gcache = app.config.get("_groups_cache", {})
        if not gcache:
            raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=30)
            gcache = {g["id"]: g for g in raw_g}
            app.config["_groups_cache"] = gcache
        target_grp = gcache.get(int(target_gid))
        if not target_grp:
            return redirect(url_for("dashboard", tab="5") + "&error=Target+GC+not+found,+please+refresh")

        dmcache = app.config.get("_dm_users_cache", {})
        if not dmcache:
            raw_dm = asyncio.run_coroutine_threadsafe(fetch_dm_chat_users(c_start), loop).result(timeout=30)
            dmcache = {x["uid"]: x for x in raw_dm}
            app.config["_dm_users_cache"] = dmcache

        selected_chat_users = [dict(dmcache[int(uid)]) for uid in dmuids if int(uid) in dmcache]
        if not selected_chat_users:
            return redirect(url_for("dashboard", tab="5") + "&error=Selected+chat+users+not+found,+please+refresh")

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

    # Common DM settings for Tool 2, Tool 3, and Tool 4
    messages_raw = request.form.get("messages_raw", "")
    messages = [line.strip() for line in messages_raw.splitlines() if line.strip()]
    if not messages:
        return redirect(url_for("dashboard", tab=tab) + "&error=Enter+at+least+one+DM+message")

    try:
        dm_gap_val = max(1, int(request.form.get("dm_gap_val", 1)))
        dm_gap_unit = request.form.get("dm_gap_unit", "minutes").strip()
    except (TypeError, ValueError):
        return redirect(url_for("dashboard", tab=tab) + "&error=Invalid+timing+value")

    dm_gap_sec = dm_gap_val * 60 if dm_gap_unit == "minutes" else max(3, dm_gap_val)
    use_typing = bool(request.form.get("use_typing"))
    use_polymorphic = bool(request.form.get("use_polymorphic"))

    # ── TOOL 2: ALL DM CHATS 1-CLICK BROADCAST ────────────────
    if run_type == "chat_broadcast":
        dmcache = app.config.get("_dm_users_cache", {})
        if not dmcache:
            raw_dm = asyncio.run_coroutine_threadsafe(fetch_dm_chat_users(c_start), loop).result(timeout=30)
            dmcache = {x["uid"]: x for x in raw_dm}
            app.config["_dm_users_cache"] = dmcache

        if request.form.get("send_all_chats") == "1":
            selected_chats = [dict(v) for v in dmcache.values()]
        else:
            dmuids = request.form.getlist("dmuids")
            selected_chats = [dict(dmcache[int(uid)]) for uid in dmuids if int(uid) in dmcache]

        if not selected_chats:
            return redirect(url_for("dashboard", tab="2") + "&error=No+chat+users+selected")

        ST.reset(active_tab="2", mode_label="DM Chats Broadcast", step_total=1, start_slot=start_slot)

        async def _launch_chat_bc():
            return asyncio.create_task(
                run_chat_users_broadcast_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    chat_targets=selected_chats,
                    messages=messages,
                    dm_gap_sec=dm_gap_sec,
                    use_typing=use_typing,
                    use_polymorphic=use_polymorphic,
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_chat_bc(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="2"))

    # ── TOOL 3: SAVED CONTACTS 1-CLICK BROADCAST ──────────────
    if run_type == "direct_contacts":
        ccache = app.config.get("_contacts_cache", {})
        if not ccache:
            raw_c = asyncio.run_coroutine_threadsafe(fetch_saved_contacts_list(c_start), loop).result(timeout=30)
            ccache = {x["uid"]: x for x in raw_c}
            app.config["_contacts_cache"] = ccache

        if request.form.get("send_all_contacts") == "1":
            selected_contacts = [dict(v) for v in ccache.values()]
        else:
            cuids = request.form.getlist("cuids")
            selected_contacts = [dict(ccache[int(uid)]) for uid in cuids if int(uid) in ccache]

        if not selected_contacts:
            return redirect(url_for("dashboard", tab="3") + "&error=No+saved+contacts+selected")

        ST.reset(active_tab="3", mode_label="Saved Contacts Broadcast", step_total=1, start_slot=start_slot)

        async def _launch_contacts():
            return asyncio.create_task(
                run_direct_contacts_dm_pipeline(
                    start_slot=start_slot,
                    start_client=c_start,
                    contact_targets=selected_contacts,
                    messages=messages,
                    dm_gap_sec=dm_gap_sec,
                    use_typing=use_typing,
                    use_polymorphic=use_polymorphic,
                )
            )

        _worker_task = asyncio.run_coroutine_threadsafe(_launch_contacts(), loop).result(timeout=10)
        return redirect(url_for("dashboard", tab="3"))

    # ── TOOL 4: GC -> ADD CONTACTS -> DM ──────────────────────
    gids = request.form.getlist("gids")
    if not gids:
        return redirect(url_for("dashboard", tab="4") + "&error=Select+at+least+one+GC")

    per_gc_limit = max(1, min(250, int(request.form.get("per_gc_limit", 100))))
    contact_gap_sec = max(1, min(60, int(request.form.get("contact_gap_sec", 4))))

    gcache = app.config.get("_groups_cache", {})
    if not gcache:
        raw_g = asyncio.run_coroutine_threadsafe(fetch_groups(c_start), loop).result(timeout=30)
        gcache = {g["id"]: g for g in raw_g}
        app.config["_groups_cache"] = gcache

    selected_groups = [gcache[int(g)] for g in gids if int(g) in gcache]
    if not selected_groups:
        return redirect(url_for("dashboard", tab="4") + "&error=Selected+GCs+not+found,+please+refresh")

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


@app.route("/dm/pause", methods=["POST"])
@require_login
def dm_pause():
    ST.paused = True
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/resume", methods=["POST"])
@require_login
def dm_resume():
    ST.paused = False
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/stop", methods=["POST"])
@require_login
def dm_stop():
    global _worker_task
    ST.stopped = True
    ST.paused = False
    if _worker_task is not None and not _worker_task.done():
        get_loop().call_soon_threadsafe(_worker_task.cancel)
    _worker_task = None
    return redirect(url_for("dashboard", tab=ST.active_tab))


@app.route("/dm/reset-history", methods=["POST"])
@require_login
def dm_reset_history():
    tab = request.args.get("tab", "4")
    db_clear_messaged()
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
