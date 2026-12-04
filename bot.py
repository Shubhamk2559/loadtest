#!/usr/bin/env python3
"""
Channel Backup Bot v4  (button UI, Koyeb ready)

Two Telethon clients in one process:
  * USER account (QR login INSIDE Telegram, the QR is sent by your bot) -> opens file-store-bot links
  * Your BOT (from @BotFather) -> the button menu you use to control everything

Per link (strictly ONE link at a time):
  1. open link in the file bot
  2. the FIRST file the file bot sends (promo) is skipped - never downloaded
  3. destination: forward the ORIGINAL source post (with caption) first,
     then every other file/photo/video is FORWARDED from the file bot (no download/upload).
     If forwarding is blocked (protected content) it falls back to download + upload.
  4. delete everything from the file-bot chat

Env vars (Koyeb): API_ID, API_HASH, BOT_TOKEN, OWNER_ID (your numeric Telegram id),
                  SESSION_STRING (optional, printed by the bot after the first QR login)
"""
import asyncio
import difflib
import html
import io
import json
import logging
import os
import random
import re
import shutil
import sys
import time

from telethon import Button, TelegramClient, events, utils
from telethon.errors import (FloodWaitError, MessageNotModifiedError, PasswordHashInvalidError,
                             SessionPasswordNeededError, SlowModeWaitError)
from telethon.sessions import StringSession
from telethon.tl.functions.messages import ForwardMessagesRequest, StartBotRequest
from telethon.tl.functions.updates import GetStateRequest
from telethon.tl.types import InputMessagesFilterDocument, UpdateNewChannelMessage, UpdateNewMessage

DATA_DIR = os.environ.get("DATA_DIR", ".")   # config / state / session files live here
os.makedirs(DATA_DIR, exist_ok=True)
os.chdir(DATA_DIR)

BOT_SESSION = "bot_session"
SESSION_FILE = "session.txt"          # user-account session string (written after QR login)
BACKUP_NAME = "backup_state.json"     # auto backup of config+state in Saved Messages
SECRET_KEYS = {"api_id", "api_hash", "bot_token"}
CONFIG_FILE = "config.json"
STATE_FILE = "state.json"
DL_DIR = "/tmp/tgbackup"

DEFAULT_PARALLEL = 4      # files downloaded+uploaded at the same time (change from the bot menu)
FIRST_REPLY_TIMEOUT = 60  # seconds to wait for the file bot's first file
IDLE_TIMEOUT = 15         # stop collecting after this many idle seconds
HARD_TIMEOUT = 1800
USE_STARTBOT = True       # open links like a real click (StartBotRequest); falls back to plain "/start" text
DELAY_BETWEEN_LINKS = 3   # base gap between links (grows automatically after a flood wait)
FWD_BATCH = 20            # files forwarded in ONE request (fewer requests = fewer flood waits)
FWD_GAP = 0.6             # seconds of pause per forwarded file (pacing)
ACTION_GAP = 1.1          # min seconds between two "action" calls (send / delete / forward)
FLOOD_EXTRA = 2           # extra seconds added on top of every flood wait
FLOOD_RETRIES = 12        # how many times one call is retried after flood waits
PROMO_CAPTION_SIMILARITY = 0.85
PROMO_HASH_DISTANCE = 10  # of 64 bits
AUTO_PROMO_MIN = 100      # auto promo: image + caption with at least this many characters
PROMO_LENS = [60, 100, 150, 250, 400]
KEEP_CAPTION = "premium on @desimembershiprobot"  # default: real files carry exactly this caption
KEEP_SIMILARITY = 0.9
KEEP_MAX_LEN = 60          # handle-match (@bot) only for SHORT captions; long captions = promo
KEEP_MAX_LIST = 10

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)
log = logging.getLogger("backup")

LINK_RE = re.compile(r"(?:https?://)?t\.me/([A-Za-z0-9_]+)\?start=([A-Za-z0-9_\-=]+)", re.I)
POST_RE = re.compile(r"t\.me/(?:c/\d+|[A-Za-z0-9_]+)/(\d+)", re.I)


# ======================= config / state =======================
def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=1)
    os.replace(tmp, path)


BACKUP = {"dirty": False}
CFG = load_json(CONFIG_FILE, {})
_st = load_json(STATE_FILE, {})
if isinstance(_st, list):
    _st = {"done": _st, "failed": []}
DONE = set(_st.get("done", []))
FAILED = set(_st.get("failed", []))


def save_state():
    save_json(STATE_FILE, {"done": sorted(DONE), "failed": sorted(FAILED)})
    BACKUP["dirty"] = True


def save_cfg():
    save_json(CONFIG_FILE, CFG)
    BACKUP["dirty"] = True


def ask(key, prompt, cast=str):
    if not CFG.get(key):
        val = os.environ.get(key.upper())  # API_ID / API_HASH / BOT_TOKEN env also works
        if val is None:
            if not sys.stdin.isatty():
                raise SystemExit(f"Missing {key.upper()} -> Koyeb me Environment variable set karo")
            val = input(prompt)
        CFG[key] = cast(val.strip())
        save_cfg()


ask("api_id", "API ID (my.telegram.org): ", int)
ask("api_hash", "API HASH: ")
ask("bot_token", "Bot token (from @BotFather): ")

def _session_string():
    s = os.environ.get("SESSION_STRING", "").strip()
    if s:
        return s
    try:
        with open(SESSION_FILE) as f:
            return f.read().strip()
    except Exception:
        return ""


# user client: short flood waits are slept by Telethon itself (we see them through a log hook),
# long ones (> 1 hour) are raised and handled by flood_safe() below.
client = TelegramClient(StringSession(_session_string()), CFG["api_id"], CFG["api_hash"],
                        flood_sleep_threshold=3600, connection_retries=-1, retry_delay=2,
                        base_logger="telethon.user")
# control bot: never sleep for long inside a button press - we handle it ourselves
bot = TelegramClient(BOT_SESSION, CFG["api_id"], CFG["api_hash"],
                     flood_sleep_threshold=20, connection_retries=-1, retry_delay=2,
                     base_logger="telethon.bot")
bot.parse_mode = "html"

OWNER = {"id": None}
link_q: asyncio.Queue = asyncio.Queue()
running = asyncio.Event()
WORKER = {"task": None}
LIVE = {"task": None}
AWAIT = {"mode": None}
SCAN = {"posts": []}
RESET = {"keys": set(), "post_ids": set()}
CH_CACHE = []   # [(peer_id, title)]
CURRENT = {}    # msg.id -> progress text
NOW = {"text": ""}

LASTFAIL = {"reason": "", "link": ""}   # shown in Status
SKIPS = {"cur": None, "last": None}     # per-link skip counters
SKIP_KEYS = ("first", "caption", "auto", "saved", "last")

STATS = {"links_total": 0, "links_done": 0, "links_failed": 0, "files_total": 0, "files_done": 0}


def reset_stats():
    for k in STATS:
        STATS[k] = 0


def is_idle():
    return STATS["links_done"] + STATS["links_failed"] >= STATS["links_total"] and not CURRENT


# ======================= style helpers (one look everywhere) =======================
FANCY = True              # False = plain text labels instead of ꜱᴍᴀʟʟ ᴄᴀᴘꜱ
DIV = "━" * 18            # same line in every message -> same bubble width, buttons line up with it

_SC = str.maketrans("abcdefghijklmnopqrstuvwxyz", "ᴀʙᴄᴅᴇꜰɢʜɪᴊᴋʟᴍɴᴏᴘǫʀꜱᴛᴜᴠᴡxʏᴢ")


def esc(t):
    return html.escape(str(t), quote=False)


def sc(t):
    """ꜱᴍᴀʟʟ ᴄᴀᴘꜱ label."""
    return str(t).lower().translate(_SC) if FANCY else str(t)


def bold_sans(t):
    """𝗕𝗼𝗹𝗱 𝗦𝗮𝗻𝘀 title."""
    if not FANCY:
        return str(t)
    out = []
    for ch in str(t):
        if "A" <= ch <= "Z":
            out.append(chr(0x1D5D4 + ord(ch) - 65))
        elif "a" <= ch <= "z":
            out.append(chr(0x1D5EE + ord(ch) - 97))
        elif "0" <= ch <= "9":
            out.append(chr(0x1D7EC + ord(ch) - 48))
        else:
            out.append(ch)
    return "".join(out)


def kv(icon, label, value):
    return f"{icon} {sc(label)} › <code>{esc(value)}</code>"


def card(icon, title, lines=(), note=None):
    """Title + divider + lines + divider (+ short instruction). Every screen uses this."""
    out = [f"{icon} <b>{bold_sans(str(title).upper())}</b>", DIV]
    if lines:
        out += list(lines)
        out.append(DIV)
    if note:
        out.append(f"<blockquote>{note}</blockquote>")
    return "\n".join(out)


# ======================= flood control =======================
# Idea: (1) never hammer Telegram (pacing + batch forward), (2) when a flood wait still happens,
# pause every NEW action until it is over, show it live in Status, retry - never fail the link
# because of it, (3) slow down automatically after a flood and speed up again slowly.
FLOOD = {"until": 0.0, "what": "", "count": 0, "pace": 1.0}
SAFE_LEVELS = [("Normal", 1.0), ("Slow", 2.0), ("Slowest", 4.0)]
ACTION = {"next": 0.0}
ACTION_LOCK = asyncio.Lock()


def safe_level():
    i = int(CFG.get("safe", 0) or 0)
    return i if 0 <= i < len(SAFE_LEVELS) else 0


def pace_factor():
    return FLOOD["pace"] * SAFE_LEVELS[safe_level()][1]


def flood_left():
    return max(0.0, FLOOD["until"] - time.monotonic())


def fmt_secs(sec):
    sec = int(sec)
    h, r = divmod(sec, 3600)
    m, s = divmod(r, 60)
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def note_flood(seconds, what):
    now = time.monotonic()
    new_flood = now >= FLOOD["until"]
    FLOOD["until"] = max(FLOOD["until"], now + int(seconds) + FLOOD_EXTRA)
    FLOOD["what"] = what
    FLOOD["count"] += 1
    if new_flood:  # several parallel calls hit the same flood -> slow down only once
        FLOOD["pace"] = min(FLOOD["pace"] * 1.5, 6.0)
    log.warning("FLOOD WAIT %ss on %s -> pausing new actions (pace x%.1f)", seconds, what, pace_factor())


class _FloodSleepHook(logging.Handler):
    """Telethon sleeps short flood waits silently; this makes them visible (and pauses our own calls)."""
    _re = re.compile(r"Sleeping for (\d+)s.*?on (\w+) flood wait")

    def emit(self, record):
        try:
            m = self._re.search(record.getMessage())
            if m:
                note_flood(int(m.group(1)), m.group(2))
        except Exception:
            pass


logging.getLogger("telethon.user").addHandler(_FloodSleepHook())


async def flood_gate():
    """Return only when no flood wait is active."""
    while True:
        left = flood_left()
        if left <= 0:
            return
        await asyncio.sleep(min(left, 5))


async def action_slot(extra=0.0):
    """Global spacing between 'action' calls (send / forward / delete), shared by all workers."""
    async with ACTION_LOCK:
        wait = ACTION["next"] - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        gap = (ACTION_GAP + extra) * pace_factor() * random.uniform(0.9, 1.3)
        ACTION["next"] = time.monotonic() + gap


STARTBOT = {"fails": 0}


async def start_link(b, p):
    """Open a file-bot link. Preferred: StartBotRequest (what a real link click sends).
    Fallback: plain "/start <payload>" message. Returns the id of our own message (for cleanup) or None."""
    if USE_STARTBOT and STARTBOT["fails"] < 3:
        async def call():
            ent = await client.get_input_entity(b)
            return await client(StartBotRequest(bot=ent, peer=ent,
                                                random_id=random.randrange(-2**62, 2**62), start_param=p))
        try:
            res = await flood_safe(call, "start bot")
            STARTBOT["fails"] = 0
            for u in getattr(res, "updates", None) or []:
                if type(u).__name__ == "UpdateMessageID":
                    return u.id
            return None
        except (FloodWaitError, SlowModeWaitError):
            raise
        except Exception as e:
            STARTBOT["fails"] += 1
            log.warning("StartBotRequest failed (%s: %s) -> plain /start (%d/3)",
                        type(e).__name__, str(e)[:60], STARTBOT["fails"])
    sent = await flood_safe(lambda: client.send_message(b, f"/start {p}", parse_mode=None), "send /start")
    return sent.id


async def flood_safe(make_call, what="call", pace=True, weight=0.0, retries=FLOOD_RETRIES):
    """Run `await make_call()` politely: wait out active floods, space calls, retry after a flood wait."""
    floods = 0
    while True:
        await flood_gate()
        if pace:
            await action_slot(weight)
        try:
            res = await make_call()
            FLOOD["pace"] = max(1.0, FLOOD["pace"] * 0.95)  # calm again -> speed up slowly
            return res
        except (FloodWaitError, SlowModeWaitError) as e:
            floods += 1
            note_flood(getattr(e, "seconds", 30), what)
            if floods > retries:
                raise


# ======================= QR login (inside Telegram, sent by the control bot) =======================
LOGIN = {"ok": False, "task": None, "twofa": None}

QR_CAPTION = card("📲", "Login QR", note="Doosre device se scan karo:\nSettings → Devices → Link Desktop Device\nQR ~30s me khud badlega.")


def qr_png(url):
    import qrcode
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, "PNG")
    buf.seek(0)
    buf.name = "qr.png"
    return buf


async def ask_2fa(chat_id):
    await bot.send_message(chat_id, card("🔐", "2-step password", note="Password bhejo (turant delete ho jayega)."))
    while True:
        LOGIN["twofa"] = asyncio.get_running_loop().create_future()
        AWAIT["mode"] = "2fa"
        pw = await LOGIN["twofa"]
        try:
            await client.sign_in(password=pw)
            break
        except PasswordHashInvalidError:
            await bot.send_message(chat_id, "❌ Password galat hai, dobara bhejo.")
    LOGIN["twofa"] = None
    AWAIT["mode"] = None


async def qr_login_flow(chat_id):
    msg = None
    try:
        while True:
            qr = await client.qr_login()
            try:
                if msg is None:
                    msg = await bot.send_file(chat_id, qr_png(qr.url), caption=QR_CAPTION)
                else:
                    msg = await bot.edit_message(chat_id, msg, QR_CAPTION, file=qr_png(qr.url))
            except Exception:
                log.exception("QR send/edit failed -> resending")
                if msg is not None:
                    try:
                        await bot.delete_messages(chat_id, msg)
                    except Exception:
                        pass
                msg = await bot.send_file(chat_id, qr_png(qr.url), caption=QR_CAPTION)
            try:
                await qr.wait(timeout=25)
                break
            except asyncio.TimeoutError:
                continue
            except SessionPasswordNeededError:
                await ask_2fa(chat_id)
                break
        if msg is not None:
            try:
                await bot.delete_messages(chat_id, msg)
            except Exception:
                pass
        await finish_login(chat_id)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.exception("QR login failed")
        try:
            await bot.send_message(chat_id, f"❌ Login fail: {esc(e)}\n/start dabake dobara try karo.")
        except Exception:
            pass


async def finish_login(chat_id):
    sess = client.session.save()
    with open(SESSION_FILE, "w") as f:
        f.write(sess)
    me = await on_logged_in()
    await bot.send_message(
        chat_id,
        card("✅", "Login ho gaya", [kv("👤", "account", me.first_name)],
             note="Dobara QR se bachne ke liye ye string Koyeb env <code>SESSION_STRING</code> me daalo. "
                  "Ye account ki chaabi hai - kisi ko mat dikhao, copy karke message delete karo.")
        + f"\n\n<code>{esc(sess)}</code>",
    )
    await bot.send_message(chat_id, menu_text(), buttons=menu_buttons())


async def handle_login_message(ev):
    """Owner wrote to the bot while the user account is not logged in yet."""
    if AWAIT["mode"] == "2fa" and LOGIN["twofa"] and not LOGIN["twofa"].done():
        pw = ev.raw_text or ""
        try:
            await ev.delete()  # don't keep the password in chat
        except Exception:
            pass
        LOGIN["twofa"].set_result(pw)
        return
    if LOGIN["task"] and not LOGIN["task"].done():
        await ev.respond("📲 QR upar bheja hai, scan karo (khud badlega).")
        return
    LOGIN["task"] = asyncio.create_task(qr_login_flow(ev.chat_id))


# ======================= Saved Messages backup (Koyeb disk is not permanent) =======================
async def find_backups():
    async def _list():
        out = []
        async for m in client.iter_messages("me", limit=50, filter=InputMessagesFilterDocument):
            if m.file and m.file.name == BACKUP_NAME:
                out.append(m)
        return out
    return await flood_safe(_list, "backup list", pace=False)


async def restore_backup():
    try:
        found = await find_backups()
        if not found:
            return
        raw = await flood_safe(lambda: found[0].download_media(file=bytes), "backup restore", pace=False)
        d = json.loads(raw.decode())
        for k, v in (d.get("cfg") or {}).items():
            if k not in SECRET_KEYS:
                CFG[k] = v
        st = d.get("state") or {}
        DONE.update(st.get("done", []))
        FAILED.update(st.get("failed", []))
        save_cfg()
        save_state()
        BACKUP["dirty"] = False
        log.info("state restored from Saved Messages backup (%d done links)", len(DONE))
    except Exception:
        log.exception("restore failed")


async def backup_loop():
    while True:
        await asyncio.sleep(120)
        if not BACKUP["dirty"]:
            continue
        BACKUP["dirty"] = False
        try:
            cfg = {k: v for k, v in CFG.items() if k not in SECRET_KEYS}
            payload = json.dumps({"cfg": cfg, "state": {"done": sorted(DONE), "failed": sorted(FAILED)}}).encode()
            old = await find_backups()
            def _file():
                f = io.BytesIO(payload)
                f.name = BACKUP_NAME
                return f
            await flood_safe(lambda: client.send_file("me", _file(), caption="🗄 bot backup (auto) - delete mat karna",
                                                     force_document=True, silent=True), "backup send")
            if old:
                await flood_safe(lambda: client.delete_messages("me", [m.id for m in old]), "backup delete")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("backup failed")
            BACKUP["dirty"] = True


async def on_logged_in():
    me = await client.get_me()
    if not os.path.exists(STATE_FILE):
        await restore_backup()
    env_owner = os.environ.get("OWNER_ID", "").strip()
    if env_owner.isdigit():
        OWNER["id"] = int(env_owner)
    elif OWNER["id"] is None:
        OWNER["id"] = me.id
    LOGIN["ok"] = True
    log.info("user logged in as %s", me.first_name)
    try:
        await flood_safe(lambda: client(GetStateRequest()), "get_state", pace=False)  # needed after QR login
    except Exception:
        log.exception("get_state failed")
    try:
        await flood_safe(lambda: client.get_dialogs(limit=500), "dialogs", pace=False)
    except Exception:
        log.exception("get_dialogs failed")
    if not CFG.get("paused"):
        running.set()
    start_worker()
    asyncio.create_task(backup_loop())
    return me


async def start_health_server():
    """Tiny HTTP server so Koyeb's health check / uptime pinger has something to hit."""
    port = int(os.environ.get("PORT", "8000"))

    async def handle(reader, writer):
        try:
            await asyncio.wait_for(reader.read(1024), 2)
        except Exception:
            pass
        try:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n"
                         b"Connection: close\r\n\r\nok")
            await writer.drain()
        except Exception:
            pass
        writer.close()

    await asyncio.start_server(handle, "0.0.0.0", port)
    log.info("health server on :%d", port)


# ======================= helpers =======================
def find_links(msg):
    chunks = [msg.raw_text or ""]
    for ent in msg.entities or []:
        url = getattr(ent, "url", None)
        if url:
            chunks.append(url)
    for row in (msg.buttons or []):
        for b in row:
            if getattr(b, "url", None):
                chunks.append(b.url)
    found, seen = [], set()
    for c in chunks:
        for b, p in LINK_RE.findall(c):
            k = (b.lower(), p)
            if k not in seen:
                seen.add(k)
                found.append((b, p))
    return found


def pending_links(msg):
    return [(b, p) for b, p in find_links(msg) if f"{b.lower()}:{p}" not in DONE]


def link_keys(msg):
    return {f"{b.lower()}:{p}" for b, p in find_links(msg)}


def has_file(m):
    return bool(m.document or m.photo or m.video or m.audio or m.voice)


def norm(s):
    return " ".join((s or "").lower().split())


async def enqueue_post(post):
    links = pending_links(post)
    if not links:
        return 0
    STATS["links_total"] += len(links)
    await link_q.put((post, links))
    return len(links)


# ======================= promo detection =======================
def dhash_bytes(data):
    """64-bit difference hash of an image (None if Pillow is missing / bad image)."""
    try:
        from PIL import Image
        im = Image.open(io.BytesIO(data)).convert("L").resize((9, 8), Image.LANCZOS)
        px = list(im.getdata())
        bits = 0
        for r in range(8):
            for c in range(8):
                bits = (bits << 1) | (1 if px[r * 9 + c] > px[r * 9 + c + 1] else 0)
        return bits
    except Exception:
        return None


def _cap_norm(t):
    return re.sub(r"[^\w@]+", " ", (t or "").lower()).strip()


def keep_list():
    """Allowed real-file captions (several allowed). Old single 'keep_caption' is still understood."""
    caps = CFG.get("keep_captions")
    if caps is None:
        caps = [CFG.get("keep_caption") or KEEP_CAPTION]
    return [c for c in caps if str(c).strip()]


def keep_caption_skip(m):
    """Keep-caption rule: a file is REAL if it has no caption, or its caption matches ANY allowed
    caption (similar text, or the same @bot handle in a SHORT caption). Everything else = promo."""
    if not CFG.get("keep_on", True):
        return False
    cap = _cap_norm(m.raw_text)
    if not cap:
        return False  # no caption -> real file
    for want in keep_list():
        w = _cap_norm(want)
        if not w:
            continue
        if difflib.SequenceMatcher(None, cap, w).ratio() >= KEEP_SIMILARITY:
            return False
        hs = set(re.findall(r"@\w{4,}", w))
        if hs and len(cap) <= KEEP_MAX_LEN and hs & set(re.findall(r"@\w{4,}", cap)):
            return False  # e.g. "Buy from @bot" vs "premium on @bot": same handle, short caption
    return True


def is_auto_promo(m):
    """Promo that changes every time but always looks the same: ONE image + a long caption."""
    if not CFG.get("auto_promo", True):
        return False
    is_img = bool(m.photo) or bool(m.document and (m.document.mime_type or "").startswith("image/"))
    if not is_img:
        return False
    return len((m.raw_text or "").strip()) >= int(CFG.get("promo_len", AUTO_PROMO_MIN))


async def is_promo(m, promos):
    cap = norm(m.raw_text)
    if m.photo:
        if any(p.get("hash") for p in promos):
            data = await client.download_media(m, file=bytes)
            h = dhash_bytes(data) if data else None
            if h is not None:
                for p in promos:
                    if p.get("hash") and bin(h ^ int(p["hash"], 16)).count("1") <= PROMO_HASH_DISTANCE:
                        return True
        if cap:
            for p in promos:
                if p.get("caption") and difflib.SequenceMatcher(None, cap, p["caption"]).ratio() >= PROMO_CAPTION_SIMILARITY:
                    return True
    else:
        # non-photo files are only skipped by caption-only promos (never by image promos)
        if cap:
            for p in promos:
                if not p.get("hash") and p.get("caption") and \
                        difflib.SequenceMatcher(None, cap, p["caption"]).ratio() >= PROMO_CAPTION_SIMILARITY:
                    return True
    return False


# ======================= destination: header + files =======================
ENT = {}


async def get_ent(x):
    """Resolve a peer once and keep it (every ResolveUsername is a flood-wait risk)."""
    if x not in ENT:
        ENT[x] = await flood_safe(lambda: client.get_input_entity(x), "resolve", pace=False)
    return ENT[x]


async def album_messages(post):
    if not post.grouped_id:
        return [post]
    ids = list(range(max(1, post.id - 10), post.id + 11))
    msgs = await flood_safe(lambda: client.get_messages(CFG["source"], ids=ids), "get_messages", pace=False)
    album = [m for m in msgs if m and m.grouped_id == post.grouped_id]
    return sorted(album, key=lambda m: m.id) or [post]


async def send_header(post):
    """Forward the original source post (whole album + caption) to destination. Returns dest message ids."""
    album = await album_messages(post)
    ids = [m.id for m in album]
    try:
        res = await flood_safe(lambda: client.forward_messages(CFG["dest"], ids, from_peer=CFG["source"]),
                               "forward header", weight=len(ids) * FWD_GAP)
        res = res if isinstance(res, list) else [res]
        return [m.id for m in res if m]
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.warning("forward failed (%s) -> copying the post instead", e)

    work = os.path.join(DL_DIR, f"hdr_{post.id}")
    os.makedirs(work, exist_ok=True)
    try:
        media = [m for m in album if m.photo or m.document]
        if media:
            paths = [await flood_safe(lambda m=m: client.download_media(m, file=work + "/"), "download", pace=False)
                     for m in media]
            caps = [m.text or "" for m in media]
            if len(paths) == 1:
                sent = await flood_safe(lambda: client.send_file(CFG["dest"], paths[0], caption=caps[0]), "send header")
            else:
                sent = await flood_safe(lambda: client.send_file(CFG["dest"], paths, caption=caps), "send header")
        else:
            sent = await flood_safe(lambda: client.send_message(CFG["dest"], post.text or "(post)",
                                                                formatting_entities=post.entities,
                                                                link_preview=False), "send header")
        sent = sent if isinstance(sent, list) else [sent]
        return [m.id for m in sent]
    finally:
        shutil.rmtree(work, ignore_errors=True)


def work_dir(m):
    return os.path.join(DL_DIR, f"{m.chat_id}_{m.id}")


def make_progress(msg_id, icon, name):
    t0 = time.monotonic()
    last = {"t": 0}

    def cb(cur, total):
        now = time.monotonic()
        speed = cur / max(now - t0, 0.1) / 1e6
        CURRENT[msg_id] = f"{icon} {name[:24]} {cur * 100 / max(total, 1):.0f}% · {speed:.1f} MB/s"
        if now - last["t"] > 10 or cur == total:
            last["t"] = now
            log.info(CURRENT[msg_id])
    return cb


def file_name(m):
    return m.file.name if m.file and m.file.name else f"file_{m.id}"


async def download_one(m):
    work = work_dir(m)
    os.makedirs(work, exist_ok=True)
    name = file_name(m)
    errors = floods = 0
    while errors < 3:
        await flood_gate()
        try:
            path = await client.download_media(m, file=work + "/", progress_callback=make_progress(m.id, "⬇️", name))
            if path:
                thumb = None
                if m.document and m.document.thumbs:
                    try:
                        thumb = await flood_safe(
                            lambda: client.download_media(m, file=os.path.join(work, "thumb.jpg"), thumb=-1),
                            "thumb", pace=False)
                    except Exception:
                        thumb = None
                return {"path": path, "thumb": thumb, "name": name}
            errors += 1
        except asyncio.CancelledError:
            raise
        except (FloodWaitError, SlowModeWaitError) as e:
            floods += 1
            note_flood(getattr(e, "seconds", 30), "download")  # waiting is not a failure
            if floods > FLOOD_RETRIES:
                raise
        except Exception:
            errors += 1
            log.exception("download failed (attempt %d)", errors)
            await asyncio.sleep(5)
    raise RuntimeError(f"download failed: {name}")


async def upload_one(m, info):
    is_video = bool(m.video)
    attrs = m.document.attributes if m.document else None
    errors = floods = 0
    while errors < 3:
        await flood_gate()
        await action_slot()  # spaces the starts of uploads, so sends don't arrive in one burst
        try:
            return await client.send_file(
                CFG["dest"], info["path"],
                caption="",  # files from the file bot go WITHOUT caption
                attributes=attrs,
                thumb=info["thumb"],
                force_document=bool(m.document) and not is_video and not m.audio and not m.voice,
                supports_streaming=is_video,
                part_size_kb=512,
                progress_callback=make_progress(m.id, "⬆️", info["name"]),
            )
        except asyncio.CancelledError:
            raise
        except (FloodWaitError, SlowModeWaitError) as e:
            floods += 1
            note_flood(getattr(e, "seconds", 30), "upload")  # waiting is not a failure
            if floods > FLOOD_RETRIES:
                raise
        except Exception:
            errors += 1
            log.exception("upload failed (attempt %d)", errors)
            await asyncio.sleep(5)
    raise RuntimeError(f"upload failed: {info['name']}")


def spawn_delete(entity, ids):
    """Fire-and-forget delete (also used while being cancelled). Chunks of 100, flood-safe."""
    ids = [i for i in ids if i]
    if not ids:
        return

    async def _do():
        try:
            for i in range(0, len(ids), 100):
                chunk = ids[i:i + 100]
                await flood_safe(lambda c=chunk: client.delete_messages(entity, c), "delete")
        except Exception:
            log.exception("delete failed")
    asyncio.create_task(_do())


async def forward_batch(msgs, b):
    """Forward several messages from the file-bot chat to destination in ONE request
    (no author, no caption). Returns the new destination message ids."""
    src = await get_ent(b)
    dst = await get_ent(CFG["dest"])
    ids = [m.id for m in msgs]

    async def call():
        return await client(ForwardMessagesRequest(
            from_peer=src, id=ids, to_peer=dst,
            random_id=[random.randrange(-2 ** 63, 2 ** 63) for _ in ids],
            drop_author=True, drop_media_captions=True,
        ))
    res = await flood_safe(call, "forward", weight=len(ids) * FWD_GAP)
    out = []
    for u in getattr(res, "updates", []) or []:
        if isinstance(u, (UpdateNewChannelMessage, UpdateNewMessage)):
            out.append(u.message.id)
    return out


async def run_link(post, b, p, ctx):
    """Process ONE link. Files stream in from the file bot; they are forwarded in small batches
    (or downloaded + uploaded in parallel when forwarding is blocked)."""
    key = f"{b.lower()}:{p}"
    NOW["text"] = f"🔗 {b} · post #{post.id} · files aa rahi hain"
    log.info("opening %s start=%s", b, p)

    junk, uploaded, touched = [], [], []
    raw_q, work_q, fwd_q = asyncio.Queue(), asyncio.Queue(), asyncio.Queue()
    n_workers = max(1, int(CFG.get("parallel", DEFAULT_PARALLEL)))
    st = {"last": time.monotonic(), "accepted": 0, "promo": False, "seen": False,
          "first": False, "nofwd": False, "later_promo": 0, "err": False, "first_msg": None,
          "sk": {k: 0 for k in SKIP_KEYS}}
    SKIPS["cur"] = st["sk"]
    short = f"{b} ..{p[-6:]}"

    def fail(reason):
        LASTFAIL["reason"] = reason
        LASTFAIL["link"] = short
        log.warning("link failed reason (%s): %s", short, reason)
    had_header = bool(ctx["header"])
    promos = CFG.get("promos") or []

    async def on_reply(ev):
        st["last"] = time.monotonic()
        junk.append(ev.message.id)
        if has_file(ev.message):
            raw_q.put_nowait(ev.message)

    async def accept(m):
        if not ctx["header"]:
            ctx["header"] = await send_header(post)  # original post goes first
        st["accepted"] += 1
        STATS["files_total"] += 1
        NOW["text"] = f"🔗 {b} · post #{post.id} · {st['accepted']} files mili"
        if CFG.get("forward", True) and not st["nofwd"]:
            await fwd_q.put(m)
        else:
            await work_q.put(m)

    async def send_batch(batch):
        if st["nofwd"]:  # forwarding already known to be blocked for this link
            for m in batch:
                await work_q.put(m)
            return
        try:
            ids = await forward_batch(batch, b)
            if ids:
                uploaded.extend(ids)
                STATS["files_done"] += len(ids)
                if len(ids) < len(batch):
                    log.warning("forwarded %d of %d files", len(ids), len(batch))
                return
            log.warning("forward gave no ids -> download+upload")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("forward failed (%s: %s) -> download+upload", type(e).__name__, e)
            if "restrict" in type(e).__name__.lower() or "restrict" in str(e).lower():
                st["nofwd"] = True  # protected content: don't retry forwarding for this link
        for m in batch:
            await work_q.put(m)

    async def forwarder():
        try:
            end = False
            while not end:
                first = await fwd_q.get()
                if first is None:
                    break
                batch = [first]
                await asyncio.sleep(0.7)  # short window: a burst of files goes out as ONE request
                while len(batch) < FWD_BATCH and not fwd_q.empty():
                    nxt = fwd_q.get_nowait()
                    if nxt is None:
                        end = True
                        break
                    batch.append(nxt)
                await send_batch(batch)
        finally:
            for _ in range(n_workers):
                work_q.put_nowait(None)

    async def producer():
        t0 = time.monotonic()
        sid = await start_link(b, p)
        if sid:
            junk.append(sid)
        st["last"] = time.monotonic()
        held = None
        while True:
            try:
                m = await asyncio.wait_for(raw_q.get(), timeout=1)
            except asyncio.TimeoutError:
                now = time.monotonic()
                if flood_left() > 0:  # flood wait time never counts as "idle" / "hard timeout"
                    st["last"] = now
                    t0 += 1
                    continue
                idle = now - st["last"]
                if now - t0 > HARD_TIMEOUT:
                    break
                if not st["seen"] and idle > FIRST_REPLY_TIMEOUT:
                    break
                if st["seen"] and idle > IDLE_TIMEOUT:
                    break
                continue
            st["seen"] = True
            if CFG.get("skip_first", True) and not st["first"]:
                st["first"] = True
                st["promo"] = True  # first file is the promo -> a later 'skip last' must not drop a real file
                st["sk"]["first"] += 1
                st["first_msg"] = m
                log.info("skip_first: first file skipped, not downloaded (msg %s)", m.id)
                continue
            if keep_caption_skip(m):
                log.info("other caption -> promo skipped (msg %s): %.40s", m.id, (m.raw_text or "").replace("\n", " "))
                st["promo"] = True
                st["sk"]["caption"] += 1
                st["later_promo"] += 1
                continue
            if is_auto_promo(m):
                log.info("auto promo skipped (msg %s, image + %d chars caption)", m.id, len((m.raw_text or "").strip()))
                st["promo"] = True
                st["sk"]["auto"] += 1
                st["later_promo"] += 1
                continue
            if promos and await is_promo(m, promos):
                log.info("promo skipped (msg %s)", m.id)
                st["promo"] = True
                st["sk"]["saved"] += 1
                st["later_promo"] += 1
                continue
            if CFG.get("skip_last"):
                if held:
                    await accept(held)
                held = m
            else:
                await accept(m)
        if held:
            if st["promo"]:
                await accept(held)  # a real promo was already found -> this one is a real file
            else:
                st["sk"]["last"] += 1
                log.info("skip_last: dropping last file")
        # Rescue: some bots send [REAL file, promo] (promo LAST). Then 'skip first' ate the only real
        # file. If nothing else was accepted but a promo was recognised AFTER the first file,
        # and the first file itself does not look like a promo -> it was real, send it.
        fm = st["first_msg"]
        if (st["accepted"] == 0 and fm is not None and st["later_promo"] > 0
                and CFG.get("rescue_first", True)):
            if (not keep_caption_skip(fm) and not is_auto_promo(fm)
                    and not (promos and await is_promo(fm, promos))):
                st["sk"]["first"] -= 1
                log.info("rescue_first: first file was real (promo came last) -> sent (msg %s)", fm.id)
                await accept(fm)
        fwd_q.put_nowait(None)  # forwarder finishes, then closes the download queue

    async def consumer():
        while True:
            m = await work_q.get()
            if m is None:
                return
            touched.append(m)
            try:
                info = await download_one(m)
                sent = await upload_one(m, info)
                uploaded.append(sent.id)
                STATS["files_done"] += 1
            finally:
                CURRENT.pop(m.id, None)
                shutil.rmtree(work_dir(m), ignore_errors=True)

    def dest_cleanup():
        ids = list(uploaded)
        if not had_header and ctx["header"]:
            ids += ctx["header"]
            ctx["header"] = None
        spawn_delete(CFG["dest"], ids)

    builder = events.NewMessage(from_users=b, incoming=True)
    client.add_event_handler(on_reply, builder)
    tasks = ([asyncio.create_task(producer()), asyncio.create_task(forwarder())]
             + [asyncio.create_task(consumer()) for _ in range(n_workers)])
    ok = False
    try:
        await asyncio.gather(*tasks)
        ok = st["accepted"] > 0
    except asyncio.CancelledError:
        dest_cleanup()
        raise
    except Exception as e:
        st["err"] = True
        log.exception("link failed: %s", key)
        fail(f"{type(e).__name__}: {str(e)[:60]}")
    finally:
        SKIPS["cur"] = None
        SKIPS["last"] = st["sk"]
        log.info("link summary %s: accepted=%d skipped=%s", key, st["accepted"], st["sk"])
        client.remove_event_handler(on_reply, builder)
        for t in tasks:
            if not t.done():
                t.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            pass
        for m in touched:
            CURRENT.pop(m.id, None)
            shutil.rmtree(work_dir(m), ignore_errors=True)

    if ok:
        spawn_delete(b, junk)  # clean the file-bot chat
        return True
    if st["accepted"] == 0:
        log.warning("no usable files for %s", key)
        if not st["err"]:
            sk = st["sk"]
            if not st["seen"]:
                fail(f"file bot ne {FIRST_REPLY_TIMEOUT}s me koi file nahi bheji")
            elif sum(sk.values()):
                fail("saari files promo rule se skip: " + ", ".join(f"{k} {v}" for k, v in sk.items() if v))
            else:
                fail("koi file accept nahi hui")
        spawn_delete(b, junk)
        return False
    if not st["err"]:
        fail("beech me fail (forward/upload error) - logs dekho")
    dest_cleanup()  # failed midway -> remove partial upload from destination
    return False


async def post_worker():
    while True:
        post, links = await link_q.get()
        remaining = len(links)
        ctx = {"header": None}
        try:
            for b, p in links:
                await running.wait()
                await flood_gate()  # never start a new link during a flood wait
                key = f"{b.lower()}:{p}"
                if key in DONE:
                    STATS["links_total"] -= 1
                    remaining -= 1
                    continue
                ok = False
                try:
                    ok = await run_link(post, b, p, ctx)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.exception("run_link error")
                    LASTFAIL["reason"] = f"{type(e).__name__}: {str(e)[:60]}"
                    LASTFAIL["link"] = f"{b} ..{p[-6:]}"
                remaining -= 1
                if ok:
                    DONE.add(key)
                    FAILED.discard(post.id)
                    STATS["links_done"] += 1
                else:
                    FAILED.add(post.id)
                    STATS["links_failed"] += 1
                save_state()
                NOW["text"] = ""
                # gap between links grows after a flood wait / on 'Safe pace', shrinks again later
                await asyncio.sleep(DELAY_BETWEEN_LINKS * pace_factor() * random.uniform(0.9, 1.4))
        finally:
            STATS["links_total"] -= remaining


def start_worker():
    WORKER["task"] = asyncio.create_task(post_worker())


async def hard_stop():
    global link_q
    t = WORKER["task"]
    if t:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)
    link_q = asyncio.Queue()
    reset_stats()
    CURRENT.clear()
    NOW["text"] = ""
    running.set()
    CFG["paused"] = False
    save_cfg()
    start_worker()


# ======================= live auto mode =======================
@client.on(events.NewMessage())
async def on_new_post(ev):
    src = CFG.get("source")
    if CFG.get("auto") and src and ev.chat_id == src:
        await enqueue_post(ev.message)


# ======================= UI text / buttons =======================
# Every screen = card() text + buttons in exactly 2 columns -> equal widths, nothing uneven.
def B(text, data):
    return Button.inline(text, data=data)


def bt(icon, label, data):
    return B(f"{icon} {sc(label)}", data)


def foot():
    return [bt("🏠", "menu", "m:main"), bt("📊", "status", "q:status")]


def yes_no(yes, no):
    return [bt("✅", "yes", yes), bt("❌", "cancel", no)]


def onoff(v):
    return sc("on" if v else "off")


def menu_text(note=None):
    f, t = CFG.get("from"), CFG.get("to")
    rng = "poora channel"
    if f or t:
        rng = f"#{f or 'start'} → #{t or 'latest'}"
    lines = [
        kv("📥", "source", CFG.get("source_name", "❌ not set")),
        kv("📤", "dest", CFG.get("dest_name", "❌ not set")),
        kv("🎯", "range", rng),
        kv("🚫", "promo", f"{len(CFG.get('promos') or [])} saved"),
        kv("✅", "done", f"{len(DONE)} links"),
    ]
    if flood_left() > 0:
        lines.append(kv("⏳", "flood wait", fmt_secs(flood_left())))
    return card("🤖", "Backup Bot", lines, note)


def menu_buttons():
    return [
        [bt("📥", "source", "ch:src:0"), bt("📤", "destination", "ch:dst:0")],
        [bt("🎯", "range", "rg:menu"), bt("🚫", "promo skip", "pr:menu")],
        [bt("🔍", "scan & start", "go:scan"), bt("📊", "status", "q:status")],
        [bt("🔁", "retry failed", "q:retry"), bt("♻️", "reset", "rs:menu")],
        [B(f"🔴 {sc('auto')}: {onoff(CFG.get('auto'))}", "q:auto"),
         B(f"📨 {sc('forward')}: {onoff(CFG.get('forward', True))}", "q:fwd")],
        [B(f"⚡ {sc('parallel')}: {CFG.get('parallel', DEFAULT_PARALLEL)}", "q:speed"),
         B(f"🛡 {sc('pace')}: {sc(SAFE_LEVELS[safe_level()][0])}", "q:safe")],
    ]


CH_TS = {"t": 0.0}


async def refresh_channels(force=False):
    if CH_CACHE and not force and time.monotonic() - CH_TS["t"] < 60:
        return  # GetDialogs is flood-prone -> reuse the list for a minute

    async def _load():
        out = []
        async for d in client.iter_dialogs(limit=500):
            if d.is_channel and not d.is_group:
                out.append((utils.get_peer_id(d.entity), d.name or str(d.id)))
        return out
    CH_CACHE[:] = await flood_safe(_load, "dialogs", pace=False)
    CH_TS["t"] = time.monotonic()


def channel_view(kind, page):
    per = 8
    pages = max(1, (len(CH_CACHE) + per - 1) // per)
    page = max(0, min(page, pages - 1))
    cur = CFG.get("source" if kind == "src" else "dest")
    rows = []
    for pid, title in CH_CACHE[page * per:(page + 1) * per]:
        mark = "✅ " if pid == cur else ""
        rows.append([B(f"{mark}{title[:30]}", f"set:{kind}:{pid}")])
    prev_b = bt("⬅️", "prev", f"ch:{kind}:{page - 1}") if page > 0 else B("·", "noop")
    next_b = B(f"{sc('next')} ➡️", f"ch:{kind}:{page + 1}") if page < pages - 1 else B("·", "noop")
    rows.append([prev_b, next_b])
    rows.append(foot())
    if kind == "src":
        text = card("📥", "Source channel", [kv("📄", "page", f"{page + 1}/{pages}")],
                    "Jisme link wali posts hain wo channel chuno.")
    else:
        text = card("📤", "Destination", [kv("📄", "page", f"{page + 1}/{pages}")],
                    "Private backup channel chuno.")
    return text, rows


def promo_view(note=None):
    lines = [
        kv("💾", "saved", len(CFG.get("promos") or [])),
        kv("⏭", "skip first", "ON" if CFG.get("skip_first", True) else "OFF"),
        kv("⏮", "skip last", "ON" if CFG.get("skip_last") else "OFF"),
        kv("🏷", "keep caption", f"{'ON' if CFG.get('keep_on', True) else 'OFF'} · {len(keep_list())} allowed · {str((keep_list() or ['-'])[0])[:30]}"),
        kv("🛟", "rescue first", "ON" if CFG.get("rescue_first", True) else "OFF"),
        kv("🖼", "auto promo", f"{'ON' if CFG.get('auto_promo', True) else 'OFF'} · {CFG.get('promo_len', AUTO_PROMO_MIN)}+ chars"),
    ]
    text = card("🚫", "Promo skip", lines,
                note or "Keep caption: allowed caption (ya bina caption) wali file rahegi, baaki skip.\nRescue: promo last aaye to first file wapas le leta hai.")
    rows = [
        [bt("➕", "add", "pr:add"), bt("🗑", "clear", "pr:clear")],
        [B(f"⏭ {sc('first')}: {onoff(CFG.get('skip_first', True))}", "pr:first"),
         B(f"⏮ {sc('last')}: {onoff(CFG.get('skip_last'))}", "pr:last")],
        [B(f"🏷 {sc('caption')}: {onoff(CFG.get('keep_on', True))}", "pr:keep"), bt("✏️", "set caption", "pr:keepset")],
        [bt("➕", "add caption", "pr:keepadd"), B(f"🛟 {sc('rescue')}: {onoff(CFG.get('rescue_first', True))}", "pr:rescue")],
        [B(f"🖼 {sc('auto')}: {onoff(CFG.get('auto_promo', True))}", "pr:auto"),
         B(f"📏 {sc('min')}: {CFG.get('promo_len', AUTO_PROMO_MIN)}", "pr:len")],
        foot(),
    ]
    return text, rows


async def describe_post(pid):
    try:
        m = await flood_safe(lambda: client.get_messages(CFG["source"], ids=pid), "get_messages", pace=False)
    except Exception:
        m = None
    if not m:
        return f"#{pid} (post nahi mili)"
    snip = (m.raw_text or "").replace("\n", " ")[:40]
    return f"#{pid} · {m.date.strftime('%d %b %Y')} · {snip}"


async def range_view():
    f, t = CFG.get("from"), CFG.get("to")
    a = await describe_post(f) if f else "shuruat se"
    b = await describe_post(t) if t else "latest tak"
    text = card("🎯", "Range", [kv("▶️", "from", a), kv("⏹", "to", b)])
    rows = [
        [bt("📍", "from post", "rg:from"), bt("📍", "to post", "rg:to")],
        [bt("⏮", "beginning", "rg:first"), bt("⏭", "latest", "rg:last")],
        [bt("🔍", "scan & start", "go:scan"), bt("🏠", "menu", "m:main")],
    ]
    return text, rows


def status_view():
    s = STATS
    if not running.is_set():
        state = "⏸ Paused"
    elif flood_left() > 0:
        state = "⏳ Flood wait"
    elif is_idle():
        state = "✅ Finished" if s["links_total"] else "💤 Idle"
    else:
        state = "▶️ Running"
    lines = [
        kv("⚙️", "state", state),
        kv("🔗", "links", f"{s['links_done']}/{s['links_total']} · failed {s['links_failed']}"),
        kv("📁", "files", f"{s['files_done']}/{s['files_total']}"),
        kv("🗂", "queue", f"{link_q.qsize()} posts"),
    ]
    note = None
    left = flood_left()
    if left > 0:
        lines.append(kv("⏳", "wait", f"{fmt_secs(left)} · {FLOOD['what']}"))
        note = "Telegram ne rok lagayi hai. Bot khud ruk kar aage chalega."
    if pace_factor() > 1.05:
        lines.append(kv("🐢", "pace", f"x{pace_factor():.1f} (slow)"))
    sk = SKIPS["cur"] or SKIPS["last"]
    if sk:
        tag = "ye link" if SKIPS["cur"] else "pichhla link"
        lines.append(kv("⏭", f"skip ({tag})",
                        f"first {sk['first']} · cap {sk['caption']} · auto {sk['auto']} · saved {sk['saved']} · last {sk['last']}"))
    if LASTFAIL["reason"]:
        lines.append(kv("❗", "last fail", f"{LASTFAIL['link']} → {LASTFAIL['reason']}"))
    if NOW["text"]:
        lines.append(f"<i>{esc(NOW['text'])}</i>")
    for v in list(CURRENT.values())[:8]:
        lines.append(f"<code>{esc(v)}</code>")
    text = card("📊", "Status", lines, note)
    rows = [
        [bt("⏸", "pause", "q:pause") if running.is_set() else bt("▶️", "resume", "q:resume"),
         bt("⏹", "stop", "q:stop")],
        [bt("🔄", "refresh", "q:status"), bt("🏠", "menu", "m:main")],
    ]
    return text, rows


async def live_status(chat_id, msg_id):
    try:
        while True:
            await asyncio.sleep(8)
            text, rows = status_view()
            try:
                await bot.edit_message(chat_id, msg_id, text, buttons=rows)
            except MessageNotModifiedError:
                pass
            except (FloodWaitError, SlowModeWaitError) as e:
                await asyncio.sleep(e.seconds + 2)  # only the status view waits, the real work keeps running
                continue
            if is_idle():
                break
    except asyncio.CancelledError:
        pass
    except Exception:
        log.exception("live status error")


def attach_live(chat_id, msg_id):
    if LIVE["task"] and not LIVE["task"].done():
        LIVE["task"].cancel()
    LIVE["task"] = asyncio.create_task(live_status(chat_id, msg_id))


async def scan_range():
    f = CFG.get("from") or 0
    t = CFG.get("to") or 0
    posts = []
    min_id = max(f - 1, 0)
    while True:
        try:
            async for m in client.iter_messages(CFG["source"], reverse=True, min_id=min_id, wait_time=1):
                if t and m.id > t:
                    return posts
                min_id = m.id
                if find_links(m):
                    posts.append(m)
            return posts
        except (FloodWaitError, SlowModeWaitError) as e:
            note_flood(getattr(e, "seconds", 30), "scan")  # wait, then continue from the last post
            await flood_gate()


# ======================= bot handlers =======================
async def safe_edit(ev, text, rows=None):
    try:
        await ev.edit(text, buttons=rows)
    except MessageNotModifiedError:
        pass


def owner_only(ev):
    return ev.sender_id == OWNER["id"]


def cancel_row(back):
    return [[bt("❌", "cancel", back), bt("🏠", "menu", "m:main")]]


@bot.on(events.CallbackQuery())
async def on_callback(ev):
    if not owner_only(ev):
        await ev.answer("Private bot", alert=True)
        return
    if not LOGIN["ok"]:
        await ev.answer("Pehle login: bot me /start bhejo", alert=True)
        return
    d = ev.data.decode()
    AWAIT["mode"] = None

    try:
        if d == "noop":
            await ev.answer()
            return

        if d == "m:main":
            await safe_edit(ev, menu_text(), menu_buttons())

        elif d.startswith("ch:"):
            _, kind, page = d.split(":")
            if int(page) == 0:
                await ev.answer("Channels load ho rahe hain...")
                await refresh_channels()
            text, rows = channel_view(kind, int(page))
            await safe_edit(ev, text, rows)

        elif d.startswith("set:"):
            _, kind, pid = d.split(":")
            pid = int(pid)
            name = next((t for p, t in CH_CACHE if p == pid), str(pid))
            key = "source" if kind == "src" else "dest"
            if kind == "src" and CFG.get("source") != pid:
                CFG["from"] = CFG["to"] = None
            CFG[key] = pid
            CFG[key + "_name"] = name
            save_cfg()
            warn = None
            if CFG.get("source") and CFG.get("source") == CFG.get("dest"):
                warn = "⚠️ Source aur destination same hain! Alag rakho."
            await safe_edit(ev, menu_text(warn), menu_buttons())

        # ---------- promo ----------
        elif d == "pr:menu":
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:add":
            AWAIT["mode"] = "promo"
            await safe_edit(ev, card("🚫", "Add promo",
                                     note="Promo (image + caption) bhejo ya file bot se forward karo."),
                            cancel_row("pr:menu"))

        elif d == "pr:clear":
            CFG["promos"] = []
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:first":
            CFG["skip_first"] = not CFG.get("skip_first", True)
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:last":
            CFG["skip_last"] = not CFG.get("skip_last")
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:keep":
            CFG["keep_on"] = not CFG.get("keep_on", True)
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d in ("pr:keepset", "pr:keepadd"):
            AWAIT["mode"] = "keepcap" if d == "pr:keepset" else "keepadd"
            cur = [kv("✅", f"{i + 1}", c[:40]) for i, c in enumerate(keep_list()[:5])] or [kv("✅", "abhi", "-")]
            await safe_edit(ev, card("🏷", "Keep caption", cur,
                                     "Asli file ka caption bhejo (ek ya kai lines, har line = ek allowed caption).\n"
                                     "Ya asli file hi bhej do, uska caption seekh lunga.\n"
                                     + ("Ye purani list badal dega." if d == "pr:keepset" else "Ye list me jud jayega.")),
                            cancel_row("pr:menu"))

        elif d == "pr:rescue":
            CFG["rescue_first"] = not CFG.get("rescue_first", True)
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:auto":
            CFG["auto_promo"] = not CFG.get("auto_promo", True)
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:len":
            cur = int(CFG.get("promo_len", AUTO_PROMO_MIN))
            CFG["promo_len"] = PROMO_LENS[(PROMO_LENS.index(cur) + 1) % len(PROMO_LENS)] if cur in PROMO_LENS else PROMO_LENS[0]
            save_cfg()
            text, rows = promo_view("Min = caption me kam se kam itne akshar. Normal files ke caption se bada rakho.")
            await safe_edit(ev, text, rows)

        elif d == "q:fwd":
            CFG["forward"] = not CFG.get("forward", True)
            save_cfg()
            await safe_edit(ev, menu_text("ON = seedha forward (block ho to download+upload)."), menu_buttons())

        # ---------- range ----------
        elif d == "rg:menu":
            if not CFG.get("source"):
                await ev.answer("Pehle source channel chuno", alert=True)
                return
            text, rows = await range_view()
            await safe_edit(ev, text, rows)

        elif d in ("rg:from", "rg:to"):
            AWAIT["mode"] = "from" if d == "rg:from" else "to"
            which = "FROM" if AWAIT["mode"] == "from" else "TO"
            await safe_edit(ev, card("📍", f"{which} post",
                                     note="Post forward karo, link bhejo ya message ID likho."),
                            cancel_row("rg:menu"))

        elif d in ("rg:first", "rg:last", "rg:clear"):
            if d in ("rg:first", "rg:clear"):
                CFG["from"] = None
            if d in ("rg:last", "rg:clear"):
                CFG["to"] = None
            save_cfg()
            text, rows = await range_view()
            await safe_edit(ev, text, rows)

        # ---------- scan / start ----------
        elif d == "go:scan":
            if not CFG.get("source") or not CFG.get("dest"):
                await ev.answer("Pehle source aur destination set karo", alert=True)
                return
            if CFG["source"] == CFG["dest"]:
                await ev.answer("Source aur destination same hain", alert=True)
                return
            await safe_edit(ev, card("🔍", "Scanning", note="Thoda ruko..."))
            posts = await scan_range()
            SCAN["posts"] = posts
            if not posts:
                await safe_edit(ev, card("🔍", "Scan result", note="Is range me link wali post nahi mili."),
                                [[bt("🎯", "range", "rg:menu"), bt("🏠", "menu", "m:main")]])
                return
            total = sum(len(find_links(p)) for p in posts)
            todo = sum(len(pending_links(p)) for p in posts)
            lines = [
                kv("📨", "posts", len(posts)),
                kv("🔗", "links", f"{total} · done {total - todo} · todo {todo}"),
                kv("▶️", "first", await describe_post(posts[0].id)),
                kv("⏹", "last", await describe_post(posts[-1].id)),
            ]
            await safe_edit(ev, card("🔍", "Scan result", lines, "Purani post se nayi ki taraf, ek-ek link."),
                            [[bt("✅", "start", "go:start"), bt("🎯", "range", "rg:menu")],
                             [bt("❌", "cancel", "m:main"), bt("🏠", "menu", "m:main")]])

        elif d == "go:start":
            posts = SCAN["posts"]
            if not posts:
                await ev.answer("Pehle scan karo", alert=True)
                return
            if is_idle():
                reset_stats()
            for p in posts:
                await enqueue_post(p)
            SCAN["posts"] = []
            running.set()
            CFG["paused"] = False
            save_cfg()
            text, rows = status_view()
            await safe_edit(ev, text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:status":
            text, rows = status_view()
            await safe_edit(ev, text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:pause":
            running.clear()
            CFG["paused"] = True
            save_cfg()
            text, rows = status_view()
            await safe_edit(ev, text, rows)

        elif d == "q:resume":
            running.set()
            CFG["paused"] = False
            save_cfg()
            text, rows = status_view()
            await safe_edit(ev, text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:stop":
            await safe_edit(ev, card("⏹", "Stopping", note="Rok raha hoon..."))
            await hard_stop()
            await safe_edit(ev, menu_text("⏹ Stopped. Adhura upload hata diya, queue clear."), menu_buttons())

        elif d == "q:retry":
            if not FAILED or not CFG.get("source"):
                await ev.answer("Koi failed post nahi hai", alert=True)
                return
            ids = sorted(FAILED)
            FAILED.clear()
            posts = await flood_safe(lambda: client.get_messages(CFG["source"], ids=ids), "get_messages", pace=False)
            n = 0
            for p in posts:
                if p:
                    n += 1 if await enqueue_post(p) else 0
            save_state()
            running.set()
            text, rows = status_view()
            await safe_edit(ev, f"🔁 {n} failed posts dobara queue me.\n\n" + text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:auto":
            CFG["auto"] = not CFG.get("auto")
            save_cfg()
            await safe_edit(ev, menu_text(), menu_buttons())

        elif d == "q:speed":
            vals = [1, 2, 3, 4, 6, 8]
            cur = CFG.get("parallel", DEFAULT_PARALLEL)
            nxt = vals[(vals.index(cur) + 1) % len(vals)] if cur in vals else DEFAULT_PARALLEL
            CFG["parallel"] = nxt
            save_cfg()
            await safe_edit(ev, menu_text("Naya setting agle link se. Zyada parallel = zyada disk use."),
                            menu_buttons())

        elif d == "q:safe":
            CFG["safe"] = (safe_level() + 1) % len(SAFE_LEVELS)
            save_cfg()
            await safe_edit(ev, menu_text("Flood wait aaye to Slow / Slowest rakho (bot ruk-ruk kar chalega)."),
                            menu_buttons())

        # ---------- reset ----------
        elif d == "rs:menu":
            await safe_edit(
                ev,
                card("♻️", "Reset", [kv("✅", "done links", len(DONE)), kv("❌", "failed posts", len(FAILED))],
                     "Reset ke baad links dobara download honge (destination me duplicate banegi)."),
                [[bt("🎯", "this range", "rs:range"), bt("🗑", "everything", "rs:all")], foot()],
            )

        elif d == "rs:range":
            if not CFG.get("source"):
                await ev.answer("Pehle source channel chuno", alert=True)
                return
            await safe_edit(ev, card("♻️", "Scanning", note="Range scan ho rahi hai..."))
            posts = await scan_range()
            keys = set()
            for p_ in posts:
                keys |= link_keys(p_)
            RESET["keys"] = keys
            RESET["post_ids"] = {p_.id for p_ in posts}
            n = len(keys & DONE)
            await safe_edit(ev, card("♻️", "Reset range", [kv("📨", "posts", len(posts)), kv("🔗", "done links", n)],
                                     f"{n} links reset karu?"),
                            [yes_no("rs:range:ok", "rs:menu")])

        elif d == "rs:range:ok":
            n = len(RESET["keys"] & DONE)
            DONE.difference_update(RESET["keys"])
            FAILED.difference_update(RESET["post_ids"])
            save_state()
            RESET["keys"], RESET["post_ids"] = set(), set()
            await safe_edit(ev, card("✅", "Reset done", [kv("♻️", "links", n)],
                                     "Ab Scan & Start se dobara chala sakte ho."),
                            [[bt("🔍", "scan & start", "go:scan"), bt("🏠", "menu", "m:main")]])

        elif d == "rs:all":
            await safe_edit(ev, card("♻️", "Reset all", [kv("🔗", "done links", len(DONE))],
                                     f"Saare {len(DONE)} links reset karu?"),
                            [yes_no("rs:all:ok", "rs:menu")])

        elif d == "rs:all:ok":
            n = len(DONE)
            DONE.clear()
            FAILED.clear()
            save_state()
            await safe_edit(ev, card("✅", "Reset done", [kv("♻️", "links", n)],
                                     "Ab Scan & Start se dobara chala sakte ho."),
                            [[bt("🔍", "scan & start", "go:scan"), bt("🏠", "menu", "m:main")]])

        await ev.answer()
    except (FloodWaitError, SlowModeWaitError) as e:
        note_flood(getattr(e, "seconds", 30), "bot")
        try:
            await ev.answer(f"⏳ Telegram ne {fmt_secs(e.seconds)} roka hai, thodi der baad dabao.", alert=True)
        except Exception:
            pass
    except Exception as e:
        log.exception("callback error")
        try:
            await ev.answer(f"Error: {e}"[:190], alert=True)
        except Exception:
            pass


async def parse_post_ref(m):
    """Message id from a forwarded channel post, a t.me link, or a plain number."""
    fwd = m.fwd_from
    if fwd and getattr(fwd, "channel_post", None):
        if fwd.from_id and utils.get_peer_id(fwd.from_id) != CFG.get("source"):
            return None, "Ye post source channel ki nahi hai."
        return fwd.channel_post, None
    text = (m.raw_text or "").strip()
    mm = POST_RE.search(text)
    if mm:
        return int(mm.group(1)), None
    if text.isdigit():
        return int(text), None
    return None, "Post forward karo, link bhejo ya message ID likho."


@bot.on(events.NewMessage(incoming=True))
async def on_text(ev):
    if not ev.is_private:
        return
    if OWNER["id"] is None:  # nobody set OWNER_ID -> first person to message the bot becomes the owner
        OWNER["id"] = ev.sender_id
        CFG["owner_id"] = ev.sender_id
        save_cfg()
    if not owner_only(ev):
        await ev.respond("🔒 Ye private bot hai.")
        return
    if not LOGIN["ok"]:
        await handle_login_message(ev)
        return

    mode = AWAIT["mode"]

    if mode == "promo":
        cap = norm(ev.raw_text)
        h = None
        if ev.photo:
            data = await bot.download_media(ev.message, file=bytes)
            h = dhash_bytes(data) if data else None
        if h is None and len(cap) < 10:
            await ev.respond(card("❌", "Promo", note="Image ya 10+ akshar ka caption wala message bhejo."),
                             buttons=cancel_row("pr:menu"))
            return
        promos = CFG.get("promos") or []
        promos.append({"hash": f"{h:016x}" if h is not None else None, "caption": cap})
        CFG["promos"] = promos[-20:]
        save_cfg()
        AWAIT["mode"] = None
        kind = "image + caption" if h is not None and cap else ("image" if h is not None else "caption")
        text, rows = promo_view(f"✅ Promo save hua ({esc(kind)}).")
        await ev.respond(text, buttons=rows)
        return

    if mode in ("keepcap", "keepadd"):
        lines = [l.strip() for l in (ev.raw_text or "").splitlines() if len(l.strip()) >= 3]
        if not lines:
            await ev.respond(card("❌", "Caption", note="Kam se kam 3 akshar ka caption (ya caption wali file) bhejo."),
                             buttons=cancel_row("pr:menu"))
            return
        caps = keep_list() if mode == "keepadd" else []
        for l in lines:
            if l not in caps:
                caps.append(l)
        CFG["keep_captions"] = caps[-KEEP_MAX_LIST:]
        CFG.pop("keep_caption", None)
        CFG["keep_on"] = True
        save_cfg()
        AWAIT["mode"] = None
        text, rows = promo_view(f"✅ {len(CFG['keep_captions'])} caption allowed. Inse alag caption wali file skip hogi.")
        await ev.respond(text, buttons=rows)
        return

    if mode in ("from", "to"):
        pid, err = await parse_post_ref(ev.message)
        if err:
            await ev.respond(card("❌", "Post", note=esc(err)), buttons=cancel_row("rg:menu"))
            return
        CFG[mode] = pid
        f, t = CFG.get("from"), CFG.get("to")
        if f and t and f > t:
            CFG["from"], CFG["to"] = t, f
        save_cfg()
        AWAIT["mode"] = None
        text, rows = await range_view()
        await ev.respond(text, buttons=rows)
        return

    await ev.respond(menu_text(), buttons=menu_buttons())


# ======================= main =======================
async def main():
    os.makedirs(DL_DIR, exist_ok=True)
    await start_health_server()
    env_owner = os.environ.get("OWNER_ID", "").strip()
    OWNER["id"] = int(env_owner) if env_owner.isdigit() else CFG.get("owner_id")

    await client.connect()
    await bot.start(bot_token=CFG["bot_token"])
    bme = await bot.get_me()

    if await client.is_user_authorized():
        await on_logged_in()
        log.info("READY -> open @%s in Telegram and press /start", bme.username)
    else:
        log.info("LOGIN PENDING -> open @%s in Telegram and press /start (QR wahin aayega)", bme.username)
    # NOTE: client.run_until_disconnected() crashes (AuthKeyUnregistered) while not logged in,
    # so only the bot keeps the process alive; the user client keeps running in its own tasks.
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
