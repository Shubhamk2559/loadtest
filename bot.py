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
from telethon.errors import MessageNotModifiedError, PasswordHashInvalidError, SessionPasswordNeededError
from telethon.sessions import StringSession
from telethon.tl.functions.messages import ForwardMessagesRequest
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
DELAY_BETWEEN_LINKS = 1
PROMO_CAPTION_SIMILARITY = 0.85
PROMO_HASH_DISTANCE = 10  # of 64 bits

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


client = TelegramClient(StringSession(_session_string()), CFG["api_id"], CFG["api_hash"],
                        flood_sleep_threshold=3600, connection_retries=-1, retry_delay=2)
bot = TelegramClient(BOT_SESSION, CFG["api_id"], CFG["api_hash"],
                     flood_sleep_threshold=3600, connection_retries=-1, retry_delay=2)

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

STATS = {"links_total": 0, "links_done": 0, "links_failed": 0, "files_total": 0, "files_done": 0}


def reset_stats():
    for k in STATS:
        STATS[k] = 0


def is_idle():
    return STATS["links_done"] + STATS["links_failed"] >= STATS["links_total"] and not CURRENT


# ======================= QR login (inside Telegram, sent by the control bot) =======================
LOGIN = {"ok": False, "task": None, "twofa": None}

QR_CAPTION = (
    "📲 **Telegram login (QR)**\n\n"
    "Kisi doosre device se scan karo:\n"
    "Telegram → Settings → Devices → Link Desktop Device\n\n"
    "QR har ~30 sec me apne aap badlega."
)


def qr_png(url):
    import qrcode
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, "PNG")
    buf.seek(0)
    buf.name = "qr.png"
    return buf


async def ask_2fa(chat_id):
    await bot.send_message(chat_id, "🔐 Is account par 2-step verification hai.\n"
                                    "Password yahan bhejo (bhejte hi message delete ho jayega).")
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
            await bot.send_message(chat_id, f"❌ Login fail hua: {e}\n\n/start dabake dobara try karo.")
        except Exception:
            pass


async def finish_login(chat_id):
    sess = client.session.save()
    with open(SESSION_FILE, "w") as f:
        f.write(sess)
    me = await on_logged_in()
    await bot.send_message(
        chat_id,
        f"✅ Login ho gaya: **{me.first_name}**\n\n"
        "💾 Koyeb par disk redeploy/restart pe reset ho sakti hai. Dobara QR se bachne ke liye "
        "ye string Koyeb me environment variable `SESSION_STRING` me daal do:\n\n"
        f"`{sess}`\n\n"
        "⚠️ Ye aapke Telegram account ki chaabi hai - kisi ko mat dikhana. "
        "Copy karke ye message delete kar do.",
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
        await ev.respond("📲 QR upar bheja hua hai, scan karo. (Naya chahiye to thodi der ruko, wo khud badlega.)")
        return
    LOGIN["task"] = asyncio.create_task(qr_login_flow(ev.chat_id))


# ======================= Saved Messages backup (Koyeb disk is not permanent) =======================
async def find_backups():
    out = []
    async for m in client.iter_messages("me", limit=50, filter=InputMessagesFilterDocument):
        if m.file and m.file.name == BACKUP_NAME:
            out.append(m)
    return out


async def restore_backup():
    try:
        found = await find_backups()
        if not found:
            return
        raw = await found[0].download_media(file=bytes)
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
        await asyncio.sleep(60)
        if not BACKUP["dirty"]:
            continue
        BACKUP["dirty"] = False
        try:
            cfg = {k: v for k, v in CFG.items() if k not in SECRET_KEYS}
            payload = json.dumps({"cfg": cfg, "state": {"done": sorted(DONE), "failed": sorted(FAILED)}}).encode()
            old = await find_backups()
            f = io.BytesIO(payload)
            f.name = BACKUP_NAME
            await client.send_file("me", f, caption="🗄 bot backup (auto) - delete mat karna",
                                   force_document=True, silent=True)
            if old:
                await client.delete_messages("me", [m.id for m in old])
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
        await client(GetStateRequest())  # start receiving updates (needed after QR login)
    except Exception:
        log.exception("get_state failed")
    await client.get_dialogs(limit=500)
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
async def album_messages(post):
    if not post.grouped_id:
        return [post]
    ids = list(range(max(1, post.id - 10), post.id + 11))
    msgs = await client.get_messages(CFG["source"], ids=ids)
    album = [m for m in msgs if m and m.grouped_id == post.grouped_id]
    return sorted(album, key=lambda m: m.id) or [post]


async def send_header(post):
    """Forward the original source post (whole album + caption) to destination. Returns dest message ids."""
    album = await album_messages(post)
    ids = [m.id for m in album]
    try:
        res = await client.forward_messages(CFG["dest"], ids, from_peer=CFG["source"])
        res = res if isinstance(res, list) else [res]
        return [m.id for m in res if m]
    except Exception as e:
        log.warning("forward failed (%s) -> copying the post instead", e)

    work = os.path.join(DL_DIR, f"hdr_{post.id}")
    os.makedirs(work, exist_ok=True)
    try:
        media = [m for m in album if m.photo or m.document]
        if media:
            paths = [await client.download_media(m, file=work + "/") for m in media]
            caps = [m.text or "" for m in media]
            if len(paths) == 1:
                sent = await client.send_file(CFG["dest"], paths[0], caption=caps[0])
            else:
                sent = await client.send_file(CFG["dest"], paths, caption=caps)
        else:
            sent = await client.send_message(CFG["dest"], post.text or "(post)",
                                             formatting_entities=post.entities, link_preview=False)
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
        CURRENT[msg_id] = f"{icon} {name[:30]} {cur * 100 / max(total, 1):.0f}% ({speed:.1f} MB/s)"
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
    for attempt in range(3):
        try:
            path = await client.download_media(m, file=work + "/", progress_callback=make_progress(m.id, "⬇️", name))
            if path:
                thumb = None
                if m.document and m.document.thumbs:
                    try:
                        thumb = await client.download_media(m, file=os.path.join(work, "thumb.jpg"), thumb=-1)
                    except Exception:
                        thumb = None
                return {"path": path, "thumb": thumb, "name": name}
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("download failed (attempt %d)", attempt + 1)
            await asyncio.sleep(5)
    raise RuntimeError(f"download failed: {name}")


async def upload_one(m, info):
    is_video = bool(m.video)
    attrs = m.document.attributes if m.document else None
    for attempt in range(3):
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
        except Exception:
            log.exception("upload failed (attempt %d)", attempt + 1)
            await asyncio.sleep(5)
    raise RuntimeError(f"upload failed: {info['name']}")


def spawn_delete(entity, ids):
    """Fire-and-forget delete (also used while being cancelled)."""
    ids = [i for i in ids if i]
    if not ids:
        return

    async def _do():
        try:
            await client.delete_messages(entity, ids)
        except Exception:
            log.exception("delete failed")
    asyncio.create_task(_do())


async def forward_file(m, b):
    """Forward one message from the file bot chat to destination (no author, no caption). Returns dest msg ids."""
    src = await client.get_input_entity(b)
    dst = await client.get_input_entity(CFG["dest"])
    res = await client(ForwardMessagesRequest(
        from_peer=src, id=[m.id], to_peer=dst,
        random_id=[random.randrange(-2 ** 63, 2 ** 63)],
        drop_author=True, drop_media_captions=True,
    ))
    ids = []
    for u in getattr(res, "updates", []) or []:
        if isinstance(u, (UpdateNewChannelMessage, UpdateNewMessage)):
            ids.append(u.message.id)
    return ids


async def run_link(post, b, p, ctx):
    """Process ONE link. Files stream in from the file bot and are downloaded + uploaded in parallel."""
    key = f"{b.lower()}:{p}"
    NOW["text"] = f"🔗 {b} (post #{post.id}) - files aa rahi hain"
    log.info("opening %s start=%s", b, p)

    junk, uploaded, touched = [], [], []
    raw_q, work_q = asyncio.Queue(), asyncio.Queue()
    n_workers = max(1, int(CFG.get("parallel", DEFAULT_PARALLEL)))
    st = {"last": time.monotonic(), "accepted": 0, "promo": False, "seen": False,
          "first": False, "nofwd": False}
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
        NOW["text"] = f"🔗 {b} (post #{post.id}) - {st['accepted']} files mili"
        if CFG.get("forward", True) and not st["nofwd"]:
            try:
                ids = await forward_file(m, b)
                if ids:
                    uploaded.extend(ids)
                    STATS["files_done"] += 1
                    return
                log.warning("forward gave no ids -> download+upload")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("forward failed (%s: %s) -> download+upload", type(e).__name__, e)
                if "restrict" in type(e).__name__.lower() or "restrict" in str(e).lower():
                    st["nofwd"] = True  # protected content: don't retry forwarding for this link
        await work_q.put(m)

    async def producer():
        t0 = time.monotonic()
        sent = await client.send_message(b, f"/start {p}")
        junk.append(sent.id)
        st["last"] = time.monotonic()
        held = None
        while True:
            try:
                m = await asyncio.wait_for(raw_q.get(), timeout=1)
            except asyncio.TimeoutError:
                now = time.monotonic()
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
                log.info("skip_first: first file skipped, not downloaded (msg %s)", m.id)
                continue
            if promos and await is_promo(m, promos):
                log.info("promo skipped (msg %s)", m.id)
                st["promo"] = True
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
                log.info("skip_last: dropping last file")
        for _ in range(n_workers):
            work_q.put_nowait(None)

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
    tasks = [asyncio.create_task(producer())] + [asyncio.create_task(consumer()) for _ in range(n_workers)]
    ok = False
    try:
        await asyncio.gather(*tasks)
        ok = st["accepted"] > 0
    except asyncio.CancelledError:
        dest_cleanup()
        raise
    except Exception:
        log.exception("link failed: %s", key)
    finally:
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
        spawn_delete(b, junk)
        return False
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
                except Exception:
                    log.exception("run_link error")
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
                await asyncio.sleep(DELAY_BETWEEN_LINKS)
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
def B(text, data):
    return Button.inline(text, data=data)


def menu_text():
    f, t = CFG.get("from"), CFG.get("to")
    rng = "poora channel"
    if f or t:
        rng = f"post #{f or 'start'} → #{t or 'latest'}"
    return (
        "🤖 **Channel Backup Bot**\n\n"
        f"📥 Source: {CFG.get('source_name', '❌ not set')}\n"
        f"📤 Destination: {CFG.get('dest_name', '❌ not set')}\n"
        f"🎯 Range: {rng}\n"
        f"🚫 Promo skip: {len(CFG.get('promos') or [])} saved\n"
        f"⏭ Skip first file: {'ON' if CFG.get('skip_first', True) else 'OFF'}\n"
        f"📨 Forward mode: {'ON' if CFG.get('forward', True) else 'OFF (download+upload)'}\n"
        f"✅ Done links: {len(DONE)}\n"
        f"🔴 Auto new posts: {'ON' if CFG.get('auto') else 'OFF'}"
    )


def menu_buttons():
    return [
        [B("📥 Source channel", "ch:src:0"), B("📤 Destination", "ch:dst:0")],
        [B("🎯 Select range", "rg:menu"), B("🚫 Promo skip", "pr:menu")],
        [B("🔍 Scan & Start", "go:scan")],
        [B("📊 Status", "q:status"), B("🔁 Retry failed", "q:retry")],
        [B(f"🔴 Auto new posts: {'ON' if CFG.get('auto') else 'OFF'}", "q:auto")],
        [B(f"📨 Forward mode: {'ON' if CFG.get('forward', True) else 'OFF'}", "q:fwd")],
        [B(f"⚡ Parallel files: {CFG.get('parallel', DEFAULT_PARALLEL)}", "q:speed"), B("♻️ Reset downloaded", "rs:menu")],
    ]


async def refresh_channels():
    CH_CACHE.clear()
    async for d in client.iter_dialogs(limit=500):
        if d.is_channel and not d.is_group:
            CH_CACHE.append((utils.get_peer_id(d.entity), d.name or str(d.id)))


def channel_view(kind, page):
    per = 8
    pages = max(1, (len(CH_CACHE) + per - 1) // per)
    page = max(0, min(page, pages - 1))
    cur = CFG.get("source" if kind == "src" else "dest")
    rows = []
    for pid, title in CH_CACHE[page * per:(page + 1) * per]:
        mark = "✅ " if pid == cur else ""
        rows.append([B(f"{mark}{title[:40]}", f"set:{kind}:{pid}")])
    nav = []
    if page > 0:
        nav.append(B("⬅️", f"ch:{kind}:{page - 1}"))
    nav.append(B(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(B("➡️", f"ch:{kind}:{page + 1}"))
    rows.append(nav)
    rows.append([B("🏠 Menu", "m:main")])
    title = "📥 Source channel chuno (jisme link wali posts hain)" if kind == "src" \
        else "📤 Destination channel chuno (private backup channel)"
    return title, rows


def promo_view():
    n = len(CFG.get("promos") or [])
    text = (
        "🚫 **Promo skip**\n\n"
        f"Saved promos: {n}\n\n"
        "➕ Add dabake promo message (image + caption) bhejo ya file bot se forward karo. "
        "Aise files har link me skip hongi.\n\n"
        "⏭ 'Skip first file' ON ho to file bot ki sabse pehli file kabhi download/forward nahi hogi.\n"
        "⏭ 'Skip last file' ON ho to har link ki aakhri file skip hogi "
        "(sirf tab jab koi saved promo match na ho)."
    )
    rows = [
        [B("➕ Add promo", "pr:add"), B("🗑 Clear all", "pr:clear")],
        [B(f"⏭ Skip first file: {'ON' if CFG.get('skip_first', True) else 'OFF'}", "pr:first")],
        [B(f"⏭ Skip last file: {'ON' if CFG.get('skip_last') else 'OFF'}", "pr:last")],
        [B("🏠 Menu", "m:main")],
    ]
    return text, rows


async def describe_post(pid):
    try:
        m = await client.get_messages(CFG["source"], ids=pid)
    except Exception:
        m = None
    if not m:
        return f"#{pid} (post nahi mili)"
    snip = (m.raw_text or "").replace("\n", " ")[:45]
    return f"#{pid} • {m.date.strftime('%d %b %Y')} • {snip}"


async def range_view():
    f, t = CFG.get("from"), CFG.get("to")
    a = await describe_post(f) if f else "Shuruat se (pehli post)"
    b = await describe_post(t) if t else "Latest post tak"
    text = f"🎯 **Range**\n\n▶️ FROM: {a}\n\n⏹ TO: {b}"
    rows = [
        [B("📍 Set FROM post", "rg:from"), B("📍 Set TO post", "rg:to")],
        [B("⏮ FROM = beginning", "rg:first"), B("⏭ TO = latest", "rg:last")],
        [B("🧹 Clear range", "rg:clear")],
        [B("🔍 Scan & Start", "go:scan"), B("🏠 Menu", "m:main")],
    ]
    return text, rows


def status_view():
    s = STATS
    if not running.is_set():
        state = "⏸ Paused"
    elif is_idle():
        state = "✅ Finished" if s["links_total"] else "💤 Idle"
    else:
        state = "▶️ Running"
    lines = [
        "📊 **Status**\n",
        f"State: {state}",
        f"Links: {s['links_done']}/{s['links_total']}  (failed: {s['links_failed']})",
        f"Files uploaded: {s['files_done']}/{s['files_total']}",
        f"Queue: {link_q.qsize()} posts",
    ]
    if NOW["text"]:
        lines.append("\n" + NOW["text"])
    if CURRENT:
        lines.append("")
        lines += list(CURRENT.values())[:8]
    rows = [
        [B("⏸ Pause" if running.is_set() else "▶️ Resume", "q:pause" if running.is_set() else "q:resume"),
         B("⏹ Stop", "q:stop")],
        [B("🔄 Refresh", "q:status"), B("🏠 Menu", "m:main")],
    ]
    return "\n".join(lines), rows


async def live_status(chat_id, msg_id):
    try:
        while True:
            await asyncio.sleep(6)
            text, rows = status_view()
            try:
                await bot.edit_message(chat_id, msg_id, text, buttons=rows)
            except MessageNotModifiedError:
                pass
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
    async for m in client.iter_messages(CFG["source"], reverse=True, min_id=max(f - 1, 0)):
        if t and m.id > t:
            break
        if find_links(m):
            posts.append(m)
    return posts


# ======================= bot handlers =======================
async def safe_edit(ev, text, rows=None):
    try:
        await ev.edit(text, buttons=rows)
    except MessageNotModifiedError:
        pass


def owner_only(ev):
    return ev.sender_id == OWNER["id"]


@bot.on(events.CallbackQuery())
async def on_callback(ev):
    if not owner_only(ev):
        await ev.answer("Private bot", alert=True)
        return
    if not LOGIN["ok"]:
        await ev.answer("Pehle login karo: bot me /start bhejo", alert=True)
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
            warn = ""
            if CFG.get("source") and CFG.get("source") == CFG.get("dest"):
                warn = "\n\n⚠️ Source aur destination same hain! Alag channel rakho."
            await safe_edit(ev, menu_text() + warn, menu_buttons())

        # ---------- promo ----------
        elif d == "pr:menu":
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        elif d == "pr:add":
            AWAIT["mode"] = "promo"
            await safe_edit(
                ev,
                "🚫 Promo wala message (image + caption) yahan bhejo.\n\n"
                "Sabse aasan: file bot me jo promo aata hai use seedha is bot ko **forward** karo.",
                [[B("❌ Cancel", "pr:menu")]],
            )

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

        elif d == "q:fwd":
            CFG["forward"] = not CFG.get("forward", True)
            save_cfg()
            await safe_edit(ev, menu_text() + "\n\n(Forward OFF = download + upload, forward ON = seedha forward, "
                                              "block ho to apne aap download+upload)", menu_buttons())

        elif d == "pr:last":
            CFG["skip_last"] = not CFG.get("skip_last")
            save_cfg()
            text, rows = promo_view()
            await safe_edit(ev, text, rows)

        # ---------- range ----------
        elif d == "rg:menu":
            if not CFG.get("source"):
                await ev.answer("Pehle source channel chuno", alert=True)
                return
            text, rows = await range_view()
            await safe_edit(ev, text, rows)

        elif d in ("rg:from", "rg:to"):
            AWAIT["mode"] = "from" if d == "rg:from" else "to"
            which = "PEHLI" if AWAIT["mode"] == "from" else "AAKHRI"
            await safe_edit(
                ev,
                f"📍 Source channel ki **{which}** post yahan bhejo:\n\n"
                "• post ko forward karo, ya\n• post ka link bhejo (t.me/c/.../123), ya\n• sirf message ID number likho",
                [[B("❌ Cancel", "rg:menu")]],
            )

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
            await safe_edit(ev, "🔍 Scan ho raha hai, thoda ruko...")
            posts = await scan_range()
            SCAN["posts"] = posts
            if not posts:
                await safe_edit(ev, "Is range me link wali koi post nahi mili.",
                                [[B("🎯 Range badlo", "rg:menu"), B("🏠 Menu", "m:main")]])
                return
            total = sum(len(find_links(p)) for p in posts)
            todo = sum(len(pending_links(p)) for p in posts)
            text = (
                "🔍 **Scan result**\n\n"
                f"Posts with links: {len(posts)}\n"
                f"Links: {total}  (already done: {total - todo}, to download: {todo})\n\n"
                f"First: {await describe_post(posts[0].id)}\n"
                f"Last: {await describe_post(posts[-1].id)}\n\n"
                "Order: purani post se nayi post ki taraf, ek-ek link."
            )
            await safe_edit(ev, text, [[B("✅ Start", "go:start")],
                                       [B("🎯 Range badlo", "rg:menu"), B("❌ Cancel", "m:main")]])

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
            await safe_edit(ev, text + "\n\n(chal raha link poora hoga, uske baad ruk jayega)", rows)

        elif d == "q:resume":
            running.set()
            CFG["paused"] = False
            save_cfg()
            text, rows = status_view()
            await safe_edit(ev, text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:stop":
            await safe_edit(ev, "⏹ Rok raha hoon...")
            await hard_stop()
            await safe_edit(ev, "⏹ Stopped. Chalta hua link cancel hua (adhura upload destination se hata diya), "
                                "queue clear.\n\n" + menu_text(), menu_buttons())

        elif d == "q:retry":
            if not FAILED or not CFG.get("source"):
                await ev.answer("Koi failed post nahi hai", alert=True)
                return
            ids = sorted(FAILED)
            FAILED.clear()
            posts = await client.get_messages(CFG["source"], ids=ids)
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
            await safe_edit(ev, menu_text() + "\n\n⚡ Naya setting agle link se lagega. "
                                "Zyada parallel = zyada speed, par chalti files disk par rehti hain "
                                "(parallel x file size).", menu_buttons())

        elif d == "rs:menu":
            await safe_edit(
                ev,
                f"♻️ **Reset downloaded**\n\nDone links: {len(DONE)}\nFailed posts: {len(FAILED)}\n\n"
                "Reset ke baad wo links dobara download ho sakte hain.\n"
                "⚠️ Destination me purani files delete nahi hongi, dobara download par duplicate banegi.",
                [[B("🎯 Sirf current range reset", "rs:range")],
                 [B("🗑 Sab kuch reset", "rs:all")],
                 [B("🏠 Menu", "m:main")]],
            )

        elif d == "rs:range":
            if not CFG.get("source"):
                await ev.answer("Pehle source channel chuno", alert=True)
                return
            await safe_edit(ev, "🔍 Range scan ho rahi hai...")
            posts = await scan_range()
            keys = set()
            for p_ in posts:
                keys |= link_keys(p_)
            RESET["keys"] = keys
            RESET["post_ids"] = {p_.id for p_ in posts}
            n = len(keys & DONE)
            await safe_edit(ev, f"Range me {len(posts)} posts hain, unke {n} links 'done' hain.\n\n{n} links reset karu?",
                            [[B("✅ Haan, reset karo", "rs:range:ok")], [B("❌ Cancel", "rs:menu")]])

        elif d == "rs:range:ok":
            n = len(RESET["keys"] & DONE)
            DONE.difference_update(RESET["keys"])
            FAILED.difference_update(RESET["post_ids"])
            save_state()
            RESET["keys"], RESET["post_ids"] = set(), set()
            await safe_edit(ev, f"✅ {n} links reset ho gaye. Ab 🔍 Scan & Start se dobara chala sakte ho.",
                            [[B("🔍 Scan & Start", "go:scan")], [B("🏠 Menu", "m:main")]])

        elif d == "rs:all":
            await safe_edit(ev, f"Saare {len(DONE)} done links reset kar du?",
                            [[B("✅ Haan, sab reset", "rs:all:ok")], [B("❌ Cancel", "rs:menu")]])

        elif d == "rs:all:ok":
            n = len(DONE)
            DONE.clear()
            FAILED.clear()
            save_state()
            await safe_edit(ev, f"✅ {n} links reset ho gaye. Ab 🔍 Scan & Start se dobara chala sakte ho.",
                            [[B("🔍 Scan & Start", "go:scan")], [B("🏠 Menu", "m:main")]])

        await ev.answer()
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
    return None, "Post forward karo, link bhejo ya message ID number likho."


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
            await ev.respond("❌ Image (ya kam se kam 10 akshar ka caption) wala message bhejo.",
                             buttons=[[B("Cancel", "pr:menu")]])
            return
        promos = CFG.get("promos") or []
        promos.append({"hash": f"{h:016x}" if h is not None else None, "caption": cap})
        CFG["promos"] = promos[-20:]
        save_cfg()
        AWAIT["mode"] = None
        kind = "image + caption" if h is not None and cap else ("image" if h is not None else "caption")
        text, rows = promo_view()
        await ev.respond(f"✅ Promo save hua ({kind}).\n\n" + text, buttons=rows)
        return

    if mode in ("from", "to"):
        pid, err = await parse_post_ref(ev.message)
        if err:
            await ev.respond("❌ " + err, buttons=[[B("Cancel", "rg:menu")]])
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
