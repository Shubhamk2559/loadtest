#!/usr/bin/env python3
"""
Channel Backup Bot v3  (button UI)

Two Telethon clients in one process:
  * USER account (QR login)    -> opens file-store-bot links, downloads, uploads (no compression)
  * Your BOT (from @BotFather) -> the button menu you use to control everything

Per link (strictly ONE link at a time):
  1. open link in the file bot, collect all files (sorted in the order the bot sent them)
  2. drop promo files (image+caption you saved in "Promo skip")
  3. destination: forward the ORIGINAL source post (with caption) first, then the files in order
  4. delete everything from the file-bot chat

Install:  pip install -r requirements.txt
Run:      python bot.py        (then open your bot in Telegram, press /start)
"""
import asyncio
import difflib
import getpass
import io
import json
import logging
import os
import re
import shutil
import sys
import time

from telethon import Button, TelegramClient, events, utils
from telethon.errors import MessageNotModifiedError, SessionPasswordNeededError

SESSION = "backup_session"
BOT_SESSION = "bot_session"
CONFIG_FILE = "config.json"
STATE_FILE = "state.json"
DL_DIR = "/tmp/tgbackup"

LOOKAHEAD = 2             # files on disk at once (one uploading + next one downloading)
FIRST_REPLY_TIMEOUT = 60  # seconds to wait for the file bot's first file
IDLE_TIMEOUT = 25         # stop collecting after this many idle seconds
HARD_TIMEOUT = 1800
DELAY_BETWEEN_LINKS = 3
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


CFG = load_json(CONFIG_FILE, {})
_st = load_json(STATE_FILE, {})
if isinstance(_st, list):
    _st = {"done": _st, "failed": []}
DONE = set(_st.get("done", []))
FAILED = set(_st.get("failed", []))


def save_state():
    save_json(STATE_FILE, {"done": sorted(DONE), "failed": sorted(FAILED)})


def save_cfg():
    save_json(CONFIG_FILE, CFG)


def ask(key, prompt, cast=str):
    if not CFG.get(key):
        val = os.environ.get(key.upper())  # API_ID / API_HASH / BOT_TOKEN env also works
        if val is None:
            val = input(prompt)
        CFG[key] = cast(val.strip())
        save_cfg()


ask("api_id", "API ID (my.telegram.org): ", int)
ask("api_hash", "API HASH: ")
ask("bot_token", "Bot token (from @BotFather): ")

client = TelegramClient(SESSION, CFG["api_id"], CFG["api_hash"],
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
CH_CACHE = []   # [(peer_id, title)]
CURRENT = {}    # msg.id -> progress text
NOW = {"text": ""}

STATS = {"links_total": 0, "links_done": 0, "links_failed": 0, "files_total": 0, "files_done": 0}


def reset_stats():
    for k in STATS:
        STATS[k] = 0


def is_idle():
    return STATS["links_done"] + STATS["links_failed"] >= STATS["links_total"] and not CURRENT


# ======================= QR login (user account) =======================
def show_qr(url):
    os.system("clear")
    print("Telegram > Settings > Devices > Link Desktop Device -> scan this QR (refreshes automatically)\n")
    try:
        import qrcode
        q = qrcode.QRCode(border=1)
        q.add_data(url)
        q.make()
        q.print_ascii(invert=True)
    except ImportError:
        print("pip install qrcode  -- link for now:\n", url)


async def login():
    await client.connect()
    if await client.is_user_authorized():
        return
    if "--code" in sys.argv:
        await client.start()
        return
    while True:
        qr = await client.qr_login()
        show_qr(qr.url)
        try:
            await qr.wait(timeout=25)
            break
        except asyncio.TimeoutError:
            continue
        except SessionPasswordNeededError:
            pw = await asyncio.to_thread(getpass.getpass, "2-step verification password: ")
            await client.sign_in(password=pw)
            break
    os.system("clear")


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


async def filter_promo(files):
    promos = CFG.get("promos") or []
    kept, found = [], False
    for m in files:
        if promos and await is_promo(m, promos):
            log.info("promo skipped (msg %s)", m.id)
            found = True
            continue
        kept.append(m)
    if CFG.get("skip_last") and not found and kept:
        log.info("skip_last: dropping last file")
        kept = kept[:-1]
    return kept


# ======================= talk to the file bot =======================
async def fetch_from_bot(bot_name, payload):
    """Returns (files sorted in bot's order, ids of every message in that chat for later deletion)."""
    got, junk = [], []
    state = {"last": time.monotonic()}

    async def on_reply(ev):
        state["last"] = time.monotonic()
        junk.append(ev.message.id)
        if has_file(ev.message):
            got.append(ev.message)

    builder = events.NewMessage(from_users=bot_name, incoming=True)
    client.add_event_handler(on_reply, builder)
    try:
        t0 = state["last"] = time.monotonic()
        sent = await client.send_message(bot_name, f"/start {payload}")
        junk.append(sent.id)
        while True:
            await asyncio.sleep(1)
            now = time.monotonic()
            idle = now - state["last"]
            if now - t0 > HARD_TIMEOUT:
                break
            if not got and idle > FIRST_REPLY_TIMEOUT:
                break
            if got and idle > IDLE_TIMEOUT:
                break
    finally:
        client.remove_event_handler(on_reply, builder)
    got.sort(key=lambda m: m.id)  # same sequence as the bot sent them
    return got, junk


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
                caption=m.text or "",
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


async def run_link(post, b, p, ctx):
    """Process ONE link completely. Returns True on success."""
    key = f"{b.lower()}:{p}"
    NOW["text"] = f"🔗 {b} (post #{post.id}) - file bot se files le raha hoon"
    log.info("opening %s start=%s", b, p)
    files, junk = await fetch_from_bot(b, p)
    if not files:
        log.warning("no files for %s", key)
        spawn_delete(b, junk)
        return False
    files = await filter_promo(files)
    if not files:
        log.warning("only promo files for %s", key)
        spawn_delete(b, junk)
        return False

    STATS["files_total"] += len(files)
    NOW["text"] = f"🔗 {b} (post #{post.id}) - {len(files)} files"
    sem = asyncio.Semaphore(LOOKAHEAD)
    uploaded = []   # destination message ids of this link (files only)
    new_header = False

    async def dl(m):
        await sem.acquire()
        try:
            return await download_one(m)
        except BaseException:
            sem.release()
            raise

    tasks = [asyncio.create_task(dl(m)) for m in files]
    ok = False
    try:
        if not ctx["header"]:
            ctx["header"] = await send_header(post)
            new_header = True
        for m, t in zip(files, tasks):  # strictly in order
            info = await t
            try:
                sent = await upload_one(m, info)
                uploaded.append(sent.id)
                STATS["files_done"] += 1
            finally:
                CURRENT.pop(m.id, None)
                shutil.rmtree(work_dir(m), ignore_errors=True)
                sem.release()
        ok = True
    except asyncio.CancelledError:
        spawn_delete(CFG["dest"], uploaded + (ctx["header"] if new_header else []))
        if new_header:
            ctx["header"] = None
        raise
    except Exception:
        log.exception("link failed: %s", key)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            pass
        for m in files:
            CURRENT.pop(m.id, None)
            shutil.rmtree(work_dir(m), ignore_errors=True)

    if ok:
        spawn_delete(b, junk)  # clean the file-bot chat
        return True

    # failed -> keep destination clean (remove partial files, and the header if nothing else uses it)
    spawn_delete(CFG["dest"], uploaded + (ctx["header"] if new_header else []))
    if new_header:
        ctx["header"] = None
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
        f"🔴 Auto new posts: {'ON' if CFG.get('auto') else 'OFF'}"
    )


def menu_buttons():
    return [
        [B("📥 Source channel", "ch:src:0"), B("📤 Destination", "ch:dst:0")],
        [B("🎯 Select range", "rg:menu"), B("🚫 Promo skip", "pr:menu")],
        [B("🔍 Scan & Start", "go:scan")],
        [B("📊 Status", "q:status"), B("🔁 Retry failed", "q:retry")],
        [B(f"🔴 Auto new posts: {'ON' if CFG.get('auto') else 'OFF'}", "q:auto")],
        [B("♻️ Reset done list", "q:reset")],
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
        "⏭ 'Skip last file' ON ho to har link ki aakhri file skip hogi "
        "(sirf tab jab koi saved promo match na ho)."
    )
    rows = [
        [B("➕ Add promo", "pr:add"), B("🗑 Clear all", "pr:clear")],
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
        lines += list(CURRENT.values())[:6]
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

        elif d == "q:reset":
            DONE.clear()
            FAILED.clear()
            save_state()
            await ev.answer("Done list clear ho gayi", alert=True)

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
    if not owner_only(ev):
        await ev.respond("🔒 Ye private bot hai.")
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
    await login()
    me = await client.get_me()
    OWNER["id"] = me.id
    log.info("user logged in as %s", me.first_name)
    await client.get_dialogs(limit=500)

    await bot.start(bot_token=CFG["bot_token"])
    bme = await bot.get_me()

    if not CFG.get("paused"):
        running.set()
    start_worker()

    log.info("READY -> open @%s in Telegram and press /start", bme.username)
    await asyncio.gather(client.run_until_disconnected(), bot.run_until_disconnected())


if __name__ == "__main__":
    asyncio.run(main())
