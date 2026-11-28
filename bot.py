#!/usr/bin/env python3
"""
Channel Backup Bot v2  (button UI)

Two Telethon clients in one process:
  * USER account (QR login)  -> opens file-store-bot links, downloads, uploads (no compression)
  * Your BOT (from @BotFather) -> the button menu you use to control everything

Install:  pip install telethon cryptg qrcode
Run:      python link_backup_bot_v2.py
Then open your bot in Telegram and press /start.
(Reuses backup_session + config.json from v1 if they are in the same folder.)
"""
import asyncio
import getpass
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

TRANSFER_WORKERS = 3
FIRST_REPLY_TIMEOUT = 60
IDLE_TIMEOUT = 25
HARD_TIMEOUT = 1800
DELAY_BETWEEN_LINKS = 3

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
if isinstance(_st, list):  # v1 format
    _st = {"done": _st, "failed": []}
DONE = set(_st.get("done", []))
FAILED = set(_st.get("failed", []))


def save_state():
    save_json(STATE_FILE, {"done": sorted(DONE), "failed": sorted(FAILED)})


def ask(key, prompt, cast=str):
    if not CFG.get(key):
        val = os.environ.get(key.upper())  # API_ID / API_HASH / BOT_TOKEN env also works
        if val is None:
            val = input(prompt)
        CFG[key] = cast(val.strip())
        save_json(CONFIG_FILE, CFG)


ask("api_id", "API ID (my.telegram.org): ", int)
ask("api_hash", "API HASH: ")
ask("bot_token", "Bot token (from @BotFather): ")

client = TelegramClient(SESSION, CFG["api_id"], CFG["api_hash"],
                        flood_sleep_threshold=3600, connection_retries=-1, retry_delay=2)
bot = TelegramClient(BOT_SESSION, CFG["api_id"], CFG["api_hash"],
                     flood_sleep_threshold=3600, connection_retries=-1, retry_delay=2)

OWNER = {"id": None}
link_q: asyncio.Queue = asyncio.Queue()
xfer_q: asyncio.Queue = asyncio.Queue()
running = asyncio.Event()
LINK_TASK = None
XFER_TASKS = []
LIVE = {"task": None}
AWAIT = {"mode": None}
SCAN = {"posts": []}
CH_CACHE = []   # [(peer_id, title)]
INFLIGHT = set()
CURRENT = {}    # msg.id -> text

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


async def enqueue_post(post):
    links = pending_links(post)
    if not links:
        return 0
    STATS["links_total"] += len(links)
    await link_q.put((post.id, links))
    return len(links)


# ======================= fetch from file bot =======================
async def fetch_from_bot(bot_name, payload):
    got = []
    state = {"last": time.monotonic()}

    async def on_reply(ev):
        state["last"] = time.monotonic()
        if has_file(ev.message):
            got.append(ev.message)

    builder = events.NewMessage(from_users=bot_name, incoming=True)
    client.add_event_handler(on_reply, builder)
    try:
        t0 = state["last"] = time.monotonic()
        await client.send_message(bot_name, f"/start {payload}")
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
    return got


def finish_file(job, ok):
    job["left"] -= 1
    if not ok:
        job["bad"] += 1
    else:
        STATS["files_done"] += 1
    if job["left"] == 0:
        INFLIGHT.discard(job["key"])
        if job["bad"] == 0:
            DONE.add(job["key"])
            STATS["links_done"] += 1
        else:
            STATS["links_failed"] += 1
            FAILED.add(job["post_id"])
        save_state()


async def link_worker():
    while True:
        post_id, links = await link_q.get()
        remaining = len(links)
        try:
            await running.wait()
            for b, p in links:
                key = f"{b.lower()}:{p}"
                if key in DONE or key in INFLIGHT:
                    STATS["links_total"] -= 1
                    remaining -= 1
                    continue
                log.info("opening %s start=%s", b, p)
                files = await fetch_from_bot(b, p)
                remaining -= 1
                if not files:
                    log.warning("no files for %s", key)
                    STATS["links_failed"] += 1
                    FAILED.add(post_id)
                    save_state()
                    continue
                job = {"key": key, "left": len(files), "bad": 0, "post_id": post_id}
                INFLIGHT.add(key)
                STATS["files_total"] += len(files)
                for m in files:
                    await xfer_q.put((m, job))
                await asyncio.sleep(DELAY_BETWEEN_LINKS)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("link worker error")
        finally:
            STATS["links_total"] -= remaining


# ======================= download + upload =======================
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


async def transfer(msg):
    dest = CFG.get("dest")
    if not dest:
        raise RuntimeError("destination not set")
    work = os.path.join(DL_DIR, f"{msg.chat_id}_{msg.id}")
    os.makedirs(work, exist_ok=True)
    name = (msg.file.name if msg.file and msg.file.name else f"file_{msg.id}")
    try:
        path = await client.download_media(msg, file=work + "/", progress_callback=make_progress(msg.id, "⬇️", name))
        if not path:
            raise RuntimeError("download returned nothing")
        thumb, attrs = None, None
        if msg.document:
            attrs = msg.document.attributes
            if msg.document.thumbs:
                try:
                    thumb = await client.download_media(msg, file=os.path.join(work, "thumb.jpg"), thumb=-1)
                except Exception:
                    thumb = None
        is_video = bool(msg.video)
        await client.send_file(
            dest, path,
            caption=msg.text or "",
            attributes=attrs,
            thumb=thumb,
            force_document=bool(msg.document) and not is_video and not msg.audio and not msg.voice,
            supports_streaming=is_video,
            part_size_kb=512,
            progress_callback=make_progress(msg.id, "⬆️", name),
        )
        log.info("uploaded %s", name)
    finally:
        CURRENT.pop(msg.id, None)
        shutil.rmtree(work, ignore_errors=True)


async def xfer_worker():
    while True:
        msg, job = await xfer_q.get()
        await running.wait()
        ok = False
        for attempt in range(3):
            try:
                await transfer(msg)
                ok = True
                break
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("transfer failed (attempt %d)", attempt + 1)
                await asyncio.sleep(5)
        finish_file(job, ok)


def start_workers():
    global LINK_TASK, XFER_TASKS
    LINK_TASK = asyncio.create_task(link_worker())
    XFER_TASKS = [asyncio.create_task(xfer_worker()) for _ in range(TRANSFER_WORKERS)]


async def hard_stop():
    global link_q, xfer_q
    tasks = [LINK_TASK] + XFER_TASKS
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    link_q = asyncio.Queue()
    xfer_q = asyncio.Queue()
    reset_stats()
    INFLIGHT.clear()
    CURRENT.clear()
    running.set()
    CFG["paused"] = False
    save_json(CONFIG_FILE, CFG)
    start_workers()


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
        f"🔴 Auto new posts: {'ON' if CFG.get('auto') else 'OFF'}"
    )


def menu_buttons():
    return [
        [B("📥 Source channel", "ch:src:0"), B("📤 Destination", "ch:dst:0")],
        [B("🎯 Select range", "rg:menu")],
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
        f"Queue: {link_q.qsize()} links, {xfer_q.qsize()} files",
    ]
    if CURRENT:
        lines.append("\nAbhi chal raha:")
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
    AWAIT["mode"] = None if not d.startswith("rg:") or d in ("rg:menu",) else AWAIT["mode"]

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
            save_json(CONFIG_FILE, CFG)
            warn = ""
            if CFG.get("source") and CFG.get("source") == CFG.get("dest"):
                warn = "\n\n⚠️ Source aur destination same hain! Alag channel rakho."
            await safe_edit(ev, menu_text() + warn, menu_buttons())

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
            save_json(CONFIG_FILE, CFG)
            text, rows = await range_view()
            await safe_edit(ev, text, rows)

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
                f"Last: {await describe_post(posts[-1].id)}"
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
            save_json(CONFIG_FILE, CFG)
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
            save_json(CONFIG_FILE, CFG)
            text, rows = status_view()
            await safe_edit(ev, text + "\n\n(chal rahi files poori hongi, naya kaam ruka rahega)", rows)

        elif d == "q:resume":
            running.set()
            CFG["paused"] = False
            save_json(CONFIG_FILE, CFG)
            text, rows = status_view()
            await safe_edit(ev, text, rows)
            attach_live(ev.chat_id, ev.message_id)

        elif d == "q:stop":
            await safe_edit(ev, "⏹ Rok raha hoon...")
            await hard_stop()
            await safe_edit(ev, "⏹ Stopped. Queue clear ho gayi, chal rahi files cancel ho gayi.\n\n" + menu_text(),
                            menu_buttons())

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
            save_json(CONFIG_FILE, CFG)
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
    """Return message id from a forwarded channel post, a t.me link, or a plain number."""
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
    if AWAIT["mode"]:
        mode = AWAIT["mode"]
        pid, err = await parse_post_ref(ev.message)
        if err:
            await ev.respond("❌ " + err, buttons=[[B("Cancel", "rg:menu")]])
            return
        CFG[mode] = pid
        f, t = CFG.get("from"), CFG.get("to")
        if f and t and f > t:
            CFG["from"], CFG["to"] = t, f
        save_json(CONFIG_FILE, CFG)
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
    start_workers()

    log.info("READY -> open @%s in Telegram and press /start", bme.username)
    await asyncio.gather(client.run_until_disconnected(), bot.run_until_disconnected())


if __name__ == "__main__":
    asyncio.run(main())
