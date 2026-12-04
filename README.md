# Link Backup Bot

Telegram button-bot: source channel ki posts me jo file-store-bot links hain, unki saari files
download karke (bina compression) private destination channel me upload karta hai.
Range select (first post -> last post), pause/stop, retry failed, live status - sab buttons se.

> Repo **private** rakho. `data/` folder me aapke Telegram account ka session hota hai - kabhi commit mat karo.

## VPS par deploy (Docker)

```bash
git clone <your-repo-url> link-backup-bot && cd link-backup-bot

# 1) Pehli baar: interactive login (API ID/HASH, bot token, QR scan)
docker compose run --rm bot
#    -> QR scan karo (Telegram > Settings > Devices > Link Desktop Device)
#    -> "READY -> open @yourbot" dikhe to Ctrl+C

# 2) Background me chalao
docker compose up -d --build
docker compose logs -f bot
```

Phir Telegram me apna bot kholo aur `/start` dabao.

- API ID / HASH: https://my.telegram.org -> API development tools
- Bot token: @BotFather -> /newbot
- API_ID, API_HASH, BOT_TOKEN environment variables bhi chalte hain (compose `environment:` me daal sakte ho).
- QR doosre device se scan karna. Phone-number login chahiye to: `docker compose run --rm bot python /app/bot.py --code`

## Update
```bash
git pull && docker compose up -d --build
```
Login/session `data/` me rehta hai, dobara login nahi karna padta.

## Bina Docker
```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python bot.py
```

## Kaise kaam karta hai (har link ke liye, ek-ek karke)
1. File bot me link open -> files aate hi parallel download + upload (sequence zaroori nahi, bina compression)
2. Promo files skip (Promo skip menu me image + caption save karo)
3. Destination me pehle source ki **original post forward** (caption ke saath), uske niche files (bina caption)
4. File bot ki chat se saare messages delete

## Bot me
- Promo skip: promo message (image + caption) forward karo, ya 'Skip last file' ON karo
- Source / Destination channel chuno
- Range: Set FROM post / Set TO post (forward, link ya message ID)
- Scan & Start -> Status (live), Pause, Resume, Stop
- Retry failed, Auto new posts ON/OFF
- Parallel files (speed), Reset downloaded (current range ya sab)

## Flood wait - kya fix hua
- **Batch forward**: files ek-ek karke nahi, 20-20 ki ek request me forward hoti hain (requests bahut kam).
- **Pacing**: send / forward / delete ke beech gap, links ke beech bhi gap (random jitter ke saath).
- **Flood aaye to**: bot naye actions rok deta hai, wait poora karke wahin se aage chalta hai - link fail nahi hota.
  Status me `Flood wait` ka live countdown dikhta hai.
- **Auto slow-down**: flood ke baad speed apne aap kam hoti hai, phir dheere-dheere wapas badhti hai.
- **🛡 Pace** button: Normal / Slow / Slowest - zyada flood aaye to Slow ya Slowest rakho.
- Flood ke time download/upload ko "idle" ya "timeout" nahi gina jata; flood par forward se download+upload fallback nahi hota.
- Channel list 60s cache hoti hai, username ek baar resolve hota hai, scan flood par wahin se resume hota hai.

Tuning (bot.py ke upar): `FWD_BATCH`, `FWD_GAP`, `ACTION_GAP`, `DELAY_BETWEEN_LINKS`. Font style band karna ho: `FANCY = False`.

## Auto promo skip
File bot ka promo har baar alag ho sakta hai, par hamesha 1 image + bada caption hota hai.
Promo skip menu me **🖼 Auto: ON** ho to aisi file (image + caption `📏 Min` akshar ya zyada) apne aap skip hoti hai.
Min badalne ke liye 📏 button dabao (60 / 100 / 150 / 250 / 400). Normal files ke caption se bada rakho.

## Keep caption (🏷)
Asli files par hamesha ek hi caption hota hai (default: `premium on @desimembershiprobot`).
Promo skip menu me **🏷 Caption: ON** ho to: wahi caption ya bina caption = asli file, **koi bhi aur caption = promo, skip**.
Caption badalna ho to **✏️ Set caption** dabake naya bhejo.
