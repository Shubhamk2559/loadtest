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

## Bot me
- Source / Destination channel chuno
- Range: Set FROM post / Set TO post (forward, link ya message ID)
- Scan & Start -> Status (live), Pause, Resume, Stop
- Retry failed, Auto new posts ON/OFF, Reset done list
