FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 TERM=xterm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bot.py .
# config.json, state.json and the Telegram sessions live in /data (mounted volume)
WORKDIR /data
CMD ["python", "/app/bot.py"]
