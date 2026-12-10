# One image for both cloud parts:
#   service  (default CMD): Telegram webhook that receives button taps
#   job      (command override): python fetch_jobs.py --notify
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    TIMEZONE=Asia/Kolkata \
    TZ=Asia/Kolkata

RUN apt-get update && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-backup.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-backup.txt gunicorn

COPY fetch_jobs.py jobstore.py telegram_bot.py ./

# Cloud Run sets $PORT. Stateless: no CSV or .env is baked in; secrets come from the platform.
CMD exec gunicorn --bind :${PORT:-8080} --workers 1 --threads 4 --timeout 60 telegram_bot:application
