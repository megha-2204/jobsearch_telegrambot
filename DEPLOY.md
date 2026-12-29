# Cloud setup: Telegram alerts at 8:00 and 16:00 IST, even with your Mac off

> **Status.** The code and the local tests are done (`python -m unittest discover -s tests`). The commands below
> have **not** been run against a real Google Cloud project, Neon database or Telegram bot by the author.
> Do the numbered checks at the end of each step; only treat the setup as working once they pass.

## What runs where

| Part | Where | Why |
|---|---|---|
| Shared database (jobs, statuses, archive, notification state) | **Postgres on Neon** (free tier) or Supabase | Mac and cloud must see the same data; a CSV on your Mac cannot be reached by the cloud |
| Scheduled search + Telegram messages | **Cloud Run Job** `python fetch_jobs.py --notify`, started by **two Cloud Scheduler jobs** (`0 8 * * *` and `0 16 * * *`, time zone `Asia/Kolkata`) | No server running between runs; Cloud Scheduler understands IST natively |
| Button taps | **Cloud Run Service** (webhook, scales to zero) | Taps are saved the moment you press them |
| Manual runs / CSV | Your Mac: `python fetch_jobs.py`, `--sync-csv`, `--archive` | Same code, same database, never contacts Telegram |

Everything uses one Docker image built from this folder. Secrets live in Secret Manager, never in the image.

## 1. Database (Neon)

1. Create a free project at neon.tech, copy the **connection string** (it ends in `?sslmode=require`).
2. Mac: put it in `.env` as `DATABASE_URL=...`, then:
   ```bash
   source venv/bin/activate && pip install -r requirements.txt
   python fetch_jobs.py --sync-csv
   ```
   This imports your existing `jobs_raw.csv`, `applied_jobs.csv`, `archived_jobs.csv` **once** and marks those
   jobs as already known, so the first Telegram run does not send them. **Do this before the first cloud run.**
3. Check: the command prints `Shared database synced: N jobs, N imported from your CSV files`, and your CSV is
   unchanged except for three new right-hand columns (`last_seen_run`, `telegram_notified_at`,
   `telegram_notification_status`) and a `jobs_raw.csv.bak` safety copy.

## 2. Telegram bot

1. In Telegram open **@BotFather** → `/newbot` → copy the token.
2. Send any message to your new bot, then open `https://api.telegram.org/bot<TOKEN>/getUpdates` in a browser and
   copy `"chat":{"id": 123456789`. That number is `TELEGRAM_CHAT_ID`. Only this user can press the buttons.
3. Invent a webhook secret (16+ characters, letters/digits/`_`/`-`), e.g. `openssl rand -hex 16`.

## 3. Google Cloud

```bash
PROJECT=your-project-id
REGION=asia-south1
gcloud config set project $PROJECT
gcloud services enable run.googleapis.com cloudbuild.googleapis.com cloudscheduler.googleapis.com \
    secretmanager.googleapis.com artifactregistry.googleapis.com
```
(A billing account must be attached; at this volume usage normally stays inside the free tiers, but check current pricing.)

Secrets (repeat for each; paste values, never commit them):
```bash
for NAME in DATABASE_URL TELEGRAM_BOT_TOKEN TELEGRAM_CHAT_ID TELEGRAM_WEBHOOK_SECRET APIFY_TOKEN; do
  read -rs -p "$NAME: " V; echo
  printf %s "$V" | gcloud secrets create $NAME --data-file=-
done
# optional Adzuna: ADZUNA_APP_ID, ADZUNA_APP_KEY the same way

PROJECT_NUMBER=$(gcloud projects describe $PROJECT --format='value(projectNumber)')
gcloud projects add-iam-policy-binding $PROJECT \
  --member "serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role roles/secretmanager.secretAccessor
```

### 3a. Webhook service
```bash
gcloud run deploy jobsearch-bot --source . --region $REGION --allow-unauthenticated \
  --max-instances 1 --set-env-vars TIMEZONE=Asia/Kolkata \
  --set-secrets DATABASE_URL=DATABASE_URL:latest,TELEGRAM_BOT_TOKEN=TELEGRAM_BOT_TOKEN:latest,TELEGRAM_CHAT_ID=TELEGRAM_CHAT_ID:latest,TELEGRAM_WEBHOOK_SECRET=TELEGRAM_WEBHOOK_SECRET:latest
URL=$(gcloud run services describe jobsearch-bot --region $REGION --format 'value(status.url)')
curl -s $URL/healthz        # expect: ok
```
The service is public, but every request must carry your webhook secret (checked in constant time) and only your
Telegram user id can change anything.

Register it with Telegram (on your Mac; put `TELEGRAM_BOT_TOKEN` and `TELEGRAM_WEBHOOK_SECRET` in `.env` or export them for this one command):
```bash
python telegram_bot.py set-webhook $URL/telegram
python telegram_bot.py info
```

### 3b. Scheduled job (same image)
```bash
IMAGE=$(gcloud run services describe jobsearch-bot --region $REGION \
        --format 'value(spec.template.spec.containers[0].image)')
gcloud run jobs create jobsearch-notify --image "$IMAGE" --region $REGION \
  --command python --args fetch_jobs.py,--notify \
  --max-retries 0 --task-timeout 30m \
  --set-env-vars TIMEZONE=Asia/Kolkata \
  --set-secrets DATABASE_URL=DATABASE_URL:latest,TELEGRAM_BOT_TOKEN=TELEGRAM_BOT_TOKEN:latest,TELEGRAM_CHAT_ID=TELEGRAM_CHAT_ID:latest,APIFY_TOKEN=APIFY_TOKEN:latest
```
Add other settings from `.env.example` (e.g. `JOB_TITLES`, `TELEGRAM_NOTIFY_NO_NEW`) with `--set-env-vars` (comma-separated `KEY=value`), or `--update-env-vars` later. Use `--max-retries 0`: a retry would pay for the search twice, and the next scheduled run already retries anything undelivered.

Try it once by hand **before** scheduling:
```bash
gcloud run jobs execute jobsearch-notify --region $REGION --wait
```

### 3c. The two schedules
```bash
SA=scheduler-invoker
gcloud iam service-accounts create $SA
gcloud run jobs add-iam-policy-binding jobsearch-notify --region $REGION \
  --member "serviceAccount:$SA@$PROJECT.iam.gserviceaccount.com" --role roles/run.invoker

RUN_URI="https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/jobsearch-notify:run"
gcloud scheduler jobs create http jobsearch-8am --location $REGION \
  --schedule "0 8 * * *"  --time-zone "Asia/Kolkata" --uri "$RUN_URI" --http-method POST \
  --oauth-service-account-email $SA@$PROJECT.iam.gserviceaccount.com
gcloud scheduler jobs create http jobsearch-4pm --location $REGION \
  --schedule "0 16 * * *" --time-zone "Asia/Kolkata" --uri "$RUN_URI" --http-method POST \
  --oauth-service-account-email $SA@$PROJECT.iam.gserviceaccount.com
gcloud scheduler jobs run jobsearch-8am --location $REGION     # trigger the schedule path once now
```

## 4. Checks to do yourself (this is what proves it works)

1. `gcloud run jobs execute ... --wait` → Telegram receives one message per new job, each with a clickable link and 5 buttons (or "No new jobs since the last run.").
2. Execute again → **no repeats**.
3. Tap **Applied** → a confirmation message arrives within seconds; then on the Mac `python fetch_jobs.py --sync-csv` → that row in `jobs_raw.csv` says `Applied`.
4. Tap the same button again → "Already Applied", no duplicate.
5. `gcloud scheduler jobs describe jobsearch-8am --location $REGION` shows `schedule: 0 8 * * *` and `timeZone: Asia/Kolkata`; after 08:00 IST check `gcloud run jobs executions list --job jobsearch-notify --region $REGION`.
6. Turn the Mac off for a schedule time and confirm the message still arrives.

## 5. Monitoring

* Logs: Cloud Run → Jobs → `jobsearch-notify` → Executions → Logs (warnings/errors are printed to stderr).
* Exit codes of `--notify`: `0` ok · `1` some searches failed/partial · `2` configuration problem · `3` save or Telegram delivery failure. Non-zero shows the execution as failed.
* You also get a Telegram alert when a run fails or finds nothing because searches were incomplete (`TELEGRAM_NOTIFY_ERRORS=true`).
* Optional: a Cloud Monitoring alert on failed `jobsearch-notify` executions.

## 6. Day-to-day on the Mac

```bash
python fetch_jobs.py               # search, update the one master CSV (no Telegram)
python fetch_jobs.py --sync-csv    # no search: bring Telegram status changes into the CSV
python fetch_jobs.py --archive     # unchanged behaviour; the database follows
```
* You may still edit `application_status` in the CSV. Edits are merged into the database on the next command.
  If you change the same job on the phone and in the CSV, the more recent change wins (a warning is written to `scraper_errors.log`).
* Only `application_status` and columns you add yourself are meant to be edited in the CSV; other columns are refreshed from the database.
* Pause alerts: `TELEGRAM_ENABLED=false` on the job. Work offline on CSVs only: `DATABASE_URL= python fetch_jobs.py`.

## 7. No web service? Polling mode

Set `TELEGRAM_UPDATE_MODE=poll` on the job and skip 3a. Button taps are then saved at the **next** scheduled run (up to ~8 hours later), not immediately. Do not use polling and a webhook together.

## 8. GitHub Actions alternative (no Google Cloud account)

See `GITHUB_ACTIONS.md` (ready-made workflow in `.github/workflows/job-alerts.yml`). Taps are saved at the next run (polling), not instantly.

## 9. Known limits

* If a run crashes after Telegram accepted a message but before the database recorded it, that one job can be sent again after 15 minutes. Everything else is exactly-once.
* A run killed mid-search (timeout) saves nothing from that search; the next run finds the same jobs again, so nothing is lost.
* Telegram "Archived" removes the job from the master CSV at your next sync (to `archived_jobs.csv`); it does not change its application status. "Interview" and "Offer" buttons appear on a job after you tap Applied.
