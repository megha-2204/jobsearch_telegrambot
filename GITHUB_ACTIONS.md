# Twice-daily alerts with GitHub Actions (no Google Cloud, no card)

> Written but **not run** by the author. Check each step yourself; section 4 says how.

Runs `python fetch_jobs.py --notify` at 08:00 and 16:00 IST on GitHub's computers, so your Mac can be off.
Button taps use **polling**: a tap is saved at the *start of the next run* (up to about 8 hours later), not instantly.
(Instant saving needs the Cloud Run webhook in `DEPLOY.md`.)

## 1. Put the project in a PRIVATE GitHub repository
1. On github.com click **New repository**, name it `jobsearch`, choose **Private**, do not add any files.
2. In Terminal, inside your project folder (git ignores `.env` and your CSVs, so secrets and data stay on your Mac):
   ```bash
   cd ~/Documents/jobsearch/jobsearch
   git init -b main
   git add .
   git status        # check: .env must NOT be listed
   git commit -m "Job search tool"
   git remote add origin https://github.com/YOUR-USERNAME/jobsearch.git
   git push -u origin main
   ```
   If `git status` lists `.env` or any `.csv`, stop and tell me.

## 2. Add the secrets
Repository → **Settings → Secrets and variables → Actions → New repository secret**. Add these names exactly:

| Secret | Value |
|---|---|
| `DATABASE_URL` | your Neon connection string |
| `TELEGRAM_BOT_TOKEN` | bot token |
| `TELEGRAM_CHAT_ID` | your chat id |
| `APIFY_TOKEN` | Apify token |
| `ADZUNA_APP_ID`, `ADZUNA_APP_KEY` | optional (leave out to skip) |
| `RAPIDAPI_KEY` | optional, only for the JSearch backup |

Do not set a Telegram webhook when using polling (`python telegram_bot.py delete-webhook` removes one).

## 3. Test it once
**Actions** tab → **Job alerts** → **Run workflow**. Open the run to see the log. You should get Telegram messages with buttons, or "No new jobs since the last run."

## 4. Checks
1. The manual run succeeds and Telegram receives messages.
2. Run it again: no repeats.
3. Tap **Applied**; run the workflow again; then on your Mac `python fetch_jobs.py --sync-csv` and see `Applied` in the CSV.
4. After 08:00 IST next day, the **Actions** tab shows a run started by "schedule" (it may start a few minutes late).

## 5. Things to know
* GitHub switches off scheduled workflows in a repository with no activity for 60 days (it emails you). Re-enable under the Actions tab, or push any small change.
* Free private-repo minutes (2,000/month at the time of writing) are plenty for two short runs a day; check current limits.
* A failed run shows a red cross and emails you; you also get a Telegram alert for incomplete searches.

## 6. The CSV files in GitHub (the `data` branch)
After every run, the workflow writes `jobs_raw.csv`, `applied_jobs.csv` and `archived_jobs.csv` from the
database and commits them to a branch called **`data`** (your `main` branch is never touched).
Open them on github.com: switch the branch selector from `main` to `data`.
* Keep the repository **private**: the CSVs contain your job list and statuses.
* This copy is read-only. To edit statuses by hand, use your Mac (`python fetch_jobs.py --sync-csv`) or Telegram.
* The export does not change the sync bookkeeping, so your Mac's `--sync-csv` keeps working as before.

## 7. Mark a job "Opened" when you open its link (Vercel, free)
Without this, links in Telegram open the job page directly and nothing is recorded.
1. Make a long random secret (Terminal): `python3 -c "import secrets; print(secrets.token_hex(24))"`
2. On vercel.com sign in with GitHub → **Add New → Project** → import `jobsearch`.
   * **Root Directory**: `clicktracker`   (Framework preset: Other)
   * **Environment Variables**: `DATABASE_URL` = your Neon connection string, `CLICK_TRACK_SECRET` = the secret
   * Deploy. Note the address, e.g. `https://jobsearch-clicktracker.vercel.app`
3. In GitHub → Settings → Secrets → Actions, add
   * `CLICK_TRACK_URL` = `https://YOUR-ADDRESS.vercel.app/api/open`
   * `CLICK_TRACK_SECRET` = the same secret
4. Run the workflow. New Telegram messages now link through the tracker: opening one marks the job
   **Opened** (only if it was still Not Reviewed) and forwards you to the job page. Tap **Applied** when you apply.
Messages sent before step 3 keep their direct links. Remove the two secrets to switch tracking off.

## 8. Instant button taps and /report (Vercel, free)
Without this, taps and `/report` wait for the next run. This is a second Vercel project, next to the click tracker.
1. vercel.com → **Add New → Project** → import this repository again, with a new name such as `jobsearch-bot`.
   * **Root Directory**: leave as the repository root   (Framework preset: Other)
   * **Environment Variables**: `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` (same values as in GitHub),
     and `TELEGRAM_WEBHOOK_SECRET` = a new random secret (`python3 -c "import secrets; print(secrets.token_hex(24))"`)
   * Deploy.
2. On your Mac put `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` and the same `TELEGRAM_WEBHOOK_SECRET` in `.env`, then run
   `python telegram_bot.py set-webhook https://YOUR-ADDRESS.vercel.app/api/telegram`
3. Send `/report` to the bot. It should answer within seconds. If not, run `python telegram_bot.py info`.

The scheduled run then logs "Could not poll Telegram updates: 409"; that is expected, because the taps are already saved.
To go back to polling: `python telegram_bot.py delete-webhook`.

## 9. Start the runs on time (cron-job.org, free)
GitHub's own schedule can be hours late. An outside scheduler presses "Run workflow" for you at the exact time.
1. GitHub → your profile picture → **Settings → Developer settings → Personal access tokens → Fine-grained tokens →
   Generate new token**. Repository access: **only this repository**. Permissions: **Actions = Read and write**, nothing
   else. Note the expiry date: the runs stop when the token expires, so set a reminder to renew it.
2. On cron-job.org create an account, then **Create cronjob**:
   * URL: `https://api.github.com/repos/megha-2204/jobsearch_telegrambot/actions/workflows/job-alerts.yml/dispatches`
   * Schedule: every day at 08:00 and 16:00, time zone **Asia/Kolkata**
   * Advanced: request method **POST**, request body `{"ref":"main"}`, and these headers:
     `Authorization` = `Bearer YOUR-TOKEN`, `Accept` = `application/vnd.github+json`, `Content-Type` = `application/json`
   * Turn on the notification for failed executions.
3. Press **Test run**. Success is status **2xx**, and a new run appears in the **Actions** tab. (401 = wrong token,
   404 = wrong address or the token lacks access.)
4. Only after that works: repository → **Settings → Secrets and variables → Actions → Variables → New repository
   variable** `EXTERNAL_SCHEDULER` = `true`. GitHub's late runs are then skipped, so you do not pay for each search twice.

Jobs arrive when the search finishes, up to about 20 minutes after the start. For jobs *by* 8:00, schedule 07:40 and 15:40.
To go back: delete the variable and the cron job.
