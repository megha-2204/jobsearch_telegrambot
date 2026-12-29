# Personal Job Search (Python, no AI)

Fetches Data Engineering jobs from Naukri, LinkedIn (Apify Actors) and optionally Adzuna,
removes duplicates, keeps everything in `jobs_raw.csv`, and prints an organised summary.
You review the jobs and apply manually. Nothing is applied, filled in or sent automatically.

Every run searches **Chennai and Bangalore**. Remote India is searched only with `--location Remote`.

## Setup (Mac Terminal)

Requires **Python 3.11 or newer** (apify-client 3.6.0 needs it). Check with `python3 --version`.
If it is older: `brew install python@3.12` and use `python3.12` below.

```bash
# 1. Go to the folder
cd ~/Documents/jobsearch

# 2. Create and activate the virtual environment
python3 -m venv venv
source venv/bin/activate

# 3. Install dependencies (inside the venv only)
pip install -r requirements.txt

# 4. Add your credentials: open .env and paste your Apify token after APIFY_TOKEN=
open -e .env

# 5. Preview the plan and worst-case cost (no API calls)
python fetch_jobs.py --dry-run

# 6. Test with ONE search combination (about 15 jobs, a few cents)
python fetch_jobs.py --test

# 7. Full search
python fetch_jobs.py

# 8. Show saved jobs later, no API calls
python fetch_jobs.py --show
```

Next time: `cd ~/Documents/jobsearch && source venv/bin/activate`, then run commands.

## Commands

| Command | What it does |
|---|---|
| `python fetch_jobs.py` | Full priority search |
| `--test` | One search combination (first title in Chennai, 5 jobs per portal) |
| `--location Chennai\|Remote\|Bangalore` | Search only that location |
| `--role "Python Data Engineer"` | Search only that title |
| `--show` | Display saved jobs, no API calls |
| `--new-only` | Only jobs first found in the latest run (display only) |
| `--days 7` | Only jobs posted in the last 7 days (3, 7, 15, 30, any number; 0 = all) |
| `--status Interested` | Only jobs with that application status |
| `--experience fresher\|0-2\|2-4\|4-6\|all` | Experience filter |
| `--min-salary 12` | Minimum salary in lakhs per year |
| `--exclude-missing` | With a filter active, also drop jobs where that info is unknown |
| `--sources naukri,linkedin` | Use only some portals |
| `--dry-run` | Show the plan and worst-case cost only |
| `--archive` | Move Applied jobs to `applied_jobs.csv`; move irrelevant Not Reviewed jobs to `archived_jobs.csv` |
| `--archive --older-than 14` | Also move Not Reviewed jobs posted more than 14 days ago |
| `--archive --dry-run` | Preview what would move, change nothing |
| `--search` | Force a fetch when you only gave display options |
| `--limit N`, `--summary-only` | Shorten the printed job list |

**Important behaviour:** `--new-only`, `--days`, `--status`, `--experience`, `--min-salary` used **alone**
only display saved jobs (no API calls, no cost). To fetch with a filter, add `--search`
(e.g. `python fetch_jobs.py --days 7 --search`).

**Combinations:** `--show` cannot be used with `--test`, `--search` or `--dry-run`. `--test` cannot be used with
`--dry-run`. `--test` is a single search, in one location. With `--show`,
`--location` and `--role` become display filters. `--status` never changes what is fetched.

## How it works

- Per title and location, each portal is queried once (max 25 jobs). Titles come from `JOB_TITLES` in `.env`
  (semicolon-separated, max 8) or the built-in list of eight.
- Jobs whose **title** does not look like data engineering (keyword list at the top of the script) are dropped.
- Duplicates are found by listing ID/URL first (tracking parameters, slugs and `www` ignored), then by
  normalised title + company + city. Two different listing IDs from the same portal are never merged.
  When one job appears on several portals, sources are combined and the longest description is kept.
- Chennai and Bangalore are searched on every run (Adzuna: Chennai only).
- Failed, partial and skipped searches are reported as **incomplete**, never as "zero jobs".
  Details go to `scraper_errors.log`.

## Daily workflow (keeping the list clean)

1. Apply to jobs, then set `application_status` to **Applied** in `jobs_raw.csv` (close the file in Excel/Numbers).
2. Run `python fetch_jobs.py --archive`. Applied jobs go to `applied_jobs.csv`; unreviewed jobs whose title
   is not relevant go to `archived_jobs.csv`. Add `--older-than 14` to also clear stale unreviewed jobs.
3. Run `python fetch_jobs.py` for the day's new search.

Interested, Saved, Interview, Offer and Rejected jobs are never moved. Nothing is deleted: moved rows keep all their
columns plus `archived_date` and `archive_reason`, and a safety copy `jobs_raw.csv.bak` is made each time.
Moved jobs are remembered, so later searches do not add them back as new. Update an applied job's status
(for example to Interview) directly in `applied_jobs.csv`.

## Excel job tracker (needs `DATABASE_URL`)

Tap any button on a job (Interested, Saved, Applied, Rejected, Archived) and it is recorded in `job_tracker.xlsx`.
Jobs are grouped under a date and time heading for each run, newest first, with status, company, role, link and
description. After **Applied**, the job also gets **Interview** and **Offer** buttons.
- Telegram: send `/report` to the bot. Each scheduled run also sends the file first if anything changed.
- Mac: `python fetch_jobs.py --sync-csv` writes it to the project folder.

**Pausing:** send `/pause` to stop the scheduled searches until you send `/resume`, or `/pause 1` to stop
for today only. While paused, a scheduled run saves your button taps and stops before searching, so it uses no Apify
credit. Searches you start on your Mac are not affected.

It is a report: change statuses with the buttons (or in `jobs_raw.csv`), not in this file.
Taps and commands are answered at the next run unless you set up the instant service (`GITHUB_ACTIONS.md`, section 8).

## Telegram alerts and shared storage (optional)

Without `DATABASE_URL` everything above works exactly as before (CSV files only). With it, a shared Postgres
database becomes the source of truth so a cloud job, Telegram button taps and your Mac all see the same data.
Full setup (database, bot, Google Cloud, the two daily schedules): **`DEPLOY.md`**. Settings: **`.env.example`**.

| Command | What it does |
|---|---|
| `python fetch_jobs.py` | Unchanged. With `DATABASE_URL`: syncs first, searches, updates the master CSV. **Never sends Telegram messages, needs no Telegram settings.** |
| `python fetch_jobs.py --sync-csv` | No search. Brings Telegram status changes (and cloud-found jobs) into the master CSV, and your CSV edits into the database. |
| `python fetch_jobs.py --notify` | The scheduled cloud run (8:00 and 16:00 IST): search, save to the database, send each eligible new job to Telegram. Writes no CSV files. |
| `python telegram_bot.py set-webhook URL` | One-time: point Telegram at the button-tap service. |

**Which jobs are sent:** open jobs (not archived) with status *Not Reviewed* that have never been delivered. A job is
marked delivered only after Telegram confirms it; failures stay pending and are retried at the next run (up to
`TELEGRAM_MAX_ATTEMPTS`). Jobs already in your CSVs when you first connect the database are *not* sent, and neither
are jobs a manual run finds (you saw those), unless you set `TELEGRAM_NOTIFY_MANUAL_FINDS=true`.

**Buttons** under each message: Interested, Saved, Applied, Rejected, Archived. Only your Telegram user can use them.
Statuses keep their existing meaning; *Archived* does what `--archive` does (the job leaves `jobs_raw.csv` for
`archived_jobs.csv` at your next sync) and leaves the status untouched. Nothing is ever applied or archived
automatically, and opening a link changes nothing.

New CSV columns (appended on the right): `last_seen_run`, `telegram_notified_at`, `telegram_notification_status`.

Tests: `python -m unittest discover -s tests -v` (Telegram and the database are faked; nothing touches your real files).

## Backup sources

If **both** Naukri and LinkedIn (Apify) fail or cannot start for a search, the app tries **JobSpy** (no key; install with
`pip install -r requirements-backup.txt`) and, if that also fails, **JSearch** (needs `RAPIDAPI_KEY`; capped by
`JSEARCH_MAX_REQUESTS_PER_RUN`). They never run when Apify worked, even if it found nothing. Adzuna is unchanged.
Switch off with `BACKUP_SOURCES=` (empty). Results are de-duplicated with the other sources by URL.

## Files

- `jobs_raw.csv` master database. Edit `application_status` in Excel/Numbers: Not Reviewed, Interested, Saved,
  Applied, Interview, Rejected. The script never resets it, never deletes rows, and keeps columns you add.
  Close the file in Excel before running the script. Do not change `job_id`, `dedupe_keys` columns.
- `applied_jobs.csv` jobs you applied to (created by `--archive`).
- `archived_jobs.csv` irrelevant or old unreviewed jobs (created by `--archive`).
- `search_history.csv` one row per run (counts, failures, cost).
- `scraper_errors.log` failures and warnings.
- `.env` credentials and settings (private, git-ignored); `.env.example` lists every setting.
- `jobstore.py`, `telegram_bot.py` shared database and Telegram code; `Dockerfile`, `DEPLOY.md` cloud setup.

## Cost

Naukri and LinkedIn run on Apify and cost a fraction of a cent per job on the free plan (about $0.0001 and
$0.00035 per job; rates checked 2026-12-06). A full run is roughly $0.30 in the worst case. The run prints its
worst-case estimate before starting and the actual spend after. Each run is capped by `MAX_CHARGE_PER_RUN_USD`.
To cut cost: lower `MAX_JOBS_PER_SEARCH` or use fewer titles.

## Adzuna (optional)

Put `ADZUNA_APP_ID` and `ADZUNA_APP_KEY` in `.env`. Used for Chennai only. Without keys it is skipped
(reported as "Skipped (API keys missing)" and not counted as a failure).
