#!/usr/bin/env python3
"""Personal job search tool (no AI, no auto-apply).

Fetches Data Engineering job listings from Naukri, LinkedIn (via Apify
Actors) and optionally Adzuna, de-duplicates them, keeps a master CSV
(jobs_raw.csv) and prints an organised summary. You review and apply manually.

Locations searched on every run: Chennai and Bangalore (Remote India only with --location Remote).

Run `python fetch_jobs.py --help` for options.
Requires Python 3.11+ (apify-client 3.6.0 requirement).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import shutil
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BASE_DIR = Path(__file__).resolve().parent
MASTER_CSV = BASE_DIR / "jobs_raw.csv"
HISTORY_CSV = BASE_DIR / "search_history.csv"
ERROR_LOG = BASE_DIR / "scraper_errors.log"
ENV_FILE = BASE_DIR / ".env"
APPLIED_CSV = BASE_DIR / "applied_jobs.csv"     # jobs moved here by --archive (status Applied)
ARCHIVE_CSV = BASE_DIR / "archived_jobs.csv"    # irrelevant / old unreviewed jobs moved here by --archive
ARCHIVE_EXTRA = ["archived_date", "archive_reason"]

# ----------------------------------------------------------------------------
# CONFIGURATION (edit here, or override via .env where noted)
# ----------------------------------------------------------------------------
DEFAULT_TITLES = [
    "Data Engineer",
    "Python Data Engineer",
    "ETL Developer",
    "Snowflake Data Engineer",
]
MAX_TITLES = 8
DEFAULT_DAYS_BACK = 7          # only jobs posted in the last 7 days (override with DEFAULT_DAYS; 0 = any date)
DEFAULT_EXPERIENCE = "2-4"     # only send jobs asking for 2-4 years (override with DEFAULT_EXPERIENCE; "all" = any)
HARD_MAX_PER_SEARCH = 25      # never request more than this per search combination
TEST_MAX_PER_SEARCH = 5       # --test requests only this many per portal
MAX_ATTEMPTS = 3              # 1 try + 2 retries for temporary failures
BREAKER_THRESHOLD = 3         # consecutive failures before a portal is switched off for the run

STATUS_VALUES = ["Not Reviewed", "Opened", "Interested", "Saved", "Applied", "Interview", "Offer", "Rejected"]
EXPERIENCE_CHOICES = ["all", "fresher", "0-2", "2-4", "4-6"]

# Location definitions. Each portal gets its own parameter (the Actors differ).
# None for a portal means "do not send a location; use the remote filter instead".
LOCATIONS = {
    "Chennai": {
        "label": "Chennai", "priority": "Primary", "remote": False,
        "naukri": "Chennai", "linkedin": "Chennai, Tamil Nadu",
        "adzuna": "Chennai",
    },
    "Remote": {
        "label": "Remote India", "priority": "Primary", "remote": True,
        "naukri": None, "linkedin": "India",
        "adzuna": None,   # Adzuna is used for Chennai only (for now)
    },
    "Bangalore": {
        "label": "Bangalore", "priority": "Primary", "remote": False,
        "naukri": "Bengaluru",
        "linkedin": "Bengaluru, Karnataka", "adzuna": None,
    },
}
SEARCH_LOCATIONS = ["Chennai", "Bangalore"]     # searched on every full run; others only with --location
LOCATION_ORDER = {"Chennai": 0, "Remote India": 1, "Bangalore": 2}
LOC_ALIASES = {
    "chennai": "Chennai", "remote": "Remote", "remote india": "Remote", "remote-india": "Remote",
    "bangalore": "Bangalore", "bengaluru": "Bangalore", "blr": "Bangalore",
}

SOURCE_ORDER = ["linkedin", "naukri", "adzuna"]
SOURCE_LABEL = {"naukri": "Naukri", "linkedin": "LinkedIn", "adzuna": "Adzuna",
                "jobspy": "JobSpy", "jsearch": "JSearch"}
BACKUP_ORDER = ["jobspy", "jsearch"]       # used only when the Apify portals fail (see run_backups)
APIFY_SOURCES = ("naukri", "linkedin")
ACTOR_IDS = {
    "naukri": "kaix/naukri-jobs-scraper",
    "linkedin": "agenttoolworks/linkedin-indeed-jobs-scraper",
}
# Worst-case Apify price per returned job (FREE plan rates, checked 2026-12-06). Only used for the estimate.
EST_COST_PER_JOB = {"naukri": 0.0001, "linkedin": 0.00035, "adzuna": 0.0, "jobspy": 0.0, "jsearch": 0.0}

# Keyword relevance (regex fragments matched against the job TITLE, case-insensitive).
RELEVANT_PATTERNS = [
    r"data\s*engineer", r"\betl\b", r"big\s*data", r"data\s*pipeline", r"snowflake",
    r"data\s*platform", r"data\s*warehous", r"\bdwh\b", r"analytics\s*engineer", r"pyspark",
    r"spark\s*(developer|engineer)", r"databricks", r"data\s*integration", r"data\s*infrastructure",
    r"dataops", r"data\s*ops\b", r"lakehouse", r"informatica", r"talend", r"data\s*lake",
]
EXCLUDE_PATTERNS = [
    r"data\s*entry", r"\bsales\b", r"recruit", r"telecall", r"marketing", r"business\s*development",
    r"\bintern\b(?!.*engineer)",
]

FIELDS = [
    "job_id", "application_status", "job_title", "company", "location", "location_priority",
    "search_location", "salary_range", "experience_required", "date_posted", "source_portal",
    "job_url", "apply_url", "matched_role", "first_seen_date", "last_seen_date",
    "job_description", "first_seen_run", "salary_min_annual", "salary_max_annual",
    "exp_min_years", "exp_max_years", "all_urls", "dedupe_keys",
    "last_seen_run", "telegram_notified_at", "telegram_notification_status",
]
HISTORY_FIELDS = [
    "run_id", "started_at", "finished_at", "command", "mode", "titles", "chennai_unique",
    "remote_unique", "primary_total", "primary_target", "bangalore", "bangalore_unique",
    "total_fetched", "total_unique", "new_jobs", "failed_searches", "partial_searches",
    "skipped_searches", "incomplete", "interrupted", "apify_cost_usd",
]

PORTAL_PREFIXES = {"linkedin", "naukri", "adzuna"}
TRACKING_PARAMS = {"cmpid", "ref", "refid", "src", "source", "trk", "trackingid", "gh_src",
                   "lever-source", "from", "campaign", "fbclid", "gclid", "tk", "vjk"}

log = logging.getLogger("jobsearch")


# ----------------------------------------------------------------------------
# Small helpers
# ----------------------------------------------------------------------------
def setup_logging() -> None:
    log.setLevel(logging.INFO)
    handler = logging.FileHandler(ERROR_LOG, encoding="utf-8")
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(handler)


def load_dotenv(path: Path) -> None:
    """Minimal .env reader (real environment variables win)."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in "'\"":
            val = val[1:-1]
        os.environ.setdefault(key, val)


def text(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (list, tuple)):
        return ", ".join(text(x) for x in v if x not in (None, ""))
    return str(v).strip()


def getp(d, path: str, default=None):
    """Read 'a.b' from nested dicts OR from flattened {'a.b': ...} dicts."""
    if not isinstance(d, dict):
        return default
    if path in d:
        v = d[path]
    else:
        cur = d
        for part in path.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                return default
        v = cur
    return default if v is None else v


def to_float(v):
    try:
        if v in (None, ""):
            return None
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None


def env_bool(v: str, default=False) -> bool:
    if v is None or v == "":
        return default
    return v.strip().lower() in ("1", "true", "yes", "y", "on")


def norm(s: str) -> str:
    return " ".join(re.sub(r"[^a-z0-9]+", " ", text(s).lower()).split())


_COMPANY_NOISE = re.compile(
    r"\b(pvt|private|ltd|limited|inc|llc|llp|corp|corporation|co|company|india|com|"
    r"technologies|technology|solutions|services|software)\b")


def norm_company(s: str) -> str:
    return " ".join(_COMPANY_NOISE.sub(" ", norm(s)).split())


def norm_title(s: str) -> str:
    s = re.sub(r"[\(\[].*?[\)\]]", " ", text(s))
    return norm(s)


def city_of(loc: str) -> str:
    s = text(loc).lower()
    if re.search(r"remote|work from home|wfh", s):
        return "remote"
    first = s.split(",")[0].strip()
    return {"bengaluru": "bangalore", "bangalore urban": "bangalore", "madras": "chennai"}.get(first, first)


def alt_key(title: str, company: str, location: str) -> str:
    t, c = norm_title(title), norm_company(company)
    if not t or not c:
        return ""
    return f"alt:{t}|{c}|{city_of(location)}"


def url_keys(url: str) -> list[str]:
    """Canonical identifiers for a URL (handles tracking params, slugs, www etc.)."""
    url = text(url)
    if not url.startswith(("http://", "https://")):
        return []
    try:
        p = urlparse(url)
        q = parse_qs(p.query)
    except ValueError:
        return []
    host = p.netloc.lower()
    host = host[4:] if host.startswith("www.") else host
    if "linkedin." in host:
        m = re.search(r"/jobs/view/(?:[^/?#]*-)?(\d{6,})", p.path)
        if m:
            return ["linkedin:" + m.group(1)]
    if "naukri.com" in host:
        m = re.search(r"(\d{12,30})/?$", p.path)
        if m:
            return ["naukri:" + m.group(1)]
    keep = {k: v for k, v in q.items()
            if not (k.lower().startswith("utm_") or k.lower() in TRACKING_PARAMS)}
    qs = "&".join(f"{k}={','.join(v)}" for k, v in sorted(keep.items()))
    return ["url:" + host + p.path.rstrip("/").lower() + ("?" + qs if qs else "")]


def parse_date(v) -> str:
    s = text(v)
    if not s:
        return ""
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        return m.group(0)
    low = s.lower()
    today = date.today()
    if re.search(r"today|just now|hour|minute|moments", low):
        return today.isoformat()
    m = re.search(r"(\d+)\+?\s*(day|week|month)", low)
    if m:
        n, unit = int(m.group(1)), m.group(2)
        days = n * {"day": 1, "week": 7, "month": 30}[unit]
        return (today - timedelta(days=days)).isoformat()
    return ""


# ----------------------------------------------------------------------------
# Salary / experience parsing
# ----------------------------------------------------------------------------
def _period_factor(s: str) -> float:
    low = s.lower()
    if re.search(r"month", low):
        return 12.0
    if re.search(r"week", low):
        return 52.0
    if re.search(r"hour", low):
        return 2080.0
    return 1.0


def salary_from_text(s: str):
    """-> (min_annual_inr, max_annual_inr); (None, None) when unknown or non-INR."""
    s = text(s)
    if not s or not re.search(r"\d", s):
        return None, None
    low = s.lower()
    if not re.search(r"₹|\brs\b\.?|inr|lpa|lakh|\blac|crore|\bcr\b", low):
        return None, None
    unit = 1e5 if re.search(r"lpa|lakh|\blac", low) else 1e7 if re.search(r"crore|\bcr\b", low) else 1.0
    nums = [float(n.replace(",", "")) for n in re.findall(r"\d[\d,]*(?:\.\d+)?", s)]
    nums = [n for n in nums if n > 0][:2]
    if not nums:
        return None, None
    factor = _period_factor(s)
    vals = [n * unit * factor for n in nums]
    if len(vals) == 1:
        if "up to" in low or "upto" in low:
            return None, vals[0]
        if re.search(r"from|starting|\+", low):
            return vals[0], None
        return vals[0], vals[0]
    return min(vals), max(vals)


def salary_from_fields(vmin, vmax, currency="", period=""):
    cur = text(currency).upper()
    if cur and cur not in ("INR", "RS", "₹"):
        return None, None
    lo, hi = to_float(vmin), to_float(vmax)
    if lo is None and hi is None:
        return None, None
    factor = _period_factor(text(period))
    top = hi if hi is not None else lo
    if factor == 1.0 and top < 1000:       # looks like lakhs per annum
        factor = 1e5
    return (lo * factor if lo is not None else None), (hi * factor if hi is not None else None)


def fmt_salary(lo, hi) -> str:
    if lo is None and hi is None:
        return ""
    f = lambda v: f"{v / 1e5:.1f}".rstrip("0").rstrip(".")
    if lo is not None and hi is not None and lo != hi:
        return f"INR {f(lo)}-{f(hi)} LPA"
    if lo is None:
        return f"up to INR {f(hi)} LPA"
    if hi is None:
        return f"from INR {f(lo)} LPA"
    return f"INR {f(lo)} LPA"


_EXP_RANGE = re.compile(r"(\d+(?:\.\d+)?)\s*(?:-|–|—|to)\s*(\d+(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)", re.I)
_EXP_SINGLE = re.compile(r"(\d+(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)", re.I)


def exp_from_text(s: str, loose: bool = False):
    """-> (min_years, max_years) or (None, None). loose=True needs the word 'experience' nearby."""
    s = text(s)
    if not s:
        return None, None
    if not loose and re.search(r"fresher|no experience", s, re.I):
        return 0.0, 0.0
    for pat in (_EXP_RANGE, _EXP_SINGLE):
        for m in pat.finditer(s):
            if loose:
                window = s[max(0, m.start() - 60): m.end() + 60].lower()
                if "experience" not in window and " exp" not in window:
                    continue
            if pat is _EXP_RANGE:
                a, b = float(m.group(1)), float(m.group(2))
                return min(a, b), max(a, b)
            return float(m.group(1)), None
    return None, None


def fmt_years(v) -> str:
    return "" if v is None else (str(int(v)) if float(v).is_integer() else str(v))


def fmt_exp(lo, hi) -> str:
    if lo is None:
        return ""
    if hi is None:
        return f"{fmt_years(lo)}+ yrs"
    return f"{fmt_years(lo)}-{fmt_years(hi)} yrs"


# ----------------------------------------------------------------------------
# Relevance and filters
# ----------------------------------------------------------------------------
class Relevance:
    def __init__(self, include, exclude, titles):
        self.inc = [re.compile(p, re.I) for p in include]
        self.exc = [re.compile(p, re.I) for p in exclude]
        self.titles = [norm_title(t) for t in titles]

    def is_relevant(self, title: str) -> bool:
        if not any(p.search(title) for p in self.inc):
            return False
        return not any(p.search(title) for p in self.exc)

    def score(self, title: str) -> int:
        nt = norm_title(title)
        return 2 if any(t and t in nt for t in self.titles) else 1


class Filters:
    def __init__(self, days=0, experience="all", min_salary_lpa=0.0, exclude_missing=False):
        self.days, self.experience = days, experience
        self.min_salary_lpa, self.exclude_missing = min_salary_lpa, exclude_missing

    def active(self) -> bool:
        return bool(self.days or self.experience != "all" or self.min_salary_lpa)

    def describe(self) -> str:
        parts = []
        if self.days:
            parts.append(f"posted in last {self.days} days")
        if self.experience != "all":
            parts.append(f"experience {self.experience}")
        if self.min_salary_lpa:
            parts.append(f"salary >= {self.min_salary_lpa:g} LPA")
        if parts and self.exclude_missing:
            parts.append("jobs with missing data excluded")
        return ", ".join(parts) or "none"

    def passes(self, row: dict) -> bool:
        miss = self.exclude_missing
        if self.days:
            d = row.get("date_posted", "")
            if d:
                if d < (date.today() - timedelta(days=self.days)).isoformat():
                    return False
            elif miss:
                return False
        if self.experience != "all":
            lo, hi = to_float(row.get("exp_min_years")), to_float(row.get("exp_max_years"))
            if lo is None:
                if miss:
                    return False
            else:
                blo, bhi = {"fresher": (0, 0), "0-2": (0, 2), "2-4": (2, 4), "4-6": (4, 6)}[self.experience]
                if not (lo <= bhi and (hi is None or hi >= blo)):
                    return False
        if self.min_salary_lpa:
            lo, hi = to_float(row.get("salary_min_annual")), to_float(row.get("salary_max_annual"))
            top = hi if hi is not None else lo
            if top is None:
                if miss:
                    return False
            elif top < self.min_salary_lpa * 1e5:
                return False
        return True


# ----------------------------------------------------------------------------
# Records, index, merging
# ----------------------------------------------------------------------------
def new_record(**kw) -> dict:
    rec = {f: "" for f in FIELDS}
    rec.update({k: text(v) for k, v in kw.items() if k in rec})
    rec["application_status"] = rec["application_status"] or "Not Reviewed"
    return rec


def finalize_keys(rec: dict, extra_keys=()) -> dict:
    keys = []
    for k in list(extra_keys) + url_keys(rec["job_url"]) + url_keys(rec["apply_url"]):
        if k and k not in keys:
            keys.append(k)
    ak = alt_key(rec["job_title"], rec["company"], rec["location"])
    if ak:
        keys.append(ak)
    rec["_keys"] = keys
    rec["dedupe_keys"] = "|".join(keys).replace("||", "|")
    urls = []
    for u in (rec["job_url"], rec["apply_url"]):
        if u and u not in urls:
            urls.append(u)
    rec["all_urls"] = " ".join(urls)
    rec["job_id"] = rec["job_id"] or hashlib.sha1((keys[0] if keys else rec["job_title"]).encode()).hexdigest()[:12]
    return rec


def _portals(keys) -> set:
    return {k.split(":", 1)[0] for k in keys if k.split(":", 1)[0] in PORTAL_PREFIXES}


class JobIndex:
    """Finds the same job by URL identifiers first, then by title+company+city."""

    def __init__(self):
        self.rows: list[dict] = []
        self.by_key: dict[str, dict] = {}
        self.alts: dict[str, list[dict]] = {}

    def register(self, row: dict) -> None:
        for k in row["_keys"]:
            if k.startswith("alt:"):
                lst = self.alts.setdefault(k, [])
                if not any(r is row for r in lst):
                    lst.append(row)
            else:
                self.by_key[k] = row

    def add(self, row: dict) -> None:
        self.rows.append(row)
        self.register(row)

    def find(self, keys):
        for k in keys:
            if not k.startswith("alt:") and k in self.by_key:
                return self.by_key[k]
        mine = _portals(keys)
        for k in keys:
            if k.startswith("alt:"):
                for row in self.alts.get(k, []):
                    # same portal but different listing id = a different job
                    if not (mine & _portals(row["_keys"])):
                        return row
        return None


def _union(a: str, b: str, order=None) -> str:
    """Comma-separated union, de-duplicated, optionally in a fixed order."""
    seen, out = set(), []
    for x in (a + "," + b).split(","):
        x = x.strip()
        if x and x.lower() not in seen:
            seen.add(x.lower())
            out.append(x)
    if order:
        out.sort(key=lambda x: order.index(x) if x in order else 99)
    return ", ".join(out)


def merge_row(row: dict, rec: dict, today: str = "") -> None:
    """Merge rec into row. Never touches application_status or first-seen fields."""
    if len(rec["job_description"]) > len(row["job_description"]):
        row["job_description"] = rec["job_description"]
    for f in ("job_title", "company", "location"):
        if not row[f] and rec[f]:
            row[f] = rec[f]
    for f in ("salary_range", "salary_min_annual", "salary_max_annual", "experience_required",
              "exp_min_years", "exp_max_years", "date_posted", "apply_url"):
        if rec[f]:
            row[f] = rec[f]
    if not row["job_url"]:
        row["job_url"] = rec["job_url"]
    row["source_portal"] = _union(row["source_portal"], rec["source_portal"], SOURCE_LABEL_ORDER)
    row["matched_role"] = " | ".join(dict.fromkeys(
        [x.strip() for x in (row["matched_role"] + "|" + rec["matched_role"]).split("|") if x.strip()]))
    if rec["location_priority"] == "Primary" and row["location_priority"] != "Primary":
        row["location_priority"] = "Primary"
        row["search_location"] = rec["search_location"]
    new_keys = [k for k in rec["_keys"] if k not in row["_keys"]]
    if new_keys:
        row["_keys"] = row["_keys"] + new_keys
        row["dedupe_keys"] = "|".join(row["_keys"])
    urls = row["all_urls"].split()
    for u in rec["all_urls"].split():
        if u not in urls:
            urls.append(u)
    row["all_urls"] = " ".join(urls)
    if today:
        row["last_seen_date"] = today


SOURCE_LABEL_ORDER = [SOURCE_LABEL[s] for s in SOURCE_ORDER + BACKUP_ORDER]


# ----------------------------------------------------------------------------
# CSV storage (master + history)
# ----------------------------------------------------------------------------
def load_master(path=None):
    """-> (JobIndex, extra_columns). Tolerates blank/malformed rows and user-added columns."""
    path = path or MASTER_CSV
    idx, extra = JobIndex(), []
    if not path.exists() or path.stat().st_size == 0:
        return idx, extra
    try:
        with open(path, newline="", encoding="utf-8-sig") as fh:
            reader = csv.DictReader(fh)
            extra = [c for c in (reader.fieldnames or []) if c and c not in FIELDS]
            for raw in reader:
                if not any((v or "").strip() for k, v in raw.items() if k):
                    continue
                row = {f: (raw.get(f) or "") for f in FIELDS}
                for c in extra:
                    row[c] = raw.get(c) or ""
                row["application_status"] = row["application_status"].strip() or "Not Reviewed"
                keys = [k for k in row["dedupe_keys"].split("|") if k]
                if not keys:
                    finalize_keys(row)
                else:
                    row["_keys"] = keys
                    row["job_id"] = row["job_id"] or hashlib.sha1(keys[0].encode()).hexdigest()[:12]
                idx.add(row)
    except (OSError, csv.Error) as exc:
        log.error("Could not read %s: %s", path.name, exc)
        raise SystemExit(f"ERROR: cannot read {path.name}: {exc}\nNothing was changed. Fix or move the file and retry.")
    return idx, extra


def atomic_write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fieldnames})
    os.replace(tmp, path)


def save_master(idx: JobIndex, extra: list[str]) -> None:
    atomic_write_csv(MASTER_CSV, FIELDS + extra, idx.rows)


def load_closed() -> JobIndex:
    """Jobs already moved to applied_jobs.csv / archived_jobs.csv. Used only so a later search does not
    add them back to jobs_raw.csv as new jobs."""
    closed = JobIndex()
    for path in (APPLIED_CSV, ARCHIVE_CSV):
        idx, _ = load_master(path)
        for row in idx.rows:
            closed.add(row)
    return closed


def _append_rows(path: Path, items: list, extra: list, today: str) -> int:
    """Append (row, reason) pairs to a CSV, keeping its existing rows/columns. Skips job_ids already there."""
    header, existing = list(FIELDS) + ARCHIVE_EXTRA, []
    if path.exists() and path.stat().st_size > 0:
        with open(path, newline="", encoding="utf-8-sig") as fh:
            rd = csv.DictReader(fh)
            header, existing = [c for c in (rd.fieldnames or []) if c], list(rd)
    for c in list(FIELDS) + ARCHIVE_EXTRA + extra:
        if c not in header:
            header.append(c)
    have = {r.get("job_id") for r in existing}
    new = []
    for row, reason in items:
        if row["job_id"] in have:
            continue
        out = {k: row.get(k, "") for k in header}
        out["archived_date"], out["archive_reason"] = today, reason
        new.append(out)
    atomic_write_csv(path, header, existing + new)
    return len(new)


def archive_jobs(args, rel: "Relevance") -> int:
    """--archive: move Applied jobs to applied_jobs.csv; move irrelevant (and, with --older-than, old)
    Not Reviewed jobs to archived_jobs.csv. Other statuses are never touched. Nothing is deleted."""
    today = date.today().isoformat()
    idx, extra = load_master()
    cutoff = (date.today() - timedelta(days=args.older_than)).isoformat() if args.older_than else ""
    applied, archived = [], []
    for r in idx.rows:
        status = r["application_status"].strip().lower()
        if status == "applied":
            applied.append((r, "Applied"))
        elif status == "not reviewed":
            if not rel.is_relevant(r["job_title"]):
                archived.append((r, "Irrelevant title"))
            elif cutoff and (r["date_posted"] or r["first_seen_date"]) and \
                    (r["date_posted"] or r["first_seen_date"]) < cutoff:
                archived.append((r, f"Older than {args.older_than} days"))
    print("=" * W)
    print("       ARCHIVE" + (" (dry run - nothing changed)" if args.dry_run else ""))
    print("=" * W)
    print(f"Jobs in {MASTER_CSV.name}      : {len(idx.rows)}")
    print(f"Applied -> {APPLIED_CSV.name:<20}: {len(applied)}")
    print(f"Unreviewed -> {ARCHIVE_CSV.name:<17}: {len(archived)}")
    for r, why in (applied + archived)[:30]:
        print(f"  - [{why}] {r['job_title']} | {r['company'] or '-'}")
    if len(applied) + len(archived) > 30:
        print(f"  ... and {len(applied) + len(archived) - 30} more")
    if not (applied or archived):
        print("\nNothing to move.")
        return 0
    if args.dry_run:
        return 0
    shutil.copy2(MASTER_CSV, MASTER_CSV.with_suffix(".csv.bak"))      # safety copy of the master file
    if applied:
        _append_rows(APPLIED_CSV, applied, extra, today)
    if archived:
        _append_rows(ARCHIVE_CSV, archived, extra, today)
    moved = {id(r) for r, _ in applied + archived}
    idx.rows = [r for r in idx.rows if id(r) not in moved]
    save_master(idx, extra)
    print(f"\nDone. {len(idx.rows)} job(s) left in {MASTER_CSV.name}. Moved jobs are remembered, so later")
    print(f"searches will not add them back. (Safety copy: {MASTER_CSV.name}.bak)")
    return 0


def append_history(entry: dict) -> None:
    if _DB is not None:                      # shared run history (cloud + local runs)
        try:
            _DB.add_run(entry, "cloud" if _SCHEDULED else "local")
        except Exception as exc:  # noqa: BLE001
            log.warning("could not record run in the shared database: %s", type(exc).__name__)
    if _SCHEDULED:                           # scheduled runs never create or touch CSV files
        return
    exists = HISTORY_CSV.exists() and HISTORY_CSV.stat().st_size > 0
    with open(HISTORY_CSV, "a", newline="", encoding="utf-8-sig" if not exists else "utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=HISTORY_FIELDS, extrasaction="ignore")
        if not exists:
            w.writeheader()
        w.writerow({k: entry.get(k, "") for k in HISTORY_FIELDS})


def last_run_id() -> str:
    if not HISTORY_CSV.exists():
        return ""
    try:
        with open(HISTORY_CSV, newline="", encoding="utf-8-sig") as fh:
            rows = list(csv.DictReader(fh))
        return rows[-1]["run_id"] if rows else ""
    except (OSError, csv.Error, KeyError):
        return ""


# ----------------------------------------------------------------------------
# Portal request builders and parsers (field names verified against live Actor output)
# ----------------------------------------------------------------------------
NAUKRI_FRESH = [1, 3, 7, 15, 30]
LINKEDIN_DATE = {3: "3d", 7: "week", 15: "2weeks", 30: "month"}


def _bucket(days: int, allowed):
    for a in allowed:
        if days <= a:
            return a
    return None


def build_input(source: str, title: str, loc_key: str, limit: int, days: int) -> dict:
    loc = LOCATIONS[loc_key]
    if source == "naukri":
        inp = {"keyword": title, "maxItems": limit, "fetchDetails": True}
        if loc["naukri"]:
            inp["location"] = loc["naukri"]
        filters = {}
        if loc["remote"]:
            filters["workModes"] = ["remote"]
        b = _bucket(days, NAUKRI_FRESH) if days else None
        if b:
            filters["freshness"] = str(b)
        if filters:
            inp["filters"] = filters
        return inp
    if source == "linkedin":
        inp = {"keywords": title, "location": loc["linkedin"], "country": "IN", "boards": ["linkedin"],
               "maxResultsPerBoard": limit, "includeDescription": True, "includeCompanyDetails": False}
        if loc["remote"]:
            inp["workplaceTypes"] = ["remote"]
        b = _bucket(days, sorted(LINKEDIN_DATE)) if days else None
        if b:
            inp["datePosted"] = LINKEDIN_DATE[b]
        return inp
    raise ValueError(source)


def _mk(source, loc_key, title, **kw):
    loc = LOCATIONS[loc_key]
    rec = new_record(source_portal=SOURCE_LABEL[source], matched_role=title, search_location=loc["label"],
                     location_priority=loc["priority"], **kw)
    return rec


def _set_money(rec, lo, hi, shown=""):
    rec["salary_min_annual"] = "" if lo is None else f"{lo:.0f}"
    rec["salary_max_annual"] = "" if hi is None else f"{hi:.0f}"
    rec["salary_range"] = text(shown) or fmt_salary(lo, hi)


def _set_exp(rec, lo, hi, shown=""):
    rec["exp_min_years"], rec["exp_max_years"] = fmt_years(lo), fmt_years(hi)
    rec["experience_required"] = text(shown) or fmt_exp(lo, hi)


def parse_naukri(item, loc_key, title):
    t = getp(item, "title.text")
    if not text(t):
        return None
    rec = _mk("naukri", loc_key, title, job_title=t, company=getp(item, "company.name"),
              location=getp(item, "location.text"),
              job_description=getp(item, "description.text") or getp(item, "description.snippet"),
              date_posted=parse_date(getp(item, "dates.posted") or getp(item, "dates.postedText")),
              job_url=getp(item, "urls.naukri"),
              apply_url=getp(item, "urls.external") or getp(item, "urls.apply") or getp(item, "apply.url"))
    if not (rec["job_url"] or rec["apply_url"] or rec["company"]):
        return None
    stext = text(getp(item, "salary.text"))
    lo, hi = salary_from_fields(getp(item, "salary.min"), getp(item, "salary.max"),
                                getp(item, "salary.currency"), getp(item, "salary.period"))
    if lo is None and hi is None:
        lo, hi = salary_from_text(stext)
    shown = "" if re.search(r"not\s*disclosed", stext, re.I) else stext
    _set_money(rec, lo, hi, shown)
    lo, hi = to_float(getp(item, "experience.minYears")), to_float(getp(item, "experience.maxYears"))
    if lo is None:
        lo, hi = exp_from_text(text(getp(item, "experience.text")))
    _set_exp(rec, lo, hi, getp(item, "experience.text") if lo is not None else "")
    extra = ["naukri:" + text(item.get("id"))] if text(item.get("id")) else []
    return finalize_keys(rec, extra)


def parse_linkedin(item, loc_key, title):
    if not isinstance(item, dict) or not text(item.get("title")):
        return None
    rec = _mk("linkedin", loc_key, title, job_title=item.get("title"), company=item.get("company"),
              location=item.get("location"), job_description=item.get("description") or item.get("snippet"),
              date_posted=parse_date(item.get("postedAt") or item.get("postedText")),
              job_url=item.get("jobUrl") or item.get("applyUrl"),
              apply_url=item.get("employerJobUrl") or item.get("applyUrl"))
    if not (rec["job_url"] or rec["apply_url"] or rec["company"]):
        return None
    lo, hi = salary_from_fields(item.get("salaryMin"), item.get("salaryMax"),
                                item.get("salaryCurrency"), item.get("salaryPeriod"))
    if lo is None and hi is None:
        lo, hi = salary_from_text(item.get("salaryText"))
    _set_money(rec, lo, hi, item.get("salaryText"))
    lo, hi = exp_from_text(rec["job_description"], loose=True)
    _set_exp(rec, lo, hi)
    return finalize_keys(rec)


def parse_adzuna(item, loc_key, title):
    if not isinstance(item, dict) or not text(item.get("title")):
        return None
    rec = _mk("adzuna", loc_key, title, job_title=item.get("title"),
              company=getp(item, "company.display_name"), location=getp(item, "location.display_name"),
              job_description=item.get("description"), date_posted=parse_date(item.get("created")),
              job_url=item.get("redirect_url"))
    if not (rec["job_url"] or rec["company"]):
        return None
    lo, hi = salary_from_fields(item.get("salary_min"), item.get("salary_max"), "INR", "year")
    _set_money(rec, lo, hi)
    lo, hi = exp_from_text(rec["job_description"], loose=True)
    _set_exp(rec, lo, hi)
    extra = ["adzuna:" + text(item.get("id"))] if text(item.get("id")) else []
    return finalize_keys(rec, extra)


PARSERS = {"naukri": parse_naukri, "linkedin": parse_linkedin, "adzuna": parse_adzuna}


# ----------------------------------------------------------------------------
# Fetching (retry, breaker, status classification)
# ----------------------------------------------------------------------------
class FatalSourceError(Exception):
    """Credentials/quota problem: retrying or continuing with this portal is pointless."""


class TemporaryError(Exception):
    pass


class PartialRun(Exception):
    """Carry items from a run that ended abnormally but produced data."""

    def __init__(self, items, reason):
        super().__init__(reason)
        self.items, self.reason = items, reason


def is_temporary(exc: Exception) -> bool:
    code = getattr(exc, "status_code", None)
    if isinstance(code, int):
        return code == 429 or code >= 500
    return isinstance(exc, (TemporaryError, TimeoutError, ConnectionError, OSError)) or \
        type(exc).__name__ in {"TransportError", "TimeoutException", "ConnectError", "ReadTimeout",
                               "InvalidResponseBodyError", "RequestError", "HTTPError"}


def is_memory_limit(exc: Exception) -> bool:
    """Apify refused to start a run because the account's memory is in use by other runs."""
    kind = str(getattr(exc, "type", "") or "").lower()
    return "memory-limit" in kind or "memory limit" in str(exc).lower()


def is_fatal(exc: Exception) -> bool:
    if isinstance(exc, FatalSourceError):
        return True
    if is_memory_limit(exc):
        return False
    code = getattr(exc, "status_code", None)
    return isinstance(code, int) and code in (401, 402, 403)


class Outcome:
    def __init__(self, source, title, loc_key):
        self.source, self.title, self.loc_key = source, title, loc_key
        self.status = "failed"       # ok | zero | partial | failed | skipped
        self.raw = 0                 # parsed jobs returned by the portal
        self.relevant = 0
        self.malformed = 0
        self.note = ""


class Context:
    def __init__(self, st, args, rel, filters, titles, sources):
        self.st, self.args, self.rel, self.flt = st, args, rel, filters
        self.titles, self.sources = titles, sources
        self.today = date.today().isoformat()
        self.run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
        self.started = datetime.now()
        self.client = None
        self.store = JobIndex()
        self.closed = JobIndex()
        self.closed_seen: set = set()
        self.outcomes: list[Outcome] = []
        self.stage_counts = {"Chennai": 0, "Remote": 0, "Bangalore": 0}
        self.stage_ran = {"Chennai": False, "Remote": False, "Bangalore": False}
        self.fetched = {s: 0 for s in SOURCE_ORDER + BACKUP_ORDER}
        self.fail_streak = {s: 0 for s in SOURCE_ORDER + BACKUP_ORDER}
        self.jsearch_calls = 0
        self.disabled: dict[str, str] = {}
        self.cost = 0.0
        self.interrupted = False
        self.progress_n = 0
        self.progress_total = 0
        self.lock = threading.Lock()   # guards shared counters when searches run in parallel
        self.deadline = None           # datetime: stop starting new searches after this (time budget)
        self.time_limited = False      # True when the time budget stopped the search early

    def primary_total(self) -> int:
        return sum(self.stage_counts.values())


def missing_credentials(ctx: Context, source: str) -> str:
    if source == "adzuna":
        if not (ctx.st["adzuna_id"] and ctx.st["adzuna_key"]):
            return "API keys missing"
        return ""
    if not ctx.st["apify_token"]:
        return "APIFY_TOKEN missing"
    return ""


def get_client(ctx: Context):
    if ctx.client is None:
        from apify_client import ApifyClient  # imported lazily so --show works without it
        ctx.client = ApifyClient(ctx.st["apify_token"])
    return ctx.client


def run_actor(ctx: Context, source: str, run_input: dict) -> list:
    client = get_client(ctx)
    timeout = int(ctx.st["run_timeout"])
    while True:
        try:
            run = client.actor(ACTOR_IDS[source]).start(
                run_input=run_input,
                max_total_charge_usd=Decimal(str(ctx.st["max_charge"])),
                run_timeout=timedelta(seconds=timeout),
            )
            break
        except Exception as exc:  # noqa: BLE001
            # Parallel searches can exceed the Apify account's memory limit: wait for a run to finish.
            if not is_memory_limit(exc) or (ctx.deadline and datetime.now() >= ctx.deadline):
                raise
            time.sleep(20)
    try:
        final = client.run(run.id).wait_for_finish(wait_duration=timedelta(seconds=timeout + 60))
    except KeyboardInterrupt:
        try:
            client.run(run.id).abort()
        except Exception:  # noqa: BLE001
            pass
        raise
    if final is None:
        raise TemporaryError("run not found after start")
    status = str(getattr(final.status, "value", final.status))
    try:
        with ctx.lock:
            ctx.cost += float(final.usage_total_usd or 0)
    except (TypeError, ValueError):
        pass
    if status in ("RUNNING", "READY"):
        try:
            client.run(run.id).abort()
        except Exception:  # noqa: BLE001
            pass
        status = "TIMED-OUT"
    items = []
    if final.default_dataset_id:
        items = list(client.dataset(final.default_dataset_id).iterate_items(
            limit=int(run_input.get("maxItems") or run_input.get("maxItemsPerSearch")
                      or run_input.get("maxResultsPerBoard") or HARD_MAX_PER_SEARCH) * 3))
    if status == "SUCCEEDED":
        return items
    if items:
        raise PartialRun(items, f"run ended with status {status}")
    raise TemporaryError(f"run ended with status {status} and no data")


def fetch_adzuna(ctx: Context, title: str, loc_key: str, limit: int) -> list:
    import requests
    loc = LOCATIONS[loc_key]
    params = {"app_id": ctx.st["adzuna_id"], "app_key": ctx.st["adzuna_key"],
              "results_per_page": min(limit, 50), "what": title, "where": loc["adzuna"],
              "content-type": "application/json"}
    if ctx.flt.days:
        params["max_days_old"] = ctx.flt.days
    if ctx.flt.min_salary_lpa:
        params["salary_min"] = int(ctx.flt.min_salary_lpa * 1e5)
    resp = requests.get("https://api.adzuna.com/v1/api/jobs/in/search/1", params=params, timeout=30)
    if resp.status_code in (401, 403):
        raise FatalSourceError(f"Adzuna rejected the credentials (HTTP {resp.status_code})")
    if resp.status_code == 429:
        wait = resp.headers.get("Retry-After", "")
        time.sleep(min(int(wait), 120) if wait.isdigit() else 10)
        raise TemporaryError("Adzuna rate limit (429)")
    if resp.status_code >= 500:
        raise TemporaryError(f"Adzuna server error {resp.status_code}")
    if resp.status_code != 200:
        raise ValueError(f"Adzuna HTTP {resp.status_code}")
    data = resp.json()
    if not isinstance(data, dict) or not isinstance(data.get("results"), list):
        raise ValueError("unexpected Adzuna response shape")
    return data["results"][:limit]


def fetch_items(ctx: Context, source: str, title: str, loc_key: str, limit: int) -> list:
    if source == "jobspy":
        return fetch_jobspy(ctx, title, loc_key, limit)
    if source == "jsearch":
        return fetch_jsearch(ctx, title, loc_key, limit)
    if source == "adzuna":
        return fetch_adzuna(ctx, title, loc_key, limit)
    return run_actor(ctx, source, build_input(source, title, loc_key, limit, ctx.flt.days))


def execute_search(ctx: Context, source: str, title: str, loc_key: str, limit: int):
    """-> (Outcome, [records]). Never raises except KeyboardInterrupt."""
    out = Outcome(source, title, loc_key)
    label = LOCATIONS[loc_key]["label"]
    if source in ctx.disabled:
        out.status, out.note = "failed", f"not attempted: {ctx.disabled[source]}"
        return out, []
    items, partial_reason = None, ""
    last_err = ""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            items = fetch_items(ctx, source, title, loc_key, limit)
            break
        except PartialRun as pr:
            items, partial_reason = pr.items, pr.reason
            break
        except KeyboardInterrupt:
            raise
        except Exception as exc:  # noqa: BLE001
            last_err = f"{type(exc).__name__}: {exc}"
            log.warning("%s | %s | %s | attempt %d/%d failed: %s", SOURCE_LABEL[source], title, label,
                        attempt, MAX_ATTEMPTS, last_err)
            if is_fatal(exc):
                with ctx.lock:
                    ctx.disabled[source] = last_err
                break
            if is_temporary(exc) and attempt < MAX_ATTEMPTS:
                time.sleep(5 * attempt)
                continue
            break
    if items is None:
        out.status, out.note = "failed", last_err
        with ctx.lock:
            ctx.fail_streak[source] += 1
            if ctx.fail_streak[source] >= BREAKER_THRESHOLD and source not in ctx.disabled:
                ctx.disabled[source] = f"{BREAKER_THRESHOLD} consecutive failures"
                log.error("%s switched off for this run after %d consecutive failures", SOURCE_LABEL[source],
                          BREAKER_THRESHOLD)
        return out, []
    with ctx.lock:
        ctx.fail_streak[source] = 0
    if not isinstance(items, list):
        out.status, out.note = "failed", "response was not a list"
        log.error("%s | %s | %s | invalid response type %s", SOURCE_LABEL[source], title, label, type(items))
        return out, []
    records = []
    for it in items:
        try:
            rec = PARSERS[source](it, loc_key, title)
        except Exception as exc:  # noqa: BLE001
            rec = None
            log.warning("%s | malformed record skipped (%s)", SOURCE_LABEL[source], exc)
        if rec is not None:
            records.append(rec)
        else:
            out.malformed += 1
    out.raw = len(records)
    with ctx.lock:
        ctx.fetched[source] += len(records)
    if out.malformed:
        log.warning("%s | %s | %s | %d malformed record(s) skipped", SOURCE_LABEL[source], title, label,
                    out.malformed)
    if not records and out.malformed and not partial_reason:
        out.status, out.note = "failed", f"{out.malformed} record(s) returned but none usable"
    elif partial_reason:
        out.status, out.note = "partial", partial_reason
        log.warning("%s | %s | %s | partial: %s", SOURCE_LABEL[source], title, label, partial_reason)
    elif not records:
        out.status = "zero"
    elif out.malformed:
        out.status, out.note = "partial", f"{out.malformed} malformed record(s) skipped"
    else:
        out.status = "ok"
    kept = [r for r in records if ctx.rel.is_relevant(r["job_title"])]
    out.relevant = len(kept)
    return out, kept


def skip_outcome(source, loc_key, reason) -> Outcome:
    o = Outcome(source, "(all titles)", loc_key)
    o.status, o.note = "skipped", reason
    return o


def add_to_store(ctx: Context, recs: list, loc_key: str) -> int:
    added = 0
    for rec in recs:
        closed = ctx.closed.find(rec["_keys"])
        if closed is not None:           # already applied / archived: do not add it back
            ctx.closed_seen.add(closed["job_id"])
            continue
        found = ctx.store.find(rec["_keys"])
        if found is not None:
            merge_row(found, rec)
            continue
        rec["_stage"] = loc_key
        ctx.store.add(rec)
        if ctx.flt.passes(rec):
            ctx.stage_counts[loc_key] += 1
            added += 1
    return added


# ----------------------------------------------------------------------------
# Backup sources (JobSpy, then JSearch). Used ONLY for a search where every Apify portal (Naukri and
# LinkedIn) failed or could not run. They never run when Apify worked, even if it found 0 jobs.
# ----------------------------------------------------------------------------
JSEARCH_WHERE = {"Chennai": "Chennai, India", "Remote": "India", "Bangalore": "Bengaluru, India"}
JOBSPY_WHERE = {"Chennai": "Chennai, India", "Remote": "India", "Bangalore": "Bengaluru, India"}
JSEARCH_DATE = {3: "3days", 7: "week", 15: "month", 30: "month"}
PERIOD_WORD = {"yearly": "year", "monthly": "month", "weekly": "week", "daily": "day", "hourly": "hour"}


def parse_jobspy(item, loc_key, title):
    if not isinstance(item, dict) or not text(item.get("title")):
        return None
    rec = _mk("jobspy", loc_key, title, job_title=item.get("title"), company=item.get("company"),
              location=item.get("location"), job_description=item.get("description"),
              date_posted=parse_date(item.get("date_posted")), job_url=item.get("job_url"),
              apply_url=item.get("job_url_direct") or item.get("job_url"))
    if not (rec["job_url"] or rec["company"]):
        return None
    period = PERIOD_WORD.get(text(item.get("interval")).lower(), text(item.get("interval")))
    lo, hi = salary_from_fields(item.get("min_amount"), item.get("max_amount"), item.get("currency"), period)
    _set_money(rec, lo, hi)
    lo, hi = exp_from_text(rec["job_description"], loose=True)
    _set_exp(rec, lo, hi)
    return finalize_keys(rec)


def parse_jsearch(item, loc_key, title):
    if not isinstance(item, dict) or not text(item.get("job_title")):
        return None
    where = ", ".join(x for x in (text(item.get("job_city")), text(item.get("job_state")),
                                  text(item.get("job_country"))) if x)
    if not where and item.get("job_is_remote"):
        where = "Remote, India"
    rec = _mk("jsearch", loc_key, title, job_title=item.get("job_title"), company=item.get("employer_name"),
              location=where, job_description=item.get("job_description"),
              date_posted=parse_date(item.get("job_posted_at_datetime_utc")),
              job_url=item.get("job_google_link") or item.get("job_apply_link"),
              apply_url=item.get("job_apply_link") or item.get("job_google_link"))
    if not (rec["job_url"] or rec["company"]):
        return None
    lo, hi = salary_from_fields(item.get("job_min_salary"), item.get("job_max_salary"),
                               item.get("job_salary_currency"), item.get("job_salary_period"))
    _set_money(rec, lo, hi)
    lo, hi = exp_from_text(rec["job_description"], loose=True)
    _set_exp(rec, lo, hi)
    return finalize_keys(rec)


PARSERS.update({"jobspy": parse_jobspy, "jsearch": parse_jsearch})


def fetch_jobspy(ctx, title: str, loc_key: str, limit: int) -> list:
    try:
        from jobspy import scrape_jobs          # optional package: pip install -r requirements-backup.txt
    except ImportError:
        raise FatalSourceError("python-jobspy is not installed")
    sites = [s.strip() for s in ctx.st["jobspy_sites"].split(",") if s.strip()] or ["linkedin"]
    kw = dict(site_name=sites, search_term=title, location=JOBSPY_WHERE[loc_key], results_wanted=limit,
              country_indeed="India", linkedin_fetch_description=True, verbose=0)
    if LOCATIONS[loc_key]["remote"]:
        kw["is_remote"] = True
    if ctx.flt.days:
        kw["hours_old"] = ctx.flt.days * 24
    df = scrape_jobs(**kw)
    out = []
    for rec in df.to_dict("records"):
        out.append({k: (None if v != v else v) for k, v in rec.items()})     # NaN -> None
    return out


def fetch_jsearch(ctx, title: str, loc_key: str, limit: int) -> list:
    import requests
    params = {"query": f"{title} in {JSEARCH_WHERE[loc_key]}", "num_pages": "1", "country": "in"}
    if ctx.flt.days:
        params["date_posted"] = JSEARCH_DATE.get(_bucket(ctx.flt.days, sorted(JSEARCH_DATE)) or 30, "month")
    if LOCATIONS[loc_key]["remote"]:
        params["work_from_home"] = "true"
    ctx.jsearch_calls += 1
    resp = requests.get("https://jsearch.p.rapidapi.com/search", params=params, timeout=30,
                        headers={"X-RapidAPI-Key": ctx.st["rapidapi_key"], "X-RapidAPI-Host": "jsearch.p.rapidapi.com"})
    if resp.status_code in (401, 403):
        raise FatalSourceError(f"JSearch rejected the key (HTTP {resp.status_code})")
    if resp.status_code == 429:
        raise TemporaryError("JSearch rate limit or monthly quota reached (429)")
    if resp.status_code >= 500:
        raise TemporaryError(f"JSearch server error {resp.status_code}")
    if resp.status_code != 200:
        raise ValueError(f"JSearch HTTP {resp.status_code}")
    data = resp.json().get("data")
    if isinstance(data, dict):           # JSearch v5: {"data": {"jobs": [...], "cursor": ...}}
        data = data.get("jobs")
    if not isinstance(data, list):       # older versions: {"data": [...]}
        raise ValueError("unexpected JSearch response shape")
    return data[:limit]


def backup_unavailable(ctx, source: str) -> str:
    if source == "jobspy":
        import importlib.util
        return "" if importlib.util.find_spec("jobspy") else "python-jobspy not installed"
    if not ctx.st["rapidapi_key"]:
        return "RAPIDAPI_KEY missing"
    if ctx.jsearch_calls >= ctx.st["jsearch_cap"]:
        return f"per-run cap of {ctx.st['jsearch_cap']} JSearch requests reached"
    return ""


def run_backups(ctx, loc_key: str, title: str, limit: int, apify_outs: list, apify_applicable: list) -> None:
    """JobSpy first, then JSearch, but only if no Apify portal succeeded for this search."""
    if not ctx.st["backups"] or not apify_applicable:
        return
    if any(o.status in ("ok", "partial", "zero") for o in apify_outs):
        return
    label = LOCATIONS[loc_key]["label"]
    for s in ctx.st["backups"]:
        why = backup_unavailable(ctx, s)
        if why:
            log.warning("backup %s not used for %s | %s: %s", SOURCE_LABEL[s], title, label, why)
            continue
        print(f"  ↳ Apify portals failed; backup {SOURCE_LABEL[s]} | {label:<12} | {title:<24} ...", end=" ", flush=True)
        out, recs = execute_search(ctx, s, title, loc_key, min(limit, 10 if s == "jsearch" else limit))
        ctx.outcomes.append(out)
        added = add_to_store(ctx, recs, loc_key)
        detail = f"{out.raw} fetched, {out.relevant} relevant, {added} new unique"
        if out.status in ("failed", "partial") and out.note:
            detail += f" ({out.note[:70]})"
        print(f"{STATUS_WORD[out.status]}: {detail}", flush=True)
        if out.status in ("ok", "partial", "zero"):
            return                       # this backup worked; do not spend the next one


def backups_available(ctx) -> bool:
    return any(not backup_unavailable(ctx, s) for s in ctx.st["backups"])


STATUS_WORD = {"ok": "OK", "zero": "0 results", "partial": "PARTIAL", "failed": "FAILED", "skipped": "SKIPPED"}


def run_stage(ctx: Context, loc_key: str, titles: list, limit_cap: int) -> None:
    ctx.stage_ran[loc_key] = True
    label = LOCATIONS[loc_key]["label"]
    applicable = [s for s in ctx.sources if s != "adzuna" or LOCATIONS[loc_key]["adzuna"]]
    active = []
    for s in applicable:
        reason = missing_credentials(ctx, s)
        if reason:
            if s == "adzuna":
                print(f"  - Adzuna: skipped ({reason})")
            else:
                print(f"  - {SOURCE_LABEL[s]}: skipped ({reason})")
            ctx.outcomes.append(skip_outcome(s, loc_key, reason))
        else:
            active.append(s)
    apify_applicable = [s for s in applicable if s in APIFY_SOURCES]
    # SEARCH_WORKERS > 1: start the searches of this stage in parallel (results are still processed in
    # the usual order).
    pool, futures = None, {}
    if ctx.st.get("workers", 1) > 1 and active:
        from concurrent.futures import ThreadPoolExecutor
        if any(s in APIFY_SOURCES for s in active):
            get_client(ctx)                        # create the shared client once, before the threads
        pool = ThreadPoolExecutor(max_workers=ctx.st["workers"])
        futures = {(t, s): pool.submit(execute_search, ctx, s, t, loc_key, limit_cap)
                   for t in titles for s in active}
    try:
        _run_stage_loop(ctx, loc_key, label, titles, active, apify_applicable, limit_cap, futures)
    finally:
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)


def out_of_time(ctx: Context) -> bool:
    """Time budget (SEARCH_TIME_BUDGET_MINS) used up: stop searching so the results can still be saved/sent."""
    if ctx.deadline and datetime.now() >= ctx.deadline and not ctx.interrupted:
        ctx.interrupted = ctx.time_limited = True
        print(f"\nTime budget of {ctx.st['time_budget']} min reached - stopping the search and saving "
              "what was found so far.", flush=True)
    return ctx.interrupted


def _run_stage_loop(ctx, loc_key, label, titles, active, apify_applicable, limit_cap, futures):
    for title in titles:
        apify_outs = []
        for s in active:
            if ctx.interrupted or out_of_time(ctx):
                return
            ctx.progress_n += 1
            tag = f"[{ctx.progress_n:>2}/{ctx.progress_total}]"
            print(f"{tag} {label:<12} | {title:<24} | {SOURCE_LABEL[s]:<8} ...", end=" ", flush=True)
            fut = futures.get((title, s))
            if fut is None:
                out, recs = execute_search(ctx, s, title, loc_key, limit_cap)
            else:
                from concurrent.futures import TimeoutError as FutureTimeout
                left = (ctx.deadline - datetime.now()).total_seconds() if ctx.deadline else None
                try:
                    out, recs = fut.result(timeout=max(1.0, left) if left is not None else None)
                except FutureTimeout:
                    print("not finished in time")
                    out_of_time(ctx)
                    return
            ctx.outcomes.append(out)
            if s in APIFY_SOURCES:
                apify_outs.append(out)
            added = add_to_store(ctx, recs, loc_key)
            detail = f"{out.raw} fetched, {out.relevant} relevant, {added} new unique"
            if out.status in ("failed", "partial") and out.note:
                detail += f" ({out.note[:70]})"
            print(f"{STATUS_WORD[out.status]}: {detail}", flush=True)
        if not ctx.interrupted and not out_of_time(ctx):
            run_backups(ctx, loc_key, title, limit_cap, apify_outs, apify_applicable)


def estimate_cost(ctx: Context, runs_by_source: dict, limit: int) -> float:
    return sum(n * limit * EST_COST_PER_JOB[s] for s, n in runs_by_source.items())


# ----------------------------------------------------------------------------
# Output
# ----------------------------------------------------------------------------
W = 41


def bar(ch="-"):
    print(ch * W)


def row_sort_key(row: dict, rel: Relevance):
    return (LOCATION_ORDER.get(row["search_location"], 9), -rel.score(row["job_title"]),
            "".join(chr(255 - ord(c)) for c in (row["date_posted"] or "0000-00-00")), row["job_title"].lower())


def job_lines(row: dict, new: bool) -> list:
    tag = "[NEW]" if new else "     "
    bits = [row["job_title"], row["company"] or "-", row["location"] or row["search_location"]]
    meta = []
    if row["date_posted"]:
        meta.append(f"posted {row['date_posted']}")
    if row["experience_required"]:
        meta.append(row["experience_required"])
    if row["salary_range"]:
        meta.append(row["salary_range"])
    meta.append(row["source_portal"])
    if row["application_status"] != "Not Reviewed":
        meta.append(f"Status: {row['application_status']}")
    first = f"{tag} {' | '.join(bits)} | {' | '.join(meta)}"
    return [first, "      " + (row["job_url"] or row["apply_url"] or "(no link)")]


def print_listing(rows, new_ids: set, rel: Relevance, limit: int, new_only: bool) -> None:
    rows = sorted(rows, key=lambda r: row_sort_key(r, rel))
    sections = [("NEW JOBS", [r for r in rows if r["job_id"] in new_ids])]
    if not new_only:
        sections.append(("PREVIOUSLY DISCOVERED JOBS", [r for r in rows if r["job_id"] not in new_ids]))
    shown = 0
    for name, items in sections:
        bar("=")
        print(f"{name}: {len(items)}")
        bar("=")
        if not items:
            print("  (none)\n")
            continue
        for r in items:
            if limit and shown >= limit:
                print(f"  ... output limited to {limit} jobs; remaining jobs are in jobs_raw.csv")
                return
            for ln in job_lines(r, r["job_id"] in new_ids):
                print(ln)
            shown += 1
        print()


def print_groups(rows) -> None:
    def table(title, counts):
        print(f"{title}:")
        for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
            print(f"  {k:<28}: {v}")
        if not counts:
            print("  (none)")
        print()
    by_loc, by_title, by_portal = {}, {}, {}
    for r in rows:
        by_loc[r["search_location"] or "?"] = by_loc.get(r["search_location"] or "?", 0) + 1
        for t in [x.strip() for x in r["matched_role"].split("|") if x.strip()] or ["?"]:
            by_title[t] = by_title.get(t, 0) + 1
        for p in [x.strip() for x in r["source_portal"].split(",") if x.strip()]:
            by_portal[p] = by_portal.get(p, 0) + 1
    table("Jobs by location", by_loc)
    table("Jobs by job title searched", by_title)
    table("Jobs by portal", by_portal)


def stage_issues(ctx: Context, loc_key: str) -> list:
    return [o for o in ctx.outcomes if o.loc_key == loc_key and o.status in ("failed", "partial")
            or (o.loc_key == loc_key and o.status == "skipped" and o.source != "adzuna")]


def portal_status_line(ctx: Context, source: str, uniq: int) -> str:
    outs = [o for o in ctx.outcomes if o.source == source]
    name = SOURCE_LABEL[source]
    if not outs:
        return f"{name:<9} : not used in this run"
    if all(o.status == "skipped" for o in outs):
        return f"{name:<9} : Skipped ({outs[0].note})"
    real = [o for o in outs if o.status != "skipped"]
    n = len(real)
    cnt = {k: sum(1 for o in real if o.status == k) for k in ("ok", "zero", "partial", "failed")}
    if cnt["failed"] == n:
        state = f"FAILED in all {n} searches"
    elif cnt["failed"] or cnt["partial"]:
        state = f"INCOMPLETE ({cnt['failed']} failed, {cnt['partial']} partial of {n} searches)"
    elif cnt["zero"] == n:
        state = f"0 jobs (all {n} searches succeeded with no results)"
    else:
        state = "OK"
    return f"{name:<9} : {uniq} unique jobs, {ctx.fetched[source]} fetched - {state}"


def print_run_summary(ctx: Context, rows: list, new_ids: set) -> dict:
    a = ctx.args
    print()
    print("=" * W)
    print("       PERSONAL JOB SEARCH RESULTS")
    print("=" * W)
    print()
    print("LOCATION SEARCH\n")
    for key, loc in LOCATIONS.items():
        if ctx.stage_ran[key]:
            issues = stage_issues(ctx, key)
            flag = f"   <-- INCOMPLETE ({len(issues)} search(es) failed/partial/skipped)" if issues else ""
            print(f"{loc['label']:<13} : {ctx.stage_counts[key]} unique jobs{flag}")
        elif key in SEARCH_LOCATIONS:
            print(f"{loc['label']:<13} : NOT SEARCHED")
    print(f"\nTotal         : {ctx.primary_total()} unique jobs")
    print()
    bar()
    print("PORTAL SUMMARY")
    bar()
    print()
    for s in SOURCE_ORDER:
        if s in ctx.sources:
            uniq = sum(1 for r in rows if SOURCE_LABEL[s] in r["source_portal"])
            print(portal_status_line(ctx, s, uniq))
    if ctx.cost:
        print(f"\nApify spend this run : ${ctx.cost:.3f}")
    print()
    bar()
    print("JOB SUMMARY")
    bar()
    print()
    total_fetched = sum(ctx.fetched.values())
    print(f"Total Jobs Fetched  : {total_fetched} (before duplicate/relevance filtering)")
    print(f"Total Unique Jobs   : {len(rows)}" + (f"  (after filters: {ctx.flt.describe()})" if ctx.flt.active() else ""))
    n_new = sum(1 for r in rows if r["job_id"] in new_ids)
    print(f"New Jobs            : {n_new}")
    print(f"Previously Found    : {len(rows) - n_new}")
    if ctx.closed_seen:
        print(f"Already applied/archived (not re-added): {len(ctx.closed_seen)}")
    print()
    bar()
    print("BREAKDOWN")
    bar()
    print()
    print_groups(rows)
    bad = [o for o in ctx.outcomes if o.status in ("failed", "partial", "skipped")
           and not (o.status == "skipped" and o.source == "adzuna")]
    skipped_adz = [o for o in ctx.outcomes if o.status == "skipped" and o.source == "adzuna"]
    if bad or skipped_adz:
        bar()
        print("FAILED / PARTIAL / SKIPPED SEARCHES")
        bar()
        print("(a failed or skipped search does NOT mean zero jobs exist)\n")
        for o in bad[:40]:
            print(f"  {STATUS_WORD[o.status]:<8} {SOURCE_LABEL[o.source]:<8} {LOCATIONS[o.loc_key]['label']:<13} "
                  f"{o.title:<24} {o.note[:60]}")
        if len(bad) > 40:
            print(f"  ... and {len(bad) - 40} more (see scraper_errors.log)")
        for o in skipped_adz[:1]:
            print(f"  SKIPPED  Adzuna (optional): {o.note}")
        print()
    return {"total_fetched": total_fetched, "new": n_new, "bad": bad}


# ----------------------------------------------------------------------------
# Settings / CLI
# ----------------------------------------------------------------------------
def load_settings() -> dict:
    load_dotenv(ENV_FILE)
    g = lambda k, d="": os.environ.get(k, d).strip()
    titles = [t.strip() for t in g("JOB_TITLES").replace("\n", ";").split(";") if t.strip()] or list(DEFAULT_TITLES)
    sources = [s.strip().lower() for s in g("ENABLED_SOURCES", "naukri,linkedin,adzuna").split(",")]
    try:
        per = int(g("MAX_JOBS_PER_SEARCH", str(HARD_MAX_PER_SEARCH)) or HARD_MAX_PER_SEARCH)
        days = int(g("DEFAULT_DAYS") or DEFAULT_DAYS_BACK)
        sal = float(g("MIN_SALARY_LPA", "0") or 0)
        timeout = int(g("RUN_TIMEOUT_SECS", "300") or 300)
        charge = float(g("MAX_CHARGE_PER_RUN_USD", "0.5") or 0.5)
        workers = int(g("SEARCH_WORKERS", "1") or 1)
        budget = float(g("SEARCH_TIME_BUDGET_MINS", "0") or 0)
    except ValueError as exc:
        raise SystemExit(f"ERROR: bad numeric value in .env ({exc})")
    exp = g("DEFAULT_EXPERIENCE").lower() or DEFAULT_EXPERIENCE
    if exp not in EXPERIENCE_CHOICES:
        raise SystemExit(f"ERROR: DEFAULT_EXPERIENCE must be one of {EXPERIENCE_CHOICES}")
    return {
        "apify_token": g("APIFY_TOKEN"), "adzuna_id": g("ADZUNA_APP_ID"), "adzuna_key": g("ADZUNA_APP_KEY"),
        "per_search": max(1, min(per, HARD_MAX_PER_SEARCH)),
        "titles": titles[:MAX_TITLES], "titles_dropped": titles[MAX_TITLES:],
        "sources": [s for s in sources if s in SOURCE_LABEL], "days": max(0, days), "experience": exp,
        "min_salary": max(0.0, sal), "exclude_missing": env_bool(g("EXCLUDE_MISSING")),
        "run_timeout": max(30, timeout), "max_charge": max(0.01, charge),
        "workers": max(1, min(workers, 8)), "time_budget": max(0.0, budget),
        "backups": [b for b in (x.strip().lower() for x in g("BACKUP_SOURCES", "jobspy,jsearch").split(",")) if b in BACKUP_ORDER],
        "rapidapi_key": g("RAPIDAPI_KEY"), "jobspy_sites": g("JOBSPY_SITES", "linkedin"),
        "jsearch_cap": max(0, int(g("JSEARCH_MAX_REQUESTS_PER_RUN", "10") or 10)),
        "relevant": [p.strip() for p in g("RELEVANT_KEYWORDS").split(";") if p.strip()] or RELEVANT_PATTERNS,
        "exclude": [p.strip() for p in g("EXCLUDE_KEYWORDS").split(";") if p.strip()] or EXCLUDE_PATTERNS,
    }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Personal job search: fetch, de-duplicate and track Data Engineering jobs.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""\
Modes
  (no options)        full priority search: Chennai and Bangalore
  --test              one search combination (first title x first location, or your --role/--location)
  --location/--role   restrict a search to one location and/or one title
  --show              display saved jobs, NO API calls (--location/--role then act as display filters)
  --dry-run           print the search plan and worst-case cost, make no calls

Display-only shortcuts: --new-only, --days, --status, --experience, --min-salary used on their own
(without --test/--location/--role/--search) just display saved jobs and make NO API calls.
Add --search to force a fetch together with them.

Archive
  --archive           move Applied jobs to applied_jobs.csv and irrelevant unreviewed jobs to archived_jobs.csv
  --archive --older-than 14   also move unreviewed jobs posted more than 14 days ago
  --archive --dry-run  preview only. Other statuses (Interested, Saved, Interview, Offer, Rejected) are never moved.

Shared database (optional, set DATABASE_URL)
  (no option) / --archive / --show   sync the CSV files with the shared database before and after
  --sync-csv          only synchronise: Telegram status updates -> master CSV, your CSV edits -> database
  --notify            scheduled cloud run (8:00 and 16:00 IST): search + Telegram, no CSV files, no sync
  --export-csv DIR    no search: write the CSV files from the shared database into DIR (cloud copy)

Combination rules
  --show cannot be combined with --test, --search or --dry-run.
  --test cannot be combined with --dry-run.
  --test is a single search.
  --status is a display filter and never affects what is fetched.
""")
    p.add_argument("--test", action="store_true", help="run a single search combination")
    p.add_argument("--location", help="Chennai | Remote | Bangalore")
    p.add_argument("--role", help='search/filter one job title, e.g. "Python Data Engineer"')
    p.add_argument("--search", action="store_true", help="force a fetch even if only display options are given")
    p.add_argument("--show", action="store_true", help="display saved jobs without API calls")
    p.add_argument("--new-only", action="store_true", help="show only jobs new in the latest search run")
    p.add_argument("--days", type=int, help="only jobs posted within N days (3, 7, 15, 30 ...; 0 = all)")
    p.add_argument("--status", help="only jobs with this application status: " + ", ".join(STATUS_VALUES))
    p.add_argument("--experience", choices=EXPERIENCE_CHOICES, help="experience filter")
    p.add_argument("--min-salary", type=float, help="minimum annual salary in lakhs (LPA)")
    p.add_argument("--exclude-missing", action="store_true",
                   help="with a filter active, also drop jobs whose date/experience/salary is unknown")
    p.add_argument("--sources", help="comma-separated portals to use: naukri,linkedin,adzuna")
    p.add_argument("--limit", type=int, default=0, help="print at most N jobs in the listing")
    p.add_argument("--summary-only", action="store_true", help="skip the per-job listing")
    p.add_argument("--archive", action="store_true",
                   help="move Applied jobs to applied_jobs.csv and irrelevant jobs to archived_jobs.csv")
    p.add_argument("--older-than", type=int, metavar="DAYS",
                   help="with --archive: also move Not Reviewed jobs older than DAYS days")
    p.add_argument("--dry-run", action="store_true", help="show the plan and worst-case cost, make no calls")
    p.add_argument("--notify", action="store_true",
                   help="SCHEDULED/CLOUD mode: search, save to the shared database, send new jobs to Telegram "
                        "(needs DATABASE_URL + Telegram settings; never writes CSV files)")
    p.add_argument("--sync-csv", action="store_true",
                   help="no search: synchronise the shared database with the master CSV (needs DATABASE_URL); "
                        "never contacts Telegram")
    p.add_argument("--export-csv", metavar="DIR",
                   help="no search: write the CSV files from the shared database into DIR (needs DATABASE_URL); "
                        "changes nothing in the database")
    return p


def resolve_location(name: str) -> str:
    key = LOC_ALIASES.get(name.strip().lower())
    if not key:
        raise SystemExit(f"ERROR: unknown location '{name}'. Use Chennai, Remote or Bangalore.")
    return key


# ----------------------------------------------------------------------------
# Display of saved data
# ----------------------------------------------------------------------------
def select_rows(rows, args, flt: Filters, new_ids: set, loc_key=None, role=None):
    out = []
    for r in rows:
        if not flt.passes(r):
            continue
        if args.status and r["application_status"].strip().lower() != args.status.strip().lower():
            continue
        if args.new_only and r["job_id"] not in new_ids:
            continue
        if loc_key and r["search_location"] != LOCATIONS[loc_key]["label"]:
            continue
        if role and norm(role) not in norm(r["matched_role"]) and norm(role) not in norm(r["job_title"]):
            continue
        out.append(r)
    return out


def show_saved(args, st, flt, rel) -> int:
    idx, _ = load_master()
    latest = last_run_id()
    new_ids = {r["job_id"] for r in idx.rows if latest and r["first_seen_run"] == latest}
    loc_key = resolve_location(args.location) if args.location else None
    rows = select_rows(idx.rows, args, flt, new_ids, loc_key, args.role)
    print("=" * W)
    print("       SAVED JOBS (no API calls made)")
    print("=" * W)
    print(f"Master file : {MASTER_CSV.name} ({len(idx.rows)} jobs saved)")
    print(f"Latest run  : {latest or 'none yet'}")
    bits = []
    if flt.active():
        bits.append(flt.describe())
    if args.status:
        bits.append(f"status = {args.status}")
    if args.new_only:
        bits.append("new in latest run only")
    if loc_key:
        bits.append(f"location = {LOCATIONS[loc_key]['label']}")
    if args.role:
        bits.append(f"title ~ {args.role}")
    print(f"Filters     : {'; '.join(bits) or 'none'}")
    print(f"Matching    : {len(rows)} jobs\n")
    if not idx.rows:
        print("No saved jobs yet. Run: python fetch_jobs.py --test")
        return 0
    print_groups(rows)
    if not args.summary_only:
        print_listing(rows, new_ids, rel, args.limit, args.new_only)
    return 0


# ----------------------------------------------------------------------------
# Main search run
# ----------------------------------------------------------------------------
def do_search(args, st, flt, rel) -> int:
    sources = [s for s in (args.sources.lower().split(",") if args.sources else st["sources"]) if s in SOURCE_LABEL]
    sources = [s for s in SOURCE_ORDER if s in sources]
    if not sources:
        raise SystemExit("ERROR: no valid portals selected (use naukri,linkedin,adzuna).")
    titles = [args.role] if args.role else st["titles"]
    ctx = Context(st, args, rel, flt, titles, sources)
    limit_cap = TEST_MAX_PER_SEARCH if args.test else st["per_search"]
    if st["titles_dropped"]:
        print(f"Note: only the first {MAX_TITLES} job titles are used; ignored: {', '.join(st['titles_dropped'])}")

    # ---- plan ----
    if args.test:
        loc_key = resolve_location(args.location) if args.location else "Chennai"
        stages = [(loc_key, titles[:1])]
        mode = "test"
    elif args.location:
        stages = [(resolve_location(args.location), titles)]
        mode = "single-location"
    else:
        stages = [(loc_key, titles) for loc_key in SEARCH_LOCATIONS]
        mode = "priority"
    runs_by_source = {}
    for loc_key, tl in stages:
        for s in sources:
            if s == "adzuna" and not LOCATIONS[loc_key]["adzuna"]:
                continue
            if missing_credentials(ctx, s) and not args.dry_run:
                continue
            runs_by_source[s] = runs_by_source.get(s, 0) + len(tl)
    primary_runs = sum(len(tl) * len([s for s in sources if not missing_credentials(ctx, s)
                                      and not (s == "adzuna" and not LOCATIONS[k]["adzuna"])])
                       for k, tl in stages)
    ctx.progress_total = primary_runs
    est = estimate_cost(ctx, runs_by_source, limit_cap)

    if args.dry_run:
        print("DRY RUN - no API calls will be made\n")
        print(f"Mode            : {mode}")
        print(f"Titles          : {', '.join(titles) if mode != 'test' else titles[0]}")
        for k, tl in stages:
            print(f"Search          : {LOCATIONS[k]['label']} x {len(tl)} title(s)")
        print(f"Portals         : {', '.join(SOURCE_LABEL[s] for s in sources)}")
        if st["backups"]:
            print(f"Backups         : {', '.join(SOURCE_LABEL[s] for s in st['backups'])} (only if Naukri and LinkedIn both fail)")
        for s in sources:
            r = missing_credentials(ctx, s)
            if r:
                print(f"  - {SOURCE_LABEL[s]} would be skipped ({r})")
        print(f"Jobs per search : {limit_cap} per portal")
        print(f"Actor/API runs  : up to {sum(runs_by_source.values())}")
        print(f"Worst-case cost : about ${est:.2f} (Apify FREE-plan rates)")
        return 0

    if _SCHEDULED:
        idx, extra, ctx.closed = db_load_index(_DB)
    else:
        idx, extra = load_master()
        ctx.closed = load_closed()
    n_before = len(idx.rows)
    if not any(not missing_credentials(ctx, s) for s in sources) and not backups_available(ctx):
        print("ERROR: no portal can run - every selected portal is missing credentials.")
        print("Add APIFY_TOKEN (and optionally ADZUNA_APP_ID/ADZUNA_APP_KEY) to .env, then retry.")
        for s in sources:
            print(f"  {SOURCE_LABEL[s]}: {missing_credentials(ctx, s)}")
        append_history({"run_id": ctx.run_id, "started_at": ctx.started.isoformat(timespec="seconds"),
                        "finished_at": datetime.now().isoformat(timespec="seconds"),
                        "command": " ".join(sys.argv[1:]), "mode": mode, "incomplete": "yes",
                        "skipped_searches": "all (credentials missing)"})
        return 2

    print(f"Run {ctx.run_id} | mode: {mode} | portals: {', '.join(SOURCE_LABEL[s] for s in sources)}")
    print(f"Saved jobs before this run: {n_before}")
    print(f"Worst-case Apify cost this run: about ${est:.2f} (Ctrl+C stops safely and keeps what was fetched)\n")
    print("Searching...")
    if st.get("time_budget"):
        ctx.deadline = ctx.started + timedelta(minutes=st["time_budget"])

    try:
        for loc_key, tl in stages:
            run_stage(ctx, loc_key, tl, limit_cap)
            if ctx.interrupted:
                break
    except KeyboardInterrupt:
        ctx.interrupted = True
        print("\n\nCtrl+C received - saving what has been collected so far...")
    finally:
        # Ignore further Ctrl+C while saving so the master file cannot be left half-written.
        try:
            import signal
            old = signal.signal(signal.SIGINT, signal.SIG_IGN)
        except Exception:  # noqa: BLE001
            old = None
        try:
            result_rows, new_ids = commit(ctx, idx)
            if _SCHEDULED:
                _DB.save_rows(result_rows, new_status="pending")
            else:
                save_master(idx, extra)
            saved_ok = True
        except Exception as exc:  # noqa: BLE001
            log.exception("failed to save master csv: %s", exc)
            print(f"\nERROR: could not save {'to the shared database' if _SCHEDULED else MASTER_CSV.name}: {exc}")
            result_rows, new_ids, saved_ok = [], set(), False
        if old is not None:
            signal.signal(signal.SIGINT, old)

    # Display
    shown = select_rows(result_rows, args, flt, new_ids)
    info = print_run_summary(ctx, shown, new_ids)
    # Stopping at the time budget (SEARCH_TIME_BUDGET_MINS) is planned, so on its own it is not a failure.
    incomplete = bool(info["bad"]) or (ctx.interrupted and not ctx.time_limited)
    print("=" * W)
    print("RESULTS")
    print("=" * W)
    if saved_ok:
        where = "the shared database" if _SCHEDULED else MASTER_CSV.name
        print(f"Saved to {where} ({len(idx.rows)} jobs total, {len(idx.rows) - n_before} added this run)")
    if ctx.time_limited:
        print("\nSearch stopped at the time budget (SEARCH_TIME_BUDGET_MINS). Results above are partial; "
              "later searches were not run.")
    elif ctx.interrupted:
        print("\nSearch INTERRUPTED. Results above are partial; do not treat missing jobs as unavailable.")
    elif incomplete:
        print("\nSearch completed WITH WARNINGS: some searches failed, were partial or skipped,")
        print("so the counts above may under-report what is available. Details: scraper_errors.log")
    else:
        print("\nSearch completed successfully.")
    print("=" * W)
    if not args.summary_only and shown:
        print()
        print_listing(shown, new_ids, rel, args.limit, args.new_only)
    if flt.active() or args.status or args.new_only:
        print(f"(Listing filtered: {len(shown)} of {len(result_rows)} jobs from this run match your filters.)")

    cnt = lambda st_: sum(1 for o in ctx.outcomes if o.status == st_)
    append_history({
        "run_id": ctx.run_id, "started_at": ctx.started.isoformat(timespec="seconds"),
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "command": " ".join(sys.argv[1:]) or "(full search)", "mode": mode, "titles": "; ".join(titles),
        "chennai_unique": ctx.stage_counts["Chennai"] if ctx.stage_ran["Chennai"] else "",
        "remote_unique": ctx.stage_counts["Remote"] if ctx.stage_ran["Remote"] else "",
        "primary_total": ctx.primary_total(), "primary_target": "",
        "bangalore": "searched" if ctx.stage_ran["Bangalore"] else "not searched",
        "bangalore_unique": ctx.stage_counts["Bangalore"] if ctx.stage_ran["Bangalore"] else "",
        "total_fetched": info["total_fetched"], "total_unique": len(result_rows), "new_jobs": info["new"],
        "failed_searches": cnt("failed"), "partial_searches": cnt("partial"),
        "skipped_searches": cnt("skipped"), "incomplete": "yes" if incomplete else "no",
        "interrupted": "yes" if ctx.interrupted else "no", "apify_cost_usd": f"{ctx.cost:.4f}",
    })
    st["_run"] = {"saved_ok": saved_ok, "incomplete": incomplete, "interrupted": ctx.interrupted,
                  "new": len(new_ids), "run_id": ctx.run_id}
    if ctx.interrupted and not ctx.time_limited:
        return 130
    return 1 if incomplete else 0


def commit(ctx: Context, idx: JobIndex):
    """Merge this run's jobs into the master index (never removes anything)."""
    results, new_ids, seen = [], set(), set()
    for rec in ctx.store.rows:
        row = idx.find(rec["_keys"])
        if row is not None:
            merge_row(row, rec, ctx.today)
            row["last_seen_run"] = ctx.run_id
            if not row["first_seen_date"]:
                row["first_seen_date"] = ctx.today
            idx.register(row)
        else:
            rec["first_seen_date"] = rec["last_seen_date"] = ctx.today
            rec["first_seen_run"] = rec["last_seen_run"] = ctx.run_id
            rec["application_status"] = "Not Reviewed"
            idx.add(rec)
            row = rec
            new_ids.add(rec["job_id"])
        if id(row) not in seen:
            seen.add(id(row))
            results.append(row)
    return results, new_ids


# ----------------------------------------------------------------------------
# Shared database (optional) - sync with the CSV files, and the scheduled run
#
# DATABASE_URL empty  -> everything works exactly as before (CSV files only).
# DATABASE_URL set    -> the database is the shared source of truth. Manual commands first PULL
#                        (database -> CSV, absorbing any status you edited in the CSV), run unchanged,
#                        then PUSH (CSV -> database). `--notify` (cloud) works on the database only.
# ----------------------------------------------------------------------------
_DB = None            # JobStore when DATABASE_URL is set
_SCHEDULED = False    # True during --notify runs: no CSV file is created or modified


def open_store():
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        return None

    from jobstore import JobStore

    try:
        return JobStore(url, FIELDS, HISTORY_FIELDS)
    except Exception as exc:
        log.exception(
            "Database initialisation failed (%s)",
            type(exc).__name__
        )
        raise SystemExit(
            f"ERROR: cannot open the shared database ({type(exc).__name__}). "
            "Check DATABASE_URL and your connection. Nothing was changed. "
            "(To work offline on the CSV only, run with an empty value: "
            "DATABASE_URL= python fetch_jobs.py)"
        )


def _csv_files():
    return (("", MASTER_CSV), ("applied", APPLIED_CSV), ("archived", ARCHIVE_CSV))


def _utc_now() -> str:
    from jobstore import utc_now
    return utc_now()


def reconcile_status(local: str, db: str, exported: str, db_changed_at: str, csv_mtime: str) -> str:
    """Three-way merge of one job's application status.
    `exported` is the status last written to the CSV. Whichever side moved away from it wins;
    if both moved, the more recent change wins (CSV file time vs. the time of the database change)."""
    if local == db:
        return local
    if not exported or local == exported:
        return db
    if db == exported:
        return local
    return local if csv_mtime > (db_changed_at or "") else db


def db_load_index(store):
    """Database -> (JobIndex of open jobs, extra columns, JobIndex of applied/archived jobs)."""
    idx, closed, extra = JobIndex(), JobIndex(), []
    for d in store.all_jobs():
        row = {f: d.get(f) or "" for f in FIELDS}
        for k, v in (json.loads(d["extra_json"]) if d.get("extra_json") else {}).items():
            row[k] = v
            if k not in extra:
                extra.append(k)
        row["application_status"] = row["application_status"].strip() or "Not Reviewed"
        keys = [k for k in row["dedupe_keys"].split("|") if k]
        if keys:
            row["_keys"] = keys
        else:
            finalize_keys(row)
        (closed if d["bucket"] else idx).add(row)
    return idx, extra, closed


def csv_to_db(store, new_status: str, prefer_csv: bool) -> dict:
    """Absorb all three CSV files into the database. Never deletes anything. -> {job_id: local status}"""
    from jobstore import PROTECTED  # noqa: F401  (documented contract: tracking fields are never overwritten)
    db = {r["job_id"]: r for r in store.all_jobs()}
    local = {}
    for bucket, path in _csv_files():
        if not path.exists() or path.stat().st_size == 0:
            continue
        idx, _ = load_master(path)
        mtime = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(timespec="seconds")
        for row in idx.rows:
            local[row["job_id"]] = (bucket, row, mtime)       # a closed file beats the master if both hold it
    rows = []
    for bucket, row, _ in local.values():
        clean = {k: v for k, v in row.items() if k not in ARCHIVE_EXTRA}
        rows.append(clean)
    bucket_by_id = {j: b for j, (b, _, _) in local.items()}
    res = store.save_rows(rows, new_status=new_status, prefer_new=prefer_csv,
                          bucket_of=lambda r: bucket_by_id[r["job_id"]])
    today = date.today().isoformat()
    for jid in res["inserted"]:
        bucket, row, _ = local[jid]
        if bucket:
            store.set_bucket(jid, bucket, row.get("archived_date") or today,
                             row.get("archive_reason") or ("Applied" if bucket == "applied" else ""))
    statuses, changed = {}, []
    for jid, (bucket, row, mtime) in local.items():
        mine = row["application_status"].strip() or "Not Reviewed"
        statuses[jid] = mine
        d = db.get(jid)
        if d is None:
            continue
        win = reconcile_status(mine, d["application_status"], d["exported_status"], d["status_updated_at"], mtime)
        if win != mine and mine != d["application_status"]:
            log.warning("status conflict for %s: CSV '%s' vs shared '%s' - kept '%s'", jid, mine,
                        d["application_status"], win)
        if win != d["application_status"]:
            store.set_status(jid, win, "csv")
            changed.append(jid)
        if bucket and not d["bucket"]:                         # you moved it locally (--archive)
            store.set_bucket(jid, bucket, row.get("archived_date") or today,
                             row.get("archive_reason") or ("Applied" if bucket == "applied" else ""))
    return {"statuses": statuses, "inserted": len(res["inserted"]), "status_changes": len(changed)}


def db_to_csv(store, folder: Path | None = None) -> int:
    """Write the database into the three CSV files, keeping your extra columns, row order and
    existing rows. Returns the number of jobs written. `folder`: write there instead of the project folder."""
    master = folder / MASTER_CSV.name if folder else MASTER_CSV
    files = [(b, folder / p.name if folder else p) for b, p in _csv_files()]
    rows = store.all_jobs()
    by_id = {r["job_id"]: r for r in rows}
    today = date.today().isoformat()
    pick = lambda d: {f: d.get(f) or "" for f in FIELDS}
    extras_of = lambda d: json.loads(d["extra_json"]) if d.get("extra_json") else {}

    idx, extra = load_master(master)
    out, seen = [], set()
    for r in idx.rows:
        d = by_id.get(r["job_id"])
        if d is None or d["bucket"]:
            continue
        row = dict(r)
        row.update(pick(d))
        for k, v in extras_of(d).items():
            if not row.get(k):
                row[k] = v
        out.append(row)
        seen.add(r["job_id"])
    for d in rows:
        if not d["bucket"] and d["job_id"] not in seen:
            row = pick(d)
            row.update(extras_of(d))
            out.append(row)
    for row in out:
        for k in row:
            if k not in FIELDS and not k.startswith("_") and k not in extra:
                extra.append(k)
    if out or rows or master.exists():
        if master.exists() and master.stat().st_size and folder is None:
            shutil.copy2(master, master.with_suffix(".csv.bak"))
        atomic_write_csv(master, FIELDS + extra, out)

    for bucket, path in files[1:]:
        header, existing = list(FIELDS) + ARCHIVE_EXTRA, []
        if path.exists() and path.stat().st_size > 0:
            with open(path, newline="", encoding="utf-8-sig") as fh:
                rd = csv.DictReader(fh)
                header, existing = [c for c in (rd.fieldnames or []) if c], list(rd)
        have = set()
        for r in existing:
            have.add(r.get("job_id"))
            d = by_id.get(r.get("job_id"))
            if d:
                r.update(pick(d))
        add = []
        for d in rows:
            if d["bucket"] == bucket and d["job_id"] not in have:
                r = pick(d)
                r.update(extras_of(d))
                r["archived_date"] = d["archived_date"] or today
                r["archive_reason"] = d["archive_reason"] or ("Applied" if bucket == "applied" else "")
                add.append(r)
        for c in list(FIELDS) + ARCHIVE_EXTRA + [k for r in add for k in r if k not in FIELDS + ARCHIVE_EXTRA]:
            if c not in header:
                header.append(c)
        if existing or add or path.exists():
            atomic_write_csv(path, header, existing + add)
    return len(rows)


TRACKER_NAME = "job_tracker.xlsx"
TRACKER_COLUMNS = [("Status", 20), ("Status updated", 20), ("Applied on", 13), ("Company", 26), ("Role", 34),
                   ("Location", 22), ("Job link", 45), ("Description", 70)]
BATCH_GAP = timedelta(hours=1)      # alerts sent more than an hour apart belong to different runs


def _local_time(value: str):
    try:
        return datetime.fromisoformat(value).astimezone()
    except (TypeError, ValueError):
        return None


def tracker_batches(store) -> list[tuple[str, list[dict]]]:
    """Every job with a button status, grouped by the run that sent it. -> [(heading, rows)], newest run first."""
    from telegram_bot import BUTTONS, _clean, apply_url
    tapped = {status for _, status in BUTTONS.values() if status}
    fmt = "%d %b %Y, %I:%M %p"
    batches, start, prev = [], None, None
    dated, undated = [], []
    for d in store.all_jobs():
        sent = _local_time(d["telegram_notified_at"])
        (dated if sent else undated).append((sent, d))
    for sent, d in sorted(dated, key=lambda x: x[0]) + undated:
        if sent is None:
            start = None
        elif prev is None or sent - prev > BATCH_GAP:
            start = sent                                  # first alert of a run (also when none of it was tapped)
        prev = sent or prev
        status = d["application_status"] if d["application_status"] in tapped else ""
        if d["bucket"] == "archived" and d["archive_reason"] == "Archived via Telegram":
            status = f"{status} (archived)" if status else "Archived"
        if not status:
            continue
        changed = _local_time(d["status_updated_at"])
        when = d["archived_date"] if status == "Archived" else changed.strftime(fmt) if changed else ""
        heading = f"Jobs sent on {start.strftime(fmt)}" if start else "Jobs not sent by the bot"
        row = {"Status": status, "Status updated": when,
               "Applied on": (json.loads(d["extra_json"]) if d["extra_json"] else {}).get("applied_date", ""),
               "Company": d["company"], "Role": d["job_title"], "Location": d["location"],
               "Job link": apply_url(d), "Description": _clean(d["job_description"], 1000)}
        if not batches or batches[-1][0] != heading:
            batches.append((heading, []))
        batches[-1][1].append(row)
    if batches and not batches[-1][0].startswith("Jobs sent"):
        return batches[-2::-1] + batches[-1:]
    return batches[::-1]


def tracker_xlsx(batches) -> bytes:
    import io
    from openpyxl import Workbook
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter
    wb = Workbook()
    ws = wb.active
    ws.title = "Job tracker"
    ws.freeze_panes = "A2"
    for col, (name, width) in enumerate(TRACKER_COLUMNS, 1):
        c = ws.cell(1, col, name)
        c.font, c.fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F3864")
        ws.column_dimensions[get_column_letter(col)].width = width
    line = 2
    for heading, rows in batches:
        for col in range(1, len(TRACKER_COLUMNS) + 1):
            ws.cell(line, col).fill = PatternFill("solid", fgColor="D9E2F3")
        ws.cell(line, 1, f"{heading}  ({len(rows)} recorded)").font = Font(bold=True)
        line += 1
        for row in rows:
            for col, (name, _) in enumerate(TRACKER_COLUMNS, 1):
                c = ws.cell(line, col, ILLEGAL_CHARACTERS_RE.sub("", row[name]))
                c.data_type = "s"                         # scraped text starting with "=" must not become a formula
                c.alignment = Alignment(vertical="top", wrap_text=True)
            if row["Job link"]:
                link = ws.cell(line, [n for n, _ in TRACKER_COLUMNS].index("Job link") + 1)
                link.hyperlink, link.font = row["Job link"], Font(color="0563C1", underline="single")
            ws.row_dimensions[line].height = 75
            line += 1
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def send_tracker(store, tg, cfg, only_if_changed: bool) -> bool:
    """Send the Excel tracker to Telegram. False when there is nothing (new) to send. Raises TelegramError."""
    from collections import Counter
    batches = tracker_batches(store)
    digest = hashlib.sha256(json.dumps(batches).encode()).hexdigest()
    if not batches or only_if_changed and store.get_kv("tracker_sent") == digest:
        return False
    counts = Counter(r["Status"] for _, rows in batches for r in rows)
    caption = f"Job tracker: {sum(counts.values())} jobs recorded\n" + "\n".join(
        f"{s}: {n}" for s, n in counts.most_common())
    tg.send_document(cfg.chat_id, TRACKER_NAME, tracker_xlsx(batches), caption)
    store.set_kv("tracker_sent", digest)
    return True


def _sync(store, new_status: str, prefer_csv: bool) -> dict:
    info = csv_to_db(store, new_status=new_status, prefer_csv=prefer_csv)
    info["jobs"] = db_to_csv(store)
    fresh = {r["job_id"]: r for r in store.all_jobs()}
    store.mark_exported([(j, r["application_status"]) for j, r in fresh.items()
                         if r["exported_status"] != r["application_status"]], _utc_now())
    return info


def sync_pull(store) -> None:
    """Before a manual command: absorb CSV edits, then refresh the CSV files from the shared database."""
    info = _sync(store, "baseline", prefer_csv=False)
    print(f"Shared database synced: {info['jobs']} jobs"
          + (f", {info['inserted']} imported from your CSV files (not sent to Telegram)" if info["inserted"] else "")
          + (f", {info['status_changes']} status change(s) from your CSV" if info["status_changes"] else ""))


def sync_push(store) -> None:
    """After a manual command: store the (possibly changed) CSV files in the shared database, then refresh
    the CSV files so they also show anything that changed meanwhile (e.g. a Telegram status tap)."""
    manual = "pending" if os.environ.get("TELEGRAM_NOTIFY_MANUAL_FINDS", "").strip().lower() in ("1", "true", "yes") \
        else "manual"
    info = _sync(store, manual, prefer_csv=True)
    print(f"Shared database updated from the CSV files ({info['inserted']} new job(s) recorded"
          + (", not sent to Telegram" if manual == "manual" else "") + f"); {MASTER_CSV.name} is up to date.")


def cmd_sync_csv(store) -> int:
    sync_pull(store)
    path = MASTER_CSV.with_name(TRACKER_NAME)
    path.write_bytes(tracker_xlsx(tracker_batches(store)))
    print(f"Excel tracker: {path.name}")
    print(f"Master CSV: {MASTER_CSV.name} (applied/archived jobs: {APPLIED_CSV.name}, {ARCHIVE_CSV.name}). "
          "No search was run and no Telegram message was sent.")
    return 0


def cmd_export_csv(store, folder: str) -> int:
    """Write the CSV files into `folder` from the shared database (used by the cloud workflow).
    Read-only for the database: it does not record an export, so your Mac's CSV sync is unaffected."""
    path = Path(folder)
    path.mkdir(parents=True, exist_ok=True)
    n = db_to_csv(store, path)
    print(f"Exported {n} jobs to {path}/ ({MASTER_CSV.name}, {APPLIED_CSV.name}, {ARCHIVE_CSV.name}).")
    return 0


def run_scheduled(args, st, flt, rel, store) -> int:
    """--notify: search, save to the shared database, send Telegram messages for pending jobs.
    Exit codes: 0 ok | 1 search had warnings | 2 configuration problem | 3 save or delivery failure."""
    import telegram_bot as tb
    cfg = tb.load_config()
    if not cfg.enabled:
        print("TELEGRAM_ENABLED is false: scheduled run skipped (nothing searched, nothing sent).")
        return 0
    if store is None:
        print("ERROR: --notify needs DATABASE_URL (shared storage) so cloud and local runs stay consistent.")
        return 2
    if cfg.problems():
        print("ERROR: " + "; ".join(cfg.problems()) + ". Set them in the environment or .env.")
        return 2
    if args.dry_run:
        return do_search(args, st, flt, rel)
    tg = tb.TelegramClient(cfg.token)
    if cfg.update_mode == "poll":
        print(f"Processed {tb.poll_updates(store, tg, cfg)} queued Telegram button tap(s).")
    try:
        send_tracker(store, tg, cfg, only_if_changed=True)
    except Exception as exc:  # noqa: BLE001 - the report must never stop the search
        log.warning("Excel tracker not sent (will retry next run): %s", exc)
    if tb.is_paused(store):
        print("Paused from Telegram (/pause): nothing searched, no Apify credit used. Send /resume to start again.")
        return 0
    rc = do_search(args, st, flt, rel)
    info = st.get("_run") or {}
    if not info.get("saved_ok"):
        if cfg.notify_errors:
            tb.send_text(tg, cfg, "Job search run failed before saving results (see the cloud logs). "
                                  "Nothing was lost; the next run will retry.")
        return rc or 3
    summary = tb.notify_pending(store, tg, cfg, accept=flt.passes, sort_key=lambda r: row_sort_key(r, rel))
    print(f"Telegram: {summary['sent']} sent, {summary['failed']} failed, "
          f"{summary['filtered_out']} held back by your filters"
          + (" (stopped early after repeated failures; the rest stay pending)" if summary["stopped_early"] else ""))
    if summary["attempted"] == 0:
        if info.get("incomplete") and cfg.notify_errors:
            tb.send_text(tg, cfg, "No new jobs found, but some searches failed or were incomplete, so a job "
                                  "may have been missed. Check the cloud logs.")
        elif not info.get("incomplete") and cfg.notify_no_new:
            tb.send_text(tg, cfg, "No new jobs since the last run.")
    return 3 if summary["failed"] else rc


def apply_timezone(default: str = "") -> None:
    tz = os.environ.get("TIMEZONE", "").strip() or default
    if not tz:
        return
    try:
        from zoneinfo import ZoneInfo
        ZoneInfo(tz)
    except Exception:  # noqa: BLE001
        raise SystemExit(f"ERROR: TIMEZONE '{tz}' is not a valid time zone name (example: Asia/Kolkata)")
    os.environ["TZ"] = tz
    if hasattr(time, "tzset"):
        time.tzset()


def main() -> int:
    global _DB, _SCHEDULED
    setup_logging()
    parser = build_parser()
    args = parser.parse_args()
    st = load_settings()
    apply_timezone("Asia/Kolkata" if args.notify else "")
    _DB, _SCHEDULED = None, bool(args.notify)
    if args.notify and not any(getattr(h, "_console", False) for h in log.handlers):
        console = logging.StreamHandler(sys.stderr)     # cloud logs: warnings and errors also go to stderr
        console._console = True
        console.setLevel(logging.WARNING)
        console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        log.addHandler(console)

    fetch_flags = bool(args.test or args.location or args.role or args.search)
    display_flags = bool(args.new_only or args.days is not None or args.status or args.experience
                         or args.min_salary is not None)
    if args.show and (args.test or args.search or args.dry_run):
        parser.error("--show only reads saved data and cannot be combined with --test, --search or --dry-run")
    if args.test and args.dry_run:
        parser.error("--test and --dry-run cannot be combined (use --dry-run alone to preview a full run)")
    if args.archive and (args.show or args.test or args.search or args.location or args.role):
        parser.error("--archive cannot be combined with --show, --test, --search, --location or --role")
    if args.older_than is not None and not args.archive:
        parser.error("--older-than only works together with --archive")
    if args.older_than is not None and args.older_than < 1:
        parser.error("--older-than must be 1 or more")
    if args.status and args.status.strip().lower() not in [s.lower() for s in STATUS_VALUES]:
        parser.error(f"--status must be one of: {', '.join(STATUS_VALUES)}")
    if args.days is not None and args.days < 0:
        parser.error("--days must be 0 or more")
    if args.notify and (args.show or args.archive or args.sync_csv or display_flags and not fetch_flags):
        parser.error("--notify is a full scheduled run; it cannot be combined with --show, --archive, "
                     "--sync-csv or display-only filters")
    if args.sync_csv and (args.show or args.archive or args.test or args.search or args.dry_run
                          or args.location or args.role or display_flags):
        parser.error("--sync-csv only synchronises files; it cannot be combined with other options")
    if args.export_csv and (args.notify or args.sync_csv or args.show or args.archive or args.test or args.search
                            or args.dry_run or args.location or args.role or display_flags):
        parser.error("--export-csv only writes the CSV files; it cannot be combined with other options")

    flt = Filters(
        days=args.days if args.days is not None else st["days"],
        experience=args.experience or st["experience"],
        min_salary_lpa=args.min_salary if args.min_salary is not None else st["min_salary"],
        exclude_missing=args.exclude_missing or st["exclude_missing"],
    )
    rel = Relevance(st["relevant"], st["exclude"], st["titles"] + ([args.role] if args.role else []))

    store = open_store()
    _DB = store
    if args.notify:
        return run_scheduled(args, st, flt, rel, store)
    if args.export_csv:
        if store is None:
            print("ERROR: --export-csv needs DATABASE_URL (the shared database).")
            return 2
        return cmd_export_csv(store, args.export_csv)
    if args.sync_csv:
        if store is None:
            print("ERROR: --sync-csv needs DATABASE_URL (the shared database) in .env.")
            return 2
        return cmd_sync_csv(store)

    display_only = args.show or (display_flags and not fetch_flags)

    def run_existing() -> int:
        if args.archive:
            return archive_jobs(args, rel)
        if display_only:
            return show_saved(args, st, flt, rel)
        return do_search(args, st, flt, rel)

    if store is None or (args.dry_run and not args.archive):
        return run_existing()
    sync_pull(store)
    rc = run_existing()
    if not (display_only or args.dry_run):
        sync_push(store)
    return rc


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nInterrupted.")
        sys.exit(130)
