"""Shared persistent job store.

One `jobs` table is the source of truth for job records, application status, archive bucket and
Telegram notification state. It is shared by the cloud scheduled run, the Telegram webhook and the
manual Mac run (which syncs it with the master CSV).

DATABASE_URL:
  postgresql://user:pass@host/db?sslmode=require   cloud (Neon, Supabase, ...); needs `psycopg`
  sqlite:///path/to/file.db                        local experiments and the test-suite

Every value is stored as TEXT (as in the CSV) so both back-ends behave the same.
Only portable SQL is used (`?` placeholders are rewritten to `%s` for Postgres).
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime, timezone

# Notification states (column telegram_notification_status)
N_PENDING, N_SENDING, N_SENT, N_FAILED = "pending", "sending", "sent", "failed"
N_GAVE_UP, N_BASELINE, N_MANUAL = "gave_up", "baseline", "manual"
RETRYABLE = (N_PENDING, N_FAILED)

# Columns that exist only in the database (never in the CSV).
DB_ONLY = [
    "bucket",                 # '' = master CSV, 'applied' / 'archived' = moved out of the master CSV
    "archived_date", "archive_reason",
    "status_updated_at", "status_source",   # UTC time + who changed the status (telegram / csv / ...)
    "exported_status", "exported_at",       # status last written to the CSV (for 3-way merge)
    "extra_json",                           # user-added CSV columns
    "telegram_message_id", "telegram_attempts", "telegram_last_error", "telegram_claimed_at",
    "updated_at",
]
# Fields the CSV must never overwrite once the job exists (tracking is owned by the database).
PROTECTED = {"job_id", "application_status", "first_seen_date", "first_seen_run",
             "telegram_notified_at", "telegram_notification_status"}


# Statuses that mean an application was sent. The first one records `applied_date` (kept in extra_json).
APPLIED_STATUSES = ("Applied", "Interview", "Offer")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class _Session:
    def __init__(self, conn, kind):
        self.conn, self.kind = conn, kind

    def _sql(self, sql):
        return sql.replace("?", "%s") if self.kind == "pg" else sql

    def q(self, sql, params=()):
        cur = self.conn.execute(self._sql(sql), tuple(params))
        return [dict(r) for r in cur.fetchall()]

    def x(self, sql, params=()) -> int:
        return self.conn.execute(self._sql(sql), tuple(params)).rowcount


class JobStore:
    def __init__(self, url: str, fields: list[str], history_fields: list[str]):
        url = (url or "").strip()
        if url.startswith(("postgres://", "postgresql://")):
            self.kind, self.url = "pg", url
        elif url.startswith("sqlite:///"):
            self.kind, self.url = "sqlite", url[len("sqlite:///"):]
        else:
            raise ValueError("DATABASE_URL must start with postgresql:// or sqlite:///")
        self.fields, self.history_fields = list(fields), list(history_fields)
        self.cols = self.fields + [c for c in DB_ONLY if c not in self.fields]
        self._init_schema()

    # ---- connections -------------------------------------------------------------------------
    def _open(self):
        if self.kind == "sqlite":
            conn = sqlite3.connect(self.url, isolation_level=None, timeout=30)
            conn.row_factory = sqlite3.Row
            return conn
        import psycopg                      # imported lazily: CSV-only users never need it
        from psycopg.rows import dict_row
        return psycopg.connect(self.url, autocommit=True, row_factory=dict_row, connect_timeout=20)

    @contextmanager
    def session(self, tx: bool = False):
        """A fresh connection per operation (serverless Postgres closes idle connections)."""
        conn = self._open()
        try:
            if tx and self.kind == "sqlite":
                conn.execute("BEGIN IMMEDIATE")
                try:
                    yield _Session(conn, self.kind)
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
            elif tx:
                with conn.transaction():
                    yield _Session(conn, self.kind)
            else:
                yield _Session(conn, self.kind)
        finally:
            conn.close()

    def _init_schema(self):
        cols = ", ".join(f"{c} TEXT NOT NULL DEFAULT ''" for c in self.cols if c != "job_id")
        hist = ", ".join(f"{c} TEXT NOT NULL DEFAULT ''" for c in self.history_fields if c != "run_id")
        with self.session() as s:
            s.x(f"CREATE TABLE IF NOT EXISTS jobs (job_id TEXT PRIMARY KEY, {cols})")
            s.x(f"CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, {hist}, origin TEXT NOT NULL DEFAULT '')")
            s.x("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL DEFAULT '')")

    # ---- reading -----------------------------------------------------------------------------
    def get(self, job_id: str):
        with self.session() as s:
            rows = s.q("SELECT * FROM jobs WHERE job_id = ?", (job_id,))
        return rows[0] if rows else None

    def all_jobs(self) -> list[dict]:
        with self.session() as s:
            return s.q("SELECT * FROM jobs ORDER BY first_seen_date, job_id")

    # ---- writing job content (search results / CSV absorb) ----------------------------------
    def save_rows(self, rows: list[dict], *, new_status: str, prefer_new: bool = True,
                  bucket_of=None) -> dict:
        """Insert unknown jobs (with `new_status` as their notification state) and refresh known ones.

        Never touches PROTECTED fields of existing jobs. Returns {"inserted": [...], "updated": n}.
        prefer_new=True: a non-empty incoming value replaces the stored one (fresh search results).
        prefer_new=False: incoming values only fill empty fields (a possibly stale CSV).
        """
        now = utc_now()
        inserted, updated = [], 0
        with self.session(tx=True) as s:
            known = {r["job_id"]: r for r in s.q("SELECT * FROM jobs")}
            for row in rows:
                jid = row["job_id"]
                extras = {k: v for k, v in row.items() if k not in self.fields and not k.startswith("_")
                          and k not in DB_ONLY and v}
                if jid not in known:
                    rec = {c: "" for c in self.cols}
                    rec.update({f: row.get(f, "") or "" for f in self.fields})
                    rec["application_status"] = rec["application_status"] or "Not Reviewed"
                    rec["telegram_notification_status"] = new_status
                    rec["telegram_notified_at"] = ""
                    rec["bucket"] = bucket_of(row) if bucket_of else ""
                    rec["exported_status"] = rec["application_status"] if new_status == N_BASELINE else ""
                    rec["extra_json"] = json.dumps(extras, ensure_ascii=False) if extras else ""
                    rec["updated_at"] = now
                    names = list(rec)
                    s.x(f"INSERT INTO jobs ({', '.join(names)}) VALUES ({', '.join('?' * len(names))}) "
                        "ON CONFLICT (job_id) DO NOTHING", [rec[n] for n in names])
                    inserted.append(jid)
                    continue
                old = known[jid]
                upd = {}
                for f in self.fields:
                    if f in PROTECTED:
                        continue
                    new, cur = row.get(f, "") or "", old.get(f, "") or ""
                    if f == "job_description":
                        if len(new) > len(cur):
                            upd[f] = new
                    elif f in ("last_seen_date", "last_seen_run"):
                        if new > cur:
                            upd[f] = new
                    elif f in ("source_portal", "matched_role"):
                        sep = ", " if f == "source_portal" else " | "
                        merged = _union_text(cur, new, "," if f == "source_portal" else "|", sep)
                        if merged != cur:
                            upd[f] = merged
                    elif f == "all_urls":
                        merged = " ".join(dict.fromkeys((cur + " " + new).split()))
                        if merged != cur:
                            upd[f] = merged
                    elif f == "dedupe_keys":
                        merged = "|".join(dict.fromkeys(k for k in (cur + "|" + new).split("|") if k))
                        if merged != cur:
                            upd[f] = merged
                    elif new and (prefer_new or not cur) and new != cur:
                        upd[f] = new
                if extras:
                    merged_x = {**(json.loads(old["extra_json"]) if old["extra_json"] else {}), **extras}
                    if json.dumps(merged_x, ensure_ascii=False) != old["extra_json"]:
                        upd["extra_json"] = json.dumps(merged_x, ensure_ascii=False)
                if upd:
                    upd["updated_at"] = now
                    sets = ", ".join(f"{k} = ?" for k in upd)
                    s.x(f"UPDATE jobs SET {sets} WHERE job_id = ?", [*upd.values(), jid])
                    updated += 1
        return {"inserted": inserted, "updated": updated}

    def set_fields(self, job_id: str, values: dict) -> None:
        values = {**values, "updated_at": utc_now()}
        sets = ", ".join(f"{k} = ?" for k in values)
        with self.session() as s:
            s.x(f"UPDATE jobs SET {sets} WHERE job_id = ?", [*values.values(), job_id])

    # ---- status / archive (used by Telegram and the CSV reconcile) ---------------------------
    def set_status(self, job_id: str, status: str, source: str) -> dict:
        """Idempotent. -> {"result": not_found|unchanged|updated, "row": row, "previous": old status}"""
        with self.session(tx=True) as s:
            rows = s.q("SELECT * FROM jobs WHERE job_id = ?", (job_id,))
            if not rows:
                return {"result": "not_found", "row": None, "previous": ""}
            row = rows[0]
            if row["application_status"] == status:
                return {"result": "unchanged", "row": row, "previous": status}
            now = utc_now()
            extras = json.loads(row["extra_json"]) if row["extra_json"] else {}
            if status in APPLIED_STATUSES and not extras.get("applied_date"):
                extras["applied_date"] = date.today().isoformat()
            extra_json = json.dumps(extras, ensure_ascii=False) if extras else ""
            s.x("UPDATE jobs SET application_status = ?, status_updated_at = ?, status_source = ?, "
                "extra_json = ?, updated_at = ? WHERE job_id = ?", (status, now, source, extra_json, now, job_id))
            new = dict(row, application_status=status, status_updated_at=now, status_source=source,
                       extra_json=extra_json)
            return {"result": "updated", "row": new, "previous": row["application_status"]}

    def archive_job(self, job_id: str, reason: str, today: str, source: str) -> dict:
        """Mark a job as archived (same effect as --archive: it leaves the master CSV at the next sync).
        The application status is left untouched."""
        with self.session(tx=True) as s:
            rows = s.q("SELECT * FROM jobs WHERE job_id = ?", (job_id,))
            if not rows:
                return {"result": "not_found", "row": None, "previous": ""}
            row = rows[0]
            if row["bucket"] == "archived":
                return {"result": "unchanged", "row": row, "previous": "archived"}
            now = utc_now()
            s.x("UPDATE jobs SET bucket = 'archived', archived_date = ?, archive_reason = ?, "
                "status_source = ?, updated_at = ? WHERE job_id = ?", (today, reason, source, now, job_id))
            return {"result": "updated", "row": dict(row, bucket="archived"), "previous": row["bucket"]}

    def mark_exported(self, pairs: list[tuple[str, str]], when: str) -> None:
        """Remember which status each job had in the CSV we just wrote/read (base for the 3-way merge)."""
        with self.session(tx=True) as s:
            for job_id, status in pairs:
                s.x("UPDATE jobs SET exported_status = ?, exported_at = ? WHERE job_id = ?",
                    (status, when, job_id))

    def set_bucket(self, job_id: str, bucket: str, archived_date: str, reason: str) -> None:
        self.set_fields(job_id, {"bucket": bucket, "archived_date": archived_date, "archive_reason": reason})

    # ---- Telegram notification state ---------------------------------------------------------
    def notification_candidates(self, max_attempts: int, stale_before: str) -> list[dict]:
        """Jobs still waiting for a Telegram message: open, unreviewed, pending/failed (or a 'sending'
        claim that went stale, e.g. the run crashed). Status/bucket are re-checked in claim()."""
        with self.session() as s:
            rows = s.q("SELECT * FROM jobs WHERE bucket = '' AND application_status = 'Not Reviewed' "
                       "AND telegram_notification_status IN ('pending', 'failed', 'sending')")
        out = []
        for r in rows:
            if r["telegram_notification_status"] == N_SENDING and r["telegram_claimed_at"] >= stale_before:
                continue
            if int(r["telegram_attempts"] or 0) >= max_attempts:
                continue
            out.append(r)
        return out

    def claim(self, job_id: str, stale_before: str) -> bool:
        """Atomically take a job for sending. False if someone else holds it, it was already sent, or
        it was meanwhile applied/archived (so a tap on a button always wins over a queued message)."""
        with self.session() as s:
            n = s.x("UPDATE jobs SET telegram_notification_status = 'sending', telegram_claimed_at = ? "
                    "WHERE job_id = ? AND bucket = '' AND application_status = 'Not Reviewed' AND "
                    "(telegram_notification_status IN ('pending', 'failed') OR "
                    "(telegram_notification_status = 'sending' AND telegram_claimed_at < ?))",
                    (utc_now(), job_id, stale_before))
        return n == 1

    def mark_sent(self, job_id: str, message_id, notified_at: str) -> None:
        with self.session() as s:
            s.x("UPDATE jobs SET telegram_notification_status = 'sent', telegram_notified_at = ?, "
                "telegram_message_id = ?, telegram_last_error = '', updated_at = ? WHERE job_id = ?",
                (notified_at, str(message_id or ""), utc_now(), job_id))

    def mark_failed(self, job_id: str, error: str, max_attempts: int) -> str:
        with self.session(tx=True) as s:
            rows = s.q("SELECT telegram_attempts FROM jobs WHERE job_id = ?", (job_id,))
            attempts = int(rows[0]["telegram_attempts"] or 0) + 1 if rows else 1
            state = N_GAVE_UP if attempts >= max_attempts else N_FAILED
            s.x("UPDATE jobs SET telegram_notification_status = ?, telegram_attempts = ?, "
                "telegram_last_error = ?, updated_at = ? WHERE job_id = ?",
                (state, str(attempts), error[:300], utc_now(), job_id))
        return state

    def release_claim(self, job_id: str) -> None:
        """Put a claimed job back to pending without counting an attempt (run stopped before sending)."""
        with self.session() as s:
            s.x("UPDATE jobs SET telegram_notification_status = 'pending' WHERE job_id = ? "
                "AND telegram_notification_status = 'sending'", (job_id,))

    # ---- runs + key/value --------------------------------------------------------------------
    def add_run(self, entry: dict, origin: str) -> None:
        names = ["run_id", *[h for h in self.history_fields if h != "run_id"], "origin"]
        vals = [str(entry.get(n, "")) for n in names[:-1]] + [origin]
        with self.session() as s:
            s.x(f"INSERT INTO runs ({', '.join(names)}) VALUES ({', '.join('?' * len(names))}) "
                "ON CONFLICT (run_id) DO NOTHING", vals)

    def get_kv(self, key: str, default: str = "") -> str:
        with self.session() as s:
            rows = s.q("SELECT v FROM kv WHERE k = ?", (key,))
        return rows[0]["v"] if rows else default

    def set_kv(self, key: str, value: str) -> None:
        with self.session() as s:
            s.x("INSERT INTO kv (k, v) VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v", (key, value))


def _union_text(a: str, b: str, split: str, join: str) -> str:
    seen, out = set(), []
    for x in (a + split + b).split(split):
        x = x.strip()
        if x and x.lower() not in seen:
            seen.add(x.lower())
            out.append(x)
    return join.join(out)
