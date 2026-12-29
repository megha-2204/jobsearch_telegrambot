"""Tests for the shared database, Telegram notifications, status buttons and CSV sync.

Run:  python -m unittest discover -s tests -v
Telegram is replaced by FakeTG (no network). The shared database is a temporary SQLite file.
Real Postgres, the real Telegram API and the cloud deployment are NOT exercised here.
"""
import io, json, os, sys, tempfile, time, unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_fetch_jobs import T, NAUKRI, LINKEDIN, mkrow, write_master, read, fj, ROOT  # noqa: E402
import telegram_bot as tb  # noqa: E402
from jobstore import JobStore, _Session  # noqa: E402

TelegramClient = tb.TelegramClient
TOKEN, CHAT, ME = "123456:SECRET-TOKEN-VALUE", "555", 555


def li(n, title="Python Data Engineer", company=None):
    return {"title": title, "company": company or f"Company{n}", "location": "Chennai, Tamil Nadu",
            "description": f"Spark SQL ETL pipelines number {n}", "postedAt": "2026-12-05",
            "jobUrl": f"https://www.linkedin.com/jobs/view/data-engineer-{3900000000 + n}"}


class FakeTG:
    def __init__(self):
        self.sent, self.answers, self.edits, self.docs = [], [], [], []
        self.fail_all, self.fail_once = False, set()
        self.n = 0

    def __call__(self, token):                 # stands in for the TelegramClient class
        return self

    def send_message(self, chat_id, text, reply_markup=None, parse_mode=None):
        if self.fail_all:
            raise tb.TelegramError("sendMessage: 502 boom")
        for t in list(self.fail_once):
            if t in text:
                self.fail_once.discard(t)
                raise tb.TelegramError("sendMessage: 502 boom")
        self.n += 1
        self.sent.append({"chat": chat_id, "text": text, "markup": reply_markup, "mode": parse_mode})
        return 1000 + self.n

    def send_document(self, chat_id, filename, content, caption=""):
        if self.fail_all:
            raise tb.TelegramError("sendDocument: 502 boom")
        self.docs.append((filename, content, caption))

    def answer_callback(self, cid, text="", alert=False):
        self.answers.append((cid, text, alert))

    def edit_reply_markup(self, chat_id, message_id, markup):
        self.edits.append((chat_id, message_id, markup))

    def get_updates(self, offset=0):
        return []

    def jobs(self):                            # only the job messages (not confirmations/notices)
        return [m for m in self.sent if m["text"].startswith("<b>New Job Found")]

    def notices(self):
        return [m["text"] for m in self.sent if not m["text"].startswith("<b>New Job Found")]


class S(T):
    ENV = ("DATABASE_URL", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "TELEGRAM_ENABLED", "TELEGRAM_NOTIFY_NO_NEW",
           "TELEGRAM_NOTIFY_ERRORS", "TELEGRAM_SEND_DELAY_SECS", "TELEGRAM_ALLOWED_USER_IDS", "TIMEZONE", "TZ",
           "TELEGRAM_NOTIFY_MANUAL_FINDS", "TELEGRAM_UPDATE_MODE", "JOB_TITLES",
           "RAPIDAPI_KEY", "BACKUP_SOURCES", "JSEARCH_MAX_REQUESTS_PER_RUN", "JOBSPY_SITES")

    def setUp(self):
        super().setUp()
        for k in self.ENV:
            os.environ.pop(k, None)
        self.db_path = Path(self.tmp.name) / "shared.db"
        self.tg = FakeTG()
        p = mock.patch.object(tb, "TelegramClient", self.tg)
        p.start(); self.addCleanup(p.stop)
        self.items = {"naukri": [], "linkedin": []}
        self.calls = []

        def fake(ctx, source, run_input):
            self.calls.append(source)
            v = self.items.get(source, [])
            if isinstance(v, Exception):
                raise v
            return list(v)
        p = mock.patch.object(fj, "run_actor", side_effect=fake)
        p.start(); self.addCleanup(p.stop)
        self.addCleanup(self._clean_env)

    def _clean_env(self):
        for k in self.ENV:
            os.environ.pop(k, None)
        if hasattr(time, "tzset"):
            time.tzset()

    @property
    def cloud_env(self):
        return {"DATABASE_URL": f"sqlite:///{self.db_path}", "APIFY_TOKEN": "t", "JOB_TITLES": "Data Engineer",
                "TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_CHAT_ID": CHAT, "TELEGRAM_SEND_DELAY_SECS": "0"}

    @property
    def mac_env(self):                         # manual runs: database yes, Telegram settings NOT present
        return {"DATABASE_URL": f"sqlite:///{self.db_path}", "APIFY_TOKEN": "t", "JOB_TITLES": "Data Engineer"}

    def notify(self, *extra, env=None):
        os.environ.update(env or self.cloud_env)
        return self.main("--notify", "--summary-only", *extra)

    def manual(self, *argv, env=None):
        for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"):
            os.environ.pop(k, None)
        os.environ.update(env or self.mac_env)
        return self.main(*argv)

    def store(self):
        return JobStore(f"sqlite:///{self.db_path}", fj.FIELDS, fj.HISTORY_FIELDS)

    def cfg(self, **kw):
        c = tb.load_config({"TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_CHAT_ID": CHAT})
        for k, v in kw.items():
            setattr(c, k, v)
        return c

    def cb(self, data, user=ME, chat=ME, mid=77):
        return {"update_id": 1, "callback_query": {"id": "cbq1", "from": {"id": user}, "data": data,
                                                     "message": {"message_id": mid, "chat": {"id": chat}}}}

    def tap(self, job_id, code, **kw):
        return tb.handle_update(self.cb(f"js:{code}:{job_id}", **kw), self.store(), self.tg, self.cfg())

    def one_job(self):
        self.items["linkedin"] = [li(1, "Python Data Engineer", "ABC Technologies")]
        code, out = self.notify()
        self.assertEqual(code, 0, out)
        return self.store().all_jobs()[0]


# =============================================================================== scheduled (Mode A)
class Scheduled(S):
    def test_01_first_run_sends_with_link_and_buttons(self):
        self.items["linkedin"] = [li(1), li(2)]
        code, out = self.notify()
        self.assertEqual(code, 0, out)
        msgs = self.tg.jobs()
        self.assertEqual(len(msgs), 2)
        m = msgs[0]
        self.assertEqual(m["mode"], "HTML")
        self.assertIn('<a href="https://www.linkedin.com/jobs/view/', m["text"])
        labels = [b["text"] for row in m["markup"]["inline_keyboard"] for b in row]
        self.assertEqual(labels, ["Interested", "Saved", "Applied", "Rejected", "Archived"])
        for row in self.store().all_jobs():
            self.assertEqual(row["telegram_notification_status"], "sent")
            self.assertTrue(row["telegram_notified_at"].endswith("+05:30"), row["telegram_notified_at"])
            self.assertEqual(row["application_status"], "Not Reviewed")          # sending never changes status

    def test_02_03_second_run_sends_only_new(self):
        self.items["linkedin"] = [li(1), li(2)]
        self.notify()
        self.assertEqual(len(self.tg.jobs()), 2)
        self.tg.sent.clear()
        self.items["linkedin"] = [li(1), li(2), li(3)]
        code, _ = self.notify()
        self.assertEqual(code, 0)
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Company3", self.tg.jobs()[0]["text"])
        self.assertEqual(self.tg.notices(), [])
        self.tg.sent.clear()
        self.notify()                                       # nothing changed -> nothing re-sent
        self.assertEqual(self.tg.jobs(), [])

    def test_04_no_new_jobs_message_and_toggle(self):
        self.items["linkedin"] = [li(1)]
        self.notify(); self.tg.sent.clear()
        self.notify()
        self.assertEqual(self.tg.notices(), ["No new jobs since the last run."])
        self.tg.sent.clear()
        self.notify(env={**self.cloud_env, "TELEGRAM_NOTIFY_NO_NEW": "false"})
        self.assertEqual(self.tg.sent, [])

    def test_05_06_no_csv_created_and_master_untouched(self):
        self.items["linkedin"] = [li(1)]
        self.manual("--summary-only")                       # makes the master CSV via the manual workflow
        before = fj.MASTER_CSV.read_bytes()
        hist = fj.HISTORY_CSV.read_bytes()
        mtime = fj.MASTER_CSV.stat().st_mtime_ns
        self.items["linkedin"] = [li(1), li(9)]
        code, _ = self.notify()
        self.assertEqual(code, 0)
        self.assertEqual(fj.MASTER_CSV.read_bytes(), before)
        self.assertEqual(fj.MASTER_CSV.stat().st_mtime_ns, mtime)
        self.assertEqual(fj.HISTORY_CSV.read_bytes(), hist)       # no per-run history CSV either
        self.assertEqual(sorted(p.name for p in Path(self.tmp.name).glob("*.csv")),
                         ["jobs_raw.csv", "search_history.csv"])  # nothing new, nothing attached
        self.assertTrue(all("document" not in m for m in self.tg.sent))

    def test_07_08_applied_and_archived_are_excluded(self):
        rows = [mkrow("Data Engineer", "Not Reviewed", f"C{i}", f"https://x.com/{i}") for i in range(4)]
        st = self.store()
        st.save_rows(rows, new_status="pending")
        st.set_status(rows[1]["job_id"], "Applied", "csv")
        st.archive_job(rows[2]["job_id"], "test", "2026-12-06", "csv")
        st.set_status(rows[3]["job_id"], "Interested", "csv")
        code, _ = self.notify()
        self.assertEqual(code, 0)
        self.assertEqual([("C0" in m["text"]) for m in self.tg.jobs()], [True])
        self.assertEqual(len(self.tg.jobs()), 1)

    def test_09_failure_keeps_job_pending_and_retries(self):
        self.items["linkedin"] = [li(1)]
        self.tg.fail_all = True
        code, out = self.notify()
        self.assertEqual(code, 3)
        row = self.store().all_jobs()[0]
        self.assertEqual(row["telegram_notification_status"], "failed")
        self.assertEqual(row["telegram_notified_at"], "")
        self.assertEqual(row["telegram_attempts"], "1")
        self.assertNotIn(TOKEN, out)
        self.assertNotIn(TOKEN, Path(fj.ERROR_LOG).read_text())
        self.tg.fail_all = False
        code, _ = self.notify()
        self.assertEqual(code, 0)
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertEqual(self.store().all_jobs()[0]["telegram_notification_status"], "sent")

    def test_10_partial_failure_does_not_resend_successes(self):
        self.items["linkedin"] = [li(1), li(2), li(3)]
        self.tg.fail_once = {"Company2"}
        code, _ = self.notify()
        self.assertEqual(code, 3)
        self.assertEqual(len(self.tg.jobs()), 2)
        states = {r["company"]: r["telegram_notification_status"] for r in self.store().all_jobs()}
        self.assertEqual(states, {"Company1": "sent", "Company2": "failed", "Company3": "sent"})
        self.tg.sent.clear()
        code, _ = self.notify()
        self.assertEqual(code, 0)
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Company2", self.tg.jobs()[0]["text"])

    def test_gives_up_after_max_attempts_and_stops_after_repeated_failures(self):
        self.items["linkedin"] = [li(1)]
        self.tg.fail_all = True
        env = {**self.cloud_env, "TELEGRAM_MAX_ATTEMPTS": "2"}
        self.notify(env=env); self.notify(env=env)
        self.assertEqual(self.store().all_jobs()[0]["telegram_notification_status"], "gave_up")
        os.environ.pop("TELEGRAM_MAX_ATTEMPTS", None)
        # breaker: with 5 pending jobs and Telegram down, only 3 are attempted
        st = self.store()
        st.save_rows([mkrow("Data Engineer", "Not Reviewed", f"B{i}", f"https://y.com/{i}") for i in range(5)],
                     new_status="pending")
        self.items["linkedin"] = []
        self.notify()
        attempts = sorted(r["telegram_attempts"] for r in self.store().all_jobs() if r["company"].startswith("B"))
        self.assertEqual(attempts, ["", "", "1", "1", "1"])

    def test_stale_sending_claim_is_retried_but_fresh_claim_is_not(self):
        st = self.store()
        r = mkrow("Data Engineer", "Not Reviewed", "Z", "https://z.com/1")
        st.save_rows([r], new_status="pending")
        stale = (datetime.utcnow() - timedelta(minutes=30)).isoformat(timespec="seconds")
        self.assertTrue(st.claim(r["job_id"], stale))                        # first claim wins
        self.assertFalse(st.claim(r["job_id"], stale))                       # concurrent run cannot double-send
        st.set_fields(r["job_id"], {"telegram_claimed_at": "2000-01-01T00:00:00"})
        self.assertTrue(st.claim(r["job_id"], stale))                        # crashed run: claim went stale

    def test_not_applicable_dry_run_and_disabled_and_missing_settings(self):
        self.items["linkedin"] = [li(1)]
        code, out = self.notify("--dry-run")
        self.assertEqual((code, self.tg.sent, self.store().all_jobs()), (0, [], []))
        code, out = self.notify(env={**self.cloud_env, "TELEGRAM_ENABLED": "false"})
        self.assertEqual(code, 0); self.assertIn("skipped", out); self.assertEqual(self.calls, [])
        os.environ.pop("TELEGRAM_BOT_TOKEN"); os.environ.pop("TELEGRAM_ENABLED")
        code, out = self.main("--notify")
        self.assertEqual(code, 2); self.assertIn("TELEGRAM_BOT_TOKEN is missing", out)
        for k in ("DATABASE_URL",):
            os.environ.pop(k)
        os.environ["TELEGRAM_BOT_TOKEN"] = TOKEN
        code, out = self.main("--notify")
        self.assertEqual(code, 2); self.assertIn("DATABASE_URL", out)

    def test_13_source_failure_still_returns_other_jobs_and_flags_incomplete(self):
        self.items["linkedin"] = RuntimeError("portal down")
        self.items["naukri"] = [NAUKRI]
        code, out = self.notify("--sources", "naukri,linkedin")
        self.assertEqual(code, 1, out)                                 # 1 = search had warnings
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Acme", self.tg.jobs()[0]["text"])

    def test_13b_incomplete_search_with_no_jobs_does_not_claim_no_new_jobs(self):
        self.items["linkedin"] = RuntimeError("portal down")
        code, _ = self.notify("--sources", "linkedin")
        self.assertEqual(code, 1)
        self.assertEqual(len(self.tg.notices()), 1)
        self.assertNotIn("No new jobs since", self.tg.notices()[0])
        self.assertIn("incomplete", self.tg.notices()[0])

    def test_13c_every_run_searches_chennai_and_bangalore_fully(self):
        stages, limits = [], set()
        real, real_input = fj.run_stage, fj.build_input

        def spy(ctx, loc_key, *a, **k):
            stages.append(loc_key)
            return real(ctx, loc_key, *a, **k)

        def spy_input(source, title, loc_key, limit, days):
            limits.add((loc_key, limit))
            return real_input(source, title, loc_key, limit, days)
        self.items["linkedin"] = [li(n) for n in range(1, 9)]           # plenty of jobs elsewhere
        with mock.patch.object(fj, "run_stage", spy), mock.patch.object(fj, "build_input", spy_input):
            self.notify()
        self.assertEqual(stages, ["Chennai", "Bangalore"])
        self.assertEqual(limits, {("Chennai", 25), ("Bangalore", 25)})

    def test_scheduled_run_keeps_in_database_what_it_found_when_telegram_is_down(self):
        self.items["linkedin"] = [li(1)]
        self.tg.fail_all = True
        self.notify()
        self.assertEqual(len(self.store().all_jobs()), 1)
        self.assertEqual(self.store().all_jobs()[0]["first_seen_run"], self.store().all_jobs()[0]["last_seen_run"])

    def test_first_seen_run_never_overwritten_and_last_seen_run_moves(self):
        self.items["linkedin"] = [li(1)]
        self.notify()
        a = self.store().all_jobs()[0]
        time.sleep(1.1)
        self.notify()
        b = self.store().all_jobs()[0]
        self.assertEqual(a["first_seen_run"], b["first_seen_run"])
        self.assertGreater(b["last_seen_run"], a["last_seen_run"])
        self.assertEqual(len(self.store().all_jobs()), 1)

    def test_16_timezone_is_ist_for_scheduled_runs(self):
        self.items["linkedin"] = []
        self.notify()
        self.assertEqual(os.environ["TZ"], "Asia/Kolkata")
        self.assertEqual(datetime.now().astimezone().utcoffset(), timedelta(hours=5, minutes=30))
        with self.assertRaises(SystemExit):
            os.environ["TIMEZONE"] = "Mars/Olympus"
            fj.apply_timezone()

    def test_runs_are_recorded_in_the_shared_database(self):
        self.items["linkedin"] = [li(1)]
        self.notify()
        with self.store().session() as s:
            runs = s.q("SELECT origin, new_jobs FROM runs")
        self.assertEqual(runs, [{"origin": "cloud", "new_jobs": "1"}])


# =============================================================================== manual (Mode B)
class Manual(S):
    def test_11_12_manual_run_updates_one_csv_never_calls_telegram_and_needs_no_credentials(self):
        self.items["linkedin"] = [li(1)]
        code, out = self.manual("--summary-only")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.tg.sent, [])
        rows = read(fj.MASTER_CSV)
        self.assertEqual(len(rows), 1)
        self.assertIn("Spark SQL ETL", rows[0]["job_description"])
        self.assertEqual(rows[0]["telegram_notification_status"], "manual")    # exported tracking column
        self.items["linkedin"] = [li(1), li(2)]
        self.manual("--summary-only")
        self.assertEqual(len(read(fj.MASTER_CSV)), 2)
        self.assertEqual(sorted(p.name for p in Path(self.tmp.name).glob("*.csv")),
                         ["jobs_raw.csv", "search_history.csv"])               # still one master CSV
        self.assertEqual(self.tg.sent, [])

    def test_manual_run_without_database_is_unchanged_csv_only(self):
        self.items["linkedin"] = [li(1)]
        code, out = self.manual("--summary-only", env={"APIFY_TOKEN": "t", "JOB_TITLES": "Data Engineer",
                                                       "DATABASE_URL": ""})
        self.assertEqual(code, 0); self.assertNotIn("Shared database", out)
        self.assertFalse(self.db_path.exists())

    def test_manual_finds_are_not_sent_later_by_default(self):
        self.items["linkedin"] = [li(1)]
        self.manual("--summary-only")
        self.items["linkedin"] = [li(1), li(2)]
        self.notify()
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Company2", self.tg.jobs()[0]["text"])

    def test_manual_finds_can_be_sent_when_configured(self):
        self.items["linkedin"] = [li(1)]
        self.manual("--summary-only", env={**self.mac_env, "TELEGRAM_NOTIFY_MANUAL_FINDS": "true"})
        os.environ.pop("TELEGRAM_NOTIFY_MANUAL_FINDS")
        self.notify()
        self.assertEqual(len(self.tg.jobs()), 1)

    def test_existing_csv_jobs_are_baselined_not_flooded_to_telegram(self):
        self.items["linkedin"] = [li(1), li(2)]
        self.manual("--summary-only", env={"APIFY_TOKEN": "t", "JOB_TITLES": "Data Engineer", "DATABASE_URL": ""})              # life before the cloud setup
        self.manual("--sync-csv")                                               # one-time import
        self.assertEqual({r["telegram_notification_status"] for r in self.store().all_jobs()}, {"baseline"})
        self.items["linkedin"] = [li(1), li(2), li(3)]
        self.notify()
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Company3", self.tg.jobs()[0]["text"])

    def test_17_existing_statuses_and_extra_columns_survive_sync(self):
        write_master([mkrow("Data Engineer", "Interested", "A", "https://x.com/1"),
                      mkrow("ETL Developer", "Interview", "B", "https://x.com/2", my_notes="call Monday"),
                      mkrow("Cloud Data Engineer", "Rejected", "C", "https://x.com/3")], extra=["my_notes"])
        before = {r["company"]: r["application_status"] for r in read(fj.MASTER_CSV)}
        code, out = self.manual("--sync-csv")
        self.assertEqual(code, 0, out)
        after = read(fj.MASTER_CSV)
        self.assertEqual({r["company"]: r["application_status"] for r in after}, before)
        self.assertEqual([r["my_notes"] for r in after if r["company"] == "B"], ["call Monday"])
        self.assertEqual(len(after), 3)
        self.assertEqual({r["application_status"] for r in self.store().all_jobs()}, set(before.values()))
        self.assertTrue(fj.MASTER_CSV.with_suffix(".csv.bak").exists())

    def test_sync_csv_needs_database_and_rejects_other_options(self):
        code, out = self.manual("--sync-csv", env={"DATABASE_URL": ""})
        self.assertEqual(code, 2); self.assertIn("DATABASE_URL", out)
        self.assertEqual(self.main("--sync-csv", "--show")[0], 2)               # argparse error
        self.assertEqual(self.main("--notify", "--archive")[0], 2)

    def test_csv_status_edit_flows_to_database(self):
        self.items["linkedin"] = [li(1)]
        self.manual("--summary-only")
        rows = read(fj.MASTER_CSV)
        rows[0]["application_status"] = "Interview"
        fj.atomic_write_csv(fj.MASTER_CSV, list(rows[0].keys()), rows)
        self.manual("--sync-csv")
        self.assertEqual(self.store().all_jobs()[0]["application_status"], "Interview")
        self.manual("--summary-only")                                          # a later search keeps it
        self.assertEqual(read(fj.MASTER_CSV)[0]["application_status"], "Interview")

    def test_filters_show_and_archive_still_work_with_database(self):
        write_master([mkrow("Data Engineer", "Applied", "A", "https://x.com/1"),
                      mkrow("ETL Developer", "Interested", "B", "https://x.com/2"),
                      mkrow("Sales Executive", "Not Reviewed", "D", "https://x.com/4")])
        self.manual("--sync-csv")
        code, out = self.manual("--status", "Interested")
        self.assertEqual(code, 0); self.assertIn("ETL Developer", out); self.assertNotIn("Sales Executive", out)
        code, out = self.manual("--archive")
        self.assertEqual(code, 0, out)
        self.assertEqual([r["company"] for r in read(fj.MASTER_CSV)], ["B"])
        self.assertEqual([r["company"] for r in read(fj.APPLIED_CSV)], ["A"])
        self.assertEqual([r["company"] for r in read(fj.ARCHIVE_CSV)], ["D"])
        buckets = {r["company"]: r["bucket"] for r in self.store().all_jobs()}
        self.assertEqual(buckets, {"A": "applied", "B": "", "D": "archived"})
        self.assertEqual(self.tg.sent, [])

    def test_archived_job_is_not_readded_or_notified_by_cloud_run(self):
        self.items["linkedin"] = [li(1)]
        job = self.one_job()
        self.tap(job["job_id"], "X")
        self.tg.sent.clear()
        self.notify()                                                       # found again by the search
        self.assertEqual(self.tg.jobs(), [])
        self.assertEqual(len(self.store().all_jobs()), 1)
        self.assertEqual(self.store().all_jobs()[0]["bucket"], "archived")


# =============================================================================== Telegram buttons
class Buttons(S):
    def test_applied_updates_record_confirms_and_excludes_future_notifications(self):
        job = self.one_job()
        res = self.tap(job["job_id"], "A")
        self.assertEqual(res["action"], "updated")
        row = self.store().get(job["job_id"])
        self.assertEqual((row["application_status"], row["status_source"]), ("Applied", "telegram"))
        self.assertEqual(self.tg.sent[-1]["text"],
                         "Application status updated: Python Data Engineer – ABC Technologies → Applied")
        ticked = [b["text"] for r in self.tg.edits[-1][2]["inline_keyboard"] for b in r]
        self.assertIn("✅ Applied", ticked)
        self.tg.sent.clear()
        self.items["linkedin"] = [li(1, "Python Data Engineer", "ABC Technologies"), li(2)]
        self.notify()
        self.assertEqual(len(self.tg.jobs()), 1)                       # only the new job
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")

    def test_each_status_button_is_stored(self):
        job = self.one_job()
        for code, status in (("I", "Interested"), ("S", "Saved"), ("R", "Rejected"), ("A", "Applied")):
            self.assertEqual(self.tap(job["job_id"], code)["action"], "updated")
            self.assertEqual(self.store().get(job["job_id"])["application_status"], status)
        self.assertEqual(len(self.store().all_jobs()), 1)

    def test_archived_button_uses_archive_flow_and_keeps_status(self):
        job = self.one_job()
        self.assertEqual(self.tap(job["job_id"], "X")["action"], "updated")
        row = self.store().get(job["job_id"])
        self.assertEqual((row["bucket"], row["application_status"]), ("archived", "Not Reviewed"))
        self.assertIn("archived_jobs.csv", self.tg.sent[-1]["text"])
        self.manual("--sync-csv")
        self.assertEqual(read(fj.MASTER_CSV), [])
        arch = read(fj.ARCHIVE_CSV)
        self.assertEqual((len(arch), arch[0]["archive_reason"]), (1, "Archived via Telegram"))

    def test_reselecting_a_status_after_archive_keeps_job_archived(self):
        job = self.one_job()
        self.tap(job["job_id"], "X"); self.tap(job["job_id"], "I")
        row = self.store().get(job["job_id"])
        self.assertEqual((row["bucket"], row["application_status"]), ("archived", "Interested"))

    def test_unauthorized_user_and_wrong_chat_are_rejected(self):
        job = self.one_job()
        n = len(self.tg.sent)
        for kw in ({"user": 999}, {"chat": -100123}):
            res = self.tap(job["job_id"], "A", **kw)
            self.assertEqual(res["action"], "unauthorized")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Not Reviewed")
        self.assertEqual(len(self.tg.sent), n)
        self.assertTrue(all(a[2] for a in self.tg.answers[-2:]))      # shown as an alert to the stranger

    def test_repeated_clicks_are_idempotent(self):
        job = self.one_job()
        self.tap(job["job_id"], "A")
        n_msgs = len(self.tg.sent)
        for _ in range(3):
            self.assertEqual(self.tap(job["job_id"], "A")["action"], "unchanged")
        self.assertEqual(len(self.tg.sent), n_msgs)                    # no repeated confirmations
        self.assertEqual(len(self.store().all_jobs()), 1)
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")

    def test_garbage_unknown_job_and_non_callback_updates_change_nothing(self):
        job = self.one_job()
        for data in ("", "js:Z:abc", "js:A", "other:A:" + job["job_id"], "js:A:" + "x" * 5):
            res = tb.handle_update(self.cb(data), self.store(), self.tg, self.cfg())
            self.assertIn(res["action"], ("invalid", "not_found"))
        self.assertEqual(tb.handle_update({"message": {"text": "hi"}}, self.store(), self.tg, self.cfg())["action"], "ignored")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Not Reviewed")
        self.assertEqual(len(self.store().all_jobs()), 1)

    def test_status_is_saved_even_if_telegram_replies_fail(self):
        job = self.one_job()

        class Down(FakeTG):
            def answer_callback(self, *a, **k): raise tb.TelegramError("down")
            def edit_reply_markup(self, *a, **k): raise tb.TelegramError("down")
            def send_message(self, *a, **k): raise tb.TelegramError("down")
        res = tb.handle_update(self.cb(f"js:A:{job['job_id']}"), self.store(), Down(), self.cfg())
        self.assertEqual(res["action"], "updated")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")

    def test_18_telegram_status_reaches_master_csv_after_sync(self):
        job = self.one_job()
        self.manual("--sync-csv")
        self.assertEqual(read(fj.MASTER_CSV)[0]["application_status"], "Not Reviewed")
        self.tap(job["job_id"], "A")
        self.assertEqual(read(fj.MASTER_CSV)[0]["application_status"], "Not Reviewed")   # not until you sync
        code, _ = self.manual("--sync-csv")
        self.assertEqual(code, 0)
        rows = read(fj.MASTER_CSV)
        self.assertEqual((len(rows), rows[0]["application_status"]), (1, "Applied"))
        self.assertEqual(rows[0]["telegram_notification_status"], "sent")
        self.assertEqual(rows[0]["job_id"], job["job_id"])
        self.manual("--archive")                                                         # existing rule: Applied moves
        self.assertEqual([r["application_status"] for r in read(fj.APPLIED_CSV)], ["Applied"])

    def test_cloud_status_survives_a_manual_search_run(self):
        job = self.one_job()
        self.manual("--sync-csv")
        self.tap(job["job_id"], "I")
        self.items["linkedin"] = [li(1, "Python Data Engineer", "ABC Technologies")]
        self.manual("--summary-only")                # pull brings Interested in, search keeps it, push is a no-op
        self.assertEqual(read(fj.MASTER_CSV)[0]["application_status"], "Interested")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Interested")

    def test_status_changed_in_cloud_during_a_manual_run_is_not_overwritten(self):
        job = self.one_job()
        self.manual("--sync-csv")
        real = fj.do_search

        def search_then_tap(*a, **k):
            rc = real(*a, **k)
            self.tap(job["job_id"], "A")             # you tap Applied on your phone while the Mac is searching
            return rc
        self.items["linkedin"] = [li(1, "Python Data Engineer", "ABC Technologies")]
        with mock.patch.object(fj, "do_search", search_then_tap):
            self.manual("--summary-only")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")
        self.manual("--sync-csv")
        self.assertEqual(read(fj.MASTER_CSV)[0]["application_status"], "Applied")

    def test_conflict_newer_change_wins(self):
        job = self.one_job()
        self.manual("--sync-csv")
        rows = read(fj.MASTER_CSV); rows[0]["application_status"] = "Saved"
        fj.atomic_write_csv(fj.MASTER_CSV, list(rows[0].keys()), rows)          # you edit the CSV...
        self.tap(job["job_id"], "A")                                            # ...and tap on the phone
        future = time.time() + 120                                              # CSV saved after the tap
        os.utime(fj.MASTER_CSV, (future, future))
        self.manual("--sync-csv")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Saved")
        # reverse order: tap is newer than the CSV edit
        self.tap(job["job_id"], "R")
        rows = read(fj.MASTER_CSV); rows[0]["application_status"] = "Interview"
        fj.atomic_write_csv(fj.MASTER_CSV, list(rows[0].keys()), rows)
        past = time.time() - 3600
        os.utime(fj.MASTER_CSV, (past, past))
        self.tap(job["job_id"], "A")
        self.manual("--sync-csv")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")

    def test_reconcile_status_rules(self):
        r = fj.reconcile_status
        self.assertEqual(r("A", "A", "x", "", ""), "A")
        self.assertEqual(r("x", "B", "x", "", ""), "B")        # only the database moved
        self.assertEqual(r("C", "x", "x", "", ""), "C")        # only the CSV moved
        self.assertEqual(r("C", "B", "x", "2026-01-02", "2026-01-03"), "C")
        self.assertEqual(r("C", "B", "x", "2026-01-04", "2026-01-03"), "B")

    def test_buttons_after_applying_offer_next_stages(self):
        labels = lambda cur: [b["text"] for r in tb.keyboard("j", cur)["inline_keyboard"] for b in r]
        self.assertNotIn("Interview", labels(None))
        self.assertEqual(labels("A"), ["✅ Applied", "Interview", "Offer", "Rejected", "Archived"])
        self.assertIn("✅ Interview", labels("N"))

    def msg(self, text, user=ME, chat=ME):
        return tb.handle_update({"update_id": 2, "message": {"text": text, "from": {"id": user}, "chat": {"id": chat}}},
                                self.store(), self.tg, self.cfg())

    def sheet(self, content):
        import openpyxl
        return openpyxl.load_workbook(io.BytesIO(content)).active

    def test_report_records_every_button_under_run_headings(self):
        self.items["linkedin"] = [li(n) for n in range(1, 8)]
        self.notify()
        ids = [j["job_id"] for j in self.store().all_jobs()]
        for n, jid in enumerate(ids):                                  # 4 from 8 AM, 3 from 4 PM
            t = datetime(2026, 12, 29, 8 if n < 4 else 16, n).astimezone().isoformat(timespec="seconds")
            self.store().set_fields(jid, {"telegram_notified_at": t})
        for jid, code in zip(ids, "ISARXA"):                           # the 7th job is not tapped
            self.tap(jid, code)
        self.assertEqual(self.msg("/report")["action"], "report")
        name, content, caption = self.tg.docs[-1]
        self.assertEqual(name, "job_tracker.xlsx")
        self.assertIn("6 jobs recorded", caption)
        col = [c.value for c in self.sheet(content)["A"]]
        self.assertEqual(col[1], "Jobs sent on 29 Dec 2026, 04:04 PM  (2 recorded)")
        self.assertEqual(sorted(col[2:4]), ["Applied", "Archived"])
        self.assertEqual(col[4], "Jobs sent on 29 Dec 2026, 08:00 AM  (4 recorded)")
        self.assertEqual(sorted(col[5:]), ["Applied", "Interested", "Rejected", "Saved"])

    def test_report_row_contents_and_no_formula_injection(self):
        job = self.one_job()["job_id"]
        self.store().set_fields(job, {"company": "=1+1", "job_description": "<p>SQL\x07 &amp; ETL</p>"})
        self.tap(job, "A"); self.tap(job, "N"); self.msg("report")
        ws = self.sheet(self.tg.docs[-1][1])
        row = dict(zip([c.value for c in ws[1]], ws[3]))
        self.assertEqual((row["Status"].value, row["Applied on"].value), ("Interview", date.today().isoformat()))
        self.assertEqual((row["Company"].value, row["Company"].data_type), ("=1+1", "s"))
        self.assertEqual(row["Description"].value, "SQL & ETL")
        self.assertTrue(row["Job link"].hyperlink.target.startswith("https://www.linkedin.com/"))

    def test_commands_empty_report_help_and_strangers(self):
        self.one_job()
        self.msg("/report@my_bot")
        self.assertIn("Nothing recorded yet", self.tg.sent[-1]["text"])
        self.assertEqual(self.msg("hello")["action"], "help")
        n = len(self.tg.sent)
        self.assertEqual(self.msg("/report", user=999)["action"], "ignored")
        self.assertEqual(self.msg("/report", chat=-1)["action"], "ignored")
        self.assertEqual((len(self.tg.sent), self.tg.docs), (n, []))

    def test_pause_stops_all_searches_until_resume(self):
        job = self.one_job()["job_id"]
        self.assertEqual(self.msg("/pause")["action"], "pause")
        self.calls.clear()
        self.tap(job, "S")
        code, out = self.notify()
        self.assertEqual((code, self.calls), (0, []))
        self.assertIn("Paused", out)
        self.assertEqual(len(self.tg.docs), 1)                         # taps are still recorded and reported
        self.assertEqual(self.msg("/pause", user=999)["action"], "ignored")
        self.msg("/resume"); self.notify()
        self.assertTrue(self.calls)

    def test_pause_today_ends_by_itself_and_other_numbers_are_refused(self):
        store, today = self.store(), date.today()
        self.msg("/pause 1")
        self.assertTrue(tb.is_paused(store, today))
        self.assertFalse(tb.is_paused(store, today + timedelta(days=1)))
        self.msg("/resume")
        for bad in ("7", "0", "abc"):
            self.msg("/pause " + bad)
            self.assertFalse(tb.is_paused(store), bad)
            self.assertIn("Nothing changed", self.tg.sent[-1]["text"])

    def test_pause_read_by_polling_stops_that_same_run(self):
        self.tg.get_updates = lambda offset=0: [{"update_id": 9, "message": {
            "text": "/pause 1", "date": int(time.time()), "from": {"id": ME}, "chat": {"id": ME}}}]
        self.notify(env={**self.cloud_env, "TELEGRAM_UPDATE_MODE": "poll"})
        self.assertEqual(self.calls, [])

    def test_scheduled_run_sends_tracker_only_when_changed_and_retries(self):
        job = self.one_job()["job_id"]
        self.assertEqual(self.tg.docs, [])
        self.tap(job, "S")
        self.tg.fail_all = True; self.notify()
        self.tg.fail_all = False; self.notify(); self.notify()
        self.assertEqual(len(self.tg.docs), 1)
        self.tap(job, "A"); self.notify()
        self.assertEqual(len(self.tg.docs), 2)

    def test_tracker_written_on_sync_and_survives_archive(self):
        job = self.one_job()["job_id"]
        self.tap(job, "A")
        self.manual("--sync-csv"); self.manual("--archive"); self.manual("--sync-csv")
        ws = self.sheet(fj.MASTER_CSV.with_name(fj.TRACKER_NAME).read_bytes())
        self.assertEqual((ws.max_row, ws["A3"].value), (3, "Applied"))

    def test_send_document_uploads_file_as_multipart(self):
        http = mock.Mock(); http.post.return_value.json.return_value = {"ok": True, "result": {}}
        with mock.patch.object(tb, "TelegramClient", TelegramClient):
            tb.TelegramClient(TOKEN, http).send_document(CHAT, "a.csv", b"x", "c")
        kw = http.post.call_args.kwargs
        self.assertEqual(kw["files"]["document"][:2], ("a.csv", b"x"))
        self.assertNotIn("json", kw)

    def test_polling_mode_processes_queued_taps(self):
        job = self.one_job()
        self.tg.get_updates = lambda offset=0: [dict(self.cb(f"js:A:{job['job_id']}"), update_id=41)]
        n = tb.poll_updates(self.store(), self.tg, self.cfg())
        self.assertEqual(n, 1)
        self.assertEqual(self.store().get_kv("tg_offset"), "42")
        self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")


# =============================================================================== backup sources
JSEARCH_ITEM = {"job_id": "abc|123", "job_title": "Data Engineer", "employer_name": "Gamma Ltd",
                "job_city": "Chennai", "job_state": "Tamil Nadu", "job_country": "IN",
                "job_description": "Python SQL ETL. Experience: 3-5 years", "job_apply_link": "https://www.linkedin.com/jobs/view/data-engineer-3900000001",
                "job_posted_at_datetime_utc": "2026-12-05T04:00:00.000Z", "job_min_salary": 12, "job_max_salary": 18,
                "job_salary_currency": "INR", "job_salary_period": "YEAR"}
JOBSPY_ITEM = {"title": "ETL Developer", "company": "Delta", "location": "Chennai, TN, IN", "description": "SQL ETL",
               "date_posted": "2026-12-04", "job_url": "https://in.example.org/job/9", "job_url_direct": "https://delta.com/apply/9",
               "min_amount": 1500000.0, "max_amount": None, "currency": "INR", "interval": "yearly"}


class FakeResp:
    def __init__(self, code=200, data=None):
        self.status_code, self._d = code, data if data is not None else {"data": [JSEARCH_ITEM]}
    def json(self):
        return self._d


class Backups(S):
    def setUp(self):
        super().setUp()
        self.items["linkedin"] = self.items["naukri"] = RuntimeError("apify down")
        p = mock.patch("importlib.util.find_spec", return_value=object()); p.start(); self.addCleanup(p.stop)
        self.spy_calls = {"jobspy": 0}

    def env(self, **kw):
        return {**self.cloud_env, "RAPIDAPI_KEY": "k", **kw}

    def jobspy_ok(self, items):
        def f(ctx, title, loc, limit):
            self.spy_calls["jobspy"] += 1
            return list(items)
        return mock.patch.object(fj, "fetch_jobspy", f)

    def test_apify_down_uses_jobspy_first_and_skips_jsearch(self):
        with self.jobspy_ok([JOBSPY_ITEM]), mock.patch("requests.get") as g:
            code, out = self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertEqual(code, 1, out)                                   # apify failures => warnings exit code
        g.assert_not_called()
        self.assertEqual(len(self.tg.jobs()), 1)
        self.assertIn("Delta", self.tg.jobs()[0]["text"])
        self.assertIn("https://delta.com/apply/9", self.tg.jobs()[0]["text"])
        self.assertEqual(self.store().all_jobs()[0]["source_portal"], "JobSpy")

    def test_jobspy_failing_falls_through_to_jsearch(self):
        def boom(*a, **k): raise RuntimeError("blocked")
        with mock.patch.object(fj, "fetch_jobspy", boom), mock.patch("requests.get", return_value=FakeResp()) as g:
            self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertTrue(g.called)
        self.assertEqual(g.call_args.kwargs["headers"]["X-RapidAPI-Host"], "jsearch.p.rapidapi.com")
        job = self.store().all_jobs()[0]
        self.assertEqual((job["source_portal"], job["company"], job["salary_range"]), ("JSearch", "Gamma Ltd", "INR 12-18 LPA"))
        self.assertEqual(len(self.tg.jobs()), 1)

    def test_backups_never_run_when_apify_works_even_with_zero_results(self):
        self.items["linkedin"] = []; self.items["naukri"] = [NAUKRI]
        with self.jobspy_ok([JOBSPY_ITEM]), mock.patch("requests.get") as g:
            self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertEqual(self.spy_calls["jobspy"], 0); g.assert_not_called()
        self.items["linkedin"] = []; self.items["naukri"] = []
        with self.jobspy_ok([JOBSPY_ITEM]), mock.patch("requests.get") as g:
            self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertEqual(self.spy_calls["jobspy"], 0); g.assert_not_called()

    def test_one_apify_portal_working_is_enough_to_skip_backups(self):
        self.items["naukri"] = [NAUKRI]                                    # LinkedIn still down
        with self.jobspy_ok([JOBSPY_ITEM]):
            self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertEqual(self.spy_calls["jobspy"], 0)

    def test_missing_apify_token_still_runs_via_backup(self):
        env = self.env(); env["APIFY_TOKEN"] = ""
        with self.jobspy_ok([JOBSPY_ITEM]):
            code, out = self.notify("--sources", "naukri,linkedin", env=env)
        self.assertNotIn("no portal can run", out)
        self.assertEqual(len(self.tg.jobs()), 1)

    def test_unavailable_backups_do_not_crash_and_are_reported_incomplete(self):
        env = self.env(); env.pop("RAPIDAPI_KEY")
        with mock.patch("importlib.util.find_spec", return_value=None):
            code, out = self.notify("--sources", "naukri,linkedin", env=env)
        self.assertEqual(code, 1)
        self.assertEqual(self.tg.jobs(), [])
        self.assertIn("incomplete", self.tg.notices()[0])                 # you are told, not told "no new jobs"

    def test_jsearch_request_cap_and_bad_key(self):
        def boom(*a, **k): raise RuntimeError("x")
        env = self.env(JSEARCH_MAX_REQUESTS_PER_RUN="2", JOB_TITLES="A Data Engineer;B Data Engineer;C Data Engineer")
        with mock.patch.object(fj, "fetch_jobspy", boom), mock.patch("requests.get", return_value=FakeResp(200, {"data": []})) as g:
            self.notify("--sources", "naukri,linkedin", env=env)
        self.assertEqual(g.call_count, 2)
        with mock.patch.object(fj, "fetch_jobspy", boom), mock.patch("requests.get", return_value=FakeResp(401, {})) as g:
            self.notify("--sources", "naukri,linkedin", env=self.env(JOB_TITLES="A Data Engineer;B Data Engineer"))
        self.assertEqual(g.call_count, 1)                                 # fatal: key rejected, not retried or repeated

    def test_backup_can_be_switched_off(self):
        with self.jobspy_ok([JOBSPY_ITEM]):
            self.notify("--sources", "naukri,linkedin", env=self.env(BACKUP_SOURCES=""))
        self.assertEqual(self.spy_calls["jobspy"], 0)

    def test_backup_result_dedupes_with_an_apify_linkedin_job(self):
        self.items["naukri"] = RuntimeError("x"); self.items["linkedin"] = [li(1)]
        self.notify("--sources", "naukri,linkedin", env=self.env())       # linkedin job id 3900000001 stored
        self.tg.sent.clear()
        self.items["linkedin"] = RuntimeError("x")
        with mock.patch.object(fj, "fetch_jobspy", side_effect=RuntimeError("x")), \
                mock.patch("requests.get", return_value=FakeResp()):
            self.notify("--sources", "naukri,linkedin", env=self.env())
        self.assertEqual(len(self.store().all_jobs()), 1)                 # same LinkedIn id => same job
        self.assertEqual(self.tg.jobs(), [])
        self.assertIn("JSearch", self.store().all_jobs()[0]["source_portal"])

    def test_parsers_map_fields_and_ignore_nan_junk(self):
        r = fj.parse_jobspy(JOBSPY_ITEM, "Chennai", "ETL Developer")
        self.assertEqual((r["salary_range"], r["apply_url"], r["date_posted"]), ("from INR 15 LPA", "https://delta.com/apply/9", "2026-12-04"))
        self.assertIsNone(fj.parse_jobspy({"title": None}, "Chennai", "x"))
        j = fj.parse_jsearch(JSEARCH_ITEM, "Chennai", "Data Engineer")
        self.assertEqual((j["location"], j["date_posted"], j["exp_min_years"]), ("Chennai, Tamil Nadu, IN", "2026-12-05", "3"))
        self.assertNotIn("abc", j["dedupe_keys"])                                   # opaque job_id never enters keys
        self.assertIsNone(fj.parse_jsearch({"job_title": ""}, "Chennai", "x"))


# =============================================================================== webhook + client + format
class Webhook(S):
    def call(self, body, secret="s3cret-s3cret-s3cret", path="/telegram", method="POST"):
        env = {"PATH_INFO": path, "REQUEST_METHOD": method, "CONTENT_LENGTH": str(len(body)),
               "wsgi.input": io.BytesIO(body)}
        if secret is not None:
            env["HTTP_X_TELEGRAM_BOT_API_SECRET_TOKEN"] = secret
        got = {}
        out = tb.application(env, lambda status, headers: got.setdefault("status", status))
        return got["status"], b"".join(out)

    def test_secret_is_required_and_valid_tap_is_processed(self):
        job = self.one_job()
        cfg = self.cfg(webhook_secret="s3cret-s3cret-s3cret")
        with mock.patch.dict(tb._state, {"store": self.store(), "tg": self.tg, "cfg": cfg}, clear=True):
            body = json.dumps(self.cb(f"js:A:{job['job_id']}")).encode()
            self.assertEqual(self.call(body, secret=None)[0], "403 Forbidden")
            self.assertEqual(self.call(body, secret="wrong")[0], "403 Forbidden")
            self.assertEqual(self.store().get(job["job_id"])["application_status"], "Not Reviewed")
            self.assertEqual(self.call(body)[0], "200 OK")
            self.assertEqual(self.store().get(job["job_id"])["application_status"], "Applied")
            self.assertEqual(self.call(b"{not json")[0], "400 Bad Request")
            self.assertEqual(self.call(b"{}", path="/other")[0], "404 Not Found")
            self.assertEqual(self.call(b"", path="/healthz", method="GET")[0], "200 OK")

    def test_database_error_returns_500_so_telegram_retries(self):
        cfg = self.cfg(webhook_secret="s3cret-s3cret-s3cret")
        broken = mock.Mock(); broken.set_status.side_effect = RuntimeError("db down")
        with mock.patch.dict(tb._state, {"store": broken, "tg": self.tg, "cfg": cfg}, clear=True):
            body = json.dumps(self.cb("js:A:abcdef")).encode()
            self.assertEqual(self.call(body)[0], "500 Internal Server Error")


class Client(unittest.TestCase):
    class Resp:
        def __init__(self, data, code=200):
            self.data, self.status_code = data, code
        def json(self):
            return self.data

    def test_token_never_leaks_and_429_is_retried(self):
        http = mock.Mock()
        http.post.side_effect = Exception(f"HTTPSConnectionPool: https://api.telegram.org/bot{TOKEN}/sendMessage")
        c = tb.TelegramClient(TOKEN, http=http)
        with self.assertRaises(tb.TelegramError) as cm:
            c.send_message(1, "x")
        self.assertNotIn(TOKEN, str(cm.exception)); self.assertNotIn("SECRET", repr(cm.exception))
        slept = []
        http = mock.Mock()
        http.post.side_effect = [self.Resp({"ok": False, "error_code": 429, "description": "Too Many",
                                            "parameters": {"retry_after": 2}}, 429),
                                 self.Resp({"ok": True, "result": {"message_id": 5}})]
        c = tb.TelegramClient(TOKEN, http=http, sleep=slept.append)
        self.assertEqual(c.send_message(1, "x"), 5)
        self.assertEqual(slept, [3])

    def test_bad_chat_is_fatal(self):
        http = mock.Mock()
        http.post.return_value = self.Resp({"ok": False, "error_code": 400, "description": "chat not found"}, 400)
        with self.assertRaises(tb.TelegramError) as cm:
            tb.TelegramClient(TOKEN, http=http).send_message(1, "x")
        self.assertTrue(cm.exception.fatal)


class Format(unittest.TestCase):
    ROW = {"job_title": "Data Engineer <b>exp <5 yrs</b> & SQL > 2", "company": "ABC & Sons", "location": "Chennai",
           "salary_range": "10–15 LPA", "experience_required": "2–4 years", "date_posted": "2026-12-06",
           "job_description": "<p>Looking for SQL, ETL, Snowflake &amp; Airflow.</p>" + " word" * 800,
           "apply_url": "https://example.com/apply?a=1&b=2\"x", "job_url": "https://example.com/job"}

    def test_fields_escaping_link_and_length(self):
        text = tb.format_job(self.ROW, today=date(2026, 12, 6))
        self.assertLessEqual(len(text), 4096)
        for part in ("<b>New Job Found</b>", "<b>Title:</b> Data Engineer exp &lt;5 yrs &amp; SQL &gt; 2",
                     "<b>Company:</b> ABC &amp; Sons", "<b>Salary:</b> 10–15 LPA", "<b>Experience:</b> 2–4 years",
                     "<b>Posted:</b> Today", "Snowflake &amp; Airflow",
                     '<a href="https://example.com/apply?a=1&amp;b=2&quot;x">'):
            self.assertIn(part, text)
        self.assertNotIn("<p>", text)

    def test_optional_fields_are_omitted_and_huge_values_fit(self):
        text = tb.format_job({"job_title": "T", "company": "C", "job_url": "javascript:alert(1)"})
        self.assertNotIn("Salary", text); self.assertNotIn("Posted", text); self.assertNotIn("<a href", text)
        big = dict(self.ROW, job_title="T" * 5000, company="C" * 5000, apply_url="https://e.com/" + "a" * 3000)
        self.assertLessEqual(len(tb.format_job(big)), 4096)

    def test_posted_labels(self):
        d = date(2026, 12, 6)
        self.assertEqual([tb.posted_label(x, d) for x in ("2026-12-06", "2026-12-05", "2026-12-01", "2026-10-01", "soon", "")],
                         ["Today", "Yesterday", "5 days ago", "2026-10-01", "soon", ""])

    def test_callback_data_fits_telegram_limit(self):
        for row in tb.keyboard("0123456789ab")["inline_keyboard"]:
            for b in row:
                self.assertLessEqual(len(b["callback_data"].encode()), 64)

    def test_postgres_placeholder_rewrite(self):
        self.assertEqual(_Session(None, "pg")._sql("UPDATE t SET a = ? WHERE b = ?"), "UPDATE t SET a = %s WHERE b = %s")
        self.assertEqual(_Session(None, "sqlite")._sql("a = ?"), "a = ?")


class DeployConfig(unittest.TestCase):
    """Static checks of the shipped deployment files. These do NOT prove the cloud deployment works."""
    def test_schedule_and_timezone_in_deploy_guide(self):
        doc = (ROOT / "DEPLOY.md").read_text()
        for needle in ('--schedule "0 8 * * *"', '--schedule "0 16 * * *"', '--time-zone "Asia/Kolkata"',
                       "--notify", "set-webhook"):
            self.assertIn(needle, doc)
        self.assertIn("Asia/Kolkata", (ROOT / "Dockerfile").read_text())

    def test_github_workflow_schedule_is_0800_and_1600_ist_in_utc(self):
        wf = (ROOT / ".github/workflows/job-alerts.yml").read_text()
        self.assertIn('cron: "30 2 * * *"', wf)       # 08:00 IST
        self.assertIn('cron: "30 10 * * *"', wf)      # 16:00 IST
        self.assertIn("--notify", wf)
        self.assertNotRegex(wf, r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b")

    def test_no_secrets_in_shipped_files(self):
        for name in (".env.example", "DEPLOY.md", "Dockerfile", "README.md"):
            text = (ROOT / name).read_text()
            self.assertNotRegex(text, r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b")
        self.assertIn(".env", (ROOT / ".gitignore").read_text().splitlines())


class ClickTracking(unittest.TestCase):
    ROW = {"job_id": "abc123def456", "job_title": "Data Engineer", "company": "C",
           "apply_url": "https://example.com/apply?a=1", "job_url": "https://example.com/job"}

    def cfg(self, **kw):
        env = {"TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_CHAT_ID": CHAT, **kw}
        return tb.load_config(env)

    def test_link_goes_through_tracker_but_shows_real_url(self):
        cfg = self.cfg(CLICK_TRACK_URL="https://t.vercel.app/api/open", CLICK_TRACK_SECRET="s3cret-value-1234")
        sig = tb.click_signature("abc123def456", "s3cret-value-1234")
        self.assertEqual(len(sig), 16)
        text = tb.format_job(self.ROW, cfg=cfg)
        self.assertIn(f'<a href="https://t.vercel.app/api/open?j=abc123def456&amp;s={sig}">', text)
        self.assertIn(">https://example.com/apply?a=1</a>", text)

    def test_plain_link_when_tracker_missing_or_not_https(self):
        for kw in ({}, {"CLICK_TRACK_URL": "https://t.vercel.app/api/open"},
                   {"CLICK_TRACK_URL": "http://t.vercel.app/api/open", "CLICK_TRACK_SECRET": "x" * 16}):
            self.assertIn('<a href="https://example.com/apply?a=1">', tb.format_job(self.ROW, cfg=self.cfg(**kw)))

    def test_no_link_stays_no_link(self):
        cfg = self.cfg(CLICK_TRACK_URL="https://t.vercel.app/api/open", CLICK_TRACK_SECRET="x" * 16)
        self.assertIn("(no application link found)", tb.format_job({"job_id": "a", "job_title": "T"}, cfg=cfg))

    def test_opened_is_a_known_status(self):
        self.assertIn("Opened", fj.STATUS_VALUES)


class ExportCsv(unittest.TestCase):
    def test_export_writes_csv_without_touching_sync_state(self):
        with tempfile.TemporaryDirectory() as d:
            store = JobStore(f"sqlite:///{d}/s.db", fj.FIELDS, fj.HISTORY_FIELDS)
            row = {f: "" for f in fj.FIELDS}
            row.update(job_id="j1", job_title="Data Engineer", company="C", dedupe_keys="k1",
                       job_url="https://example.com/1")
            store.save_rows([row], new_status="pending")
            store.set_status("j1", "Opened", "link")
            before = store.get("j1")
            out = Path(d) / "data"
            self.assertEqual(fj.cmd_export_csv(store, str(out)), 0)
            rows = read(out / "jobs_raw.csv")
            self.assertEqual([(r["job_id"], r["application_status"]) for r in rows], [("j1", "Opened")])
            after = store.get("j1")
            self.assertEqual((after["exported_status"], after["exported_at"]),
                             (before["exported_status"], before["exported_at"]))
            self.assertFalse((out / "jobs_raw.csv.bak").exists())
            self.assertFalse(fj.MASTER_CSV.exists() and fj.MASTER_CSV.stat().st_mtime > time.time() - 5)


class ParallelAndBudget(unittest.TestCase):
    def ctx(self, workers, budget_mins=0):
        st = fj.load_settings()
        st.update(workers=workers, time_budget=budget_mins, apify_token="x", adzuna_id="", adzuna_key="")
        args = mock.Mock(test=False, location=None, role=None)
        rel = fj.Relevance(fj.RELEVANT_PATTERNS, fj.EXCLUDE_PATTERNS, fj.DEFAULT_TITLES)
        c = fj.Context(st, args, rel, fj.Filters(), ["Data Engineer", "ETL Developer"], ["linkedin", "naukri"])
        if budget_mins:
            c.deadline = datetime.now() + timedelta(minutes=budget_mins)
        return c

    def fake_search(self, delay):
        def f(ctx, s, title, loc, limit):
            time.sleep(delay)
            o = fj.Outcome(s, title, loc); o.status = "ok"
            return o, []
        return f

    def run_stage(self, ctx, delay):
        with mock.patch.object(fj, "execute_search", self.fake_search(delay)), \
             mock.patch.object(fj, "get_client", lambda c: None), mock.patch("sys.stdout", io.StringIO()):
            t = time.time(); fj.run_stage(ctx, "Chennai", ctx.titles, 5); return time.time() - t

    def test_parallel_keeps_order_and_is_faster(self):
        ctx = self.ctx(workers=4)
        took = self.run_stage(ctx, 0.3)
        self.assertLess(took, 0.9)                      # 4 searches x 0.3 s one at a time would be 1.2 s
        self.assertEqual([(o.title, o.source) for o in ctx.outcomes],
                         [("Data Engineer", "linkedin"), ("Data Engineer", "naukri"),
                          ("ETL Developer", "linkedin"), ("ETL Developer", "naukri")])
        self.assertFalse(ctx.interrupted)

    def test_time_budget_stops_search_but_is_not_a_ctrl_c(self):
        ctx = self.ctx(workers=1, budget_mins=0.5 / 60)    # 0.5 s
        self.run_stage(ctx, 0.3)
        self.assertTrue(ctx.interrupted and ctx.time_limited)
        self.assertLess(len(ctx.outcomes), 4)

    def test_memory_limit_is_not_fatal(self):
        e = Exception("By launching this job you will exceed the memory limit of 8192MB")
        self.assertTrue(fj.is_memory_limit(e))
        self.assertFalse(fj.is_fatal(e))


class JSearchFormats(unittest.TestCase):
    JOB = {"job_title": "Data Engineer", "employer_name": "C", "job_city": "Chennai",
           "job_apply_link": "https://e.com/apply/1"}

    def fetch(self, body):
        resp = mock.Mock(status_code=200); resp.json.return_value = body
        ctx = mock.Mock(jsearch_calls=0, st={"rapidapi_key": "k"}, flt=mock.Mock(days=0))
        with mock.patch("requests.get", return_value=resp) as get:
            out = fj.fetch_jsearch(ctx, "Data Engineer", "Chennai", 10)
        self.assertNotIn("page", get.call_args.kwargs["params"])
        return out

    def test_v5_object_and_old_list_both_work(self):
        self.assertEqual(self.fetch({"status": "OK", "data": {"jobs": [self.JOB], "cursor": "x"}}), [self.JOB])
        self.assertEqual(self.fetch({"status": "OK", "data": [self.JOB]}), [self.JOB])
        self.assertIsNotNone(fj.parse_jsearch(self.JOB, "Chennai", "Data Engineer"))

    def test_unknown_shape_is_an_error(self):
        with self.assertRaises(ValueError):
            self.fetch({"status": "OK", "data": "nope"})


class ShippedDefaults(unittest.TestCase):
    def test_week_2_to_4_years_and_four_titles(self):
        keep = {k: os.environ.pop(k) for k in ("DEFAULT_DAYS", "DEFAULT_EXPERIENCE", "JOB_TITLES") if k in os.environ}
        try:
            with mock.patch.object(fj, "ENV_FILE", Path("/nonexistent/.env")):
                st = fj.load_settings()
            self.assertEqual((st["days"], st["experience"]), (7, "2-4"))
            self.assertEqual(st["titles"], ["Data Engineer", "Python Data Engineer", "ETL Developer",
                                            "Snowflake Data Engineer"])
            with mock.patch.dict(os.environ, {"DEFAULT_DAYS": "", "DEFAULT_EXPERIENCE": ""}), \
                 mock.patch.object(fj, "ENV_FILE", Path("/nonexistent/.env")):
                st = fj.load_settings()                 # blank lines copied from .env.example keep the defaults
            self.assertEqual((st["days"], st["experience"]), (7, "2-4"))
        finally:
            os.environ.update(keep)

    def test_filter_keeps_overlapping_experience_and_recent_dates(self):
        flt = fj.Filters(days=7, experience="2-4")
        today = date.today()
        ok = {"date_posted": (today - timedelta(days=3)).isoformat(), "exp_min_years": "3", "exp_max_years": "6"}
        self.assertTrue(flt.passes(ok))
        self.assertFalse(flt.passes(dict(ok, exp_min_years="5", exp_max_years="8")))
        self.assertFalse(flt.passes(dict(ok, date_posted=(today - timedelta(days=9)).isoformat())))
        self.assertTrue(flt.passes({"date_posted": "", "exp_min_years": ""}))    # unknown values are kept


class TimeBudgetExitCode(S):
    def test_stopping_at_the_time_budget_is_not_a_failure(self):
        self.items["linkedin"] = [li(1)]
        real = fj.out_of_time
        def stop_now(ctx):
            ctx.deadline = datetime.now() - timedelta(seconds=1)
            return real(ctx)
        with mock.patch.object(fj, "out_of_time", stop_now):
            code, out = self.notify()
        self.assertIn("time budget", out)
        self.assertEqual(code, 0, out)


if __name__ == "__main__":
    unittest.main()
