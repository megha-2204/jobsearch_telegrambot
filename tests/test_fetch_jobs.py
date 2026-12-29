"""Tests after removing Indeed (Naukri, LinkedIn via Apify and Adzuna remain).
Run:  python -m unittest discover -s tests -v
Paths are redirected to a temp folder; Apify/Adzuna calls are mocked. Your real CSVs are never touched."""
import csv, io, os, sys, tempfile, unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import fetch_jobs as fj  # noqa: E402

NAUKRI = {"id": "123456789012", "title": {"text": "Data Engineer"}, "company": {"name": "Acme"},
          "location": {"text": "Chennai"}, "description": {"text": "ETL"}, "dates": {"posted": "2026-12-01"},
          "urls": {"naukri": "https://www.naukri.com/job-listings-data-engineer-acme-123456789012"}}
LINKEDIN = {"title": "Python Data Engineer", "company": "Beta", "location": "Chennai, Tamil Nadu",
            "description": "Spark", "postedAt": "2026-12-02",
            "jobUrl": "https://www.linkedin.com/jobs/view/data-engineer-3912345678"}


class T(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); t = Path(self.tmp.name)
        self.ps = [mock.patch.object(fj, n, t / f) for n, f in (
            ("MASTER_CSV", "jobs_raw.csv"), ("HISTORY_CSV", "search_history.csv"),
            ("ERROR_LOG", "scraper_errors.log"), ("ENV_FILE", ".env"),
            ("APPLIED_CSV", "applied_jobs.csv"), ("ARCHIVE_CSV", "archived_jobs.csv"))]
        for p in self.ps: p.start()
        for k in list(os.environ):
            if k.startswith(("ADZUNA", "APIFY", "ENABLED_SOURCES")): del os.environ[k]
        # The shipped defaults filter by date and experience; these tests check other behaviour.
        self._env = mock.patch.dict(os.environ, {"DEFAULT_DAYS": "0", "DEFAULT_EXPERIENCE": "all"})
        self._env.start()

    def tearDown(self):
        for p in self.ps: p.stop()
        self._env.stop()
        self.tmp.cleanup()

    def main(self, *argv, env=None):
        os.environ.update(env or {})
        buf = io.StringIO()
        with mock.patch.object(sys, "argv", ["fetch_jobs.py", *argv]), redirect_stdout(buf):
            try: code = fj.main()
            except SystemExit as e: code = e.code
        return code, buf.getvalue()


class IndeedRemoved(T):
    def test_no_indeed_in_code_config_docs(self):
        for name in ("README.md", ".env.example", "requirements.txt"):
            self.assertNotIn("indeed", (ROOT / name).read_text(encoding="utf-8").lower(), name)
        self.assertNotIn("misceres", (ROOT / "fetch_jobs.py").read_text().lower())

    def test_symbols_and_portals(self):
        self.assertFalse(hasattr(fj, "parse_indeed"))
        self.assertEqual(set(fj.SOURCE_LABEL), {"naukri", "linkedin", "adzuna", "jobspy", "jsearch"})  # + backups
        self.assertEqual(set(fj.ACTOR_IDS), {"naukri", "linkedin"})
        self.assertEqual(set(fj.PARSERS), {"naukri", "linkedin", "adzuna", "jobspy", "jsearch"})
        for loc in fj.LOCATIONS.values(): self.assertNotIn("indeed", loc)
        self.assertEqual(fj.load_settings()["sources"], ["naukri", "linkedin", "adzuna"])
        with self.assertRaises(ValueError): fj.build_input("indeed", "x", "Chennai", 5, 0)

    def test_indeed_not_accepted_in_cli(self):
        code, out = self.main("--dry-run", "--sources", "indeed")
        self.assertNotEqual(code, 0)
        self.assertNotIn("Indeed", out.replace("no valid portals", ""))


class Kept(T):
    def test_naukri_linkedin_parse_and_urls(self):
        n = fj.parse_naukri(NAUKRI, "Chennai", "Data Engineer")
        l = fj.parse_linkedin(LINKEDIN, "Chennai", "Python Data Engineer")
        self.assertEqual((n["source_portal"], l["source_portal"]), ("Naukri", "LinkedIn"))
        self.assertIn("naukri:123456789012", n["_keys"])
        self.assertEqual(fj.url_keys(LINKEDIN["jobUrl"]), ["linkedin:3912345678"])

    def test_inputs_and_locations(self):
        self.assertEqual(fj.build_input("naukri", "ETL", "Chennai", 5, 0)["location"], "Chennai")
        self.assertEqual(fj.build_input("linkedin", "ETL", "Remote", 5, 0)["location"], "India")
        self.assertEqual(set(fj.LOCATIONS), {"Chennai", "Remote", "Bangalore"})
        self.assertEqual(fj.LOCATIONS["Bangalore"]["priority"], "Primary")

    def test_token_still_required_for_apify_portals(self):
        code, out = self.main("--test")
        self.assertEqual(code, 2); self.assertIn("APIFY_TOKEN", out)

    def test_dry_run_and_show_offline(self):
        code, out = self.main("--dry-run")
        self.assertEqual(code, 0); self.assertIn("Naukri", out); self.assertNotIn("Indeed", out)
        self.assertEqual(self.main("--show")[0], 0)

    def test_run_saves_dedupes_keeps_status(self):
        def fake(ctx, source, run_input):
            return [NAUKRI] if source == "naukri" else [LINKEDIN]
        env = {"APIFY_TOKEN": "t"}
        with mock.patch.object(fj, "run_actor", side_effect=fake):
            code, out = self.main("--test", "--sources", "naukri,linkedin", "--summary-only", env=env)
        self.assertEqual(code, 0, out)
        rows = list(csv.DictReader(open(fj.MASTER_CSV, encoding="utf-8-sig")))
        self.assertEqual({r["source_portal"] for r in rows}, {"Naukri", "LinkedIn"})
        first = rows[0]["first_seen_date"]
        rows[0]["application_status"] = "Applied"
        fj.atomic_write_csv(fj.MASTER_CSV, list(rows[0].keys()), rows)
        with mock.patch.object(fj, "run_actor", side_effect=fake):
            self.main("--test", "--sources", "naukri,linkedin", "--summary-only", env=env)
        rows2 = list(csv.DictReader(open(fj.MASTER_CSV, encoding="utf-8-sig")))
        self.assertEqual(len(rows2), 2)
        self.assertEqual(rows2[0]["application_status"], "Applied")
        self.assertEqual(rows2[0]["first_seen_date"], first)
        self.assertEqual(len(list(csv.DictReader(open(fj.HISTORY_CSV, encoding="utf-8-sig")))), 2)


def mkrow(title, status, company="Co", url="", date_posted="", first_seen="2026-12-01", **extra):
    rec = fj.new_record(job_title=title, company=company, location="Chennai", job_url=url,
                        source_portal="LinkedIn", matched_role="Data Engineer",
                        search_location="Chennai", location_priority="Primary", date_posted=date_posted)
    fj.finalize_keys(rec)
    rec["application_status"], rec["first_seen_date"], rec["last_seen_date"] = status, first_seen, first_seen
    rec.update(extra)
    return rec


def write_master(rows, extra=()):
    fj.atomic_write_csv(fj.MASTER_CSV, fj.FIELDS + list(extra), rows)


def read(path):
    with open(path, encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


class Archive(T):
    def seed(self):
        write_master([
            mkrow("Data Engineer", "Applied", "A", "https://x.com/1"),
            mkrow("ETL Developer", "Interested", "B", "https://x.com/2"),
            mkrow("Snowflake Data Engineer", "Interview", "C", "https://x.com/3"),
            mkrow("Sales Executive", "Not Reviewed", "D", "https://x.com/4"),
            mkrow("Data Engineer", "Not Reviewed", "E", "https://x.com/5", date_posted="2026-01-01"),
            mkrow("Cloud Data Engineer", "Not Reviewed", "F", "https://x.com/6", date_posted="2099-01-01"),
        ], extra=["my_notes"])

    def titles(self, path):
        return sorted((r["job_title"], r["company"]) for r in read(path))

    def test_moves_applied_and_irrelevant_only(self):
        self.seed()
        code, out = self.main("--archive")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.titles(fj.APPLIED_CSV), [("Data Engineer", "A")])
        self.assertEqual(self.titles(fj.ARCHIVE_CSV), [("Sales Executive", "D")])
        left = {r["company"]: r["application_status"] for r in read(fj.MASTER_CSV)}
        self.assertEqual(left, {"B": "Interested", "C": "Interview", "E": "Not Reviewed", "F": "Not Reviewed"})
        self.assertTrue(fj.MASTER_CSV.with_suffix(".csv.bak").exists())
        a = read(fj.APPLIED_CSV)[0]
        self.assertEqual((a["archive_reason"], a["archived_date"] != ""), ("Applied", True))
        self.assertEqual(a["application_status"], "Applied")
        self.assertIn("my_notes", read(fj.MASTER_CSV)[0])          # user-added column kept

    def test_older_than(self):
        self.seed()
        self.main("--archive", "--older-than", "30")
        reasons = {r["company"]: r["archive_reason"] for r in read(fj.ARCHIVE_CSV)}
        self.assertEqual(reasons["E"], "Older than 30 days")
        self.assertNotIn("F", reasons)                               # future/new date stays

    def test_dry_run_changes_nothing(self):
        self.seed()
        before = fj.MASTER_CSV.read_bytes()
        code, out = self.main("--archive", "--dry-run")
        self.assertEqual(code, 0); self.assertIn("nothing changed", out)
        self.assertEqual(fj.MASTER_CSV.read_bytes(), before)
        self.assertFalse(fj.APPLIED_CSV.exists()); self.assertFalse(fj.ARCHIVE_CSV.exists())

    def test_second_run_is_idempotent_and_appends(self):
        self.seed(); self.main("--archive")
        rows = read(fj.MASTER_CSV)
        rows[0]["application_status"] = "Applied"
        fj.atomic_write_csv(fj.MASTER_CSV, list(rows[0].keys()), rows)
        self.main("--archive")
        self.assertEqual(len(read(fj.APPLIED_CSV)), 2)               # earlier row kept, new appended
        code, out = self.main("--archive")
        self.assertIn("Nothing to move", out)
        self.assertEqual(len(read(fj.APPLIED_CSV)), 2)

    def test_archived_job_is_not_readded_by_next_search(self):
        job_url = NAUKRI["urls"]["naukri"]
        applied = fj.parse_naukri(NAUKRI, "Chennai", "Data Engineer")
        applied["application_status"], applied["first_seen_date"] = "Applied", "2026-12-01"
        write_master([applied])
        self.main("--archive")
        self.assertEqual(read(fj.MASTER_CSV), [])
        def fake(ctx, source, run_input):
            return [NAUKRI] if source == "naukri" else []
        with mock.patch.object(fj, "run_actor", side_effect=fake):
            code, out = self.main("--test", "--sources", "naukri", "--summary-only", env={"APIFY_TOKEN": "t"})
        self.assertEqual(code, 0, out)
        self.assertEqual(read(fj.MASTER_CSV), [])                    # not added back
        self.assertIn("Already applied/archived", out)
        self.assertEqual(len(read(fj.APPLIED_CSV)), 1)
        self.assertIn(job_url, read(fj.APPLIED_CSV)[0]["job_url"])

    def test_cli_validation(self):
        self.assertNotEqual(self.main("--archive", "--show")[0], 0)
        self.assertNotEqual(self.main("--older-than", "5")[0], 0)
        self.assertNotEqual(self.main("--archive", "--older-than", "0")[0], 0)


if __name__ == "__main__":
    unittest.main()
