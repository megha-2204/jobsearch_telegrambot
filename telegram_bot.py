"""Telegram side of the job tool: new-job messages with status buttons, and the button handler.

Used by:
  python fetch_jobs.py --notify          (scheduled run: sends pending jobs)
  telegram_bot.application               (WSGI webhook that receives button taps)
  python telegram_bot.py set-webhook URL | delete-webhook | info | poll | serve

Nothing here is imported by a manual `python fetch_jobs.py` run, so manual runs never need Telegram.
The bot token is never logged or included in error text.
"""
from __future__ import annotations

import hashlib
import hmac
import html
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlparse

log = logging.getLogger("jobsearch")

API = "https://api.telegram.org"
MAX_TEXT = 4000                      # Telegram's hard limit is 4096 characters after entity parsing
SNIPPET_CHARS = 350
CALLBACK_PREFIX = "js"               # callback_data = js:<code>:<job_id>   (well under Telegram's 64 bytes)
STALE_CLAIM_MINUTES = 15

# code -> (button label, status written). "X" is the archive action (it does not change the status).
BUTTONS = {"I": ("Interested", "Interested"), "S": ("Saved", "Saved"), "A": ("Applied", "Applied"),
           "N": ("Interview", "Interview"), "O": ("Offer", "Offer"),
           "R": ("Rejected", "Rejected"), "X": ("Archived", None)}
LAYOUT = [["I", "S", "A"], ["R", "X"]]
APPLIED_LAYOUT = [["A", "N", "O"], ["R", "X"]]     # shown once you have applied: what happened next


class TelegramError(Exception):
    def __init__(self, message, *, retry_after=0, fatal=False, transient=True):
        super().__init__(message)
        self.retry_after, self.fatal, self.transient = retry_after, fatal, transient


# ----------------------------------------------------------------------------------------------
# Configuration (env only; nothing hard-coded)
# ----------------------------------------------------------------------------------------------
def _b(v, default):
    v = (v or "").strip().lower()
    return default if not v else v in ("1", "true", "yes", "on")


@dataclass
class Config:
    enabled: bool = True
    token: str = ""
    chat_id: str = ""
    allowed_ids: set = field(default_factory=set)
    notify_no_new: bool = True
    notify_errors: bool = True
    send_delay: float = 1.0
    max_attempts: int = 5
    update_mode: str = "webhook"          # "webhook" (taps handled instantly) or "poll" (handled at next run)
    webhook_secret: str = ""
    click_url: str = ""                   # CLICK_TRACK_URL: link-click tracker (marks the job "Opened")
    click_secret: str = ""                # CLICK_TRACK_SECRET: shared with the tracker to sign links

    def problems(self) -> list[str]:
        out = []
        if not self.token:
            out.append("TELEGRAM_BOT_TOKEN is missing")
        if not self.chat_id:
            out.append("TELEGRAM_CHAT_ID is missing")
        return out


def load_config(env=None) -> Config:
    e = os.environ if env is None else env
    g = lambda k, d="": (e.get(k, d) or "").strip()
    chat = g("TELEGRAM_CHAT_ID")
    allowed = set()
    for part in (g("TELEGRAM_ALLOWED_USER_IDS") or chat).replace(";", ",").split(","):
        part = part.strip()
        if re.fullmatch(r"-?\d+", part):
            allowed.add(int(part))
    try:
        delay = float(g("TELEGRAM_SEND_DELAY_SECS", "1") or 1)
        attempts = int(g("TELEGRAM_MAX_ATTEMPTS", "5") or 5)
    except ValueError:
        raise SystemExit("ERROR: TELEGRAM_SEND_DELAY_SECS / TELEGRAM_MAX_ATTEMPTS must be numbers")
    mode = g("TELEGRAM_UPDATE_MODE", "webhook").lower()
    return Config(enabled=_b(g("TELEGRAM_ENABLED"), True), token=g("TELEGRAM_BOT_TOKEN"), chat_id=chat,
                  allowed_ids=allowed, notify_no_new=_b(g("TELEGRAM_NOTIFY_NO_NEW"), True),
                  notify_errors=_b(g("TELEGRAM_NOTIFY_ERRORS"), True), send_delay=max(0.0, delay),
                  max_attempts=max(1, attempts), update_mode="poll" if mode == "poll" else "webhook",
                  webhook_secret=g("TELEGRAM_WEBHOOK_SECRET"),
                  click_url=g("CLICK_TRACK_URL"), click_secret=g("CLICK_TRACK_SECRET"))


# ----------------------------------------------------------------------------------------------
# Telegram HTTP client
# ----------------------------------------------------------------------------------------------
class TelegramClient:
    def __init__(self, token: str, http=None, sleep=time.sleep):
        self._token, self._sleep = token, sleep
        if http is None:
            import requests
            http = requests
        self._http = http

    def _call(self, method: str, payload: dict, _retried=False, files=None):
        body = {"data": payload, "files": files} if files else {"json": payload}
        try:
            resp = self._http.post(f"{API}/bot{self._token}/{method}", timeout=20, **body)
        except Exception as exc:  # noqa: BLE001 - never include str(exc): it contains the URL with the token
            raise TelegramError(f"network error calling {method} ({type(exc).__name__})") from None
        try:
            data = resp.json()
        except ValueError:
            raise TelegramError(f"{method}: non-JSON response (HTTP {resp.status_code})") from None
        if data.get("ok"):
            return data.get("result")
        code = int(data.get("error_code") or resp.status_code or 0)
        desc = str(data.get("description", "error"))[:200]
        retry = int((data.get("parameters") or {}).get("retry_after") or 0)
        if code == 429 and not _retried and 0 < retry <= 30:
            self._sleep(retry + 1)
            return self._call(method, payload, _retried=True, files=files)
        fatal = code in (400, 401, 403, 404) and "message is not modified" not in desc.lower()
        raise TelegramError(f"{method}: {code} {desc}", retry_after=retry, fatal=fatal,
                            transient=code == 429 or code >= 500)

    def send_message(self, chat_id, text, reply_markup=None, parse_mode=None):
        payload = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup
        return (self._call("sendMessage", payload) or {}).get("message_id")

    def send_document(self, chat_id, filename, content: bytes, caption=""):
        self._call("sendDocument", {"chat_id": chat_id, "caption": caption[:1000]},
                   files={"document": (filename, content)})

    def answer_callback(self, callback_id, text="", alert=False):
        self._call("answerCallbackQuery", {"callback_query_id": callback_id, "text": text[:190],
                                           "show_alert": alert})

    def edit_reply_markup(self, chat_id, message_id, reply_markup):
        self._call("editMessageReplyMarkup", {"chat_id": chat_id, "message_id": message_id,
                                              "reply_markup": reply_markup})

    def get_updates(self, offset=0):
        return self._call("getUpdates", {"offset": offset, "timeout": 0, "limit": 100,
                                         "allowed_updates": ["callback_query", "message"]}) or []

    def set_webhook(self, url, secret):
        return self._call("setWebhook", {"url": url, "secret_token": secret,
                                         "allowed_updates": ["callback_query", "message"], "drop_pending_updates": False})

    def set_commands(self):
        self._call("setMyCommands", {"commands": [
            {"command": "report", "description": "Get the Excel job tracker"},
            {"command": "pause", "description": "Stop searches (/pause 1 = today only)"},
            {"command": "resume", "description": "Start searches again"}]})

    def delete_webhook(self):
        return self._call("deleteWebhook", {"drop_pending_updates": False})

    def webhook_info(self):
        info = self._call("getWebhookInfo", {}) or {}
        return {k: info.get(k) for k in ("url", "pending_update_count", "last_error_date", "last_error_message")}


# ----------------------------------------------------------------------------------------------
# Message formatting
# ----------------------------------------------------------------------------------------------
def _clean(s, limit):
    s = html.unescape(re.sub(r"</?[a-zA-Z][^>]*>", " ", s or ""))     # real tags only; keeps text like "<5 yrs"
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > limit:
        s = s[:limit].rsplit(" ", 1)[0].rstrip(",.;:- ") + "…"
    return s


def posted_label(value: str, today: date | None = None) -> str:
    value = (value or "").strip()
    if not value:
        return ""
    try:
        d = date.fromisoformat(value[:10])
    except ValueError:
        return value
    days = ((today or date.today()) - d).days
    if days <= 0:
        return "Today"
    if days == 1:
        return "Yesterday"
    if days < 14:
        return f"{days} days ago"
    return d.isoformat()


def apply_url(row: dict) -> str:
    for key in ("apply_url", "job_url"):
        u = (row.get(key) or "").strip()
        if urlparse(u).scheme in ("http", "https") and urlparse(u).netloc:
            return u
    return ""


def click_signature(job_id: str, secret: str) -> str:
    """Same signature as clicktracker/api/open.js checks (first 16 hex chars of HMAC-SHA256)."""
    return hmac.new(secret.encode(), job_id.encode(), hashlib.sha256).hexdigest()[:16]


def tracked_url(row: dict, cfg: Config | None) -> str:
    """Link through the click tracker when it is configured (it marks the job Opened, then redirects to
    the real page it looks up in the database). Otherwise the job's own link."""
    url = apply_url(row)
    if not (url and cfg and cfg.click_url and cfg.click_secret and row.get("job_id")):
        return url
    if urlparse(cfg.click_url).scheme != "https":
        return url
    jid = row["job_id"]
    sep = "&" if "?" in cfg.click_url else "?"
    return f"{cfg.click_url}{sep}j={jid}&s={click_signature(jid, cfg.click_secret)}"


def format_job(row: dict, today: date | None = None, cfg: Config | None = None) -> str:
    """HTML message (parse_mode=HTML). Every dynamic value is escaped; the link is a real <a> tag."""
    esc = lambda s: html.escape(s, quote=False)
    lines = ["<b>New Job Found</b>", ""]
    for label, value in (("Title", _clean(row.get("job_title"), 200)),
                         ("Company", _clean(row.get("company"), 200)),
                         ("Location", _clean(row.get("location") or row.get("search_location"), 120)),
                         ("Salary", _clean(row.get("salary_range"), 80)),
                         ("Experience", _clean(row.get("experience_required"), 80)),
                         ("Posted", posted_label(row.get("date_posted"), today))):
        if value:
            lines.append(f"<b>{label}:</b> {esc(value)}")
    url = apply_url(row)
    href = tracked_url(row, cfg) or url
    tail = ["", "<b>Apply:</b>",
            (f'<a href="{html.escape(href, quote=True)}">{esc(url if len(url) <= 90 else url[:87] + "...")}</a>'
             if url else "(no application link found)")]
    snippet_limit = SNIPPET_CHARS
    while True:
        desc = _clean(row.get("job_description"), snippet_limit)
        body = lines + (["", "<b>Description:</b>", esc(desc)] if desc else []) + tail
        text = "\n".join(body)
        if len(text) <= MAX_TEXT or snippet_limit <= 0:
            return text[:MAX_TEXT]
        snippet_limit -= 100


def keyboard(job_id: str, current: str | None = None) -> dict:
    """Inline buttons. `current` is a button code to tick (after a tap)."""
    rows = []
    for line in APPLIED_LAYOUT if current in ("A", "N", "O") else LAYOUT:
        rows.append([{"text": ("✅ " if code == current else "") + BUTTONS[code][0],
                      "callback_data": f"{CALLBACK_PREFIX}:{code}:{job_id}"} for code in line])
    return {"inline_keyboard": rows}


# ----------------------------------------------------------------------------------------------
# Sending pending jobs
# ----------------------------------------------------------------------------------------------
def local_now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def notify_pending(store, tg, cfg: Config, accept=lambda r: True, sort_key=None, sleep=time.sleep,
                   today: date | None = None) -> dict:
    """Send one message per pending job. A job is marked sent only after Telegram confirms it.

    Failed jobs stay retryable. Jobs already sent are never selected again, so a partial failure never
    causes re-sends of the messages that succeeded. Returns counts for logging."""
    stale = (datetime.now(timezone.utc) - timedelta(minutes=STALE_CLAIM_MINUTES)).isoformat(timespec="seconds")
    rows = store.notification_candidates(cfg.max_attempts, stale)
    eligible = [r for r in rows if accept(r)]
    if sort_key:
        eligible.sort(key=sort_key)
    out = {"candidates": len(rows), "filtered_out": len(rows) - len(eligible), "sent": 0, "failed": 0,
           "attempted": 0, "stopped_early": False}
    consecutive = 0
    for i, row in enumerate(eligible):
        if consecutive >= 3:                       # Telegram is down / misconfigured: stop, keep the rest pending
            out["stopped_early"] = True
            break
        if not store.claim(row["job_id"], stale):
            continue
        out["attempted"] += 1
        try:
            mid = tg.send_message(cfg.chat_id, format_job(row, today, cfg), keyboard(row["job_id"]), "HTML")
        except TelegramError as exc:
            state = store.mark_failed(row["job_id"], str(exc), cfg.max_attempts)
            out["failed"] += 1
            consecutive += 1
            log.warning("Telegram delivery failed for job %s (%s): %s", row["job_id"], state, exc)
            if exc.fatal:                          # e.g. bad token / chat: no point trying the others
                out["stopped_early"] = True
                break
        else:
            store.mark_sent(row["job_id"], mid, local_now_iso())
            out["sent"] += 1
            consecutive = 0
        if cfg.send_delay and i < len(eligible) - 1:
            sleep(cfg.send_delay)
    return out


def send_text(tg, cfg: Config, text: str) -> bool:
    try:
        tg.send_message(cfg.chat_id, text)
        return True
    except TelegramError as exc:
        log.warning("Telegram notice not delivered: %s", exc)
        return False


# ----------------------------------------------------------------------------------------------
# Button taps
# ----------------------------------------------------------------------------------------------
def _safe(fn, *a, **kw):
    try:
        fn(*a, **kw)
    except TelegramError as exc:
        log.warning("Telegram reply failed: %s", exc)


HELP = ("/report - your Excel job tracker\n/pause - stop searches until you send /resume\n"
        "/pause 1 - stop for today only\n/resume - start searches again")


def is_paused(store, today: date | None = None) -> bool:
    """`paused_until` is the last paused day, "resume" for an open-ended pause, or empty."""
    until = store.get_kv("paused_until")
    return until == "resume" or bool(until) and (today or date.today()).isoformat() <= until


def _pause(arg: str, sent: date, store) -> str:
    if not arg:
        store.set_kv("paused_until", "resume")
        return "Paused until you send /resume. Scheduled runs will not search or use Apify credit."
    if arg != "1":
        return "Nothing changed. Use /pause 1 for today only, or /pause to stop until you send /resume."
    store.set_kv("paused_until", sent.isoformat())
    return (f"Paused for {sent.strftime('%d %b %Y')}. Scheduled runs will not search or use Apify credit. "
            "They start again the next day, or when you send /resume.")


def handle_command(msg: dict, store, tg, cfg: Config) -> dict:
    """/report, /pause, /pause 1, /resume. Any other text from you -> the list of commands. Strangers get no answer."""
    text = (msg.get("text") or "").strip().lower()
    if (not text or (msg.get("from") or {}).get("id") not in cfg.allowed_ids
            or str((msg.get("chat") or {}).get("id")) != str(cfg.chat_id)):
        return {"action": "ignored"}
    command, arg = text.split()[0].split("@")[0].lstrip("/"), " ".join(text.split()[1:])
    if command == "pause":
        sent = date.fromtimestamp(msg["date"]) if msg.get("date") else date.today()   # polling can read it late
        _safe(tg.send_message, cfg.chat_id, _pause(arg, sent, store))
        return {"action": "pause"}
    if command == "resume":
        store.set_kv("paused_until", "")
        _safe(tg.send_message, cfg.chat_id, "Resumed. The next scheduled run will search for jobs.")
        return {"action": "resume"}
    if command != "report":
        _safe(tg.send_message, cfg.chat_id, HELP)
        return {"action": "help"}
    from fetch_jobs import send_tracker
    try:
        if not send_tracker(store, tg, cfg, only_if_changed=False):
            tg.send_message(cfg.chat_id, "Nothing recorded yet. Tap a button on a job first, then send /report.")
    except TelegramError as exc:
        log.warning("Excel tracker not sent: %s", exc)
        _safe(tg.send_message, cfg.chat_id, "Could not send the Excel file. Please send /report again.")
    return {"action": "report"}


def handle_update(update: dict, store, tg, cfg: Config, today: str | None = None) -> dict:
    """Apply one Telegram update (a button tap, or a typed command). Only callback queries from an authorised user in the configured chat
    can change anything. Idempotent: repeating a tap changes nothing and creates no new record."""
    cb = update.get("callback_query")
    if not cb:
        return handle_command(update.get("message") or {}, store, tg, cfg)
    cb_id = cb.get("id", "")
    user_id = (cb.get("from") or {}).get("id")
    msg = cb.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    if user_id not in cfg.allowed_ids or (cfg.chat_id and str(chat_id) != str(cfg.chat_id)):
        log.warning("Rejected Telegram button from unauthorised user %s", user_id)
        _safe(tg.answer_callback, cb_id, "Not authorised.", True)
        return {"action": "unauthorized"}
    parts = (cb.get("data") or "").split(":")
    if len(parts) != 3 or parts[0] != CALLBACK_PREFIX or parts[1] not in BUTTONS or not parts[2]:
        _safe(tg.answer_callback, cb_id, "Unknown action.")
        return {"action": "invalid"}
    code, job_id = parts[1], parts[2]
    label, status = BUTTONS[code]
    try:
        if status is None:
            res = store.archive_job(job_id, "Archived via Telegram", today or date.today().isoformat(), "telegram")
        else:
            res = store.set_status(job_id, status, "telegram")
    except Exception:
        _safe(tg.answer_callback, cb_id, "Could not save. Please tap again.", True)
        raise                                        # webhook answers 500 so Telegram retries the update
    if res["result"] == "not_found":
        _safe(tg.answer_callback, cb_id, "That job is no longer in the database.", True)
        return {"action": "not_found", "job_id": job_id}
    row = res["row"]
    name = f"{row['job_title']} – {row['company'] or 'Unknown company'}"
    if res["result"] == "unchanged":
        _safe(tg.answer_callback, cb_id, f"Already {label}.")
        return {"action": "unchanged", "job_id": job_id, "status": label}
    _safe(tg.answer_callback, cb_id, f"{label} saved.")
    if chat_id and msg.get("message_id"):
        _safe(tg.edit_reply_markup, chat_id, msg["message_id"], keyboard(job_id, code))
    if status is None:
        text = f"Job archived: {name} (it moves to archived_jobs.csv at your next CSV sync)"
    else:
        text = f"Application status updated: {name} → {status}"
    _safe(tg.send_message, cfg.chat_id, text)
    return {"action": "updated", "job_id": job_id, "status": label, "previous": res["previous"]}


def poll_updates(store, tg, cfg: Config) -> int:
    """Alternative to the webhook: process taps queued at Telegram (used when TELEGRAM_UPDATE_MODE=poll)."""
    try:
        updates = tg.get_updates(int(store.get_kv("tg_offset", "0") or 0))
    except TelegramError as exc:
        log.warning("Could not poll Telegram updates: %s", exc)
        return 0
    n = 0
    for up in updates:
        handle_update(up, store, tg, cfg)
        store.set_kv("tg_offset", str(up["update_id"] + 1))
        n += 1
    return n


# ----------------------------------------------------------------------------------------------
# WSGI webhook (Cloud Run / any WSGI host)
# ----------------------------------------------------------------------------------------------
_state: dict = {}


def _deps():
    if "store" not in _state:
        from jobstore import JobStore
        import fetch_jobs as fj
        _state["store"] = JobStore(os.environ["DATABASE_URL"], fj.FIELDS, fj.HISTORY_FIELDS)
        _state["cfg"] = load_config()
        _state["tg"] = TelegramClient(_state["cfg"].token)
    return _state["store"], _state["tg"], _state["cfg"]


def application(environ, start_response):
    def reply(code, body=b"ok"):
        start_response(code, [("Content-Type", "text/plain"), ("Content-Length", str(len(body)))])
        return [body]

    path, method = environ.get("PATH_INFO", ""), environ.get("REQUEST_METHOD", "")
    if path in ("/", "/healthz"):
        return reply("200 OK")
    if path not in ("/telegram", "/api/telegram") or method != "POST":
        return reply("404 Not Found", b"not found")
    try:
        store, tg, cfg = _deps()
    except Exception:  # noqa: BLE001
        log.exception("webhook is not configured")
        return reply("500 Internal Server Error", b"not configured")
    sent = environ.get("HTTP_X_TELEGRAM_BOT_API_SECRET_TOKEN", "")
    if not cfg.webhook_secret or not hmac.compare_digest(sent.encode(), cfg.webhook_secret.encode()):
        return reply("403 Forbidden", b"forbidden")
    try:
        size = int(environ.get("CONTENT_LENGTH") or 0)
        if size > 1_000_000:
            return reply("413 Payload Too Large", b"too large")
        update = json.loads(environ["wsgi.input"].read(size) or b"{}")
    except (ValueError, OSError):
        return reply("400 Bad Request", b"bad request")
    try:
        handle_update(update, store, tg, cfg)
    except Exception:  # noqa: BLE001
        log.exception("failed to process update")
        return reply("500 Internal Server Error", b"error")      # Telegram will retry
    return reply("200 OK")


# ----------------------------------------------------------------------------------------------
# Small admin CLI
# ----------------------------------------------------------------------------------------------
def _cli(argv) -> int:
    import fetch_jobs as fj
    fj.load_dotenv(fj.ENV_FILE)
    cmd = argv[0] if argv else ""
    cfg = load_config()
    if cmd in ("set-webhook", "delete-webhook", "info", "poll") and cfg.problems():
        print("ERROR: " + "; ".join(cfg.problems()))
        return 2
    tg = TelegramClient(cfg.token)
    try:
        if cmd == "set-webhook":
            if len(argv) < 2 or not argv[1].startswith("https://"):
                print("usage: python telegram_bot.py set-webhook https://YOUR-SERVICE-URL/telegram")
                return 2
            if not re.fullmatch(r"[A-Za-z0-9_-]{16,256}", cfg.webhook_secret):
                print("ERROR: set TELEGRAM_WEBHOOK_SECRET (16+ chars: letters, digits, _ or -) first")
                return 2
            tg.set_webhook(argv[1], cfg.webhook_secret)
            tg.set_commands()
            print("Webhook set.")
        elif cmd == "delete-webhook":
            tg.delete_webhook()
            print("Webhook removed.")
        elif cmd == "info":
            print(json.dumps(tg.webhook_info(), indent=2))
        elif cmd == "poll":
            from jobstore import JobStore
            store = JobStore(os.environ["DATABASE_URL"], fj.FIELDS, fj.HISTORY_FIELDS)
            print(f"Processed {poll_updates(store, tg, cfg)} update(s).")
        elif cmd == "serve":
            from wsgiref.simple_server import make_server
            port = int(os.environ.get("PORT", "8080"))
            print(f"Serving on :{port} (development server)")
            make_server("", port, application).serve_forever()
        else:
            print(__doc__)
            return 2
    except TelegramError as exc:
        print(f"Telegram error: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_cli(sys.argv[1:]))
