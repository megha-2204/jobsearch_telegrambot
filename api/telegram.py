"""Vercel entry point for instant button taps and /report. All logic is in telegram_bot.py."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fetch_jobs import apply_timezone  # noqa: E402
from telegram_bot import application as app  # noqa: E402,F401

apply_timezone("Asia/Kolkata")
