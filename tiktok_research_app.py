"""
TikTok Research API - Streamlit GUI
Version 1.2.4

A browser-based interface for collecting data from the TikTok Research API.
Supports video search, comment collection, user data queries, playlist info,
and TikTok Shop data. Built for academic researchers.

Run with:  streamlit run tiktok_research_app.py
       or: double-click run_tiktok_app.bat

Requirements: pip install streamlit requests
"""

import csv
import hashlib
import io
import json
import math
import os
import queue
import random
import re
import subprocess
import sys
import threading
import time
import traceback
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests
import streamlit as st

APP_VERSION = "1.2.4"

# Constants

SCRIPT_DIR = Path(__file__).resolve().parent
PRESETS_FILE = SCRIPT_DIR / "tiktok_presets.json"
ENV_FILE = SCRIPT_DIR / ".env"

API_BASE = "https://open.tiktokapis.com/v2"
REQUEST_TIMEOUT = (10, 60)          # seconds: (connect, read)
DAILY_REQUEST_BUDGET = 1000         # shared by most Research API endpoints
FOLLOW_REQUEST_BUDGET = 20000       # followers / following endpoints
USERNAME_BATCH_SIZE = 10            # TikTok API reliably handles up to ~10 usernames per query
RATE_LIMIT_WAITS = [30, 60, 120, 120]  # seconds to wait after successive 429s before assuming the daily quota is used up
UI_LOG_LINES = 300                  # lines of log shown on screen (the full log is written to file)

REGION_OPTIONS = {
    "AD": "Andorra (AD)",
    "AE": "United Arab Emirates (AE)",
    "AF": "Afghanistan (AF)",
    "AG": "Antigua and Barbuda (AG)",
    "AI": "Anguilla (AI)",
    "AL": "Albania (AL)",
    "AM": "Armenia (AM)",
    "AO": "Angola (AO)",
    "AQ": "Antarctica (AQ)",
    "AR": "Argentina (AR)",
    "AS": "American Samoa (AS)",
    "AT": "Austria (AT)",
    "AU": "Australia (AU)",
    "AW": "Aruba (AW)",
    "AX": "Åland Islands (AX)",
    "AZ": "Azerbaijan (AZ)",
    "BA": "Bosnia and Herzegovina (BA)",
    "BB": "Barbados (BB)",
    "BD": "Bangladesh (BD)",
    "BE": "Belgium (BE)",
    "BF": "Burkina Faso (BF)",
    "BG": "Bulgaria (BG)",
    "BH": "Bahrain (BH)",
    "BI": "Burundi (BI)",
    "BJ": "Benin (BJ)",
    "BL": "Saint Barthélemy (BL)",
    "BM": "Bermuda (BM)",
    "BN": "Brunei (BN)",
    "BO": "Bolivia (BO)",
    "BQ": "Caribbean Netherlands (BQ)",
    "BR": "Brazil (BR)",
    "BS": "Bahamas (BS)",
    "BT": "Bhutan (BT)",
    "BV": "Bouvet Island (BV)",
    "BW": "Botswana (BW)",
    "BY": "Belarus (BY)",
    "BZ": "Belize (BZ)",
    "CA": "Canada (CA)",
    "CD": "DR Congo (CD)",
    "CF": "Central African Republic (CF)",
    "CG": "Republic of the Congo (CG)",
    "CH": "Switzerland (CH)",
    "CI": "Côte d'Ivoire (CI)",
    "CK": "Cook Islands (CK)",
    "CL": "Chile (CL)",
    "CM": "Cameroon (CM)",
    "CN": "China (CN)",
    "CO": "Colombia (CO)",
    "CR": "Costa Rica (CR)",
    "CU": "Cuba (CU)",
    "CV": "Cape Verde (CV)",
    "CW": "Curaçao (CW)",
    "CY": "Cyprus (CY)",
    "CZ": "Czech Republic (CZ)",
    "DE": "Germany (DE)",
    "DJ": "Djibouti (DJ)",
    "DK": "Denmark (DK)",
    "DM": "Dominica (DM)",
    "DO": "Dominican Republic (DO)",
    "DZ": "Algeria (DZ)",
    "EC": "Ecuador (EC)",
    "EE": "Estonia (EE)",
    "EG": "Egypt (EG)",
    "EH": "Western Sahara (EH)",
    "ER": "Eritrea (ER)",
    "ES": "Spain (ES)",
    "ET": "Ethiopia (ET)",
    "FI": "Finland (FI)",
    "FJ": "Fiji (FJ)",
    "FK": "Falkland Islands (FK)",
    "FM": "Micronesia (FM)",
    "FO": "Faroe Islands (FO)",
    "FR": "France (FR)",
    "GA": "Gabon (GA)",
    "GB": "United Kingdom (GB)",
    "GD": "Grenada (GD)",
    "GE": "Georgia (GE)",
    "GF": "French Guiana (GF)",
    "GG": "Guernsey (GG)",
    "GH": "Ghana (GH)",
    "GI": "Gibraltar (GI)",
    "GL": "Greenland (GL)",
    "GM": "Gambia (GM)",
    "GN": "Guinea (GN)",
    "GP": "Guadeloupe (GP)",
    "GQ": "Equatorial Guinea (GQ)",
    "GR": "Greece (GR)",
    "GU": "Guam (GU)",
    "GW": "Guinea-Bissau (GW)",
    "GY": "Guyana (GY)",
    "HK": "Hong Kong (HK)",
    "HN": "Honduras (HN)",
    "HR": "Croatia (HR)",
    "HT": "Haiti (HT)",
    "HU": "Hungary (HU)",
    "ID": "Indonesia (ID)",
    "IE": "Ireland (IE)",
    "IL": "Israel (IL)",
    "IM": "Isle of Man (IM)",
    "IN": "India (IN)",
    "IO": "British Indian Ocean Territory (IO)",
    "IQ": "Iraq (IQ)",
    "IR": "Iran (IR)",
    "IS": "Iceland (IS)",
    "IT": "Italy (IT)",
    "JE": "Jersey (JE)",
    "JM": "Jamaica (JM)",
    "JO": "Jordan (JO)",
    "JP": "Japan (JP)",
    "KE": "Kenya (KE)",
    "KG": "Kyrgyzstan (KG)",
    "KH": "Cambodia (KH)",
    "KI": "Kiribati (KI)",
    "KM": "Comoros (KM)",
    "KN": "Saint Kitts and Nevis (KN)",
    "KR": "South Korea (KR)",
    "KW": "Kuwait (KW)",
    "KY": "Cayman Islands (KY)",
    "KZ": "Kazakhstan (KZ)",
    "LA": "Laos (LA)",
    "LB": "Lebanon (LB)",
    "LC": "Saint Lucia (LC)",
    "LI": "Liechtenstein (LI)",
    "LK": "Sri Lanka (LK)",
    "LR": "Liberia (LR)",
    "LS": "Lesotho (LS)",
    "LT": "Lithuania (LT)",
    "LU": "Luxembourg (LU)",
    "LV": "Latvia (LV)",
    "LY": "Libya (LY)",
    "MA": "Morocco (MA)",
    "MC": "Monaco (MC)",
    "MD": "Moldova (MD)",
    "ME": "Montenegro (ME)",
    "MF": "Saint Martin (MF)",
    "MG": "Madagascar (MG)",
    "MH": "Marshall Islands (MH)",
    "MK": "North Macedonia (MK)",
    "ML": "Mali (ML)",
    "MM": "Myanmar (MM)",
    "MN": "Mongolia (MN)",
    "MO": "Macau (MO)",
    "MP": "Northern Mariana Islands (MP)",
    "MQ": "Martinique (MQ)",
    "MR": "Mauritania (MR)",
    "MS": "Montserrat (MS)",
    "MT": "Malta (MT)",
    "MU": "Mauritius (MU)",
    "MV": "Maldives (MV)",
    "MW": "Malawi (MW)",
    "MX": "Mexico (MX)",
    "MY": "Malaysia (MY)",
    "MZ": "Mozambique (MZ)",
    "NA": "Namibia (NA)",
    "NC": "New Caledonia (NC)",
    "NE": "Niger (NE)",
    "NF": "Norfolk Island (NF)",
    "NG": "Nigeria (NG)",
    "NI": "Nicaragua (NI)",
    "NL": "Netherlands (NL)",
    "NO": "Norway (NO)",
    "NP": "Nepal (NP)",
    "NR": "Nauru (NR)",
    "NU": "Niue (NU)",
    "NZ": "New Zealand (NZ)",
    "OM": "Oman (OM)",
    "PA": "Panama (PA)",
    "PE": "Peru (PE)",
    "PF": "French Polynesia (PF)",
    "PG": "Papua New Guinea (PG)",
    "PH": "Philippines (PH)",
    "PK": "Pakistan (PK)",
    "PL": "Poland (PL)",
    "PM": "Saint Pierre and Miquelon (PM)",
    "PN": "Pitcairn Islands (PN)",
    "PR": "Puerto Rico (PR)",
    "PS": "Palestine (PS)",
    "PT": "Portugal (PT)",
    "PW": "Palau (PW)",
    "PY": "Paraguay (PY)",
    "QA": "Qatar (QA)",
    "RE": "Réunion (RE)",
    "RO": "Romania (RO)",
    "RS": "Serbia (RS)",
    "RU": "Russia (RU)",
    "RW": "Rwanda (RW)",
    "SA": "Saudi Arabia (SA)",
    "SB": "Solomon Islands (SB)",
    "SC": "Seychelles (SC)",
    "SD": "Sudan (SD)",
    "SE": "Sweden (SE)",
    "SG": "Singapore (SG)",
    "SH": "Saint Helena (SH)",
    "SI": "Slovenia (SI)",
    "SK": "Slovakia (SK)",
    "SL": "Sierra Leone (SL)",
    "SM": "San Marino (SM)",
    "SN": "Senegal (SN)",
    "SO": "Somalia (SO)",
    "SR": "Suriname (SR)",
    "SS": "South Sudan (SS)",
    "ST": "São Tomé and Príncipe (ST)",
    "SV": "El Salvador (SV)",
    "SX": "Sint Maarten (SX)",
    "SY": "Syria (SY)",
    "SZ": "Eswatini (SZ)",
    "TC": "Turks and Caicos Islands (TC)",
    "TD": "Chad (TD)",
    "TF": "French Southern Territories (TF)",
    "TG": "Togo (TG)",
    "TH": "Thailand (TH)",
    "TJ": "Tajikistan (TJ)",
    "TK": "Tokelau (TK)",
    "TL": "Timor-Leste (TL)",
    "TM": "Turkmenistan (TM)",
    "TN": "Tunisia (TN)",
    "TO": "Tonga (TO)",
    "TP": "East Timor (legacy) (TP)",
    "TR": "Turkey (TR)",
    "TT": "Trinidad and Tobago (TT)",
    "TV": "Tuvalu (TV)",
    "TW": "Taiwan (TW)",
    "TZ": "Tanzania (TZ)",
    "UA": "Ukraine (UA)",
    "UG": "Uganda (UG)",
    "UM": "US Minor Outlying Islands (UM)",
    "US": "United States (US)",
    "UY": "Uruguay (UY)",
    "UZ": "Uzbekistan (UZ)",
    "VA": "Vatican City (VA)",
    "VC": "Saint Vincent and the Grenadines (VC)",
    "VE": "Venezuela (VE)",
    "VG": "British Virgin Islands (VG)",
    "VI": "US Virgin Islands (VI)",
    "VN": "Vietnam (VN)",
    "VU": "Vanuatu (VU)",
    "WF": "Wallis and Futuna (WF)",
    "WS": "Samoa (WS)",
    "XK": "Kosovo (XK)",
    "YE": "Yemen (YE)",
    "YT": "Mayotte (YT)",
    "ZA": "South Africa (ZA)",
    "ZM": "Zambia (ZM)",
    "ZW": "Zimbabwe (ZW)",
}
VIDEO_LENGTH_OPTIONS = ["(any)", "SHORT", "MID", "LONG", "EXTRA_LONG"]

# Fields
#
# Field availability differs by endpoint (voice_to_text, effect_ids and playlist_id
# are only offered by the video query endpoint), but every video CSV uses the same
# column layout so files from different modes can be combined, or fed into comment
# collection.

VIDEO_BASE_FIELDS = [
    "id", "create_time", "username", "region_code", "video_description",
    "music_id", "like_count", "comment_count", "share_count", "view_count",
    "favorites_count", "video_duration", "hashtag_names",
    "video_label", "is_stem_verified", "video_tag",
]
VIDEO_QUERY_ONLY_FIELDS = ["voice_to_text", "effect_ids", "playlist_id"]
VIDEO_EXTENDED_FIELDS = [
    "hashtag_info_list", "video_mention_list", "sticker_info_list", "effect_info_list",
]

VIDEO_CSV_FIELDS = [
    "video_link", "id", "create_time", "create_time_utc", "username", "region_code",
    "video_description", "voice_to_text", "music_id",
    "like_count", "comment_count", "share_count", "view_count", "favorites_count",
    "video_duration", "effect_ids", "hashtag_names", "playlist_id",
    "video_label", "is_stem_verified", "video_tag",
] + VIDEO_EXTENDED_FIELDS

USER_VIDEO_CSV_FIELDS = ["queried_username"] + VIDEO_CSV_FIELDS

COMMENT_FIELDS = "id,video_id,text,like_count,reply_count,parent_comment_id,create_time"
COMMENT_CSV_FIELDS = [
    "video_username", "video_id", "id", "parent_comment_id", "is_reply",
    "reply_to", "text", "like_count", "reply_count", "create_time", "create_time_utc",
    "video_description", "voice_to_text",
]
# Layout used from 1.1 to 1.2.3 (before reply_to); such files are upgraded in place
LEGACY_COMMENT_CSV_FIELDS = [f for f in COMMENT_CSV_FIELDS if f != "reply_to"]

USER_INFO_FIELDS = (
    "display_name,bio_description,avatar_url,is_verified,"
    "follower_count,following_count,likes_count,video_count"
)
USER_INFO_CSV_FIELDS = [
    "username", "display_name", "bio_description", "avatar_url",
    "is_verified", "follower_count", "following_count", "likes_count", "video_count",
]
USER_RELATION_CSV_FIELDS = ["queried_username", "username", "display_name"]

PLAYLIST_FIELDS = "playlist_id,playlist_name,playlist_video_ids,playlist_item_total,playlist_last_updated"
PLAYLIST_CSV_FIELDS = [
    "playlist_id", "playlist_name", "playlist_item_total",
    "playlist_last_updated", "playlist_last_updated_utc", "position", "video_id",
]

SHOP_INFO_FIELDS = "shop_name,shop_rating,shop_review_count,item_sold_count,shop_id"
SHOP_INFO_CSV = ["shop_id", "shop_name", "shop_rating", "shop_review_count", "item_sold_count"]

SHOP_PRODUCT_FIELDS = (
    "product_id,product_name,product_description,product_price,"
    "product_sold_count,product_review_count,"
    "product_rating_1_count,product_rating_2_count,product_rating_3_count,"
    "product_rating_4_count,product_rating_5_count"
)
SHOP_PRODUCT_CSV = [
    "shop_id", "product_id", "product_name", "product_description", "product_price",
    "product_sold_count", "product_review_count",
    "product_rating_1_count", "product_rating_2_count", "product_rating_3_count",
    "product_rating_4_count", "product_rating_5_count",
]

SHOP_REVIEW_FIELDS = "product_name,review_text,review_like_count,create_time,review_rating"
SHOP_REVIEW_CSV = [
    "product_id", "product_name", "review_text", "review_like_count",
    "create_time", "create_time_utc", "review_rating",
]


def video_fields_param(endpoint: str, extended: bool) -> str:
    """Comma-separated field list for a video endpoint ('query' or 'user')."""
    fields = list(VIDEO_BASE_FIELDS)
    if endpoint == "query":
        fields += VIDEO_QUERY_ONLY_FIELDS
    if extended:
        fields += VIDEO_EXTENDED_FIELDS
    return ",".join(fields)


# Small helpers

def utc_iso(ts) -> str:
    """Unix seconds to 'YYYY-MM-DD HH:MM:SS' (UTC). Blank if missing or invalid."""
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def to_cell(value):
    """Lists and dicts become JSON (readable in R, pandas and Excel); None becomes blank."""
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return value


def to_int(value, default=0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def read_csv_header(path: Path):
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            return next(csv.reader(f), None)
    except (OSError, UnicodeDecodeError):
        return None


def clean_lines(text: str) -> list:
    return [t.strip() for t in (text or "").splitlines() if t.strip()]


def clean_usernames(text_or_list) -> list:
    items = clean_lines(text_or_list) if isinstance(text_or_list, str) else text_or_list
    out, seen = [], set()
    for u in items:
        u = str(u).strip().lstrip("@")
        if u and u.lower() not in seen:
            seen.add(u.lower())
            out.append(u)
    return out


# Errors
#
# CollectionStopped and its subclasses end the whole run. Progress so far is kept
# (rows are written as they arrive and completed units are checkpointed), so the
# run can be resumed. ApiError is a failure of a single request and is handled
# by whoever made the request.

class CollectionStopped(Exception):
    pass


class QuotaExhausted(CollectionStopped):
    pass


class RequestCapReached(CollectionStopped):
    pass


class NetworkFailure(CollectionStopped):
    pass


class AuthFailure(CollectionStopped):
    pass


class OutputFileError(CollectionStopped):
    pass


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, log_id: str = ""):
        self.status, self.code, self.message, self.log_id = status, code, message, log_id
        super().__init__(str(self))

    def __str__(self):
        text = f"HTTP {self.status}"
        if self.code:
            text += f" {self.code}"
        if self.message:
            text += f": {self.message}"
        if self.log_id:
            text += f" (log_id {self.log_id})"
        return text


# Credentials (.env)

def load_env_credentials() -> tuple:
    """Load client key and secret from .env file if it exists."""
    if not ENV_FILE.exists():
        return "", ""
    try:
        env = {}
        for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, _, v = line.partition("=")
                env[k.strip()] = v.strip().strip('"').strip("'")
        return env.get("TIKTOK_CLIENT_KEY", ""), env.get("TIKTOK_CLIENT_SECRET", "")
    except Exception:
        return "", ""


def save_env_credentials(client_key: str, client_secret: str):
    """Save credentials to .env file."""
    ENV_FILE.write_text(
        "# TikTok Research API credentials\n"
        "# This file is stored locally - do not share it or commit it to version control.\n"
        f"TIKTOK_CLIENT_KEY={client_key.strip()}\n"
        f"TIKTOK_CLIENT_SECRET={client_secret.strip()}\n",
        encoding="utf-8",
    )


def delete_env_credentials():
    if ENV_FILE.exists():
        ENV_FILE.unlink()


# Preset helpers

def load_presets() -> dict:
    if PRESETS_FILE.exists():
        try:
            return json.loads(PRESETS_FILE.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_presets(presets: dict):
    PRESETS_FILE.write_text(json.dumps(presets, indent=2, ensure_ascii=False), encoding="utf-8")


# API client
#
# Every request goes through TikTokClient.post(), which handles timeouts, token
# refresh, rate limits, the daily quota and retries in one place, and keeps the
# error details TikTok sends back (code, message, log_id).

def _response_json(resp) -> dict:
    try:
        body = resp.json()
        return body if isinstance(body, dict) else {}
    except ValueError:
        return {}


class TikTokClient:
    TOKEN_URL = f"{API_BASE}/oauth/token/"

    def __init__(self, client_key: str, client_secret: str, request_cap=None):
        self._key = client_key.strip()
        self._secret = client_secret.strip()
        self._token = None
        self._expires_at = 0.0
        self._lock = threading.Lock()
        self.requests_made = 0
        self.request_cap = request_cap
        self.stop_event = threading.Event()

    # Token handling

    def authenticate(self):
        with self._lock:
            self._refresh_token()

    def _refresh_token(self):
        try:
            resp = requests.post(
                self.TOKEN_URL,
                data={
                    "client_key": self._key,
                    "client_secret": self._secret,
                    "grant_type": "client_credentials",
                },
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as e:
            raise AuthFailure(f"Could not reach TikTok to authenticate: {e}")
        body = _response_json(resp)
        token = body.get("access_token")
        if resp.status_code != 200 or not token:
            detail = body.get("error_description") or body.get("error") or resp.text[:200]
            raise AuthFailure(f"Authentication failed (HTTP {resp.status_code}): {detail}")
        self._token = token
        # Client tokens currently last two hours; refresh five minutes early
        self._expires_at = time.time() + to_int(body.get("expires_in"), 7200)

    def _current_token(self) -> str:
        with self._lock:
            if not self._token or time.time() > self._expires_at - 300:
                self._refresh_token()
            return self._token

    def _refresh_if_unchanged(self, failed_token: str):
        with self._lock:
            if self._token == failed_token:
                self._refresh_token()

    # Waiting

    def pause(self, seconds: float):
        """Sleep, but wake immediately if the run is being stopped."""
        if self.stop_event.wait(seconds):
            raise CollectionStopped("Run stopped")

    # Requests

    def post(self, path: str, payload: dict, fields: str = None,
             max_attempts: int = 4, log=None) -> dict:
        """
        POST to a Research API endpoint and return the response's `data` object.

        Retries network errors and 5xx responses up to max_attempts, waits out
        per-minute rate limits, refreshes the token once on a 401, and raises
        QuotaExhausted when the daily quota appears to be used up. Any other error
        response raises ApiError straight away.
        """
        url = API_BASE + path + (f"?fields={fields}" if fields else "")
        attempts = 0
        rate_limit_hits = 0
        auth_retried = False

        def note(msg):
            if log:
                log(msg)

        while True:
            if self.stop_event.is_set():
                raise CollectionStopped("Run stopped")
            if self.request_cap is not None and self.requests_made >= self.request_cap:
                raise RequestCapReached(
                    f"Reached the request limit set for this run ({self.request_cap:,} requests)."
                )

            token = self._current_token()
            try:
                resp = requests.post(
                    url,
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    json=payload,
                    timeout=REQUEST_TIMEOUT,
                )
            except requests.RequestException as e:
                attempts += 1
                if attempts >= max_attempts:
                    raise NetworkFailure(f"Network error after {attempts} attempts: {e}")
                wait_s = min(5 * 2 ** (attempts - 1), 60)
                note(f"    ⚠️ Network error ({e.__class__.__name__}), retrying in {wait_s}s")
                self.pause(wait_s)
                continue

            with self._lock:
                self.requests_made += 1

            body = _response_json(resp)
            err = body.get("error") or {}
            code = str(err.get("code") or "")
            message = str(err.get("message") or "")
            log_id = str(err.get("log_id") or "")

            if resp.status_code == 200 and code in ("", "ok"):
                return body.get("data") or {}

            if resp.status_code == 401 or code == "access_token_invalid":
                if auth_retried:
                    raise AuthFailure(str(ApiError(resp.status_code, code, message, log_id)))
                auth_retried = True
                note("    🔑 Access token expired, refreshing")
                self._refresh_if_unchanged(token)
                continue

            if resp.status_code == 429:
                text = f"{code} {message}".lower()
                if "daily" in text or "quota" in text or rate_limit_hits >= len(RATE_LIMIT_WAITS):
                    raise QuotaExhausted(
                        "TikTok is refusing further requests (HTTP 429), so the daily quota "
                        "looks used up. It resets at midnight UTC. "
                        f"Last response: {ApiError(resp.status_code, code, message, log_id)}"
                    )
                wait_s = RATE_LIMIT_WAITS[rate_limit_hits]
                rate_limit_hits += 1
                note(f"    ⏳ Rate limit reached, waiting {wait_s}s")
                self.pause(wait_s)
                continue

            if resp.status_code >= 500:
                attempts += 1
                error = ApiError(resp.status_code, code, message or resp.text[:200], log_id)
                if attempts >= max_attempts:
                    raise error
                wait_s = min(5 * 2 ** (attempts - 1), 60)
                note(f"    ⚠️ {error}, retrying in {wait_s}s (attempt {attempts + 1}/{max_attempts})")
                self.pause(wait_s)
                continue

            raise ApiError(resp.status_code, code, message or resp.text[:200], log_id)


# Output: CSV files, run records and checkpoints

class CsvSink:
    """
    Thread-safe CSV writer.

    - Writes rows as they arrive, so nothing is lost if a run stops.
    - Skips rows whose key (e.g. video ID) is already in the file, so retries,
      resumed runs and overlapping queries never create duplicates.
    - Refuses to append to a file with different columns.
    - Writes UTF-8 with a BOM so Excel shows emoji and accented characters correctly.
    """

    def __init__(self, path: Path, fieldnames: list, key_fields: tuple, write_mode: str = "append"):
        self.path = path
        self.fieldnames = list(fieldnames)
        self.key_fields = tuple(key_fields)
        self.written = 0
        self.duplicates = 0
        self._seen = set()
        self._lock = threading.Lock()

        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if write_mode == "overwrite" and path.exists():
                path.unlink()
        except OSError as e:
            raise OutputFileError(self._file_error_text(e))

        if path.exists() and path.stat().st_size > 0:
            header = read_csv_header(path)
            if header != self.fieldnames:
                raise OutputFileError(
                    f"{path.name} already exists with different columns, so it can't be appended to. "
                    "Choose 'Overwrite' or 'Save as a new file'."
                )
            with open(path, "r", encoding="utf-8-sig", newline="") as f:
                for row in csv.DictReader(f):
                    self._seen.add(self._key(row))

    def _key(self, row: dict) -> tuple:
        return tuple(str(to_cell(row.get(k))) for k in self.key_fields)

    def _file_error_text(self, e) -> str:
        return (
            f"Could not write to {self.path}: {e}. If the file is open in Excel or another "
            "program, close it and run again with Resume ticked."
        )

    @property
    def existing_rows(self) -> int:
        """Rows in the file when the sink was opened."""
        return len(self._seen) - self.written

    @property
    def total_rows(self) -> int:
        return len(self._seen)

    def write(self, rows: list) -> int:
        """Write rows, skipping duplicates. Returns the number of new rows."""
        if not rows:
            return 0
        with self._lock:
            new_rows = []
            for r in rows:
                key = self._key(r)
                if key in self._seen:
                    self.duplicates += 1
                    continue
                self._seen.add(key)
                new_rows.append({k: to_cell(r.get(k)) for k in self.fieldnames})
            if not new_rows:
                return 0
            try:
                is_new = not self.path.exists() or self.path.stat().st_size == 0
                with open(self.path, "a", newline="", encoding="utf-8-sig") as f:
                    writer = csv.DictWriter(f, fieldnames=self.fieldnames)
                    if is_new:
                        writer.writeheader()
                    writer.writerows(new_rows)
            except OSError as e:
                for r in new_rows:
                    self._seen.discard(self._key(r))
                raise OutputFileError(self._file_error_text(e))
            self.written += len(new_rows)
            return len(new_rows)


class RunRecorder:
    """
    Keeps the on-screen log, a full log file, and a JSON record of the run
    (parameters, exact query, requests used, failures, outcome), saved in runs_dir
    (or next to the CSV if none is given).
    Safe to call log() from worker threads; the screen is updated from the main thread.
    """

    def __init__(self, mode: str, output_path: Path, parameters: dict, ui_area=None, runs_dir: Path = None):
        if runs_dir is not None:
            runs_dir.mkdir(parents=True, exist_ok=True)
            base = runs_dir / f"{datetime.now().strftime('%Y-%m-%d_%H%M%S')}_{output_path.stem}"
            n = 2
            while base.with_suffix(".json").exists():
                base = runs_dir / f"{datetime.now().strftime('%Y-%m-%d_%H%M%S')}_{output_path.stem}_{n}"
                n += 1
        else:
            base = output_path.with_name(f"{output_path.stem}_run_{datetime.now().strftime('%Y%m%d-%H%M%S')}")
        self.log_path = base.with_suffix(".log")
        self.record_path = base.with_suffix(".json")
        self.record = {
            "app": "TikTok Research API GUI",
            "app_version": APP_VERSION,
            "mode": mode,
            "started_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "finished_utc": None,
            "status": "running",
            "output_file": str(output_path),
            "log_file": str(self.log_path),
            "parameters": parameters,
            "requests_made": 0,
            "rows_written": 0,
            "duplicate_rows_skipped": 0,
            "units": [],
            "failures": [],
        }
        self._lines = []
        self._queue = queue.Queue()
        self._lock = threading.Lock()
        self._ui = ui_area
        self._main_thread = threading.current_thread()
        output_path.parent.mkdir(parents=True, exist_ok=True)
        self._save_record()

    def log(self, msg: str):
        with self._lock:
            try:
                with open(self.log_path, "a", encoding="utf-8") as f:
                    f.write(msg + "\n")
            except OSError:
                pass
        self._queue.put(msg)
        if threading.current_thread() is self._main_thread:
            self.flush_ui()

    def flush_ui(self):
        changed = False
        while True:
            try:
                self._lines.append(self._queue.get_nowait())
                changed = True
            except queue.Empty:
                break
        if changed and self._ui is not None:
            shown = self._lines[-UI_LOG_LINES:]
            prefix = ""
            if len(self._lines) > UI_LOG_LINES:
                prefix = f"(showing the last {UI_LOG_LINES} lines; full log in {self.log_path.name})\n\n"
            self._ui.text(prefix + "\n".join(shown))

    def unit(self, **info):
        with self._lock:
            self.record["units"].append(info)

    def failure(self, **info):
        with self._lock:
            self.record["failures"].append(info)

    def _save_record(self):
        try:
            tmp = self.record_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self.record, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
            tmp.replace(self.record_path)
        except OSError:
            pass

    def finish(self, status: str, client=None, sinks=()):
        self.record["status"] = status
        self.record["finished_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        if client is not None:
            self.record["requests_made"] = client.requests_made
        self.record["rows_written"] = sum(s.written for s in sinks)
        self.record["duplicate_rows_skipped"] = sum(s.duplicates for s in sinks)
        self._save_record()


class Checkpoint:
    """
    Records which units of work (e.g. a date window for a username batch, or a video's
    comments) have finished, so a stopped run can resume without repeating them.
    Stored next to the CSV. A checkpoint only applies to the same settings (signature).
    """

    def __init__(self, output_path: Path, signature: dict):
        self.path = output_path.with_name(output_path.name + ".checkpoint.json")
        self.signature = hashlib.sha1(
            json.dumps(signature, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()[:16]
        self.done = set()

    def peek(self) -> dict:
        """Return {'exists', 'matches', 'done'} without loading."""
        if not self.path.exists():
            return {"exists": False, "matches": False, "done": 0}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except Exception:
            return {"exists": True, "matches": False, "done": 0}
        matches = data.get("signature") == self.signature
        units = data.get("done", []) if matches else []
        return {"exists": True, "matches": matches, "done": len(units), "units": units,
                "updated": data.get("updated_utc", "")}

    def load(self):
        info = self.peek()
        if info["matches"]:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            self.done = set(data.get("done", []))

    def mark(self, unit: str):
        self.done.add(unit)
        data = {
            "signature": self.signature,
            "updated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "done": sorted(self.done),
        }
        try:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(data), encoding="utf-8")
            tmp.replace(self.path)
        except OSError:
            pass

    def clear(self):
        self.done = set()
        try:
            if self.path.exists():
                self.path.unlink()
        except OSError:
            pass


# Projects and collections
#
# All output is organised as:
#   <projects folder>/<project>/<data type>/<collection>/
#       videos.csv (or comments.csv, followers.csv, ...)
#       collection.json   settings, source and a summary of every run
#       runs/             a JSON record and a full log for each run
# A collection is one dataset: a new query starts a new collection, and
# resuming or extending a query adds to the same one.

SETTINGS_FILE = SCRIPT_DIR / "tiktok_app_settings.json"
NEW_PROJECT = "\x00new_project"  # sentinel option in the project list (can't clash with a folder name)
DEFAULT_PROJECTS_ROOT = SCRIPT_DIR / "TikTok Projects"

MODE_FOLDERS = {
    "video": "video_data",
    "comments": "comment_data",
    "user": "user_data",
    "playlists": "playlist_data",
    "shop": "shop_data",
}
COLLECTION_FILE = "collection.json"
_WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL"} | {f"{p}{i}" for p in ("COM", "LPT") for i in range(1, 10)}


def load_app_settings() -> dict:
    try:
        return json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_app_settings(settings: dict):
    try:
        SETTINGS_FILE.write_text(json.dumps(settings, indent=2, ensure_ascii=False), encoding="utf-8")
    except OSError:
        pass


def safe_folder_name(name: str) -> str:
    """Make a name safe as a folder name on Windows, Mac and Linux."""
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", str(name or "")).strip().rstrip(". ")
    name = re.sub(r"\s+", " ", name)[:80].strip()
    if name.upper() in _WINDOWS_RESERVED:
        name += "_"
    return name


def slugify(text: str, max_len: int = 40) -> str:
    text = re.sub(r"[^\w-]+", "_", str(text), flags=re.UNICODE).strip("_").lower()
    return text[:max_len].strip("_")


def list_projects(root: Path) -> list:
    try:
        return sorted((p.name for p in root.iterdir() if p.is_dir() and not p.name.startswith(".")),
                      key=str.lower)
    except OSError:
        return []


def create_project(root: Path, name: str) -> Path:
    project_dir = root / name
    for folder in MODE_FOLDERS.values():
        (project_dir / folder).mkdir(parents=True, exist_ok=True)
    info_path = project_dir / "project.json"
    if not info_path.exists():
        info_path.write_text(json.dumps({
            "name": name,
            "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "app_version": APP_VERSION,
        }, indent=2, ensure_ascii=False), encoding="utf-8")
    return project_dir


def mode_dir(project_dir: Path, mode: str) -> Path:
    return project_dir / MODE_FOLDERS[mode]


def read_collection_info(coll_dir: Path) -> dict:
    try:
        return json.loads((coll_dir / COLLECTION_FILE).read_text(encoding="utf-8"))
    except Exception:
        return {}


def list_collections(project_dir: Path, mode: str) -> list:
    """Collections of one data type, most recently used first."""
    folder = mode_dir(project_dir, mode)
    try:
        dirs = [p for p in folder.iterdir() if p.is_dir() and not p.name.startswith(".")]
    except OSError:
        return []

    def last_used(p):
        info_file = p / COLLECTION_FILE
        return (info_file if info_file.exists() else p).stat().st_mtime

    return sorted(dirs, key=last_used, reverse=True)


def collection_label(coll_dir: Path) -> str:
    info = read_collection_info(coll_dir)
    parts = []
    rows = info.get("rows") or {}
    if rows:
        parts.append(", ".join(f"{n:,} {Path(f).stem.replace('_', ' ')}" for f, n in rows.items()))
    if info.get("updated_utc"):
        parts.append(f"last run {info['updated_utc'][:10]}")
    return coll_dir.name + (f"  ({'; '.join(parts)})" if parts else "")


def next_free_name(folder: Path, base: str) -> str:
    base = safe_folder_name(base) or "collection"
    if not (folder / base).exists():
        return base
    i = 2
    while (folder / f"{base}_{i}").exists():
        i += 1
    return f"{base}_{i}"


def settings_hash(settings: dict) -> str:
    return hashlib.sha1(json.dumps(settings, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:16]


def update_collection_info(coll_dir: Path, mode: str, settings: dict = None, source=None,
                           run: dict = None, rows: dict = None, signature: str = None):
    info = read_collection_info(coll_dir)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    info.setdefault("name", coll_dir.name)
    info.setdefault("data_type", MODE_FOLDERS[mode])
    info.setdefault("created_utc", now)
    info["updated_utc"] = now
    info["app_version"] = APP_VERSION
    if settings is not None:
        info["settings"] = settings
    if source is not None:
        info["source"] = source
    if signature:
        info["signature"] = signature
    if rows:
        info.setdefault("rows", {}).update(rows)
    if run:
        info.setdefault("runs", []).append(run)
    try:
        coll_dir.mkdir(parents=True, exist_ok=True)
        tmp = coll_dir / (COLLECTION_FILE + ".tmp")
        tmp.write_text(json.dumps(info, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
        tmp.replace(coll_dir / COLLECTION_FILE)
    except OSError:
        pass


def video_sources(project_dir: Path) -> list:
    """Video CSVs in a project that comments can be collected for: [(label, path)]."""
    sources = []
    for coll in list_collections(project_dir, "video"):
        if (coll / "videos.csv").exists():
            sources.append((f"{MODE_FOLDERS['video']} / {coll.name}", coll / "videos.csv"))
    for coll in list_collections(project_dir, "user"):
        for name in ("pinned_videos.csv", "liked_videos.csv"):
            if (coll / name).exists():
                sources.append((f"{MODE_FOLDERS['user']} / {coll.name} / {name}", coll / name))
    return sources


# The folder browser runs in a separate Python process: macOS only allows windows on a
# program's main thread, and Streamlit runs this script on a background thread.
_FOLDER_PICKER = r"""
import sys
import tkinter as tk
from tkinter import filedialog
root = tk.Tk()
root.withdraw()
try:
    root.attributes("-topmost", True)
except Exception:
    pass
path = filedialog.askdirectory(initialdir=sys.argv[1], title=sys.argv[2], mustexist=False)
root.destroy()
sys.stdout.write(path or "")
"""


def choose_folder(initial: Path, title: str) -> tuple:
    """
    Open the computer's own folder browser. Returns (chosen folder or None if cancelled, error or None).
    """
    start = initial if initial.exists() else SCRIPT_DIR
    try:
        result = subprocess.run(
            [sys.executable, "-c", _FOLDER_PICKER, str(start), title],
            capture_output=True, text=True, timeout=900,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except Exception as e:
        return None, str(e)
    if result.returncode != 0:
        lines = result.stderr.strip().splitlines()
        return None, lines[-1] if lines else f"exit code {result.returncode}"
    chosen = result.stdout.strip()
    return (Path(chosen) if chosen else None), None


def open_folder(path: Path) -> bool:
    """Open a folder in Explorer / Finder / the file manager (the app runs on the user's own computer)."""
    try:
        path.mkdir(parents=True, exist_ok=True)
        if sys.platform.startswith("win"):
            os.startfile(str(path))  # noqa: only exists on Windows
        elif sys.platform == "darwin":
            subprocess.Popen(["open", str(path)])
        else:
            subprocess.Popen(["xdg-open", str(path)])
        return True
    except Exception:
        return False


# Date windows

WINDOW_SIZES = {"Days": "day", "Weeks": "week", "Months": "month"}


def make_windows(start: date, end: date, size: str, newest_first: bool = False) -> list:
    """
    Split [start, end] into windows of one day, seven days, or one calendar month.
    The API allows at most 30 days between start_date and end_date, which a calendar
    month (e.g. 1st to 31st) satisfies.
    """
    windows, current = [], start
    while current <= end:
        if size == "day":
            w_end = current
        elif size == "week":
            w_end = min(current + timedelta(days=6), end)
        else:
            next_month = (current.replace(day=28) + timedelta(days=4)).replace(day=1)
            w_end = min(next_month - timedelta(days=1), end)
        windows.append((current.strftime("%Y%m%d"), w_end.strftime("%Y%m%d")))
        current = w_end + timedelta(days=1)
    if newest_first:
        windows.reverse()
    return windows


def window_label(w_start: str, w_end: str) -> str:
    fmt = lambda s: datetime.strptime(s, "%Y%m%d").strftime("%d %b %Y")
    return fmt(w_start) if w_start == w_end else f"{fmt(w_start)} to {fmt(w_end)}"


def make_batches(usernames: list) -> list:
    if not usernames:
        return [[]]
    return [usernames[i:i + USERNAME_BATCH_SIZE] for i in range(0, len(usernames), USERNAME_BATCH_SIZE)]


def pages_from_budget(budget: int, n_windows: int, n_batches: int) -> int:
    return max(1, int(budget) // max(1, n_windows * n_batches))


# Query builder
#
# The API's query has three flat lists of conditions:
#   and: every condition must match
#   or:  at least one condition must match
#   not: no condition may match
# Each keyword/hashtag group is assigned to one of these ("must", "any", "exclude").
# Terms within a group are OR'd (a single IN condition). Only "must" groups can
# join terms with AND, because the API can't express AND inside the other two lists.

GROUP_ROLES = {"must": "Must match", "any": "Match at least one", "exclude": "Exclude"}
QUERY_BUILDER_HELP = (
    "Each group is a list of terms, and you choose what the group does:  \n"
    "**Must match**: every video must match the group.  \n"
    "**Match at least one**: a video must match at least one of these groups.  \n"
    "**Exclude**: videos matching the group are left out.  \n"
    "Terms within a group are joined by OR. In a **Must match** group you can join them by AND instead. "
    "Hashtags are matched exactly; keywords match anywhere in the video description."
)


def group_terms(group: dict) -> list:
    terms = [t.strip() for t in group.get("terms", []) if str(t).strip()]
    if group.get("field") == "hashtag":
        terms = [t.lstrip("#") for t in terms if t.lstrip("#")]
    return terms


def group_internal(group: dict) -> str:
    return group.get("internal_logic", "OR") if group.get("role", "must") == "must" else "OR"


def build_query(config: dict) -> dict:
    q = {"and": [], "or": [], "not": []}

    def add(bucket, field, op, values):
        if values:
            q[bucket].append({
                "operation": op,
                "field_name": field,
                "field_values": [str(v) for v in values],
            })

    add("and", "region_code", "IN", config.get("region_codes", []))
    add("and", "username", "IN", clean_usernames(config.get("usernames", [])))

    vlen = config.get("video_length", "(any)")
    if vlen and vlen != "(any)":
        add("and", "video_length", "EQ", [vlen])

    for field, op, val_key in [
        ("view_count",    "GTE", "min_view_count"),
        ("view_count",    "LTE", "max_view_count"),
        ("comment_count", "GTE", "min_comment_count"),
        ("comment_count", "LTE", "max_comment_count"),
    ]:
        val = config.get(val_key)
        if val is not None:
            add("and", field, op, [int(val)])

    for group in config.get("groups", []):
        terms = group_terms(group)
        if not terms:
            continue
        field_name = "hashtag_name" if group.get("field") == "hashtag" else "keyword"
        role = group.get("role", "must")
        if role == "must":
            if group_internal(group) == "AND":
                for term in terms:
                    add("and", field_name, "IN", [term])
            else:
                add("and", field_name, "IN", terms)
        elif role == "any":
            add("or", field_name, "IN", terms)
        else:
            add("not", field_name, "IN", terms)

    # Remove empty buckets - TikTok API returns 500 if any bucket is present but empty
    return {k: v for k, v in q.items() if v}


def query_summary(config: dict) -> str:
    must, any_, exclude = [], [], []
    for i, group in enumerate(config.get("groups", [])):
        terms = group_terms(group)
        if not terms:
            continue
        prefix = "#" if group.get("field") == "hashtag" else ""
        joined = f" {group_internal(group)} ".join(f"{prefix}{t}" for t in terms)
        label = group.get("name") or f"Group {i + 1}"
        line = f"  ({joined})   [{label}]"
        {"must": must, "any": any_, "exclude": exclude}.get(group.get("role", "must"), must).append(line)

    if config.get("region_codes"):
        must.append(f"  region is one of: {', '.join(config['region_codes'])}")
    users = clean_usernames(config.get("usernames", []))
    if users:
        shown = ", ".join(f"@{u}" for u in users[:10])
        more = f" and {len(users) - 10} more" if len(users) > 10 else ""
        batches = f" (queried in batches of {USERNAME_BATCH_SIZE})" if len(users) > USERNAME_BATCH_SIZE else ""
        must.append(f"  username is one of: {shown}{more}{batches}")
    vlen = config.get("video_length", "(any)")
    if vlen and vlen != "(any)":
        must.append(f"  video length is {vlen}")
    for label, lo, hi in [("views", "min_view_count", "max_view_count"),
                          ("comments", "min_comment_count", "max_comment_count")]:
        if config.get(lo) is not None:
            must.append(f"  {label} at least {config[lo]:,}")
        if config.get(hi) is not None:
            must.append(f"  {label} at most {config[hi]:,}")

    if not (must or any_ or exclude):
        return "(no conditions set)"

    lines = []
    if must:
        lines += ["ALL of these must match:"] + must
    if any_:
        lines += [("AND " if lines else "") + "AT LEAST ONE of these must match:"] + any_
    if exclude:
        lines += [("AND " if lines else "") + "NONE of these may match:"] + exclude
    return "\n".join(lines)


def migrate_legacy_groups(groups: list, connectors: list) -> tuple:
    """
    Convert v1.0 groups (joined by AND/OR/NOT connectors) to v1.1 roles.
    Returns (groups, notes). The conversion follows what the v1.0 preview showed;
    notes describe anything that had to change.
    """
    notes = []
    out = []
    for i, g in enumerate(groups):
        g = dict(g)
        if "role" not in g:
            if i == 0:
                g["role"] = "any" if connectors and connectors[0] == "OR" else "must"
            else:
                conn = connectors[i - 1] if i - 1 < len(connectors) else "AND"
                g["role"] = {"AND": "must", "OR": "any", "NOT": "exclude"}.get(conn, "must")
            if g["role"] != "must" and g.get("internal_logic") == "AND":
                g["internal_logic"] = "OR"
                notes.append(
                    f"'{g.get('name') or f'Group {i + 1}'}' joined its terms with AND inside an "
                    f"{'OR' if g['role'] == 'any' else 'NOT'} connection, which the API can't express. "
                    "Its terms are now joined with OR: please check this group."
                )
        out.append(g)
    return out, notes


# Video search

def video_row(v: dict, queried_username: str = None) -> dict:
    row = {k: v.get(k) for k in VIDEO_CSV_FIELDS}
    row["video_link"] = f"https://www.tiktok.com/@{v.get('username')}/video/{v.get('id')}"
    row["create_time_utc"] = utc_iso(v.get("create_time"))
    if queried_username is not None:
        row["queried_username"] = queried_username
    return row


def collect_window(client, query, w_start, w_end, max_pages, fields, sink, rec, indent="    "):
    """
    Page through one date window. The API returns videos newest first, so if
    max_pages is reached the window's oldest videos are the ones left out.
    Retries happen inside client.post() with the same cursor, so no page is collected twice.
    Returns (new_rows, pages, complete).
    """
    cursor, search_id = None, None
    pages, saved = 0, 0
    while pages < max_pages:
        payload = {"query": query, "start_date": w_start, "end_date": w_end, "max_count": 100}
        if cursor is not None:
            payload["cursor"] = cursor
        if search_id:
            payload["search_id"] = search_id
        data = client.post("/research/video/query/", payload, fields=fields, max_attempts=3, log=rec.log)
        videos = data.get("videos") or []
        new = sink.write([video_row(v) for v in videos])
        pages += 1
        saved += new
        rec.log(f"{indent}✅ Page {pages}: {len(videos)} videos ({new} new)")
        if not data.get("has_more"):
            return saved, pages, True
        cursor = data.get("cursor")
        search_id = data.get("search_id") or search_id
        client.pause(1.5)
    rec.log(f"{indent}⏸️ Page limit reached ({max_pages}): older videos in this window were not collected")
    return saved, pages, False


def collect_batch_window(client, config, batch, w_start, w_end, max_pages, fields, sink, rec, top=True):
    """
    Collect one date window for one username batch. If the batch keeps failing,
    split it in half to isolate the account causing the problem (binary search).
    Only persistent API errors trigger a split: quota, network, token and file
    problems stop the run instead, because they aren't caused by an account.
    Returns (new_rows, failed_accounts, complete).
    """
    query = build_query({**config, "usernames": batch})
    try:
        saved, pages, complete = collect_window(client, query, w_start, w_end, max_pages, fields, sink, rec)
        rec.unit(window=f"{w_start}-{w_end}", accounts=batch, pages=pages, new_rows=saved,
                 reached_page_limit=not complete)
        return saved, [], True
    except ApiError as e:
        if not batch:
            if e.code == "invalid_params":
                raise CollectionStopped(f"The API rejected the query: {e}")
            rec.log(f"    ❌ Window failed: {e}")
            rec.failure(window=f"{w_start}-{w_end}", accounts=[], error=str(e))
            return 0, [], False
        if len(batch) == 1:
            rec.log(f"    ❌ @{batch[0]} failed consistently for this window, skipping: {e}")
            rec.failure(window=f"{w_start}-{w_end}", accounts=batch, error=str(e))
            return 0, batch, False
        mid = len(batch) // 2
        left, right = batch[:mid], batch[mid:]
        rec.log(f"    ↩️ Batch failed ({e}): splitting to isolate the problem account")
        s1, f1, _ = collect_batch_window(client, config, left, w_start, w_end, max_pages, fields, sink, rec, top=False)
        s2, f2, _ = collect_batch_window(client, config, right, w_start, w_end, max_pages, fields, sink, rec, top=False)
        failed = f1 + f2
        if top and len(batch) >= 3 and len(failed) == len(batch):
            raise CollectionStopped(
                "Every account in the batch failed with an error, so the problem is probably the "
                f"query or the API rather than the accounts. Last error: {e}"
            )
        return s1 + s2, failed, not failed


def video_checkpoint_signature(config: dict) -> dict:
    return {
        "mode": "video",
        "query": build_query({**config, "usernames": []}),
        "usernames": clean_usernames(config.get("usernames", [])),
        "start": config["start_date"], "end": config["end_date"],
        "window": config["window_size"], "pages_per_window": config["pages_per_window"],
        "extended": config.get("extended_fields", True),
    }


def run_video_collection(client, config, sink, rec, checkpoint) -> dict:
    start = datetime.strptime(config["start_date"], "%Y%m%d").date()
    end = datetime.strptime(config["end_date"], "%Y%m%d").date()
    windows = make_windows(start, end, WINDOW_SIZES[config["window_size"]], config["order"] == "Newest first")
    usernames = clean_usernames(config.get("usernames", []))
    batches = make_batches(usernames)
    max_pages = int(config["pages_per_window"])
    fields = video_fields_param("query", config.get("extended_fields", True))

    accounts = (f"{len(usernames)} username(s) in {len(batches)} batch(es)" if usernames
                else "no username filter")
    rec.log(
        f"{len(windows)} date window(s), {accounts}, "
        f"up to {max_pages} page(s) of 100 videos per window"
    )
    if checkpoint.done:
        rec.log(f"Resuming: {len(checkpoint.done)} window/batch combination(s) already done will be skipped")

    failed_accounts = set()
    incomplete = 0
    consecutive_failures = 0
    for w_start, w_end in windows:
        rec.log(f"\n📅 {window_label(w_start, w_end)}")
        for batch in batches:
            unit = f"{w_start}-{w_end}|{','.join(batch)}"
            if unit in checkpoint.done:
                rec.log("  (already collected, skipping)" if not batch else
                        f"  (already collected for {len(batch)} account(s), skipping)")
                continue
            if batch:
                rec.log(f"  👥 {', '.join('@' + u for u in batch)}")
            _, failed, ok = collect_batch_window(client, config, batch, w_start, w_end, max_pages, fields, sink, rec)
            failed_accounts.update(failed)
            if ok:
                checkpoint.mark(unit)
            else:
                incomplete += 1
            # A whole window failing (rather than one account in it) several times in a
            # row points to an API outage: stop rather than spend requests on every window
            if not ok and (not batch or len(failed) == len(batch)):
                consecutive_failures += 1
                if consecutive_failures >= 3:
                    raise CollectionStopped(
                        "Three date windows in a row failed, so the API seems to be having problems. "
                        "Progress is saved: try again later with Resume ticked."
                    )
            else:
                consecutive_failures = 0

    return {"failed_accounts": sorted(failed_accounts), "incomplete_units": incomplete}


# Comments

def sample_videos(videos: list, method: str, n: int, seed: int = None) -> list:
    """Return a sample of videos according to the chosen method."""
    if n >= len(videos):
        return videos
    if method == "Top N by view count":
        return sorted(videos, key=lambda v: to_int(v.get("view_count")), reverse=True)[:n]
    if method == "Top N by comment count":
        return sorted(videos, key=lambda v: to_int(v.get("comment_count")), reverse=True)[:n]
    return random.Random(seed).sample(videos, n)


def read_video_rows(text: str) -> tuple:
    """
    Parse a video CSV (from any mode). Uses the `id` column, or `video_id` if there
    is no `id`. Returns (videos, duplicate_rows_ignored).
    """
    reader = csv.DictReader(io.StringIO(text))
    id_col = "id" if reader.fieldnames and "id" in reader.fieldnames else "video_id"
    videos, seen, dupes = [], set(), 0
    for row in reader:
        vid_id = str(row.get(id_col) or "").strip()
        if not vid_id.isdigit():
            continue
        if vid_id in seen:
            dupes += 1
            continue
        seen.add(vid_id)
        videos.append({
            "id": int(vid_id),
            "username": row.get("username", ""),
            "video_description": row.get("video_description", ""),
            "voice_to_text": row.get("voice_to_text", ""),
            "view_count": row.get("view_count", 0),
            "comment_count": row.get("comment_count", 0),
        })
    return videos, dupes


def read_video_csv(file_path: str) -> tuple:
    with open(file_path, "r", encoding="utf-8-sig", newline="") as f:
        return read_video_rows(f.read())


def read_video_csv_from_upload(uploaded_file) -> tuple:
    raw = uploaded_file.getvalue()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1252", errors="replace")
    return read_video_rows(text)


def comment_requests_needed(videos: list, max_pages: int) -> int:
    """Every video costs at least one request, even if it has no comments."""
    return sum(max(1, min(math.ceil(to_int(v.get("comment_count")) / 100), max_pages)) for v in videos)


def comment_row(c: dict, video_id, video_username: str, video_description: str, voice_to_text: str,
                reply_to: str = "") -> dict:
    parent = c.get("parent_comment_id")
    is_reply = "" if parent is None else str(parent) != str(video_id)
    return {
        "video_username": video_username,
        "video_id": video_id,
        "id": c.get("id"),
        "parent_comment_id": parent,
        # Top-level comments have the video's ID as their parent; replies have the parent comment's ID
        "is_reply": is_reply,
        # Text of the comment this one replies to; empty for top-level comments
        "reply_to": reply_to if is_reply is True else "",
        "text": c.get("text"),
        "like_count": c.get("like_count"),
        "reply_count": c.get("reply_count"),
        "create_time": c.get("create_time"),
        "create_time_utc": utc_iso(c.get("create_time")),
        "video_description": video_description,
        "voice_to_text": voice_to_text,
    }


def _rewrite_csv(path: Path, fieldnames: list, rows: list):
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows({k: r.get(k, "") for k in fieldnames} for r in rows)
    tmp.replace(path)


def fill_reply_to(path: Path) -> int:
    """
    Fill reply_to for replies whose parent comment is in the file but whose reply_to is
    still empty (e.g. a reply that arrived before its parent). Returns the number filled.
    """
    if not path or not path.exists():
        return 0
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        rows = list(reader)
    if not fieldnames or "reply_to" not in fieldnames:
        return 0
    text_by_id = {r.get("id"): r.get("text", "") for r in rows}
    filled = 0
    for r in rows:
        if r.get("is_reply") == "True" and not r.get("reply_to") and r.get("parent_comment_id") in text_by_id:
            r["reply_to"] = text_by_id[r["parent_comment_id"]]
            filled += 1
    if filled:
        _rewrite_csv(path, fieldnames, rows)
    return filled


def upgrade_comment_file(path: Path) -> bool:
    """
    Add the reply_to column to a comments.csv from 1.1 to 1.2.3, filling it from the
    parent comments in the file. Returns True if the file was upgraded.
    """
    if not path.exists() or read_csv_header(path) != LEGACY_COMMENT_CSV_FIELDS:
        return False
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    text_by_id = {r.get("id"): r.get("text", "") for r in rows}
    for r in rows:
        r["reply_to"] = text_by_id.get(r.get("parent_comment_id"), "") if r.get("is_reply") == "True" else ""
    _rewrite_csv(path, COMMENT_CSV_FIELDS, rows)
    return True


def reply_unit(comment_id) -> str:
    """Checkpoint entry for a comment whose replies have been collected."""
    return f"r:{comment_id}"


def pending_reply_parents(path: Path, done: set) -> list:
    """
    Top-level comments in a comments CSV that have replies (reply_count > 0) which
    haven't been collected yet.
    """
    if not path or not path.exists():
        return []
    parents = []
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            if str(row.get("is_reply")) == "True" or to_int(row.get("reply_count")) <= 0:
                continue
            if reply_unit(row.get("id")) in done or not str(row.get("id") or "").isdigit():
                continue
            parents.append(row)
    return parents


def reply_requests_needed(parents: list, max_pages: int) -> int:
    return sum(max(1, min(math.ceil(to_int(p.get("reply_count")) / 100), max_pages)) for p in parents)


def fetch_comments_for_video(client, video: dict, max_pages: int, sink, log) -> tuple:
    """
    Top-level comments for one video (a request by video_id doesn't return replies).
    Runs in a worker thread. Returns (new_rows, complete).
    """
    video_id = int(video["id"])
    username = video.get("username", "")
    cursor, page, new_total, fetched = None, 0, 0, 0
    texts = {}  # comment id -> text, for replies returned alongside their parent

    while page < max_pages:
        payload = {"video_id": video_id, "max_count": 100}
        if cursor is not None:
            payload["cursor"] = cursor
        try:
            data = client.post("/research/video/comment/list/", payload, fields=COMMENT_FIELDS, log=log)
        except ApiError as e:
            log(f"  ❌ Video {video_id} (@{username}): {e}")
            return new_total, False
        comments = data.get("comments") or []
        texts.update({str(c.get("id")): c.get("text", "") for c in comments})
        rows = [comment_row(c, video_id, username, video.get("video_description", ""),
                            video.get("voice_to_text", ""), texts.get(str(c.get("parent_comment_id")), ""))
                for c in comments]
        new_total += sink.write(rows)
        fetched += len(comments)
        page += 1
        if not data.get("has_more"):
            break
        cursor = data.get("cursor")
        client.pause(random.uniform(0.3, 0.6))

    capped = " (page limit reached)" if page >= max_pages else ""
    if fetched:
        log(f"  ✅ @{username} ({video_id}): {fetched} comments, {new_total} new{capped}")
    else:
        log(f"  ⚪ @{username} ({video_id}): no comments returned")
    return new_total, True


def fetch_replies_for_comment(client, parent: dict, max_pages: int, sink, log) -> tuple:
    """Replies to one comment (a request by comment_id). Runs in a worker thread. Returns (new_rows, complete)."""
    comment_id = int(parent["id"])
    video_id = parent.get("video_id")
    cursor, page, new_total, fetched = None, 0, 0, 0

    while page < max_pages:
        payload = {"comment_id": comment_id, "max_count": 100}
        if cursor is not None:
            payload["cursor"] = cursor
        try:
            data = client.post("/research/video/comment/list/", payload, fields=COMMENT_FIELDS, log=log)
        except ApiError as e:
            log(f"  ❌ Replies to comment {comment_id}: {e}")
            return new_total, False
        replies = data.get("comments") or []
        rows = [comment_row(r, r.get("video_id") or video_id, parent.get("video_username", ""),
                            parent.get("video_description", ""), parent.get("voice_to_text", ""),
                            parent.get("text", ""))
                for r in replies]
        new_total += sink.write(rows)
        fetched += len(replies)
        page += 1
        if not data.get("has_more"):
            break
        cursor = data.get("cursor")
        client.pause(random.uniform(0.3, 0.6))

    capped = " (page limit reached)" if page >= max_pages else ""
    log(f"  ↪️ Comment {comment_id} (@{parent.get('video_username', '')}): {fetched} replies, {new_total} new{capped}")
    return new_total, True


def _run_threaded(client, items: list, fn, unit_of, on_failure, rec, checkpoint, max_workers: int) -> list:
    """Run fn(item) for each item in worker threads; checkpoint successes, collect failures."""
    failed = []
    executor = ThreadPoolExecutor(max_workers=max_workers)
    pending = {executor.submit(fn, item): item for item in items}
    try:
        while pending:
            done, _ = wait(list(pending), timeout=0.5, return_when=FIRST_COMPLETED)
            for fut in done:
                item = pending.pop(fut)
                _, ok = fut.result()  # re-raises CollectionStopped from a worker
                if ok:
                    checkpoint.mark(unit_of(item))
                else:
                    failed.append(item)
                    on_failure(item)
            rec.flush_ui()
    except BaseException:
        client.stop_event.set()
        executor.shutdown(wait=False, cancel_futures=True)
        raise
    executor.shutdown(wait=True)
    return failed


def run_comment_collection(client, videos, max_pages, max_workers, sink, rec, checkpoint,
                           replies: bool = False, max_reply_pages: int = 5) -> dict:
    """
    Step 1: top-level comments for each video not yet done.
    Step 2 (if replies): replies to every comment in the file with reply_count > 0 whose
    replies aren't collected yet, including comments collected by earlier runs.
    Finally, even if the run stopped: fill reply_to for any reply whose parent arrived later.
    """
    start = time.time()
    failed_videos, failed_replies = [], []
    try:
        todo = [v for v in videos if str(v["id"]) not in checkpoint.done]
        skipped = len(videos) - len(todo)
        if todo:
            rec.log(f"Collecting comments for {len(todo)} videos using {max_workers} parallel threads")
            if skipped:
                rec.log(f"Resuming: {skipped} video(s) already done will be skipped")
            rec.log("")
            failed = _run_threaded(
                client, todo, lambda v: fetch_comments_for_video(client, v, max_pages, sink, rec.log),
                lambda v: str(v["id"]),
                lambda v: rec.failure(video_id=v["id"], username=v.get("username", "")),
                rec, checkpoint, max_workers)
            failed_videos.extend(v["id"] for v in failed)
        elif videos:
            rec.log(f"All {len(videos)} videos already have their comments in this collection.")
        _collect_replies(client, sink, rec, checkpoint, max_workers, replies, max_reply_pages, failed_replies)
    finally:
        try:
            with sink._lock:  # a stopping worker thread may still be writing
                filled = fill_reply_to(sink.path)
            if filled:
                rec.log(f"Filled in reply_to for {filled:,} replies whose parent comment arrived after them")
        except OSError as e:
            rec.log(f"⚠️ Couldn't fill in reply_to ({e}); it will be filled on the next run")

    rec.log(f"\nFinished in {time.time() - start:.0f}s")
    return {"failed_videos": failed_videos, "failed_reply_threads": failed_replies}


def _collect_replies(client, sink, rec, checkpoint, max_workers, replies, max_reply_pages, failed_replies):
    if replies:
        parents = pending_reply_parents(sink.path, checkpoint.done)
        if parents:
            rec.log(f"\nCollecting replies to {len(parents):,} comments that have replies "
                    f"(up to {max_reply_pages} page(s) of 100 each)\n")
            failed = _run_threaded(
                client, parents, lambda p: fetch_replies_for_comment(client, p, max_reply_pages, sink, rec.log),
                lambda p: reply_unit(p["id"]),
                lambda p: rec.failure(comment_id=p["id"], video_id=p.get("video_id"), step="replies"),
                rec, checkpoint, max_workers)
            failed_replies.extend(p["id"] for p in failed)
        else:
            rec.log("\nNo comments with uncollected replies.")


# User data endpoints

USER_ENDPOINTS = {
    # key: (path, response list key, paginated, output type)
    "user_info":     ("/research/user/info/", None, False, "info"),
    "pinned_videos": ("/research/user/pinned_videos/", "pinned_videos_list", False, "video"),
    "liked_videos":  ("/research/user/liked_videos/", "user_liked_videos", True, "video"),
    "followers":     ("/research/user/followers/", "user_followers", True, "relation"),
    "following":     ("/research/user/following/", "user_following", True, "relation"),
}


def user_endpoint_schema(endpoint_key: str) -> tuple:
    """(fieldnames, key_fields) for the endpoint's CSV."""
    kind = USER_ENDPOINTS[endpoint_key][3]
    if kind == "info":
        return USER_INFO_CSV_FIELDS, ("username",)
    if kind == "video":
        return USER_VIDEO_CSV_FIELDS, ("queried_username", "id")
    return USER_RELATION_CSV_FIELDS, ("queried_username", "username")


def collect_user(client, username, endpoint_key, max_pages, extended, sink, rec) -> int:
    path, list_key, paginated, kind = USER_ENDPOINTS[endpoint_key]

    if kind == "info":
        data = client.post(path, {"username": username}, fields=USER_INFO_FIELDS, log=rec.log)
        row = {k: data.get(k) for k in USER_INFO_CSV_FIELDS}
        row["username"] = username  # not returned in response body, use the queried value
        new = sink.write([row])
        rec.log("  ✅ Profile info saved" if new else "  ⚪ Already in file")
        return new

    fields = video_fields_param("user", extended) if kind == "video" else None
    cursor, page, total_new, total = None, 0, 0, 0
    while page < (max_pages if paginated else 1):
        payload = {"username": username}
        if paginated:
            payload["max_count"] = 100
            if cursor is not None:
                payload["cursor"] = cursor
        data = client.post(path, payload, fields=fields, log=rec.log)
        items = data.get(list_key) or []
        if kind == "video":
            rows = [video_row(v, queried_username=username) for v in items]
        else:
            rows = [{"queried_username": username, "username": u.get("username"),
                     "display_name": u.get("display_name")} for u in items]
        new = sink.write(rows)
        total_new += new
        total += len(items)
        page += 1
        if paginated:
            rec.log(f"  ✅ Page {page}: {len(items)} records ({new} new)")
        if not paginated or not data.get("has_more"):
            break
        cursor = data.get("cursor")
        client.pause(1)
    if not paginated:
        rec.log(f"  ✅ {total} records ({total_new} new)")
    elif page >= max_pages:
        rec.log(f"  ⏸️ Page limit reached ({max_pages})")
    return total_new


def run_user_data_collection(client, usernames, endpoint_key, max_pages, extended, sink, rec, checkpoint) -> dict:
    failed = []
    for username in usernames:
        if username in checkpoint.done:
            rec.log(f"\n👤 {username}: already collected, skipping")
            continue
        rec.log(f"\n👤 {username}")
        try:
            collect_user(client, username, endpoint_key, max_pages, extended, sink, rec)
            checkpoint.mark(username)
        except ApiError as e:
            rec.log(f"  ❌ Failed for {username}: {e}")
            rec.failure(username=username, error=str(e))
            failed.append(username)
        client.pause(0.5)
    return {"failed_usernames": failed}


# Playlist API

def run_playlist_collection(client, playlist_ids, max_pages, sink, rec) -> dict:
    failed = []
    for pid in playlist_ids:
        rec.log(f"\n🎞️ Playlist {pid}")
        cursor, page, position, total_new = 0, 0, 0, 0
        name = None
        try:
            while page < max_pages:
                data = client.post(
                    "/research/playlist/info/",
                    {"playlist_id": int(pid), "max_count": 100, "cursor": cursor},
                    fields=PLAYLIST_FIELDS, log=rec.log,
                )
                name = data.get("playlist_name") or name
                ids = data.get("playlist_video_ids") or []
                rows = []
                for vid in ids:
                    position += 1
                    rows.append({
                        "playlist_id": data.get("playlist_id") or pid,
                        "playlist_name": data.get("playlist_name"),
                        "playlist_item_total": data.get("playlist_item_total"),
                        "playlist_last_updated": data.get("playlist_last_updated"),
                        "playlist_last_updated_utc": utc_iso(data.get("playlist_last_updated")),
                        "position": position,
                        "video_id": vid,
                    })
                total_new += sink.write(rows)
                page += 1
                rec.log(f"  ✅ Page {page}: {len(ids)} video IDs")
                if not data.get("has_more"):
                    break
                cursor = data.get("cursor", cursor + len(ids))
                client.pause(1)
            rec.log(f"  💾 {total_new} new video IDs saved for '{name or pid}'")
        except ApiError as e:
            rec.log(f"  ❌ Failed for playlist {pid}: {e}")
            rec.failure(playlist_id=pid, error=str(e))
            failed.append(pid)
    return {"failed_playlists": failed}


# TikTok Shop API

def fetch_shop_info(client, shop_name: str, log) -> list:
    data = client.post("/research/tts/shop/", {"shop_name": shop_name, "limit": 10},
                       fields=SHOP_INFO_FIELDS, log=log)
    return data.get("shop_data") or []


def fetch_paged_shop_data(client, path, id_key, id_value, list_key, fields, max_pages, label, log) -> list:
    items, page = [], 1
    while page <= max_pages:
        data = client.post(path, {id_key: int(id_value), "page_start": page, "page_size": 10},
                           fields=fields, log=log)
        batch = data.get(list_key) or []
        if not batch:
            break
        items.extend(batch)
        log(f"  ✅ {label} {id_value}: page {page} ({len(batch)})")
        page += 1
        client.pause(0.5)
    return items


# Streamlit UI

st.set_page_config(page_title="TikTok Research API", page_icon="🎵", layout="wide")
ss = st.session_state

# Persistent widget state
#
# Streamlit discards a widget's value when the widget isn't drawn (for example after
# switching mode), and deleting a widget key doesn't reset it. So every setting is
# kept in a separate "_p_<key>" entry, copied into the widget key before the widget
# is drawn and copied back by an on_change callback. Presets read and write the
# "_p_" entries directly.

def _persist(key):
    ss["_p_" + key] = ss[key]


def pval(key, default=None):
    return ss.get("_p_" + key, default)


def pset(key, value):
    ss["_p_" + key] = value


def pwidget(fn, label, key, default, **kwargs):
    pk = "_p_" + key
    if pk not in ss:
        ss[pk] = default
    value = ss[pk]
    options = kwargs.get("options")
    if options is not None:
        options = list(options)
        if isinstance(value, list):
            value = [v for v in value if v in options]
        elif value not in options:
            value = default
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if kwargs.get("min_value") is not None:
            value = max(value, kwargs["min_value"])
        if kwargs.get("max_value") is not None:
            value = min(value, kwargs["max_value"])
    ss[pk] = value
    ss[key] = value
    return fn(label, key=key, on_change=_persist, args=(key,), **kwargs)


# Session state initialisation

def new_group(name="", field="keyword", role="must", internal="OR", terms=""):
    gid = uuid.uuid4().hex[:8]
    pset(f"g_{gid}_name", name or f"Group {len(ss.group_ids) + 1}")
    pset(f"g_{gid}_field", field if field in ("keyword", "hashtag") else "keyword")
    pset(f"g_{gid}_role", role if role in GROUP_ROLES else "must")
    pset(f"g_{gid}_int", internal if internal in ("OR", "AND") else "OR")
    pset(f"g_{gid}_terms", terms)
    ss.group_ids.append(gid)
    return gid


def remove_group(gid):
    ss.group_ids.remove(gid)
    for part in ("name", "field", "role", "int", "terms"):
        ss.pop(f"_p_g_{gid}_{part}", None)
        ss.pop(f"g_{gid}_{part}", None)


def groups_from_state() -> list:
    return [{
        "name": pval(f"g_{gid}_name", ""),
        "field": pval(f"g_{gid}_field", "keyword"),
        "role": pval(f"g_{gid}_role", "must"),
        "internal_logic": pval(f"g_{gid}_int", "OR"),
        "terms": clean_lines(pval(f"g_{gid}_terms", "")),
    } for gid in ss.group_ids]


if "group_ids" not in ss:
    ss.group_ids = []
    new_group()

LIMIT_FIXED = "Fixed pages per window"
LIMIT_SPREAD = "Spread a total budget"


def video_defaults() -> dict:
    today = date.today()
    return {
        "v_start": today - timedelta(days=30), "v_end": today,
        "v_regions": ["US"], "v_usernames": "", "v_vlen": "(any)",
        "v_use_view": False, "v_min_view": 0, "v_max_view": 1_000_000,
        "v_use_comment": False, "v_min_comment": 0, "v_max_comment": 10_000,
        "v_window": "Months", "v_order": "Oldest first", "v_limit_mode": LIMIT_FIXED,
        "v_pages": 100, "v_budget": 1000, "v_cap_on": False, "v_cap": 500,
        "v_extended": True,
    }


# Presets
#
# (preset key, state key, convert preset value to widget value, convert back)
_d = lambda s: datetime.strptime(str(s), "%Y%m%d").date()
_s = lambda d: d.strftime("%Y%m%d")
PRESET_FIELDS = [
    ("start_date", "v_start", _d, _s),
    ("end_date", "v_end", _d, _s),
    ("region_codes", "v_regions", list, list),
    ("usernames", "v_usernames", lambda v: "\n".join(v) if isinstance(v, list) else str(v), clean_usernames),
    ("video_length", "v_vlen", str, str),
    ("use_view", "v_use_view", bool, bool),
    ("min_view_count", "v_min_view", int, int),
    ("max_view_count", "v_max_view", int, int),
    ("use_comment", "v_use_comment", bool, bool),
    ("min_comment_count", "v_min_comment", int, int),
    ("max_comment_count", "v_max_comment", int, int),
    ("window_size", "v_window", str, str),
    ("order", "v_order", str, str),
    ("limit_mode", "v_limit_mode", str, str),
    ("pages_per_window", "v_pages", int, int),
    ("total_budget", "v_budget", int, int),
    ("run_cap_enabled", "v_cap_on", bool, bool),
    ("run_cap", "v_cap", int, int),
    ("extended_fields", "v_extended", bool, bool),
]


def apply_preset(p: dict) -> list:
    """Load a preset into the widgets. Returns notes about anything that changed."""
    p = dict(p)
    notes = []
    if "pages_per_window" not in p and "max_iterations" in p:  # v1.0 preset
        p["pages_per_window"] = p["max_iterations"]
    groups = p.get("groups") or [{}]
    if any("role" not in g for g in groups if g):
        groups, notes = migrate_legacy_groups(groups, p.get("connectors", []))
        notes.insert(0, "This preset was made with version 1.0 and has been converted to the new "
                        "query builder. Check the groups, then save the preset again.")
    for gid in list(ss.group_ids):
        remove_group(gid)
    for g in groups:
        new_group(name=g.get("name", ""), field=g.get("field", "keyword"), role=g.get("role", "must"),
                  internal=g.get("internal_logic", "OR"), terms="\n".join(g.get("terms", [])))
    if str(p.get("limit_mode", "")).startswith("Fixed"):
        p["limit_mode"] = LIMIT_FIXED
    elif str(p.get("limit_mode", "")).startswith("Spread"):
        p["limit_mode"] = LIMIT_SPREAD
    for pkey, skey, to_widget, _ in PRESET_FIELDS:
        if p.get(pkey) is not None:
            try:
                pset(skey, to_widget(p[pkey]))
            except (TypeError, ValueError):
                pass
    return notes


def preset_from_state() -> dict:
    defaults = video_defaults()
    preset = {"version": APP_VERSION}
    for pkey, skey, _, from_widget in PRESET_FIELDS:
        preset[pkey] = from_widget(pval(skey, defaults[skey]))
    preset["groups"] = groups_from_state()
    return preset


# Shared UI pieces

NEW_COLLECTION = "\x00new"   # sentinel option in the Save to list (can't clash with a folder name)
SAVE_TO_HELP = (
    "Everything is saved in the current project, in the folder for this type of data. "
    "A collection is one dataset: start a new one for each new query, or add to an existing "
    "one to resume or extend it. Each collection holds the data, a collection.json with the "
    "settings used, and a runs folder with a record and log of every run."
)
RUN_HELP = (
    "While a run is in progress, don't change settings, switch mode or reload the page: "
    "Streamlit restarts the page and the run stops. Progress is saved as it goes, so you "
    "can carry on with Resume."
)


def find_matching_collection(mode: str, sig_hash: str, legacy=None):
    """
    The most recently used collection made with the same settings, if any. Collections from
    1.2 have no stored signature, so legacy(coll_dir, info) can recognise them another way.
    """
    if project_dir is None:
        return None
    for c in list_collections(project_dir, mode):
        info = read_collection_info(c)
        if info.get("signature") == sig_hash:
            return c.name
        if legacy and not info.get("signature"):
            try:
                if legacy(c, info):
                    return c.name
            except Exception:
                pass
    return None


def collection_controls(mode: str, key: str, suggestion: str, files: list, note: str = "",
                        signature: dict = None, legacy=None):
    """
    One row, laid out like the other fields: a "Save to" dropdown (a new collection, or one of the
    project's existing collections), the new collection's name, and a button to open the folder.

    signature describes what is being collected. Whenever it changes, the dropdown moves to the
    collection made with the same settings (so a stopped run is resumed rather than restarted in a
    new folder), or to a new collection if there is none. A choice made by hand is then kept until
    the settings change again.

    files: [(filename, fieldnames)] the collection holds.
    Returns (collection folder or None, is_existing).
    """
    help_text = SAVE_TO_HELP + (f"\n\n{note}" if note else "")
    if project_dir is None:
        st.selectbox("💾 Save to", ["Choose or create a project in the sidebar first"], disabled=True,
                     key=f"{key}_noproject", help=help_text)
        return None, False
    folder = mode_dir(project_dir, mode)
    names = [c.name for c in list_collections(project_dir, mode)]

    sig_hash = settings_hash({"mode": mode, **signature}) if signature is not None else None
    ss[f"_sig_{key}"] = sig_hash
    match = find_matching_collection(mode, sig_hash, legacy) if sig_hash else None
    auto_key = f"_auto_{project_dir}_{key}"
    if sig_hash and ss.get(auto_key) != sig_hash:
        ss[auto_key] = sig_hash
        pset(f"{key}_target", match or NEW_COLLECTION)

    col1, col2, col3 = st.columns([3, 3, 0.35], vertical_alignment="bottom")
    target = pwidget(col1.selectbox, "💾 Save to", f"{key}_target", NEW_COLLECTION,
                     options=[NEW_COLLECTION] + names, help=help_text,
                     format_func=lambda n: "➕ New collection" if n == NEW_COLLECTION else n)
    problem = None
    if target == NEW_COLLECTION:
        suggested = next_free_name(folder, suggestion)
        typed = pwidget(col2.text_input, "Collection name", f"{key}_name", "", placeholder=suggested,
                        help="Leave blank to use the suggested name.")
        name = safe_folder_name(typed) if typed.strip() else suggested
        coll_dir = folder / (name or "_")
        is_existing = False
        if not name:
            problem = "Please use a name with some letters or numbers in it."
        elif typed.strip() and coll_dir.exists():
            problem = (f"A collection called `{name}` already exists. Choose another name, "
                       "or pick it from the Save to list to add to it.")
    else:
        coll_dir = folder / target
        is_existing = True
        details = collection_label(coll_dir)[len(target):].strip().strip("()")
        same = "Same settings, so new data is added to this collection. " if target == match else "Adding to this collection. "
        col2.caption(same + (f"Contains {details}." if details else ""))
        for fname, fields in files:
            fpath = coll_dir / fname
            if fpath.exists() and fpath.stat().st_size > 0 and read_csv_header(fpath) != list(fields):
                problem = (f"`{fname}` in this collection has different columns, so new data can't be "
                           "added to it. Start a new collection instead.")

    if col3.button("📂", key=f"{key}_open",
                   help=f"Open the folder on your computer:  \n`{coll_dir}`"):
        if not open_folder(coll_dir if coll_dir.exists() else folder):
            st.caption(f"Couldn't open it automatically: it's at `{coll_dir}`")
    if problem:
        st.warning(problem)
        return None, is_existing
    return coll_dir, is_existing


def missing_warning(missing: list):
    if missing:
        st.warning(f"Please fill in: {', '.join(missing)}")


def execute_run(mode: str, coll_key: str, coll_dir: Path, parameters: dict, body,
                request_cap=None, settings=None, source=None):
    """
    Authenticate, run body(client, rec, sinks), report the outcome and update the
    collection's collection.json. Returns (status, outcome, client, sinks, rec).
    """
    log_area = st.empty()
    rec = RunRecorder(f"{MODE_FOLDERS[mode]}/{coll_dir.name}", coll_dir / mode, parameters, log_area,
                      runs_dir=coll_dir / "runs")
    rec.record.pop("output_file", None)
    rec.record["project"] = project_dir.name
    rec.record["collection_folder"] = str(coll_dir)
    client = TikTokClient(client_key, client_secret, request_cap=request_cap)
    sinks, outcome = [], None
    status, error_text = "interrupted", ""
    try:
        rec.log("Authenticating...")
        client.authenticate()
        rec.log("Authenticated.\n")
        outcome = body(client, rec, sinks)
        status = "completed_with_failures" if rec.record["failures"] else "completed"
    except QuotaExhausted as e:
        status, error_text = "stopped_quota", str(e)
    except RequestCapReached as e:
        status, error_text = "stopped_request_cap", str(e)
    except AuthFailure as e:
        status, error_text = "stopped_auth", str(e)
    except OutputFileError as e:
        status, error_text = "stopped_file_error", str(e)
    except CollectionStopped as e:
        status, error_text = "stopped", str(e)
    except Exception as e:
        status, error_text = "error", f"{e.__class__.__name__}: {e}"
        rec.log(traceback.format_exc())
    finally:
        rec.finish(status, client, sinks)
        update_collection_info(
            coll_dir, mode, settings=settings, source=source, signature=ss.get(f"_sig_{coll_key}"),
            rows={sk.path.name: sk.total_rows for sk in sinks},
            run={"started_utc": rec.record["started_utc"], "finished_utc": rec.record["finished_utc"],
                 "status": status, "requests_made": client.requests_made,
                 "rows_written": sum(sk.written for sk in sinks),
                 "record": str(rec.record_path.relative_to(coll_dir)).replace("\\", "/")},
        )

    rows = sum(s.written for s in sinks)
    dupes = sum(s.duplicates for s in sinks)
    if error_text:
        rec.log(f"\n⛔ {error_text}")
    rec.log(f"\nRequests used: {client.requests_made:,}. New rows saved: {rows:,}"
            + (f" (duplicates skipped: {dupes:,})" if dupes else ""))
    rec.flush_ui()

    saved = f"{rows:,} new rows saved to collection `{coll_dir.name}`"
    if status == "completed":
        st.success(f"Done! {saved}.")
    elif status == "completed_with_failures":
        st.warning(
            f"Done! {saved}, but {len(rec.record['failures'])} item(s) failed. They are listed in the "
            "log and run record, and are retried if you run again with Resume ticked."
        )
    elif status == "stopped_quota":
        st.warning(
            f"Stopped: the daily request quota looks used up. {saved}. "
            "Run again after midnight UTC with Resume ticked to carry on where this run stopped."
        )
    elif status == "stopped_request_cap":
        st.info(f"Stopped at the request limit you set for this run. {saved}. Run again with Resume ticked to continue.")
    elif status == "stopped_auth":
        st.error(f"{error_text}\n\nCheck your client key and secret in the sidebar.")
    else:
        st.error(f"{error_text}\n\n{saved}.")
    st.caption(f"Data, run record and log are in `{coll_dir}`")

    # The collection stays selected for these settings; changing the settings moves Save to
    # to the matching collection, or to a new one.
    if coll_dir.exists():
        pset(f"{coll_key}_target", coll_dir.name)
        pset(f"{coll_key}_name", "")
    if status not in ("completed", "completed_with_failures") and sinks:
        st.caption("Run it again with the same settings, now or on another day, to resume: "
                   "this collection is selected automatically.")
    return status, outcome, client, sinks, rec


def resume_control(checkpoint: Checkpoint, existing_append: bool, unit_label: str, key: str,
                   count_units=None) -> bool:
    """Show the Resume checkbox if there's a matching checkpoint. Returns whether to resume."""
    if not existing_append:
        return False
    info = checkpoint.peek()
    if info["matches"] and info["done"]:
        n_done = count_units(info["units"]) if count_units else info["done"]
        return st.checkbox(
            f"Resume: skip the {n_done:,} {unit_label} already done in this collection "
            f"(last updated {info['updated']} UTC)",
            value=True, key=key,
        )
    if info["exists"] and not info["matches"]:
        st.caption("This collection has a checkpoint from different settings. It will be replaced when you run.")
    return False


# Header

st.title("TikTok Research API")

MODES = ["🎬 Collect Video Data", "💬 Collect Comment Data", "👤 Collect User Data",
         "🎞️ Collect Playlist Data", "🛒 Collect TikTok Shop Data"]
mode = st.radio("Mode", MODES, horizontal=True, label_visibility="collapsed")
st.divider()

# Sidebar

with st.sidebar:
    st.header("📁 Project", help="Everything you collect is saved inside a project, with a folder "
                                "for each type of data (video, comment, user, playlist and shop data).")
    app_settings = load_app_settings()
    projects_root = Path(app_settings.get("projects_root") or DEFAULT_PROJECTS_ROOT)
    if ss.get("_toast"):
        st.toast(ss.pop("_toast"))
    projects = list_projects(projects_root)
    project_dir = None

    def _create_project_form(form_key: str):
        with st.form(form_key, clear_on_submit=True, border=False):
            new_project = st.text_input("Project name", placeholder="e.g. US midterms 2026")
            if st.form_submit_button("Create project"):
                name = safe_folder_name(new_project)
                if not name:
                    st.error("Please enter a name.")
                elif name.lower() in (p.lower() for p in projects):
                    st.error(f"A project called '{name}' already exists.")
                else:
                    create_project(projects_root, name)
                    pset("project", name)
                    save_app_settings({**app_settings, "last_project": name})
                    st.rerun()

    # Project: pick one, or create a new one
    last = app_settings.get("last_project")
    project_name = pwidget(
        st.selectbox, "Project", "project",
        (last if last in projects else projects[0]) if projects else NEW_PROJECT,
        options=projects + [NEW_PROJECT], label_visibility="collapsed",
        format_func=lambda n: "➕ Create new project" if n == NEW_PROJECT else n,
    )
    if project_name == NEW_PROJECT:
        if not projects:
            st.caption("Create a project to start.")
        _create_project_form("new_project")
    else:
        project_dir = projects_root / project_name
        if project_name != last:
            save_app_settings({**app_settings, "last_project": project_name})
        for folder in MODE_FOLDERS.values():
            (project_dir / folder).mkdir(parents=True, exist_ok=True)

    # Projects folder
    with st.expander("⚙️ Change projects folder"):
        is_default = projects_root == DEFAULT_PROJECTS_ROOT
        st.markdown("Projects are kept in:")
        st.code(str(projects_root), language=None, wrap_lines=True)
        st.caption(("This is the default location, next to the app. " if is_default else "")
                   + "Changing it doesn't move existing projects.")

        def _use_projects_root(root: Path):
            try:
                root.mkdir(parents=True, exist_ok=True)
            except OSError as e:
                st.error(f"Couldn't use that folder: {e}")
                return
            save_app_settings({**app_settings, "projects_root": str(root), "last_project": None})
            ss.pop("_p_project", None)
            ss["_toast"] = f"Projects folder changed to {root}"
            st.rerun()

        if st.button("📁 Choose folder", key="choose_root", use_container_width=True,
                       help="Opens your computer's folder browser."):
            chosen, error = choose_folder(projects_root, "Choose where to keep your TikTok projects")
            if error:
                ss["_picker_error"] = error
            elif chosen and chosen != projects_root:
                _use_projects_root(chosen)
        if not is_default and st.button("↩️ Use default", key="default_root", use_container_width=True,
                                          help=f"`{DEFAULT_PROJECTS_ROOT}`"):
            _use_projects_root(DEFAULT_PROJECTS_ROOT)

        # Fallback if the folder browser isn't available on this computer
        if ss.get("_picker_error"):
            st.caption(f"The folder browser couldn't open on this computer ({ss['_picker_error']}). "
                       "Paste the folder's path instead:")
            with st.form("projects_root", border=False):
                typed_root = st.text_input("Folder path", placeholder=r"e.g. C:\Users\you\Documents\TikTok")
                if st.form_submit_button("Use this folder") and typed_root.strip():
                    root = Path(typed_root.strip().strip('"').strip("'")).expanduser()
                    ss.pop("_picker_error", None)
                    _use_projects_root(root if root.is_absolute() else SCRIPT_DIR / root)

    # Open the current folder
    open_target = project_dir or projects_root
    if st.button("📂 Open project folder" if project_dir else "📂 Open projects folder",
                 key="open_project", use_container_width=True, help=f"`{open_target}`"):
        if not open_folder(open_target):
            st.caption(f"Couldn't open it automatically: it's at `{open_target}`")

    st.divider()
    saved_key, saved_secret = load_env_credentials()
    creds_saved = bool(saved_key and saved_secret)
    current_key, current_secret = pval("cred_key", saved_key), pval("cred_secret", saved_secret)
    if current_key and current_secret:
        cred_status = "saved" if (current_key, current_secret) == (saved_key, saved_secret) else "not saved"
    else:
        cred_status = "needed"
    with st.expander(f"🔑 API credentials ({cred_status})", expanded=cred_status == "needed"):
        client_key = pwidget(st.text_input, "Client Key", "cred_key", saved_key, type="password").strip()
        client_secret = pwidget(st.text_input, "Client Secret", "cred_secret", saved_secret, type="password").strip()
        credentials_ready = bool(client_key and client_secret)
        col1, col2 = st.columns(2)
        if col1.button("💾 Save", disabled=not credentials_ready,
                       help="Saves the credentials in a .env file next to the app, so you don't have to "
                            "enter them again. Never share this file."):
            save_env_credentials(client_key, client_secret)
            st.rerun()
        if col2.button("🗑️ Clear", disabled=not (creds_saved or credentials_ready),
                       help="Clears the fields and deletes the saved .env file."):
            delete_env_credentials()
            pset("cred_key", "")
            pset("cred_secret", "")
            st.rerun()

    st.caption(f"Version {APP_VERSION}")


# VIDEO SEARCH

if mode == MODES[0]:

    head1, head2 = st.columns([4, 1.3], vertical_alignment="bottom")
    head1.subheader("🎬 Collect Video Data", help="Search for videos by keyword, hashtag, account, region and "
                                                 "date, and save them as a collection in the current project.")
    with head2.popover("📋 Load or save settings", use_container_width=True):
        presets = load_presets()
        sources = {f"preset::{n}": f"Preset: {n}" for n in presets}
        if project_dir:
            for c in list_collections(project_dir, "video"):
                if read_collection_info(c).get("settings"):
                    sources[f"collection::{c.name}"] = f"Collection: {c.name}"
        if sources:
            pick = st.selectbox(
                "Load settings from", list(sources), format_func=sources.get, key="settings_source",
                help="Presets are saved settings you can reuse in any project. Collections are this "
                     "project's earlier video collections: loading one restores the exact query it "
                     "used, e.g. to resume or extend it.")
            kind, name = pick.split("::", 1)
            col1, col2 = st.columns(2)
            if col1.button("⬆️ Load", use_container_width=True):
                settings = presets[name] if kind == "preset" else read_collection_info(
                    mode_dir(project_dir, "video") / name)["settings"]
                ss["_preset_notes"] = apply_preset(settings)
                ss["_loaded_from"] = sources[pick]
                st.rerun()
            if kind == "preset" and col2.button("🗑️ Delete", use_container_width=True, help="Delete this preset"):
                del presets[name]
                save_presets(presets)
                st.rerun()
        else:
            st.caption("No saved presets or collections yet.")
        with st.form("save_preset", clear_on_submit=True, border=False):
            preset_name = st.text_input("Save the current settings as a preset", placeholder="Preset name")
            if st.form_submit_button("💾 Save preset"):
                if preset_name.strip():
                    presets[preset_name.strip()] = preset_from_state()
                    save_presets(presets)
                    st.toast(f"Saved preset: {preset_name.strip()}")
    if ss.get("_loaded_from"):
        st.toast(f"Loaded settings from {ss.pop('_loaded_from')}")
    for note in ss.pop("_preset_notes", None) or []:
        st.warning(note)

    D = video_defaults()

    col1, col2 = st.columns(2)
    start_date = pwidget(col1.date_input, "Start date", "v_start", D["v_start"], format="DD/MM/YYYY")
    end_date = pwidget(col2.date_input, "End date", "v_end", D["v_end"], format="DD/MM/YYYY")
    dates_ok = start_date <= end_date
    if not dates_ok:
        st.error("Start date must be before end date.")

    with st.expander("🌍 Regions, Usernames & Video Length", expanded=True):
        col1, col2, col3 = st.columns(3)
        region_codes = pwidget(
            col1.multiselect, "Region codes", "v_regions", D["v_regions"],
            options=sorted(REGION_OPTIONS, key=lambda c: REGION_OPTIONS[c]),
            format_func=lambda c: REGION_OPTIONS.get(c, c),
        )
        usernames_raw = pwidget(col2.text_area, "Usernames (one per line)", "v_usernames", D["v_usernames"],
                                height=120, placeholder="username1\nusername2")
        usernames = clean_usernames(usernames_raw)
        if usernames:
            col2.caption(f"{len(usernames)} username(s)")
        video_length = pwidget(col3.selectbox, "Video length", "v_vlen", D["v_vlen"], options=VIDEO_LENGTH_OPTIONS)

    with st.expander("📊 Engagement filters (optional)"):
        col1, col2 = st.columns(2)
        use_view = pwidget(col1.checkbox, "Filter by view count", "v_use_view", D["v_use_view"])
        min_view = max_view = None
        if use_view:
            min_view = pwidget(col1.number_input, "Min views", "v_min_view", D["v_min_view"], min_value=0, step=1000)
            max_view = pwidget(col1.number_input, "Max views", "v_max_view", D["v_max_view"], min_value=0, step=1000)
        use_comment = pwidget(col2.checkbox, "Filter by comment count", "v_use_comment", D["v_use_comment"])
        min_comment = max_comment = None
        if use_comment:
            min_comment = pwidget(col2.number_input, "Min comments", "v_min_comment", D["v_min_comment"], min_value=0, step=100)
            max_comment = pwidget(col2.number_input, "Max comments", "v_max_comment", D["v_max_comment"], min_value=0, step=100)

    st.subheader("🔍 Keyword / Hashtag Query Builder", help=QUERY_BUILDER_HELP)

    for idx, gid in enumerate(list(ss.group_ids)):
        with st.container(border=True):
            c_name, c_field, c_role, c_int, c_del = st.columns([2.4, 1.3, 1.9, 1.3, 0.5])
            pwidget(c_name.text_input, "Group name", f"g_{gid}_name", f"Group {idx + 1}")
            pwidget(c_field.selectbox, "Field", f"g_{gid}_field", "keyword", options=["keyword", "hashtag"])
            role = pwidget(c_role.selectbox, "This group", f"g_{gid}_role", "must",
                           options=list(GROUP_ROLES), format_func=GROUP_ROLES.get, help=QUERY_BUILDER_HELP)
            if role != "must":
                pset(f"g_{gid}_int", "OR")
            pwidget(c_int.selectbox, "Terms joined by", f"g_{gid}_int", "OR", options=["OR", "AND"],
                    disabled=role != "must",
                    help="Only Must match groups can use AND: the API can't express AND in the other two.")
            c_del.markdown("&nbsp;")
            if c_del.button("✕", key=f"gdel_{gid}", help="Remove this group", disabled=len(ss.group_ids) == 1):
                remove_group(gid)
                st.rerun()
            pwidget(st.text_area, "Terms (one per line)", f"g_{gid}_terms", "", height=100,
                    placeholder="climate\nenvironment\nnet zero")

    if st.button("➕ Add group"):
        new_group()
        st.rerun()

    groups = groups_from_state()

    st.subheader("📊 Date windows and request budget", help=(
        "Within each date window the API returns videos newest first. With large windows, the most "
        "recent days can use up the page limit, or the daily quota, before older days are reached. "
        "Splitting the range into days (or weeks) and limiting pages per window spreads collection "
        "evenly across the period."))
    col1, col2, col3 = st.columns(3)
    window_size = pwidget(col1.selectbox, "Split the date range into", "v_window", D["v_window"],
                          options=list(WINDOW_SIZES))
    order = pwidget(col2.selectbox, "Collect windows in this order", "v_order", D["v_order"],
                    options=["Oldest first", "Newest first"])
    limit_mode = pwidget(col3.selectbox, "Limit per window", "v_limit_mode", D["v_limit_mode"],
                         options=[LIMIT_FIXED, LIMIT_SPREAD],
                         help="Fixed: the same page limit for every window. Spread: enter a total number "
                              "of requests and it is divided evenly between the windows.")

    windows = make_windows(start_date, end_date, WINDOW_SIZES[window_size], order == "Newest first") if dates_ok else []
    batches = make_batches(usernames)
    n_units = len(windows) * len(batches)
    window_word = {"Days": "day", "Weeks": "week", "Months": "month"}[window_size]

    col1, col2 = st.columns(2, vertical_alignment="bottom")
    if limit_mode == LIMIT_FIXED:
        pages_per_window = int(pwidget(col1.number_input, f"Max pages per {window_word} (100 videos per page)",
                                       "v_pages", D["v_pages"], min_value=1, max_value=500, step=1))
        total_budget = None
    else:
        total_budget = int(pwidget(col1.number_input, "Total requests to spread across the period",
                                   "v_budget", D["v_budget"], min_value=1, max_value=200_000, step=100,
                                   help="Can be more than one day's quota: the run stops when the quota "
                                        "runs out and can be resumed the next day."))
        pages_per_window = pages_from_budget(total_budget, len(windows), len(batches))
        col2.markdown(f"= **{pages_per_window}** page(s) per {window_word}"
                      + (" per username batch" if len(batches) > 1 else "")
                      + f", up to {pages_per_window * 100:,} videos")

    with st.expander("⚙️ More run settings"):
        extended = pwidget(
            st.checkbox, "Include extended fields (hashtag details, mentions, stickers, effects)",
            "v_extended", D["v_extended"],
            help="If the API rejects requests with an invalid-fields error, untick this.",
        )
        col1, col2 = st.columns(2)
        cap_on = pwidget(col1.checkbox, "Stop this run after a set number of requests", "v_cap_on", D["v_cap_on"],
                         help="Useful for keeping part of the daily quota for comments or user data.")
        run_cap = None
        if cap_on:
            run_cap = int(pwidget(col2.number_input, "Request limit for this run", "v_cap", D["v_cap"],
                                  min_value=1, max_value=200_000, step=50))

    current_config = {
        "start_date": start_date.strftime("%Y%m%d"),
        "end_date": end_date.strftime("%Y%m%d"),
        "region_codes": region_codes,
        "usernames": usernames,
        "video_length": video_length,
        "groups": groups,
        "min_view_count": int(min_view) if use_view else None,
        "max_view_count": int(max_view) if use_view else None,
        "min_comment_count": int(min_comment) if use_comment else None,
        "max_comment_count": int(max_comment) if use_comment else None,
        "window_size": window_size,
        "order": order,
        "limit_mode": limit_mode,
        "pages_per_window": pages_per_window,
        "total_budget": total_budget,
        "extended_fields": extended,
    }

    first_terms = [t for g in groups if g["role"] != "exclude" for t in group_terms(g)][:2]
    suggestion = "_".join(slugify(t, 20) for t in first_terms) or (
        f"{usernames[0]}" if len(usernames) == 1 else f"{len(usernames)}_accounts" if usernames else "videos")
    suggestion += f"_{start_date:%Y%m%d}-{end_date:%Y%m%d}"
    coll_v, is_existing_v = collection_controls(
        "video", "v_coll", suggestion, [("videos.csv", VIDEO_CSV_FIELDS)],
        signature={"query": build_query({**current_config, "usernames": []}),
                   "usernames": sorted(u.lower() for u in usernames),
                   "start": current_config["start_date"], "end": current_config["end_date"]},
        legacy=lambda c, info: Checkpoint(c / "videos.csv", video_checkpoint_signature(current_config)).peek()["matches"])
    output_path = coll_v / "videos.csv" if coll_v else None
    existing_append = bool(output_path and output_path.exists())
    write_mode = "append"

    checkpoint = Checkpoint(output_path, video_checkpoint_signature(current_config)) if output_path and dates_ok else None
    resume = resume_control(checkpoint, existing_append, "window/batch combination(s)", "v_resume") if checkpoint else False
    done_units = checkpoint.peek()["done"] if resume else 0

    # Request estimate
    if dates_ok:
        max_requests = max(0, n_units - done_units) * pages_per_window
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Date windows", len(windows))
        col2.metric("Username batches", len(batches) if usernames else "-",
                    help=f"Usernames are queried {USERNAME_BATCH_SIZE} at a time.")
        col3.metric(f"Pages per {window_word}", pages_per_window, help="Each page is one request of up to 100 videos.")
        col4.metric("Max requests", f"{max_requests:,}", help=(
            "The most this run could use. Actual use is usually lower, because a window stops as soon "
            f"as it runs out of videos. The daily limit of {DAILY_REQUEST_BUDGET:,} requests (reset at "
            "midnight UTC) is shared with comment and user data requests."))
        if limit_mode == LIMIT_SPREAD and total_budget < n_units:
            st.warning(
                f"Your budget ({total_budget:,}) is smaller than the number of windows"
                + (" x username batches" if len(batches) > 1 else "")
                + f" ({n_units:,}), so each gets 1 page and the run could use up to {n_units:,} requests."
            )
        if run_cap and run_cap < max_requests:
            st.caption(f"⏹️ This run stops after {run_cap:,} requests; use Resume to continue later.")
        if max_requests > DAILY_REQUEST_BUDGET:
            st.caption(
                f"⏳ Up to {math.ceil(max_requests / DAILY_REQUEST_BUDGET)} days of quota. When it runs out, "
                "the run stops and saves its progress: run again after midnight UTC with Resume ticked."
            )

    # Contextual query guidance
    has_terms = any(g["terms"] for g in groups)
    if usernames and not has_terms:
        st.caption("👤 Username-only query: collects every video these accounts posted in the date range.")
    elif not usernames and not has_terms and not region_codes:
        st.warning(
            "⚠️ Your query has no conditions set - add at least one username, keyword, hashtag, "
            "or region before running."
        )
    if has_terms and not any(g["terms"] and g["role"] in ("must", "any") for g in groups) \
            and not usernames and not region_codes:
        st.warning("⚠️ Your query only has Exclude groups. Add a group or filter that videos must match.")

    with st.expander("👁️ Query preview"):
        st.markdown("**Plain English:**")
        st.code(query_summary(current_config), language=None)
        st.markdown("**JSON sent to API:**" + (" (first username batch)" if len(batches) > 1 else ""))
        st.json(build_query({**current_config, "usernames": batches[0]}))

    st.divider()
    missing = []
    if not credentials_ready:
        missing.append("API credentials (sidebar)")
    if not output_path:
        missing.append("a project and collection (see Save to)")
    if not dates_ok:
        missing.append("valid date range")
    missing_warning(missing)

    if st.button("▶️ Run video search", type="primary", disabled=bool(missing), help=RUN_HELP):
        parameters = {
            **current_config,
            "query": build_query({**current_config, "usernames": []}),
            "date_windows": len(windows),
            "username_batches": len(batches) if usernames else 0,
            "request_cap": run_cap,
            "resumed": resume,
        }

        def body(client, rec, sinks):
            sink = CsvSink(output_path, VIDEO_CSV_FIELDS, ("id",), write_mode)
            sinks.append(sink)
            if sink.existing_rows:
                rec.log(f"Adding to existing file ({sink.existing_rows:,} rows already there; duplicates are skipped)")
            if resume:
                checkpoint.load()
            else:
                checkpoint.clear()
            return run_video_collection(client, current_config, sink, rec, checkpoint)

        status, outcome, *_ = execute_run("video", "v_coll", coll_v, parameters, body, request_cap=run_cap,
                                          settings=preset_from_state())
        if status == "completed":
            checkpoint.clear()
        if outcome and outcome.get("failed_accounts"):
            st.warning(
                f"{len(outcome['failed_accounts'])} account(s) failed consistently for at least one window: "
                + ", ".join(f"@{u}" for u in outcome["failed_accounts"])
            )
        if status in ("completed", "completed_with_failures"):
            st.caption("💬 Next: switch to **Collect Comment Data** to pull comments for these videos.")

# COLLECT COMMENTS

elif mode == MODES[1]:

    st.subheader("💬 Collect Comment Data", help=(
        "Pull comments for a list of videos: video data collected in this project, or an uploaded CSV. "
        "You can sample down the list first to manage your request budget."))

    SRC_PROJECT, SRC_UPLOAD = "Videos in this project", "Upload a CSV file"
    project_sources = {str(path.relative_to(project_dir)).replace("\\", "/"): label
                       for label, path in video_sources(project_dir)} if project_dir else {}
    # Only offer (and remember) a choice once the project has video data to choose from
    video_source = SRC_UPLOAD
    if project_sources:
        video_source = pwidget(st.radio, "Video source", "c_source", SRC_PROJECT,
                               options=[SRC_PROJECT, SRC_UPLOAD], horizontal=True)

    videos, dupes, source_name, source_info, source_coll = [], 0, "", None, None
    if video_source == SRC_PROJECT:
        rel = pwidget(st.selectbox, "Video data", "c_source_path", next(iter(project_sources)),
                      options=list(project_sources), format_func=project_sources.get)
        videos, dupes = read_video_csv(project_dir / rel)
        source_name, source_info = rel, {"type": "project", "path": rel}
        source_coll = Path(rel).parent.name
    else:
        uploaded = st.file_uploader(
            "Upload video CSV", type=["csv"],
            help="A video CSV from any mode of this app, or any CSV with an `id` column of video IDs. "
                 "Video data you collect in this project is listed here automatically.")
        if uploaded:
            videos, dupes = read_video_csv_from_upload(uploaded)
            source_name, source_info = uploaded.name, {"type": "upload", "file": uploaded.name}
    if source_name:
        if videos:
            st.caption(f"✅ {len(videos):,} video(s) loaded"
                       + (f" ({dupes:,} duplicate rows ignored)" if dupes else ""))
        else:
            st.error(f"No video IDs found in `{source_name}`. The file needs an `id` column of numeric video IDs.")

    use_sampling = pwidget(st.checkbox, "Sample videos before fetching comments", "c_sample_on", False,
                           help="Reduce the number of videos to stay within your daily request budget.")
    sampled_videos = videos
    sample_method, sample_seed = None, None

    if use_sampling and videos:
        col1, col2, col3 = st.columns(3)
        sample_method = pwidget(col1.selectbox, "Selection method", "c_method", "Top N by view count",
                                options=["Top N by view count", "Top N by comment count", "Random sample"],
                                help="**Top N by view count**: the most-viewed videos, for comments on content "
                                     "with the most reach.  \n**Top N by comment count**: the videos with the "
                                     "most discussion, for audience engagement and response.  \n**Random sample**: "
                                     "a representative cross-section rather than high-performing content.")
        sample_n = pwidget(col2.number_input, "Number of videos to sample", "c_n", min(100, len(videos)),
                           min_value=1, max_value=len(videos))
        if sample_method == "Random sample":
            sample_seed = int(pwidget(col3.number_input, "Random seed", "c_seed", 1, min_value=0, step=1,
                                      help="The same seed gives the same sample, so it can be reproduced. "
                                           "It is saved in the run record."))
        sampled_videos = sample_videos(videos, sample_method, int(sample_n), sample_seed)
        st.caption(f"{len(sampled_videos):,} of {len(videos):,} videos selected")

    col1, col2 = st.columns(2)
    max_comment_pages = int(pwidget(col1.number_input, "Max pages per video (100 comments/page)", "c_pages", 10,
                                    min_value=1, max_value=500))
    max_workers = int(pwidget(col2.number_input, "Parallel threads", "c_threads", 5, min_value=1, max_value=10,
                              help="How many videos to fetch simultaneously. Higher = faster but more likely to hit rate limits."))
    col1, col2 = st.columns(2, vertical_alignment="bottom")
    include_replies = pwidget(
        col1.checkbox, "Include replies", "c_replies", False,
        help="Requesting a video's comments only returns top-level comments. With this ticked, each "
             "comment that has replies (reply_count above 0) gets its own request for its replies. "
             "This often needs many more requests than the comments themselves. It also collects replies "
             "for comments already in the collection, so you can tick it and run again to add replies "
             "to an earlier collection.")
    max_reply_pages = 5
    if include_replies:
        max_reply_pages = int(pwidget(col2.number_input, "Max reply pages per comment (100 replies/page)",
                                      "c_reply_pages", 5, min_value=1, max_value=100))

    if project_dir is not None:
        for _c in list_collections(project_dir, "comments"):
            try:
                if upgrade_comment_file(_c / "comments.csv"):
                    st.toast(f"Added the reply_to column to {_c.name}/comments.csv")
            except OSError as e:
                st.warning(f"Couldn't add the reply_to column to {_c.name}/comments.csv: {e}. "
                           "If it's open in Excel, close it and reload the page.")

    upload_stem = slugify(Path(source_name).stem) if source_info and source_info.get("type") == "upload" else ""
    coll_c, _ = collection_controls(
        "comments", "c_coll", source_coll or upload_stem or "comments", [("comments.csv", COMMENT_CSV_FIELDS)],
        signature={"source": source_info} if source_info else None,
        legacy=lambda c, info: info.get("source") == source_info)
    output_path_comments = coll_c / "comments.csv" if coll_c else None
    existing_append_c = bool(output_path_comments and output_path_comments.exists())
    write_mode_c = "append"

    checkpoint_c = Checkpoint(output_path_comments, {"mode": "comments"}) if output_path_comments else None
    resume_c = resume_control(checkpoint_c, existing_append_c, "video(s)", "c_resume",
                              count_units=lambda units: sum(1 for u in units if not u.startswith("r:"))) \
        if checkpoint_c else False
    todo_videos = sampled_videos
    if resume_c:
        checkpoint_c.load()
        todo_videos = [v for v in sampled_videos if str(v["id"]) not in checkpoint_c.done]
    reply_parents = []
    if include_replies and existing_append_c:
        reply_parents = pending_reply_parents(output_path_comments, checkpoint_c.done if resume_c else set())

    if todo_videos:
        total_comments = sum(to_int(v.get("comment_count")) for v in todo_videos)
        needed = comment_requests_needed(todo_videos, max_comment_pages)
        capped = sum(1 for v in todo_videos if math.ceil(to_int(v.get("comment_count")) / 100) > max_comment_pages)

        pct = needed / DAILY_REQUEST_BUDGET * 100
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Videos to process", f"{len(todo_videos):,}")
        col2.metric("Comments (from video data)", f"{total_comments:,}")
        col3.metric("Estimated API requests", f"{needed:,}",
                    help="Each request returns up to 100 comments, and every video costs at least one request.")
        col4.metric("Share of daily quota", f"{pct:.0f}%",
                    help=f"The daily limit of {DAILY_REQUEST_BUDGET:,} requests (reset at midnight UTC) is "
                         "shared with video and user data requests.")
        if capped:
            st.caption(f"ℹ️ {capped} video(s) have more comments than the page cap retrieves "
                       f"({max_comment_pages * 100:,}).")
        if needed > DAILY_REQUEST_BUDGET:
            st.caption("⏳ More than one day's quota. When it runs out, the run stops and saves its progress: "
                       "run again after midnight UTC with Resume ticked.")
        if include_replies:
            st.caption("↪️ Replies need further requests: at least one for each comment that has replies. "
                       "How many depends on the comments collected, so they aren't included in this estimate.")

    if reply_parents:
        reply_needed = reply_requests_needed(reply_parents, max_reply_pages)
        total_replies = sum(to_int(p_.get("reply_count")) for p_ in reply_parents)
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Comments with replies to collect", f"{len(reply_parents):,}",
                    help="Comments already in this collection whose reply_count is above 0 and whose "
                         "replies haven't been collected yet.")
        col2.metric("Replies (from reply_count)", f"{total_replies:,}")
        col3.metric("Estimated reply requests", f"{reply_needed:,}",
                    help="One request per 100 replies, and at least one per comment.")
        col4.metric("Share of daily quota", f"{reply_needed / DAILY_REQUEST_BUDGET * 100:.0f}%")
        if reply_needed > DAILY_REQUEST_BUDGET:
            st.caption("⏳ More than one day's quota. When it runs out, the run stops and saves its progress: "
                       "run again after midnight UTC to carry on.")

    st.divider()
    missing = []
    if not credentials_ready:
        missing.append("API credentials (sidebar)")
    if not sampled_videos:
        missing.append("video list")
    if not output_path_comments:
        missing.append("a project and collection (see Save to)")
    missing_warning(missing)
    nothing_to_do = not todo_videos and not reply_parents
    if sampled_videos and nothing_to_do:
        st.success("All selected videos already have their comments collected in this collection"
                   + (", including replies." if include_replies else
                      ". Tick 'Include replies' to collect replies to these comments." if existing_append_c else "."))

    if st.button("▶️ Run comment collection", type="primary", disabled=bool(missing) or nothing_to_do, help=RUN_HELP):
        parameters = {
            "video_source": source_name,
            "videos_loaded": len(videos),
            "sampling": {"method": sample_method, "n": len(sampled_videos), "seed": sample_seed} if use_sampling else None,
            "videos_in_this_run": len(todo_videos),
            "max_pages_per_video": max_comment_pages,
            "include_replies": include_replies,
            "max_reply_pages_per_comment": max_reply_pages if include_replies else None,
            "threads": max_workers,
            "resumed": resume_c,
        }

        def body(client, rec, sinks):
            sink = CsvSink(output_path_comments, COMMENT_CSV_FIELDS, ("video_id", "id"), write_mode_c)
            sinks.append(sink)
            if sink.existing_rows:
                rec.log(f"Adding to existing file ({sink.existing_rows:,} rows already there; duplicates are skipped)")
            if not resume_c:
                checkpoint_c.clear()
            return run_comment_collection(client, todo_videos, max_comment_pages, max_workers,
                                          sink, rec, checkpoint_c, replies=include_replies,
                                          max_reply_pages=max_reply_pages)

        # The list of finished videos is kept, so running again later only collects new videos
        execute_run("comments", "c_coll", coll_c, parameters, body,
                    settings={k: v for k, v in parameters.items() if k != "resumed"}, source=source_info)

# USER DATA

elif mode == MODES[2]:

    st.subheader("👤 Collect User Data", help=(
        "Query data about specific accounts: profile info, pinned videos, liked videos, followers or "
        "the accounts they follow."))

    ENDPOINT_OPTIONS = {
        "👤 User Info": "user_info",
        "📌 Pinned Videos": "pinned_videos",
        "❤️ Liked Videos": "liked_videos",
        "👥 Followers": "followers",
        "➡️ Following": "following",
    }
    endpoint_label = pwidget(
        st.radio, "What do you want to collect?", "u_endpoint", "👤 User Info",
        options=list(ENDPOINT_OPTIONS), horizontal=True,
        help="**User Info**: one request per account; profile fields such as bio, follower count and "
             "verification status.  \n**Pinned Videos**: one request per account. Pinned videos aren't "
             "included in video search results, so collect them here.  \n**Liked Videos**: only for "
             "accounts that make their likes public.  \n**Followers / Following**: only `username` and "
             f"`display_name`, with a separate daily limit of {FOLLOW_REQUEST_BUDGET:,} requests.")
    endpoint_key = ENDPOINT_OPTIONS[endpoint_label]
    is_paginated = USER_ENDPOINTS[endpoint_key][2]
    is_video_output = USER_ENDPOINTS[endpoint_key][3] == "video"
    budget = FOLLOW_REQUEST_BUDGET if endpoint_key in ("followers", "following") else DAILY_REQUEST_BUDGET

    usernames_list = clean_usernames(pwidget(st.text_area, "Usernames to query (one per line)", "u_usernames", "",
                                             height=150, placeholder="username1\nusername2\nusername3"))
    if usernames_list:
        st.caption(f"{len(usernames_list)} username(s) entered")

    fieldnames_u, key_fields_u = user_endpoint_schema(endpoint_key)
    max_pages_user = 1
    if is_paginated:
        max_pages_user = int(pwidget(st.number_input, "Max pages per user (100 records/page)", "u_pages", 10,
                                     min_value=1, max_value=500))
    extended_u = True
    if is_video_output:
        extended_u = pwidget(st.checkbox, "Include extended fields (hashtag details, mentions, stickers, effects)",
                             "u_extended", True,
                             help="If the API rejects requests with an invalid-fields error, untick this.")

    suggestion_u = (usernames_list[0] if len(usernames_list) == 1 else
                    f"{len(usernames_list)}_accounts" if usernames_list else "users")
    coll_u, is_existing_u = collection_controls(
        "user", "u_coll", suggestion_u, [(f"{endpoint_key}.csv", fieldnames_u)],
        signature={"usernames": sorted(u.lower() for u in usernames_list)} if usernames_list else None,
        legacy=lambda c, info: sorted(u.lower() for u in (info.get("settings") or {}).get("usernames", []))
                               == sorted(u.lower() for u in usernames_list),
        note="A user collection can hold several kinds of data for the same accounts "
             "(profile info, followers and so on), each in its own file.")
    output_path_user = coll_u / f"{endpoint_key}.csv" if coll_u else None
    existing_append_u = bool(output_path_user and output_path_user.exists())
    write_mode_u = "append"
    saved_users = (read_collection_info(coll_u).get("settings") or {}).get("usernames") if is_existing_u and coll_u else None
    if saved_users and saved_users != usernames_list:
        if st.button(f"⬆️ Use this collection's {len(saved_users)} username(s)"):
            pset("u_usernames", "\n".join(saved_users))
            st.rerun()

    checkpoint_u = Checkpoint(output_path_user, {"mode": "user", "endpoint": endpoint_key}) if output_path_user else None
    resume_u = resume_control(checkpoint_u, existing_append_u, "username(s)", "u_resume") if checkpoint_u else False
    todo_users = usernames_list
    if resume_u:
        checkpoint_u.load()
        todo_users = [u for u in usernames_list if u not in checkpoint_u.done]

    if todo_users:
        min_req = len(todo_users)
        max_req = len(todo_users) * max_pages_user
        pct_max = max_req / budget * 100
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Users to query", len(todo_users))
        if is_paginated:
            col2.metric("Min requests", f"{min_req:,}", help="One page per account.")
            col3.metric("Max requests", f"{max_req:,}", help="Every account reaching the page limit.")
        else:
            col2.metric("Requests", f"{min_req:,}")
        col4.metric("Share of daily quota", f"{pct_max:.0f}%",
                    help=f"At most. This endpoint's daily limit is {budget:,} requests (reset at midnight UTC).")
        if max_req > budget:
            st.caption("⏳ Could need more than one day's quota. When it runs out, the run stops and saves "
                       "its progress: run again after midnight UTC with Resume ticked.")

    st.divider()
    missing = []
    if not credentials_ready:
        missing.append("API credentials (sidebar)")
    if not usernames_list:
        missing.append("at least one username")
    if not output_path_user:
        missing.append("a project and collection (see Save to)")
    missing_warning(missing)
    if usernames_list and not todo_users:
        st.success("All of these usernames are already collected in this file.")

    if st.button("▶️ Run", type="primary", disabled=bool(missing) or not todo_users, help=RUN_HELP):
        parameters = {
            "endpoint": endpoint_key, "usernames": todo_users, "max_pages_per_user": max_pages_user,
            "extended_fields": extended_u, "resumed": resume_u,
        }

        def body(client, rec, sinks):
            sink = CsvSink(output_path_user, fieldnames_u, key_fields_u, write_mode_u)
            sinks.append(sink)
            if not resume_u:
                checkpoint_u.clear()
            return run_user_data_collection(client, todo_users, endpoint_key, max_pages_user,
                                            extended_u, sink, rec, checkpoint_u)

        # The list of finished accounts is kept, so running again later only collects new ones
        execute_run("user", "u_coll", coll_u, parameters, body, settings={"usernames": usernames_list})

# PLAYLIST INFO

elif mode == MODES[3]:

    st.subheader("🎞️ Collect Playlist Data", help=(
        "Retrieve metadata and the full list of video IDs for one or more playlists."))

    playlist_ids_raw = pwidget(st.text_area, "Playlist IDs (one per line)", "p_ids", "", height=150,
                               placeholder="1234569763387255595\n9876543210987654321",
                               help="The numeric IDs found in TikTok playlist URLs.")
    playlist_lines = clean_lines(playlist_ids_raw)
    playlist_ids = list(dict.fromkeys(p for p in playlist_lines if p.isdigit()))
    invalid = [p for p in playlist_lines if not p.isdigit()]
    if invalid:
        st.warning(f"Ignoring {len(invalid)} line(s) that aren't numeric playlist IDs: {', '.join(invalid[:5])}")
    if playlist_ids:
        st.caption(f"{len(playlist_ids)} playlist ID(s) entered")

    max_playlist_pages = int(pwidget(st.number_input, "Max pages per playlist (100 video IDs/page)", "p_pages", 10,
                                     min_value=1, max_value=200))

    coll_p, _ = collection_controls(
        "playlists", "p_coll", f"playlist_{playlist_ids[0]}" if len(playlist_ids) == 1 else f"{len(playlist_ids)}_playlists",
        [("playlists.csv", PLAYLIST_CSV_FIELDS)],
        signature={"ids": sorted(playlist_ids)} if playlist_ids else None)
    output_path_playlist = coll_p / "playlists.csv" if coll_p else None
    write_mode_p = "append"

    st.divider()
    missing = []
    if not credentials_ready:
        missing.append("API credentials (sidebar)")
    if not playlist_ids:
        missing.append("at least one valid playlist ID")
    if not output_path_playlist:
        missing.append("a project and collection (see Save to)")
    missing_warning(missing)

    if st.button("▶️ Run", type="primary", disabled=bool(missing), key="run_playlist", help=RUN_HELP):
        parameters = {"playlist_ids": playlist_ids, "max_pages_per_playlist": max_playlist_pages}

        def body(client, rec, sinks):
            sink = CsvSink(output_path_playlist, PLAYLIST_CSV_FIELDS, ("playlist_id", "video_id"), write_mode_p)
            sinks.append(sink)
            return run_playlist_collection(client, playlist_ids, max_playlist_pages, sink, rec)

        execute_run("playlists", "p_coll", coll_p, parameters, body, settings=parameters)

# TIKTOK SHOP

elif mode == MODES[4]:

    st.subheader("🛒 Collect TikTok Shop Data", help=(
        "Query TikTok Shop data for shops operating in the EU (the only shops the API covers). "
        "Search by shop name to get shop details, then drill down to products and reviews. "
        "Run each step in order, or run all three together."))

    SHOP_STEPS = ["🏪 Shop Info (search by name)", "📦 Products (from shop ID)",
                  "⭐ Reviews (from product ID)", "🔄 All three in sequence"]
    shop_step = pwidget(st.radio, "What do you want to collect?", "s_step", SHOP_STEPS[0], options=SHOP_STEPS,
                        horizontal=True)
    do_info = shop_step in (SHOP_STEPS[0], SHOP_STEPS[3])
    do_products = shop_step in (SHOP_STEPS[1], SHOP_STEPS[3])
    do_reviews = shop_step in (SHOP_STEPS[2], SHOP_STEPS[3])
    sequence = shop_step == SHOP_STEPS[3]

    shop_names, manual_shop_ids, manual_product_ids = [], [], []

    if do_info:
        st.markdown("**Step 1 - Shop Info**", help="Search by shop name. Returns shop ID, rating, review count, and items sold.")
        shop_names = clean_lines(pwidget(st.text_area, "Shop names to search (one per line)", "s_names", "",
                                         height=120, placeholder="My Shop Name\nAnother Shop"))

    if do_products:
        st.markdown("**Step 2 - Products**", help="Shop IDs come from the Shop Info step." if not sequence
                    else "Shop IDs are taken from the Shop Info results above.")
        if not sequence:
            manual_shop_ids = [s for s in clean_lines(pwidget(st.text_area, "Shop IDs (one per line)", "s_shop_ids", "",
                                                              height=100, placeholder="123456789\n987654321")) if s.isdigit()]
        max_product_pages = int(pwidget(st.number_input, "Max pages per shop (10 products/page)", "s_prod_pages", 10,
                                        min_value=1, max_value=100))

    if do_reviews:
        st.markdown("**Step 3 - Reviews**", help="Product IDs come from the Products step." if not sequence
                    else "Product IDs are taken from the Products results above.")
        if not sequence:
            manual_product_ids = [p for p in clean_lines(pwidget(st.text_area, "Product IDs (one per line)", "s_product_ids", "",
                                                                 height=100, placeholder="111222333\n444555666")) if p.isdigit()]
        max_review_pages = int(pwidget(st.number_input, "Max pages per product (10 reviews/page)", "s_rev_pages", 10,
                                       min_value=1, max_value=100))

    suggestion_s = slugify(shop_names[0]) if shop_names else "shop"
    shop_inputs = {"names": sorted(shop_names), "shop_ids": sorted(manual_shop_ids), "product_ids": sorted(manual_product_ids)}
    coll_s, _ = collection_controls(
        "shop", "s_coll", suggestion_s, note="A shop collection holds shops.csv, products.csv and reviews.csv.",
        signature=shop_inputs if any(shop_inputs.values()) else None, files=[
        ("shops.csv", SHOP_INFO_CSV), ("products.csv", SHOP_PRODUCT_CSV), ("reviews.csv", SHOP_REVIEW_CSV)])

    st.divider()
    missing = []
    if not credentials_ready:
        missing.append("API credentials (sidebar)")
    if do_info and not shop_names:
        missing.append("at least one shop name")
    if do_products and not sequence and not manual_shop_ids:
        missing.append("at least one numeric shop ID")
    if do_reviews and not sequence and not manual_product_ids:
        missing.append("at least one numeric product ID")
    if not coll_s:
        missing.append("a project and collection (see Save to)")
    missing_warning(missing)

    if st.button("▶️ Run", type="primary", disabled=bool(missing), key="run_shop", help=RUN_HELP):
        parameters = {"step": shop_step, "shop_names": shop_names, "shop_ids": manual_shop_ids,
                      "product_ids": manual_product_ids}

        def body(client, rec, sinks):
            shop_ids = list(manual_shop_ids)
            product_ids = list(manual_product_ids)

            if do_info:
                sink = CsvSink(coll_s / "shops.csv", SHOP_INFO_CSV, ("shop_id",))
                sinks.append(sink)
                rec.log("Fetching shop info...")
                for name in shop_names:
                    try:
                        shops = fetch_shop_info(client, name, rec.log)
                    except ApiError as e:
                        rec.log(f"  ❌ Failed for '{name}': {e}")
                        rec.failure(shop_name=name, error=str(e))
                        continue
                    sink.write([{k: s.get(k) for k in SHOP_INFO_CSV} for s in shops])
                    shop_ids += [s.get("shop_id") for s in shops if s.get("shop_id")]
                    rec.log(f"  ✅ '{name}': {len(shops)} shop(s) found")
                    client.pause(0.5)

            if do_products:
                sink = CsvSink(coll_s / "products.csv", SHOP_PRODUCT_CSV, ("shop_id", "product_id"))
                sinks.append(sink)
                shop_ids = list(dict.fromkeys(str(s) for s in shop_ids))
                rec.log(f"\nFetching products for {len(shop_ids)} shop(s)...")
                for sid in shop_ids:
                    try:
                        products = fetch_paged_shop_data(client, "/research/tts/product/", "shop_id", sid,
                                                         "product_data", SHOP_PRODUCT_FIELDS, max_product_pages,
                                                         "Shop", rec.log)
                    except ApiError as e:
                        rec.log(f"  ❌ Failed for shop {sid}: {e}")
                        rec.failure(shop_id=sid, error=str(e))
                        continue
                    sink.write([{"shop_id": sid, **{k: p.get(k) for k in SHOP_PRODUCT_CSV if k != "shop_id"}}
                                for p in products])
                    product_ids += [p.get("product_id") for p in products if p.get("product_id")]
                    rec.log(f"  ✅ Shop {sid}: {len(products)} products")

            if do_reviews:
                sink = CsvSink(coll_s / "reviews.csv", SHOP_REVIEW_CSV, ("product_id", "create_time", "review_text"))
                sinks.append(sink)
                product_ids = list(dict.fromkeys(str(p) for p in product_ids))
                rec.log(f"\nFetching reviews for {len(product_ids)} product(s)...")
                for pid in product_ids:
                    try:
                        reviews = fetch_paged_shop_data(client, "/research/tts/review/", "product_id", pid,
                                                        "review_data", SHOP_REVIEW_FIELDS, max_review_pages,
                                                        "Product", rec.log)
                    except ApiError as e:
                        rec.log(f"  ❌ Failed for product {pid}: {e}")
                        rec.failure(product_id=pid, error=str(e))
                        continue
                    sink.write([{"product_id": pid, "create_time_utc": utc_iso(r.get("create_time")),
                                 **{k: r.get(k) for k in SHOP_REVIEW_CSV if k not in ("product_id", "create_time_utc")}}
                                for r in reviews])
                    rec.log(f"  ✅ Product {pid}: {len(reviews)} reviews")
            return {}

        execute_run("shop", "s_coll", coll_s, parameters, body, settings=parameters)
