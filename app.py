# -*- coding: utf-8 -*-
# ==============================================================================
#  DARK LEADER BR RANK GLORY — Master Web System & Core Automation
#  Brand: DARK LEADER GLORY | Mode: Battle Royale (BR Rank Glory) | Architecture: AIOHTTP Web
# ==============================================================================

import asyncio
import base64
import hashlib
import hmac
import itertools
import json
import os
import random
import re
import secrets
import socket
import ssl
import string
import struct
import sys
import threading
import time
import traceback
import uuid
import warnings
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

if sys.platform == "win32":
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
else:
    try:
        import resource
        _soft_fd, _hard_fd = resource.getrlimit(resource.RLIMIT_NOFILE)
        _target_fd = min(65535, _hard_fd) if _hard_fd and _hard_fd > 0 else 65535
        if _soft_fd < _target_fd:
            resource.setrlimit(resource.RLIMIT_NOFILE, (_target_fd, _hard_fd))
    except Exception:
        pass
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass

warnings.filterwarnings("ignore")
try:
    import urllib3
    urllib3.disable_warnings()
except Exception:
    pass

import aiohttp
import aiohttp.web
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad
import httpx
from protobuf_decoder.protobuf_decoder import Parser

import REIFF_pb2
import REITeam_pb2
import thunderFF_pb2
import StartMatch_pb2
import reqClan_pb2
import infoClan_pb2
from message_ids import MESSAGE_ID_TO_NAME
# ==================== EXTERNAL CLOUD PERSISTENCE ====================
# Keeps all JSON data (users, credits, coupons, purchases...) OUTSIDE Railway so it survives redeploys,
# even if you delete the whole service. Pick ONE:
#   A) GitHub private repo : GITHUB_DATA_REPO=owner/repo , GITHUB_DATA_TOKEN=<token>  (optional GITHUB_DATA_BRANCH)
#   B) Upstash Redis       : UPSTASH_REDIS_REST_URL , UPSTASH_REDIS_REST_TOKEN
_RURL = (os.environ.get("UPSTASH_REDIS_REST_URL") or os.environ.get("KV_REST_API_URL") or "").strip().rstrip("/")
_RTOK = (os.environ.get("UPSTASH_REDIS_REST_TOKEN") or os.environ.get("KV_REST_API_TOKEN") or "").strip()
_GH_TOKEN = (os.environ.get("GITHUB_DATA_TOKEN") or "").strip()
_GH_REPO = (os.environ.get("GITHUB_DATA_REPO") or "").strip().strip("/")
_GH_BRANCH = (os.environ.get("GITHUB_DATA_BRANCH") or "").strip()
_GH_API = (os.environ.get("GITHUB_API_URL") or "https://api.github.com").rstrip("/")
_REMOTE_KIND = "github" if (_GH_TOKEN and _GH_REPO) else ("upstash" if (_RURL and _RTOK) else "")
_REMOTE_ON = bool(_REMOTE_KIND)
_REMOTE_INTERVAL = 60 if _REMOTE_KIND == "github" else 15
_REMOTE_READY = False
_REMOTE_LAST: dict = {}
_REMOTE_STATE = {"last_ok": 0.0, "last_error": ""}
_GH_SHA: dict = {}
_RCHUNK = 300_000
_EARLY_DATA_DIR = os.path.abspath(
    os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")
    or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
)


def _gh_headers(raw: bool = False) -> dict:
    return {"Authorization": "Bearer " + _GH_TOKEN, "X-GitHub-Api-Version": "2022-11-28",
            "Accept": "application/vnd.github.raw+json" if raw else "application/vnd.github+json"}


def _r_cmd(cmd):
    r = httpx.post(_RURL, headers={"Authorization": "Bearer " + _RTOK}, json=cmd, timeout=20)
    r.raise_for_status()
    j = r.json()
    if isinstance(j, dict) and j.get("error"):
        raise RuntimeError(str(j["error"]))
    return j.get("result") if isinstance(j, dict) else j


def _store_list() -> list:
    if _REMOTE_KIND == "github":
        r = httpx.get(f"{_GH_API}/repos/{_GH_REPO}/git/trees/{_GH_BRANCH or 'HEAD'}", headers=_gh_headers(),
                      params={"recursive": "1"}, timeout=30)
        if r.status_code == 409:  # empty repository: nothing saved yet
            return []
        r.raise_for_status()
        out = []
        for e in r.json().get("tree", []):
            p = e.get("path", "")
            if e.get("type") == "blob" and p.startswith("data/") and p.endswith(".json"):
                _GH_SHA[p[5:]] = e.get("sha")
                out.append(p[5:])
        return out
    return [k[len("dlg:m:"):] for k in (_r_cmd(["KEYS", "dlg:m:*"]) or [])]


def _store_get(rel: str) -> str:
    if _REMOTE_KIND == "github":
        params = {"ref": _GH_BRANCH} if _GH_BRANCH else None
        r = httpx.get(f"{_GH_API}/repos/{_GH_REPO}/contents/data/{rel}", headers=_gh_headers(True), params=params, timeout=60)
        r.raise_for_status()
        return r.text
    meta = json.loads(_r_cmd(["GET", f"dlg:m:{rel}"]))
    text = "".join((_r_cmd(["GET", f"dlg:c:{rel}:{i}"]) or "") for i in range(int(meta["n"])))
    if hashlib.sha256(text.encode("utf-8")).hexdigest() != meta.get("h"):
        raise RuntimeError("checksum mismatch for " + rel)
    return text


def _store_put(rel: str, text: str, h: str):
    if _REMOTE_KIND == "github":
        url = f"{_GH_API}/repos/{_GH_REPO}/contents/data/{rel}"
        body = {"message": f"data: update {rel}", "content": base64.b64encode(text.encode("utf-8")).decode()}
        if _GH_BRANCH:
            body["branch"] = _GH_BRANCH
        if _GH_SHA.get(rel):
            body["sha"] = _GH_SHA[rel]
        r = httpx.put(url, headers=_gh_headers(), json=body, timeout=60)
        if r.status_code in (409, 422):  # stale/missing sha -> look it up and retry once
            g = httpx.get(url, headers=_gh_headers(), params={"ref": _GH_BRANCH} if _GH_BRANCH else None, timeout=30)
            if g.status_code == 200:
                body["sha"] = g.json().get("sha")
            else:
                body.pop("sha", None)
            r = httpx.put(url, headers=_gh_headers(), json=body, timeout=60)
        r.raise_for_status()
        _GH_SHA[rel] = (r.json().get("content") or {}).get("sha")
        return
    chunks = [text[i:i + _RCHUNK] for i in range(0, len(text), _RCHUNK)] or [""]
    for i, c in enumerate(chunks):
        _r_cmd(["SET", f"dlg:c:{rel}:{i}", c])
    _r_cmd(["SET", f"dlg:m:{rel}", json.dumps({"n": len(chunks), "h": h, "t": time.time()})])


def _remote_restore(data_dir: str):
    """On startup: bring back any data file that is missing locally from the cloud store."""
    global _REMOTE_READY
    if not _REMOTE_ON:
        return
    import time as _t
    for attempt in range(4):
        try:
            restored = 0
            for rel in _store_list():
                if not rel.endswith(".json") or ".." in rel.split("/") or rel.startswith("/"):
                    continue
                target = os.path.abspath(os.path.join(data_dir, rel))
                if not target.startswith(os.path.abspath(data_dir) + os.sep) or os.path.exists(target):
                    continue  # a local copy (e.g. Volume) wins
                text = _store_get(rel)
                json.loads(text)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with open(target + ".tmp", "w", encoding="utf-8") as f:
                    f.write(text)
                os.replace(target + ".tmp", target)
                _REMOTE_LAST[rel] = hashlib.sha256(text.encode("utf-8")).hexdigest()
                restored += 1
            _REMOTE_READY = True
            print(f"[CLOUD] ({_REMOTE_KIND}) restored {restored} file(s) from cloud storage")
            return
        except Exception as e:
            _REMOTE_STATE["last_error"] = str(e)[:200]
            print(f"[CLOUD] restore attempt {attempt + 1} failed: {e}")
            _t.sleep(2 * (attempt + 1))
    print("[CLOUD] WARNING: cloud storage not reachable. Cloud saving is DISABLED until the next restart.")


os.makedirs(_EARLY_DATA_DIR, exist_ok=True)
_remote_restore(_EARLY_DATA_DIR)

from guest_generator import (
    AccountGenerator,
    Config as GenConfig,
    build_login_and_data_payloads,
    fetch_version_config,
    get_cooldown_info,
    get_cooldown_status,
    get_proxies_text,
    get_proxy_count,
    save_proxies_text,
)

# ==================== CONFIGURATION ====================
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
# Persistent storage: Railway Volume (auto env RAILWAY_VOLUME_MOUNT_PATH) or DATA_DIR env.
DATA_DIR = os.path.abspath(
    os.environ.get("DATA_DIR")
    or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")
    or os.path.join(CURRENT_DIR, "data")
)
os.makedirs(DATA_DIR, exist_ok=True)
WEB_HOST = "0.0.0.0"
WEB_PORT = int(os.environ.get("PORT", 20000))

ACCOUNTS_FILE = os.path.join(DATA_DIR, "accounts.json")
TOKEN_CACHE_FILE = os.path.join(DATA_DIR, "token_cache.json")
DEVICES_FILE = os.path.join(DATA_DIR, "devices.json")
GLORY_FILE = os.path.join(DATA_DIR, "glory.json")
CLAN_HISTORY_FILE = os.path.join(DATA_DIR, "clan_history.json")
USERS_FILE = os.path.join(DATA_DIR, "users.json")
COUPONS_FILE = os.path.join(DATA_DIR, "coupons.json")
NOTICES_FILE = os.path.join(DATA_DIR, "notices.json")
SETTINGS_FILE = os.path.join(DATA_DIR, "settings.json")
TEAMS_DIR = os.path.join(DATA_DIR, "teams")
SESSIONS_FILE = os.path.join(DATA_DIR, "sessions.json")
SESSION_TTL = 86400 * 365  # normal users stay logged in for 1 year
TEMPLATES_DIR = os.path.join(CURRENT_DIR, "templates")
ASSETS_DIR = os.path.join(CURRENT_DIR, "assets")

os.makedirs(TEAMS_DIR, exist_ok=True)
os.makedirs(TEMPLATES_DIR, exist_ok=True)
os.makedirs(ASSETS_DIR, exist_ok=True)

TOKEN_CACHE_TTL = 21600
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "darkleader999")
OWNER_PASSWORD = os.environ.get("OWNER_PASSWORD", "darkleader999")
GENERATE_BATCH_TIMEOUT = 90.0

# Battle Royale Configuration (Strictly BR Mode)
BR_MODE_ID = 1
BR_MAP_ID = 1

TEAM_MODE = True
TEAM_SIZE = 4
TEAM_BOTS = 4
START_MATCH_INTERVAL = 0.15
NEW_MATCH_DELAY = 0.05
MAX_MATCH_DURATION = 1500
MATCH_IDLE_TIMEOUT = 30.0

TEAM_PEER_WAIT_TIMEOUT = 10.0
TEAM_CREATE_WAIT = 0.2
TEAM_INVITE_CYCLE_WAIT = 0.2
TEAM_INVITE_MAX_TIME = 30.0
TEAM_HEARTBEAT_INTERVAL = 0.8
TEAM_IDLE_ITERS_TEAM = 120
TEAM_MEMBER_START_DELAY = 0.15
TEAM_FINAL_WAIT = 0.1
TEAM_READY_DELAY = 0.1

# AES & Keystreams
AES_KEY = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
AES_IV = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])
KEYSTREAM = bytes([
    0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37, 0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37,
    0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37, 0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30
])

HEX_KEY = "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3"
API_KEY = HEX_KEY.encode()

REGION_LANG = {
    "ME": "ar", "IND": "hi", "ID": "id", "VN": "vi", "TH": "th", "BD": "bn",
    "PK": "ur", "TW": "zh", "RU": "ru", "SAC": "es", "BR": "pt", "NA": "en",
    "SG": "en", "US": "en"
}

REGION_CLIENT_URLS = {
    "IND": "https://clientbp.freefireind.in",
    "BR": "https://client.us.freefiremobile.com",
    "US": "https://client.us.freefiremobile.com",
    "NA": "https://client.us.freefiremobile.com",
    "SAC": "https://client.us.freefiremobile.com",
}


def _default_client_url(region: str = "BD") -> str:
    return REGION_CLIENT_URLS.get(str(region or "BD").upper(), "https://clientbp.ppmainecoonghj.com")


def _normalize_server_url(url: Optional[str], region: str = "BD") -> str:
    reg = str(region or "BD").upper()
    u = str(url or "").strip().rstrip("/")
    if reg == "IND":
        if not u or "client.ind.freefiremobile.com" in u or "ppmainecoonghj.com" in u:
            return "https://clientbp.freefireind.in"
    return u or _default_client_url(reg)


_sessions: Dict[str, dict] = {}
_team_states: Dict[str, dict] = {}
_global_match_counter: Dict[str, int] = {}
_global_match_lock = asyncio.Lock()

# Thread-safe locks for persistence & credit reservation
_DATA_LOCK = threading.RLock()
_TOKEN_CACHE_LOCK = threading.RLock()
_CLAN_HIST_LOCK = threading.RLock()
_PENDING_CREDITS: Dict[str, int] = {}


# ==================== TERMINAL OUTPUT & LOGGING ====================
class Colors:
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    BLUE = "\033[94m"
    MAGENTA = "\033[95m"
    CYAN = "\033[96m"
    WHITE = "\033[97m"
    RESET = "\033[0m"


def print_colored(text: str, color: str = Colors.WHITE):
    print(f"{color}{text}{Colors.RESET}", flush=True)


def print_success(text: str):
    print_colored(f"[DARK LEADER OK] {text}", Colors.GREEN)


def print_error(text: str):
    print_colored(f"[DARK LEADER ERR] {text}", Colors.RED)


def print_warning(text: str):
    print_colored(f"[DARK LEADER WARN] {text}", Colors.YELLOW)


def print_info(text: str):
    print_colored(f"[DARK LEADER INFO] {text}", Colors.CYAN)


# ==================== BOT STATE ====================
class BotState:
    def __init__(self):
        self.accounts: Dict[str, dict] = {}
        self.account_credentials: Dict[str, dict] = {}
        self.account_workers: Dict[str, asyncio.Task] = {}
        self.auth_to_game_id: Dict[str, str] = {}
        self.game_to_auth_id: Dict[str, str] = {}
        self.writers: Dict[str, list] = {}
        self.logs: List[dict] = []
        self.total_matches = 0
        self.matches_started = 0
        self.total_exp_gained = 0
        self.create_progress: List[str] = []
        self.creating = False
        self.launches: Dict[str, Dict[str, Any]] = {}
        self.create_meta: Dict[str, Any] = {
            "active": False,
            "step": 0,
            "done": 0,
            "total": 4,
            "region": "BD",
            "clan_id": "",
            "owner_username": "",
            "started_at": 0.0,
            "stage_text": "Idle",
        }
        self.start_time = time.time()
        self.paused: set = set()
        self.on_match_complete_cb = None

    def log(self, msg: str, level: str = "info"):
        try:
            t = datetime.now().strftime("%H:%M:%S")
            self.logs.append({"t": time.time(), "time": t, "message": str(msg), "level": level})
            if len(self.logs) > 600:
                self.logs = self.logs[-600:]
            lvl = (level or "info").lower()
            color = Colors.CYAN if lvl == "info" else (Colors.GREEN if lvl in ("success", "ok") else (Colors.RED if lvl == "error" else Colors.YELLOW))
            print_colored(f"[{t}] [DARK LEADER-{lvl.upper()}] {msg}", color)
        except Exception:
            pass

    def _resolve_uid(self, uid: Any) -> str:
        s = str(uid)
        if s in self.accounts:
            return s
        mapped = self.auth_to_game_id.get(s)
        if mapped and mapped in self.accounts:
            return mapped
        mapped2 = self.game_to_auth_id.get(s)
        if mapped2 and mapped2 in self.accounts:
            return mapped2
        return mapped or s

    def get_account(self, uid: Any) -> dict:
        if not uid:
            return {}
        return self.accounts.get(self._resolve_uid(uid), {})

    def register_account(self, uid, nickname, region="BD", level=1, exp=0,
                         likes=0, token=None, auth_uid=None, group_id=None, clan_id=None,
                         owner_username=None):
        uid = str(uid)
        auth_s = str(auth_uid) if auth_uid else None
        existing = dict(self.accounts.get(uid, {}))
        if auth_s and auth_s != uid and auth_s in self.accounts:
            old_rec = self.accounts.pop(auth_s)
            for k, v in old_rec.items():
                existing.setdefault(k, v)
        if auth_s:
            self.auth_to_game_id[auth_s] = uid
            self.game_to_auth_id[uid] = auth_s
            if auth_s in self.paused:
                self.paused.add(uid)
        prev_status = existing.get("status")
        cur_status = prev_status if prev_status in ("PAUSED", "IN_MATCH", "SEARCHING", "IN_TEAM") else "ONLINE"
        self.accounts[uid] = {
            "uid": uid,
            "account_id": uid,
            "nickname": nickname,
            "region": region,
            "level": level,
            "exp": exp,
            "likes": likes,
            "token": token or existing.get("token"),
            "auth_uid": auth_s or existing.get("auth_uid"),
            "group_id": group_id or existing.get("group_id"),
            "clan_id": clan_id or existing.get("clan_id"),
            "owner_username": (str(owner_username).strip().lower() if owner_username else existing.get("owner_username", "")),
            "status": cur_status,
            "current_exp": exp,
            "initial_exp": existing.get("initial_exp", exp),
            "gained_exp": existing.get("gained_exp", 0),
            "matches": existing.get("matches", 0),
            "matches_played": existing.get("matches", 0),
            "active_matches": existing.get("active_matches", 0),
            "last_match_time": existing.get("last_match_time", "Ready"),
            "is_paused": (cur_status == "PAUSED"),
            "updated_at": time.time(),
        }

    def update_status(self, uid, status, matches=None):
        key = self._resolve_uid(uid)
        if key in self.accounts:
            self.accounts[key]["status"] = status
            if matches is not None:
                self.accounts[key]["active_matches"] = int(matches)
            self.accounts[key]["is_paused"] = (status == "PAUSED")
            self.accounts[key]["updated_at"] = time.time()

    def update_exp(self, uid, exp, level=None):
        key = self._resolve_uid(uid)
        if key in self.accounts:
            a = self.accounts[key]
            old = a.get("current_exp", 0)
            if exp > old:
                diff = exp - old
                a["gained_exp"] = a.get("gained_exp", 0) + diff
                self.total_exp_gained += diff
            a["current_exp"] = exp
            a["exp"] = exp
            if level:
                a["level"] = level
            a["updated_at"] = time.time()

    def increment_match(self, uid):
        self.total_matches += 1
        key = self._resolve_uid(uid)
        if key in self.accounts:
            m = self.accounts[key].get("matches", 0) + 1
            self.accounts[key]["matches"] = m
            self.accounts[key]["matches_played"] = m
            self.accounts[key]["last_match_time"] = datetime.now().strftime("%H:%M:%S")
            self.accounts[key]["updated_at"] = time.time()

    def increment_match_started(self):
        self.matches_started += 1

    def is_paused(self, uid: str) -> bool:
        s = str(uid)
        key = self._resolve_uid(s)
        alt = self.game_to_auth_id.get(key)
        return (s in self.paused) or (key in self.paused) or (bool(alt) and alt in self.paused)

    def toggle_pause(self, uid: str, state: Optional[bool] = None) -> bool:
        s = str(uid)
        key = self._resolve_uid(s)
        alt = self.game_to_auth_id.get(key)
        if state is None:
            state = not self.is_paused(s)
        targets = {x for x in (s, key, alt) if x}
        if state:
            self.paused.update(targets)
            self.update_status(key, "PAUSED")
        else:
            self.paused.difference_update(targets)
            self.update_status(key, "ONLINE")
        return state

    def register_writer(self, uid, w):
        self.writers.setdefault(str(uid), []).append(w)

    def unregister_writer(self, uid, w):
        try:
            self.writers.get(str(uid), []).remove(w)
        except Exception:
            pass

    def close_writers_for_account(self, uid):
        for w in list(self.writers.get(str(uid), [])):
            try:
                w.close()
            except Exception:
                pass
        self.writers[str(uid)] = []


bot_state = BotState()

import br_engine
br_engine.set_bot_state(bot_state)


# ==================== OWNER SETTINGS & GLORY PERSISTENCE ====================
def load_settings() -> dict:
    default = {"signup_credits": 0}
    with _DATA_LOCK:
        if not os.path.exists(SETTINGS_FILE):
            return dict(default)
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d, dict):
                    default.update(d)
        except Exception:
            pass
    return default


def save_settings(settings: dict) -> None:
    with _DATA_LOCK:
        try:
            tmp = SETTINGS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(settings, f, indent=2)
            os.replace(tmp, SETTINGS_FILE)
        except Exception:
            pass


def get_signup_credits() -> int:
    try:
        val = int(load_settings().get("signup_credits", 0))
        return max(0, val)
    except Exception:
        return 0


_glory_memo: Optional[int] = None


def _load_glory() -> int:
    global _glory_memo
    if _glory_memo is not None:
        return _glory_memo
    with _DATA_LOCK:
        if os.path.exists(GLORY_FILE):
            try:
                with open(GLORY_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    _glory_memo = int(data.get("glory", 0))
                    return _glory_memo
            except Exception:
                pass
    return 0


def _save_glory(n: int) -> None:
    global _glory_memo
    _glory_memo = int(n)
    with _DATA_LOCK:
        try:
            tmp = GLORY_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"glory": n, "updated_at": datetime.now().isoformat()}, f, separators=(",", ":"))
            os.replace(tmp, GLORY_FILE)
        except Exception:
            pass


async def add_glory(n: int = 1) -> int:
    cur = _load_glory()
    new_val = cur + n
    _save_glory(new_val)
    bot_state.log(f"[GLORY] Updated: {cur} -> {new_val} (+{n})", "success")
    return new_val


# ==================== MATCH COUNTERS ====================
async def _inc_match(uid: str) -> int:
    async with _global_match_lock:
        val = _global_match_counter.get(str(uid), 0) + 1
        _global_match_counter[str(uid)] = val
        return val


async def _dec_match(uid: str) -> int:
    async with _global_match_lock:
        val = max(0, _global_match_counter.get(str(uid), 0) - 1)
        _global_match_counter[str(uid)] = val
        return val


async def _get_match_count(uid: str) -> int:
    async with _global_match_lock:
        return _global_match_counter.get(str(uid), 0)


async def _get_total_match_count() -> int:
    async with _global_match_lock:
        return sum(_global_match_counter.values())


# ==================== USERS, CREDITS & COUPONS (THREAD-SAFE) ====================
def load_users() -> dict:
    with _DATA_LOCK:
        if not os.path.exists(USERS_FILE):
            save_users({})
            return {}
        try:
            with open(USERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if not isinstance(data, dict):
                    return {}
                cleaned = False
                for k in list(data.keys()):
                    if k in ("admin", "owner") and data[k].get("is_admin"):
                        del data[k]
                        cleaned = True
                if cleaned:
                    save_users(data)
                return data
        except Exception:
            return {}


def save_users(users: dict):
    with _DATA_LOCK:
        tmp = USERS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(users, f, indent=2)
        os.replace(tmp, USERS_FILE)


def _get_pending_credits(username: str) -> int:
    uname = str(username or "").strip().lower()
    with _DATA_LOCK:
        return max(0, int(_PENDING_CREDITS.get(uname, 0)))


def _reserve_user_credits(username: str, count: int) -> Tuple[bool, int, int]:
    """
    Reserve credits in memory WITHOUT deducting from users.json yet.
    Credits are only deducted after bots actually launch.
    Returns (ok, actual_balance, available_balance).
    """
    uname = str(username or "").strip().lower()
    with _DATA_LOCK:
        users = load_users()
        u = users.get(uname)
        if not u:
            return False, 0, 0
        bal = int(u.get("credits", 0))
        pending = max(0, int(_PENDING_CREDITS.get(uname, 0)))
        avail = max(0, bal - pending)
        if avail < count:
            return False, bal, avail
        _PENDING_CREDITS[uname] = pending + count
        return True, bal, avail - count


def _commit_user_credits(username: Optional[str], reserved_amount: int, actual_charge: int,
                         guild_entry: Optional[dict] = None) -> None:
    """Release reserved credits and deduct ONLY actual_charge after bots launch."""
    if not username or username in ("__admin__", "__owner__"):
        return
    uname = str(username).strip().lower()
    with _DATA_LOCK:
        cur_p = max(0, int(_PENDING_CREDITS.get(uname, 0)))
        rem_p = max(0, cur_p - max(0, int(reserved_amount)))
        if rem_p == 0:
            _PENDING_CREDITS.pop(uname, None)
        else:
            _PENDING_CREDITS[uname] = rem_p

        if actual_charge > 0:
            users = load_users()
            u = users.get(uname)
            if u is not None:
                cur_bal = int(u.get("credits", 0))
                charge = min(cur_bal, int(actual_charge))
                u["credits"] = max(0, cur_bal - charge)
                if guild_entry:
                    u.setdefault("guilds", []).append(guild_entry)
                save_users(users)
                bot_state.log(f"[CREDITS] Charged @{uname} {charge} credit(s) after launch (balance: {u['credits']})", "success")


def _release_user_credits(username: Optional[str], reserved_amount: int) -> None:
    """Release reserved credits when a launch fails (0 credits deducted)."""
    if not username or username in ("__admin__", "__owner__"):
        return
    uname = str(username).strip().lower()
    with _DATA_LOCK:
        cur_p = max(0, int(_PENDING_CREDITS.get(uname, 0)))
        rem_p = max(0, cur_p - max(0, int(reserved_amount)))
        if rem_p == 0:
            _PENDING_CREDITS.pop(uname, None)
        else:
            _PENDING_CREDITS[uname] = rem_p


_REMOVED_DEFAULT_COUPONS = ("DARK LEADER-PRO-GLORY", "DARK LEADER-WELCOME")


def load_coupons() -> dict:
    with _DATA_LOCK:
        if not os.path.exists(COUPONS_FILE):
            return {}
        try:
            with open(COUPONS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            return {}
        if isinstance(data, dict) and any(k in data for k in _REMOVED_DEFAULT_COUPONS):
            for k in _REMOVED_DEFAULT_COUPONS:
                data.pop(k, None)
            try:
                save_coupons(data)
            except Exception:
                pass
        return data


def save_coupons(coupons: dict):
    with _DATA_LOCK:
        tmp = COUPONS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(coupons, f, indent=2)
        os.replace(tmp, COUPONS_FILE)


DISCOUNTS_FILE = os.path.join(DATA_DIR, "discounts.json")


def load_discounts() -> dict:
    default = {"codes": {}, "tiers": []}
    with _DATA_LOCK:
        if not os.path.exists(DISCOUNTS_FILE):
            return json.loads(json.dumps(default))
        try:
            with open(DISCOUNTS_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            return json.loads(json.dumps(default))
    if not isinstance(d, dict):
        d = {}
    d.setdefault("codes", {})
    d.setdefault("tiers", [])
    if not isinstance(d["codes"], dict):
        d["codes"] = {}
    if not isinstance(d["tiers"], list):
        d["tiers"] = []
    return d


def save_discounts(d: dict):
    with _DATA_LOCK:
        tmp = DISCOUNTS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=2)
        os.replace(tmp, DISCOUNTS_FILE)


def _best_tier_percent(credits: int, tiers: list) -> tuple:
    """Highest-threshold volume tier the credit amount qualifies for. Returns (percent, min_credits) or (0, None)."""
    best = (0, None)
    for t in tiers or []:
        try:
            mc = int(t.get("min_credits", 0))
            pc = float(t.get("percent", 0))
        except Exception:
            continue
        if credits >= mc and mc > (best[1] or 0) and 0 < pc <= 90:
            best = (pc, mc)
    return best


def _check_discount_code(code: str, uname: str, discounts: dict) -> tuple:
    """Returns (percent, error). percent is 0 and error is set if the code cannot be used."""
    code = str(code or "").strip().upper()
    if not code:
        return 0.0, None
    entry = discounts.get("codes", {}).get(code)
    if not entry or not entry.get("active", True):
        return 0.0, "Invalid discount code"
    if entry.get("expires") and time.time() > float(entry["expires"]):
        return 0.0, "This discount code has expired"
    if int(entry.get("used", 0)) >= int(entry.get("max_uses", 0) or 0):
        return 0.0, "This discount code has reached its usage limit"
    if uname in (entry.get("redeemed_by") or []):
        return 0.0, "You have already used this discount code"
    return float(entry.get("percent", 0)), None


def _apply_discount_usage(code: str, uname: str):
    """Call only once, at successful payment verification, to consume one use of a code."""
    code = str(code or "").strip().upper()
    if not code:
        return
    with _DATA_LOCK:
        d = load_discounts()
        entry = d["codes"].get(code)
        if not entry:
            return
        entry["used"] = int(entry.get("used", 0)) + 1
        rb = entry.setdefault("redeemed_by", [])
        if uname not in rb:
            rb.append(uname)
        save_discounts(d)


def load_notices() -> list:
    with _DATA_LOCK:
        if not os.path.exists(NOTICES_FILE):
            return []
        try:
            with open(NOTICES_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return []


def save_notices(notices: list):
    with _DATA_LOCK:
        tmp = NOTICES_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(notices, f, indent=2)
        os.replace(tmp, NOTICES_FILE)


def load_accounts() -> list:
    for p in (ACCOUNTS_FILE, os.path.join(CURRENT_DIR, "accounts.json")):
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if isinstance(d, list):
                        return d
            except Exception:
                pass
    return []


def _hash_password(pw: str) -> str:
    return hashlib.sha256(pw.encode()).hexdigest()


def _make_session_token() -> str:
    return secrets.token_urlsafe(32)


def _load_sessions() -> dict:
    try:
        with open(SESSIONS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        now = time.time()
        return {
            k: v for k, v in data.items()
            if isinstance(v, dict) and (now - float(v.get("created") or 0)) <= (86400 if v.get("role") else SESSION_TTL)
        }
    except Exception:
        return {}


def _save_sessions():
    try:
        with _DATA_LOCK:
            tmp = SESSIONS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(dict(_sessions), f)
            os.replace(tmp, SESSIONS_FILE)
    except Exception:
        pass


_sessions.update(_load_sessions())


def _current_user(request):
    token = request.cookies.get("session")
    if not token or token not in _sessions:
        return None
    sess = _sessions[token]
    created = float(sess.get("created") or 0)
    if created and (time.time() - created) > (86400 if sess.get("role") else SESSION_TTL):
        _sessions.pop(token, None)
        _save_sessions()
        return None
    return sess


# ==================== TEAMS STORAGE & USER ISOLATION ====================
def _next_unique_group_id(clan_id: str) -> str:
    base = str(clan_id).strip()
    if not os.path.exists(os.path.join(TEAMS_DIR, f"group_{base}.json")) and not any(
        f.startswith(f"group_{base}_") and f.endswith(".json") for f in os.listdir(TEAMS_DIR)
    ):
        return base
    idx = 2 if os.path.exists(os.path.join(TEAMS_DIR, f"group_{base}.json")) else 1
    while os.path.exists(os.path.join(TEAMS_DIR, f"group_{base}_{idx}.json")):
        idx += 1
    return f"{base}_{idx}"


_teams_memo: Optional[list] = None
_teams_memo_time: float = 0.0
_TEAMS_MEMO_TTL = 2.5


def _invalidate_teams_memo():
    global _teams_memo, _teams_memo_time
    _teams_memo = None
    _teams_memo_time = 0.0


def save_team_file(clan_id: str, region: str, accounts: list, group_id: Optional[str] = None,
                   owner_username: Optional[str] = None) -> str:
    with _DATA_LOCK:
        gid = str(group_id).strip() if group_id else _next_unique_group_id(str(clan_id))
        path = os.path.join(TEAMS_DIR, f"group_{gid}.json")
        data = {
            "clan_id": str(clan_id),
            "region": str(region).upper(),
            "group_id": gid,
            "owner_username": str(owner_username or "").strip().lower(),
            "created_at": time.time(),
            "accounts": accounts,
        }
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, path)
        _invalidate_teams_memo()
        return gid


def load_all_team_files() -> list:
    global _teams_memo, _teams_memo_time
    now = time.time()
    if _teams_memo is not None and (now - _teams_memo_time) < _TEAMS_MEMO_TTL:
        return [dict(t) for t in _teams_memo]
    teams = []
    if not os.path.exists(TEAMS_DIR):
        return teams
    for f in os.listdir(TEAMS_DIR):
        if f.startswith("group_") and f.endswith(".json"):
            try:
                with open(os.path.join(TEAMS_DIR, f), "r", encoding="utf-8") as fp:
                    d = json.load(fp)
                    accs = d.get("accounts", [])
                    if accs:
                        d["uids"] = [str(a.get("uid")) for a in accs if a.get("uid")]
                        d["account_ids"] = [str(a.get("account_id")) for a in accs if a.get("account_id")]
                        d["count"] = len(accs)
                        teams.append(d)
            except Exception:
                pass
    _teams_memo = teams
    _teams_memo_time = now
    return [dict(t) for t in teams]


def _user_team_filter(team: dict, user_sess: Optional[dict], users: Optional[dict] = None) -> bool:
    if not user_sess:
        return False
    if user_sess.get("is_admin"):
        return True
    uname = str(user_sess.get("username") or "").strip().lower()
    if not uname:
        return False
    t_owner = str(team.get("owner_username") or "").strip().lower()
    if t_owner:
        return t_owner == uname
    if users is None:
        users = load_users()
    u_guilds = {
        str(g.get("clan_id") or g.get("guild_id") or "")
        for g in (users.get(uname, {}).get("guilds") or [])
    }
    return str(team.get("clan_id") or "") in u_guilds


def _user_allowed_ids(user_sess: Optional[dict]) -> Tuple[bool, set, set, set]:
    if not user_sess:
        return False, set(), set(), set()
    if user_sess.get("is_admin"):
        return True, set(), set(), set()
    users = load_users()
    uname = str(user_sess.get("username") or "").strip().lower()
    allowed_uids, allowed_cids, allowed_gids = set(), set(), set()
    for t in load_all_team_files():
        if _user_team_filter(t, user_sess, users):
            cid = str(t.get("clan_id") or "")
            gid = str(t.get("group_id") or cid)
            if cid:
                allowed_cids.add(cid)
            if gid:
                allowed_gids.add(gid)
            for a in t.get("accounts", []):
                u = str(a.get("uid") or "")
                aid = str(a.get("account_id") or "")
                if u:
                    allowed_uids.add(u)
                    if u in bot_state.auth_to_game_id:
                        allowed_uids.add(bot_state.auth_to_game_id[u])
                if aid:
                    allowed_uids.add(aid)
                    if aid in bot_state.game_to_auth_id:
                        allowed_uids.add(bot_state.game_to_auth_id[aid])
    for uid_k, acc in list(bot_state.accounts.items()):
        if str(acc.get("owner_username") or "").strip().lower() == uname:
            allowed_uids.add(str(uid_k))
            if acc.get("auth_uid"):
                allowed_uids.add(str(acc["auth_uid"]))
            if acc.get("clan_id"):
                allowed_cids.add(str(acc["clan_id"]))
            if acc.get("group_id"):
                allowed_gids.add(str(acc["group_id"]))
    return False, allowed_uids, allowed_cids, allowed_gids


# ==================== TOKEN CACHE & DEVICES ====================
_token_cache_memo: Dict[str, Any] = {}
_token_cache_memo_time: float = 0.0
_TOKEN_CACHE_MEMO_TTL = 60.0


def _json_serializer(obj):
    if isinstance(obj, (bytes, bytearray)):
        return {"__bytes_hex__": bytes(obj).hex()}
    raise TypeError(f"Type {type(obj)} not serializable")


def _json_deserializer(obj):
    if isinstance(obj, dict):
        if "__bytes_hex__" in obj and len(obj) == 1:
            try:
                return bytes.fromhex(obj["__bytes_hex__"])
            except Exception:
                return b""
        return {k: _json_deserializer(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_deserializer(x) for x in obj]
    return obj


def _load_token_cache() -> dict:
    global _token_cache_memo, _token_cache_memo_time
    with _TOKEN_CACHE_LOCK:
        now = time.time()
        if _token_cache_memo and (now - _token_cache_memo_time) < _TOKEN_CACHE_MEMO_TTL:
            return _token_cache_memo
        if os.path.exists(TOKEN_CACHE_FILE):
            try:
                with open(TOKEN_CACHE_FILE, "r", encoding="utf-8") as f:
                    content = f.read().strip()
                if content:
                    parsed = _json_deserializer(json.loads(content))
                    if isinstance(parsed, dict):
                        _token_cache_memo = parsed
                        _token_cache_memo_time = now
                        return parsed
            except Exception:
                pass
        return {}


def _save_token_cache(cache: dict) -> None:
    global _token_cache_memo, _token_cache_memo_time
    with _TOKEN_CACHE_LOCK:
        try:
            tmp = TOKEN_CACHE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(cache, f, separators=(",", ":"), default=_json_serializer)
            os.replace(tmp, TOKEN_CACHE_FILE)
            _token_cache_memo = cache
            _token_cache_memo_time = time.time()
        except Exception:
            pass


def cache_get(uid: str) -> Optional[dict]:
    with _TOKEN_CACHE_LOCK:
        cache = _load_token_cache()
        entry = cache.get(str(uid))
        if not entry:
            return None
        ts = entry.get("cached_at") or entry.get("timestamp") or 0
        if time.time() - ts > TOKEN_CACHE_TTL:
            del cache[str(uid)]
            _save_token_cache(cache)
            return None
        entry = dict(entry)
        if isinstance(entry.get("aes_ak"), str) and entry["aes_ak"]:
            try:
                entry["aes_ak"] = bytes.fromhex(entry["aes_ak"])
            except Exception:
                entry["aes_ak"] = AES_KEY
        if isinstance(entry.get("iv_i"), str) and entry["iv_i"]:
            try:
                entry["iv_i"] = bytes.fromhex(entry["iv_i"])
            except Exception:
                entry["iv_i"] = AES_IV
        return entry


def cache_set(uid: str, data: dict) -> None:
    with _TOKEN_CACHE_LOCK:
        cache = _load_token_cache()
        entry = dict(data)
        jitter = random.uniform(-TOKEN_CACHE_TTL * 0.20, TOKEN_CACHE_TTL * 0.20)
        now_t = time.time() + jitter
        entry["timestamp"] = now_t
        entry["cached_at"] = now_t
        cache[str(uid)] = entry
        if len(cache) > 2500:
            keys_keep = list(cache.keys())[-2500:]
            cache = {k: cache[k] for k in keys_keep}
        _save_token_cache(cache)


def cache_invalidate(uid: str) -> None:
    with _TOKEN_CACHE_LOCK:
        cache = _load_token_cache()
        if str(uid) in cache:
            del cache[str(uid)]
            _save_token_cache(cache)


def _get_device_for_uid(uid: str) -> dict:
    with _DATA_LOCK:
        devs = {}
        if os.path.exists(DEVICES_FILE):
            try:
                with open(DEVICES_FILE, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if isinstance(d, dict):
                        devs = d
            except Exception:
                devs = {}
        k = str(uid)
        if k in devs and isinstance(devs[k], dict) and devs[k].get("unique_device_id"):
            if not devs[k].get("client_ip"):
                devs[k]["client_ip"] = random.choice([
                    f"103.{random.randint(4,15)}.{random.randint(0,255)}.{random.randint(1,254)}",
                    f"27.{random.randint(123,147)}.{random.randint(0,255)}.{random.randint(1,254)}",
                    f"202.{random.randint(134,140)}.{random.randint(0,255)}.{random.randint(1,254)}",
                ])
            return devs[k]
        nd = {
            "unique_device_id": f"Google|{uuid.uuid4()}",
            "client_ip": random.choice([
                f"103.{random.randint(4,15)}.{random.randint(0,255)}.{random.randint(1,254)}",
                f"27.{random.randint(123,147)}.{random.randint(0,255)}.{random.randint(1,254)}",
                f"202.{random.randint(134,140)}.{random.randint(0,255)}.{random.randint(1,254)}",
                f"110.{random.randint(232,235)}.{random.randint(0,255)}.{random.randint(1,254)}",
            ]),
            "brand": "Xiaomi",
            "model": "Xiaomi POCO X3",
            "gpu_renderer": "Adreno (TM) 618",
            "system_software": "Android OS 10 / API-29 (QQ3A.200805.001/135998ea76)",
        }
        devs[k] = nd
        if len(devs) > 2500:
            keys_keep = list(devs.keys())[-2500:]
            devs = {kk: devs[kk] for kk in keys_keep}
        try:
            tmp = DEVICES_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(devs, f, indent=2)
            os.replace(tmp, DEVICES_FILE)
        except Exception:
            pass
        return nd


# ==================== SHARED NETWORK CLIENTS & DNS HELPERS ====================
_APP_DNS_CACHE: Dict[str, Tuple[str, float]] = {}
_APP_DNS_CACHE_TTL = 300.0
_APP_HTTP_CLIENT: Optional[httpx.AsyncClient] = None
_APP_AIOHTTP_SESSION: Optional[aiohttp.ClientSession] = None


def _get_app_http_client() -> httpx.AsyncClient:
    global _APP_HTTP_CLIENT
    if _APP_HTTP_CLIENT is None or _APP_HTTP_CLIENT.is_closed:
        lim = httpx.Limits(max_connections=80, max_keepalive_connections=25)
        try:
            tr = httpx.AsyncHTTPTransport(verify=False, local_address="0.0.0.0", retries=1)
            _APP_HTTP_CLIENT = httpx.AsyncClient(timeout=8.0, verify=False, limits=lim, transport=tr)
        except Exception:
            _APP_HTTP_CLIENT = httpx.AsyncClient(timeout=8.0, verify=False, limits=lim)
    return _APP_HTTP_CLIENT


def _get_shared_aiohttp_session() -> aiohttp.ClientSession:
    """Shared aiohttp session prevents FD/socket/SSL-context leaks over multi-day uptime."""
    global _APP_AIOHTTP_SESSION
    if _APP_AIOHTTP_SESSION is None or _APP_AIOHTTP_SESSION.closed:
        ssl_ctx = ssl.create_default_context()
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = ssl.CERT_NONE
        conn = aiohttp.TCPConnector(
            family=socket.AF_INET,
            limit=120,
            limit_per_host=30,
            ttl_dns_cache=300,
            ssl=ssl_ctx,
        )
        _APP_AIOHTTP_SESSION = aiohttp.ClientSession(
            connector=conn,
            timeout=aiohttp.ClientTimeout(total=12, connect=5),
        )
    return _APP_AIOHTTP_SESSION


async def _cleanup_network_clients(app=None):
    global _APP_HTTP_CLIENT, _APP_AIOHTTP_SESSION
    if _APP_AIOHTTP_SESSION is not None and not _APP_AIOHTTP_SESSION.closed:
        try:
            await _APP_AIOHTTP_SESSION.close()
        except Exception:
            pass
        _APP_AIOHTTP_SESSION = None
    if _APP_HTTP_CLIENT is not None and not _APP_HTTP_CLIENT.is_closed:
        try:
            await _APP_HTTP_CLIENT.aclose()
        except Exception:
            pass
        _APP_HTTP_CLIENT = None


async def resolve_host_cloudflare(hostname: str) -> str:
    try:
        socket.inet_aton(hostname)
        return hostname
    except Exception:
        pass
    now = time.time()
    cached = _APP_DNS_CACHE.get(hostname)
    if cached and now < cached[1]:
        return cached[0]
    try:
        loop = asyncio.get_running_loop()
        info = await asyncio.wait_for(loop.getaddrinfo(hostname, None, family=socket.AF_INET), timeout=2.0)
        if info:
            ip = info[0][4][0]
            _APP_DNS_CACHE[hostname] = (ip, now + _APP_DNS_CACHE_TTL)
            return ip
    except Exception:
        pass
    for url, hdrs in (
        (f"https://1.1.1.1/dns-query?name={hostname}&type=A", {"accept": "application/dns-json", "Host": "cloudflare-dns.com"}),
        (f"https://8.8.8.8/resolve?name={hostname}&type=A", {"accept": "application/json"}),
    ):
        try:
            cli = _get_app_http_client()
            resp = await cli.get(url, headers=hdrs, timeout=2.5)
            if resp.status_code == 200:
                answers = resp.json().get("Answer", [])
                ips = [a["data"] for a in answers if a.get("type") == 1]
                if ips:
                    ip = ips[0]
                    _APP_DNS_CACHE[hostname] = (ip, now + _APP_DNS_CACHE_TTL)
                    return ip
        except Exception:
            pass
    return hostname


def optimize_tcp_socket(sock: socket.socket):
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except Exception:
        pass


def optimize_udp_socket(sock: socket.socket):
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 262144)
    except Exception:
        pass


# ==================== PROTOBUF & CRYPTO PRIMITIVES ====================
def encode_varint(n: int) -> bytes:
    if n < 0:
        return b""
    res = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            res.append(b | 0x80)
        else:
            res.append(b)
            break
    return bytes(res)


def decode_varint(data: bytes, offset: int) -> Tuple[Optional[int], int]:
    result = 0
    shift = 0
    while offset < len(data):
        b = data[offset]
        offset += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, offset
        shift += 7
        if shift > 64:
            return None, offset
    return None, offset


def decode_protobuf_dict(data: bytes) -> dict:
    result: Dict[str, Any] = {}
    offset = 0
    while offset < len(data):
        tag, offset = decode_varint(data, offset)
        if tag is None:
            break
        wire_type = tag & 0x07
        field_num = str(tag >> 3)
        if wire_type == 0:
            val, offset = decode_varint(data, offset)
            result[field_num] = {"type": "int", "data": val}
        elif wire_type == 2:
            length, offset = decode_varint(data, offset)
            if length is None or offset + length > len(data):
                break
            val_bytes = data[offset:offset + length]
            offset += length
            try:
                result[field_num] = {"type": "str", "data": val_bytes.decode("utf-8")}
            except Exception:
                result[field_num] = {"type": "bytes", "data": val_bytes}
        elif wire_type == 1:
            offset += 8
        elif wire_type == 5:
            offset += 4
        else:
            break
    return result


def decode_protobuf_2(data: bytes) -> dict:
    try:
        parsed = Parser().parse(data)
        out = {}
        for f in parsed:
            val = getattr(f, "data", None) or getattr(f, "value", None)
            out[f.id] = {"data": val}
        return out
    except Exception:
        return {}


def _raw_fields_multi(buf: bytes) -> dict:
    out: Dict[int, list] = {}
    pos = 0
    n = len(buf)
    while pos < n:
        tag = 0
        shift = 0
        while pos < n:
            b = buf[pos]
            pos += 1
            tag |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
            if shift > 63:
                return out
        fn = tag >> 3
        wt = tag & 7
        if fn <= 0:
            return out
        if wt == 0:
            val = 0
            shift = 0
            while pos < n:
                b = buf[pos]
                pos += 1
                val |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            out.setdefault(fn, []).append(("varint", val))
        elif wt == 1:
            if pos + 8 > n:
                return out
            pos += 8
        elif wt == 2:
            ln = 0
            shift = 0
            while pos < n:
                b = buf[pos]
                pos += 1
                ln |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            if ln < 0 or pos + ln > n:
                return out
            out.setdefault(fn, []).append(("bytes", buf[pos:pos + ln]))
            pos += ln
        elif wt == 5:
            if pos + 4 > n:
                return out
            pos += 4
        else:
            return out
    return out


def _extract_member_glory(raw_bytes: bytes) -> Dict[str, int]:
    res: Dict[str, int] = {}
    if not raw_bytes or len(raw_bytes) < 6:
        return res
    for off in (0, 64, 48, 32, 16):
        if len(raw_bytes) <= off + 4:
            continue
        chunk = raw_bytes[off:]
        try:
            pb = infoClan_pb2.GuildInfoResponse()
            pb.ParseFromString(chunk)
            if pb.members:
                for m in pb.members:
                    muid = str(getattr(m.basicInfo, "uid", 0) or 0)
                    if muid and muid != "0":
                        res[muid] = int(getattr(m, "weeklyActivity", 0) or getattr(m, "contribution", 0) or getattr(m, "totalActivity", 0) or 0)
                if res:
                    return res
        except Exception:
            pass
        try:
            top = _raw_fields_multi(chunk)
            for fn in (1, 2):
                for wt, val in top.get(fn, []):
                    if wt != "bytes":
                        continue
                    mf = _raw_fields_multi(val)
                    bi_list = [v for t, v in mf.get(1, []) if t == "bytes"]
                    if not bi_list:
                        continue
                    bi = _raw_fields_multi(bi_list[0])
                    uid_vals = [v for t, v in bi.get(1, []) if t == "varint"]
                    if not uid_vals:
                        continue
                    muid = str(uid_vals[0])
                    if not muid or muid == "0":
                        continue
                    wk = 0
                    for gfn in (10, 13, 11):
                        gvals = [v for t, v in mf.get(gfn, []) if t == "varint"]
                        if gvals and int(gvals[0]) > 0:
                            wk = int(gvals[0])
                            break
                    res[muid] = wk
            if res:
                return res
        except Exception:
            pass
    return res


def create_proto(fields: Dict[Any, Any]) -> bytes:
    buf = bytearray()
    for field_num, value in fields.items():
        fn = int(field_num)
        if isinstance(value, int):
            buf.extend(encode_varint((fn << 3) | 0))
            buf.extend(encode_varint(value))
        elif isinstance(value, str):
            enc = value.encode("utf-8")
            buf.extend(encode_varint((fn << 3) | 2))
            buf.extend(encode_varint(len(enc)))
            buf.extend(enc)
        elif isinstance(value, (bytes, bytearray)):
            buf.extend(encode_varint((fn << 3) | 2))
            buf.extend(encode_varint(len(value)))
            buf.extend(value)
        elif isinstance(value, dict):
            sub = create_proto(value)
            buf.extend(encode_varint((fn << 3) | 2))
            buf.extend(encode_varint(len(sub)))
            buf.extend(sub)
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    sub = create_proto(item)
                    buf.extend(encode_varint((fn << 3) | 2))
                    buf.extend(encode_varint(len(sub)))
                    buf.extend(sub)
    return bytes(buf)


async def aes_encrypt(payload: bytes, key: Any, iv: Any) -> bytes:
    if isinstance(key, str):
        try:
            key = bytes.fromhex(key)
        except Exception:
            key = AES_KEY
    elif isinstance(key, dict) and "__bytes_hex__" in key:
        try:
            key = bytes.fromhex(key["__bytes_hex__"])
        except Exception:
            key = AES_KEY
    elif not isinstance(key, (bytes, bytearray)) or len(key) != 16:
        key = AES_KEY
    if isinstance(iv, str):
        try:
            iv = bytes.fromhex(iv)
        except Exception:
            iv = AES_IV
    elif isinstance(iv, dict) and "__bytes_hex__" in iv:
        try:
            iv = bytes.fromhex(iv["__bytes_hex__"])
        except Exception:
            iv = AES_IV
    elif not isinstance(iv, (bytes, bytearray)) or len(iv) != 16:
        iv = AES_IV
    cipher = AES.new(key, AES.MODE_CBC, iv)
    return cipher.encrypt(pad(payload, AES.block_size))


def encrypt_aes(hex_data: str) -> str:
    cipher = AES.new(AES_KEY, AES.MODE_CBC, AES_IV)
    return cipher.encrypt(pad(bytes.fromhex(hex_data), AES.block_size)).hex()


def create_packet(Pk: str, N: str, K: bytes, V: bytes) -> bytes:
    A = encrypt_aes(Pk)
    O = len(A) // 2
    H = hex(O)[2:]
    H = H if len(H) > 1 else "0" + H
    data = N + "0" * (8 - len(H)) + H + A
    return bytes.fromhex(data)


async def build_tcp_startup_packet(account_id, token, server_time, key, iv, region="BD", typ="OnLine") -> str:
    uid_hex = f"{int(account_id):016x}"
    ts_hex = f"{int(server_time):08x}"
    enc = (await aes_encrypt(token.encode(), key, iv)).hex()
    enc_len = f"{len(enc)//2:08x}"
    reg = str(region).upper() if region else "BD"
    if typ == "OnLine":
        pfx = "7219" if reg in ("BD", "ID") else ("7214" if reg == "IND" else "7215")
        return f"{pfx}{uid_hex}{ts_hex}00000000{enc_len}{enc}"
    pfx = "9219" if reg in ("BD", "ID") else ("9214" if reg == "IND" else "9215")
    return f"{pfx}{uid_hex}{ts_hex}{enc_len}{enc}"


async def send_keep_alive(region="BD") -> bytes:
    try:
        reg = str(region).upper() if region else "BD"
        return bytes.fromhex("0219" if reg in ("BD", "ID") else ("0214" if reg == "IND" else "0215"))
    except Exception:
        return bytes.fromhex("0219")


# ==================== BR RANK SQUAD PACKETS ====================
_BRR_14_1 = "08FBA33B0522052002041B0222220007000C00010004000547E265AE1080779546762514110104076fa2e8770e748c3f6a68ed75000000ff08080500cacfa16d"
_BRR_14_3 = "0107090a0b120f19202729"
_BRR_14_7 = "1002"
_BRR_14_11 = "0362625351"


def _REI_br_prefix(region="BD") -> str:
    reg = str(region or "BD").upper()
    if reg == "IND":
        return "0514"
    if reg == "BD":
        return "0519"
    return "0515"


def REI_create_team(key: bytes, iv: bytes, game_version: Optional[str] = None, region="BD") -> bytes:
    reg = str(region or "BD").upper()
    gv = str(game_version or GenConfig.GAME_VERSION or "1.134.21")
    fields = {
        1: 1,
        2: {
            2: bytes.fromhex("01"), 3: 1, 4: 3, 5: "en",
            8: [{1: "IDC2", 3: reg}, {1: "IDC3", 3: reg}, {1: "IDC1", 3: reg}],
            9: 2,
            10: bytes.fromhex("01090a0b1219202729"),
            11: 1, 13: 1,
            14: {
                1: _BRR_14_1,
                2: 181,
                3: bytes.fromhex(_BRR_14_3),
                4: "vYY]", 6: 12,
                7: bytes.fromhex(_BRR_14_7),
                8: gv, 9: 6, 10: 1,
                11: b"\x03" + _BRR_14_11.encode(),
            },
            19: 329, 21: bytes.fromhex("374f521955"),
            24: [{1: 3, 2: 394}, {1: 4, 2: 391}, {1: 5, 2: 192},
                 {1: 29, 2: 204}, {1: 22, 2: 120}, {1: 14, 2: 175}, {1: 21}],
        }
    }
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def REI_join_match(account_id: int, group_id: str, key: bytes, iv: bytes, region="BD", game_version: Optional[str] = None) -> bytes:
    reg = str(region or "BD").upper()
    gv = str(game_version or GenConfig.GAME_VERSION or "1.134.21")
    fields = {
        1: 4,
        2: {
            1: int(account_id), 3: int(account_id),
            4: bytes.fromhex("0107090a0b120f19202729"), 8: 1,
            9: {
                1: _BRR_14_1,
                2: 235, 3: {14: 80, 11: 86}, 4: "{Y\\R", 6: 13, 7: {2: 4},
                8: gv, 9: 2, 10: 1, 11: "0362625351"
            },
            10: str(group_id), 11: {1: "IDC3", 2: 107, 3: reg},
            13: "en", 16: "374f5219", 20: {1: 21}, 23: "a_6534489873065906362",
            24: "https://dl-sg-production.freefiremobile.com/", 27: {1: 2, 2: 4}
        }
    }
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def REI_start_match(account_id: int, key: bytes, iv: bytes, region="BD") -> bytes:
    reg = str(region or "BD").upper()
    fields = {1: 9, 2: {1: int(account_id), 7: {1: "IDC3", 2: 410, 3: reg}}}
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def REI_get_team(account_id: int, key: bytes, iv: bytes) -> bytes:
    return create_packet(create_proto({1: 72, 2: {1: int(account_id)}}).hex(), "0515", key, iv)


def invite_player_in_team(target_uid: int, key: bytes, iv: bytes, region="BD") -> bytes:
    reg = str(region or "BD").upper()
    fields = {1: 2, 2: {1: int(target_uid), 3: {1: "IDC1", 2: 500, 3: reg}}}
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def accept_team_invite(target_uid: int, group_id: str, key: bytes, iv: bytes, region="BD") -> bytes:
    reg = str(region or "BD").upper()
    fields = {1: 3, 2: {1: int(target_uid), 2: str(group_id), 3: {1: "IDC1", 2: 500, 3: reg}}}
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def ready_for_game(uid: int, key: bytes, iv: bytes, region="BD") -> bytes:
    reg = str(region or "BD").upper()
    fields = {1: 5, 2: {1: int(uid), 2: 1, 3: {1: "IDC1", 2: 500, 3: reg}}}
    return create_packet(create_proto(fields).hex(), _REI_br_prefix(reg), key, iv)


def team_fresh(account_id: int, key: bytes, iv: bytes) -> bytes:
    fields = {1: 17, 2: {1: int(account_id)}}
    return create_packet(create_proto(fields).hex(), "0515", key, iv)


def start_match_team(account_id: int, key: bytes, iv: bytes, region="BD") -> bytes:
    return REI_start_match(account_id, key, iv, region)


# ==================== BATTLE ROYALE START PACKET ====================
BR_HEX = (
    "080112ac0d0a0101100f3a0a0a04494443311a0242443a0a0a04494443321a0242443a0a0a04494443331a024244"
    "40064a0901090a0b1219202729580162bd0c0a800130384642413333423433323244433232303230333230303132"
    "32323130303031303038453030303330303841303032344235383634394234313330324437423434363736323531"
    "34303030313034303765306130643834383065373438633366366161303439643430303030303066663038306130"
    "353031636163666131366410c6011ab9037e585c541303054d51000b5c545102560057050309525a085207085303"
    "0057550101545600000b051204014f7d5c4045491a051d04191009034c01567c77025a6842627e7a63494477675b"
    "79770e7708647b007c7c081302447b5d635174567c4f7f677f76565074744c5a7b515c5a5b515063450812535f5d"
    "4c1e63791d754541044c646a6640014346504b594564134b7849470b6c7e7d5b466a1e46090d1104024908595078"
    "5761007e7e45067e410f5e0066567e427f520502734b000c130a494502601c5362621e6a0b71426f5a405343795a"
    "49197b1a5a4840790c13034c197349517642174051597f5c6f4342435e5a030008644a05435c790e1b084c606973"
    "791e40646217505d687b484c7f707a185269057943400005081302004d0700640a007370405d714943584261057a"
    "6655016c70797c6a7f7c0c16034f701a015563610475431b015e0558670553401a5a037413771b66000f16054956"
    "4a7f50477b697304606c0541696876046346561e464a047f74750c1300054d447705135059437e5579435e65674a"
    "434500074a7b0240597c4f700d12054e5a4746597b5e5f5b704250405c1e64745041537b61451a08616a44052204"
    "7b5f5d5d300c3a1a1101404b4202020201041511647b7163746e7c5b57725d5550534207312e3133322e39480650"
    "015ab1050362625351"
)


async def start_game_battle_royale(region: str, client_version: str, writer: asyncio.StreamWriter, key: bytes, iv: bytes):
    packet = bytes.fromhex(BR_HEX)
    try:
        proto = REIFF_pb2.StartMatch()
        proto.ParseFromString(packet)
        if hasattr(proto, "main") and hasattr(proto.main, "region_list") and len(proto.main.region_list) > 0:
            proto.main.region_list[0].region = region
            if len(proto.main.region_list) > 1:
                proto.main.region_list[1].region = region
        if hasattr(proto, "main") and hasattr(proto.main, "client_version"):
            proto.main.client_version.remote_version = client_version
        packet = proto.SerializeToString()
    except Exception:
        pass

    enc = (await aes_encrypt(packet, key, iv)).hex()
    plen = len(enc) // 2
    hl = hex(plen)[2:]
    hl = hl if len(hl) > 1 else "0" + hl
    reg = str(region or "BD").upper()
    pfx = "0319" if reg == "BD" else ("0314" if reg == "IND" else "0315")
    final = bytes.fromhex(pfx + "0" * (8 - len(hl)) + hl + enc)
    writer.write(final)
    await writer.drain()
    bot_state.log(f"[SEARCH] BR Search Sent ({plen}B | Region: {reg})", "info")


# ==================== CLAN / GUILD JOIN ====================
def _create_clan_payload(clan_id: str) -> Optional[bytes]:
    try:
        raw = encode_varint(0x08) + encode_varint(int(clan_id))
        return AES.new(AES_KEY, AES.MODE_CBC, AES_IV).encrypt(pad(raw, AES.block_size))
    except Exception:
        return None


async def join_clan(jwt_token: str, clan_id: str, region: str = "BD",
                    server_url: Optional[str] = None, release_version: Optional[str] = None) -> Tuple[bool, str]:
    try:
        if not clan_id or not str(clan_id).strip().isdigit() or not jwt_token:
            return False, "Invalid clan_id or token"
        payload = _create_clan_payload(clan_id)
        if not payload:
            return False, "Payload construction failed"
        rel_ver = release_version
        if not rel_ver:
            rel_ver, _, _ = await _get_version_config_cached(region)
        base_url = _normalize_server_url(server_url, region)
        hdrs = {
            "Expect": "100-continue",
            "Authorization": f"Bearer {jwt_token}",
            "X-Unity-Version": "2018.4.12f1",
            "X-GA": "v1 1",
            "ReleaseVersion": str(rel_ver or GenConfig.RELEASE_VER),
            "Content-Type": "application/octet-stream",
            "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 11; SM-A305F)",
            "Host": base_url.replace("https://", "").replace("http://", "").split("/")[0],
            "Connection": "Keep-Alive",
        }
        session = _get_shared_aiohttp_session()
        last_err = ""
        for ep in ("/RequestJoinClan", "/ApplyJoinClan"):
            url = f"{base_url}{ep}"
            try:
                async with session.post(url, headers=hdrs, data=payload) as resp:
                    raw_b = await resp.read()
                    if resp.status == 200:
                        low_txt = raw_b.decode("latin1", errors="ignore").lower()
                        if any(ek in low_txt for ek in ("err_", "full", "level", "cooldown", "reject", "limit")):
                            last_err = f"{ep}: {low_txt[:80]}"
                            continue
                        bot_state.log(f"[CLAN] Join Request Sent for Guild {clan_id} ({region} | {rel_ver})", "success")
                        return True, f"HTTP 200 ({ep})"
                    last_err = raw_b.decode("utf-8", errors="ignore")[:100]
            except Exception as e:
                last_err = str(e)[:100]
        return False, last_err
    except Exception as e:
        return False, str(e)


# ==================== UDP MATCH RUNNER (BATTLE ROYALE) ====================
async def uleb_encode(n: int) -> bytes:
    res = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            res.append(b | 0x80)
        else:
            res.append(b)
            break
    return bytes(res)


async def zigzag_encode_signed(n: int) -> bytes:
    val = (n << 1) ^ (n >> 31)
    return await uleb_encode(val & 0xFFFFFFFF)


async def has_ssan_zig(n: int) -> bytes:
    return await uleb_encode(n)


async def tea_enc(v0: int, v1: int, k0: int, k1: int, k2: int, k3: int) -> Tuple[int, int]:
    delta = 0x9E3779B9
    s = 0
    MASK = 0xFFFFFFFF
    for _ in range(32):
        s = (s + delta) & MASK
        v0 = (v0 + ((((v1 << 4) & MASK) + k0) ^ ((v1 + s) & MASK) ^ (((v1 >> 5) & MASK) + k1))) & MASK
        v1 = (v1 + ((((v0 << 4) & MASK) + k2) ^ ((v0 + s) & MASK) ^ (((v0 >> 5) & MASK) + k3))) & MASK
    return v0, v1


async def tea_cbc_encrypt(padded: bytes, key_bytes: bytes) -> bytes:
    k = struct.unpack(">4I", key_bytes[:16])
    blocks = [padded[i:i + 8] for i in range(0, len(padded), 8)]
    out = bytearray()
    iv0 = iv1 = 0
    for blk in blocks:
        v0, v1 = struct.unpack(">2I", blk)
        v0 ^= iv0
        v1 ^= iv1
        ev0, ev1 = await tea_enc(v0, v1, *k)
        out += struct.pack(">2I", ev0, ev1)
        iv0, iv1 = ev0, ev1
    return bytes(out)


async def crc7_buff(crc: int, buf: bytes) -> int:
    for b in buf:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0x8C
            else:
                crc >>= 1
    return crc & 0x7F


async def sv_frame(msg_key: int, layout: list, so: int, cmd: int, oid: Optional[int], flags: int,
                   content: bytes, key: bytes, encrypted: bool = True) -> bytes:
    hdr = bytearray([msg_key, 0, cmd & 0xFF, (cmd >> 8) & 0xFF])
    if oid is not None:
        hdr.append(oid & 0xFF)
    hdr.append(flags & 0xFF)
    tot = len(content)
    hdr.extend([tot & 0xFF, (tot >> 8) & 0xFF])
    raw = bytes(hdr) + content
    pad_len = (8 - (len(raw) % 8)) % 8
    padded = raw + bytes([pad_len] * pad_len) if pad_len else raw
    body = await tea_cbc_encrypt(padded, key) if encrypted else padded
    pkt = bytearray([0x5A, 0, len(body) & 0xFF, (len(body) >> 8) & 0xFF]) + body
    pkt[1] = await crc7_buff(0, pkt[2:])
    return bytes(pkt)


async def build_hello_packet(text: str, key: bytes, match_code: Any) -> str:
    content = text.encode("utf-8")
    pkt = await sv_frame(0x5B, [1, 2], 0, 1, 0, 0, content, key, encrypted=True)
    return pkt.hex()


async def build_match_startup_packets(token: str, udp_key: str, match_code: Any, account_id: Any,
                                      block_val: Any, server_ip="", region="BD",
                                      client_version: Optional[str] = None, access_token="") -> Tuple[str, str]:
    token = token.strip()
    cv = str(client_version or GenConfig.GAME_VERSION or "1.134.21")
    key_bytes = bytes.fromhex(udp_key)
    code_digits = [int(ch) for ch in str(match_code).strip() if ch.isdigit()] or [3, 0, 1, 4, 2]
    thunder_jwt = token[:660] if len(token) > 660 else token
    sharma_jwt = token[660:] if len(token) > 660 else ""
    eth = thunder_jwt.encode() if isinstance(thunder_jwt, str) else thunder_jwt
    esh = sharma_jwt.encode() if isinstance(sharma_jwt, str) else sharma_jwt
    garena420 = await has_ssan_zig(len(eth)) + eth

    reg = str(region or "BD").upper()
    csoversea_block = bytes.fromhex(
        "ca0163736f7665727365612e7374726f6e67686f6c642e66726565666972656d6f62696c652e636f6d"
        "3b302e302e302e303b33342e3132362e37362e34353b33342e38372e3137372e31343b33342e38372e"
        "3137302e3233303b33352e3138352e3138332e35370000000000000100000000000000000000000001"
        "0000ae0600000100000000030200e4fbd3e4b0bea5df110200"
    )
    mid = bytes.fromhex("0000000001000102030101") + await has_ssan_zig(len(reg)) + reg.encode()
    mid += bytes.fromhex("0001030001000004")
    mid += await has_ssan_zig(len(cv)) + cv.encode()
    mid += await has_ssan_zig(len("2019121229")) + b"2019121229"
    mid += csoversea_block
    clean_ip = server_ip.split(":")[0] if server_ip else "0.0.0.0"
    mid += await has_ssan_zig(len(clean_ip)) + clean_ip.encode()
    if access_token:
        ca = access_token.strip()
        mid += await has_ssan_zig(len(ca)) + ca.encode()
    mid += await has_ssan_zig(len(esh)) + esh

    acc_int = int(account_id) if str(account_id).isdigit() else 0
    blk_int = int(block_val) if str(block_val).isdigit() else 0
    tg = (
        await uleb_encode(acc_int) + await uleb_encode(blk_int) +
        await uleb_encode(1) + await uleb_encode(BR_MODE_ID) +
        await uleb_encode(blk_int) + await uleb_encode(BR_MAP_ID) + mid
    )

    process = await sv_frame(0x5E, code_digits, 2, 447, 0, 1, garena420, key_bytes)
    loading = await sv_frame(0x5A, code_digits, 2, 448, 1, 1, tg, key_bytes)
    return process.hex(), loading.hex()


async def play_game(server_ip_port: str, thunder: str, sharma: str, udp_key: str, match_code: Any,
                    account_id: Any, player_region: str, client_version: str,
                    key: bytes, iv: bytes, match_index: int, on_match_complete=None):
    t0 = time.time()
    sock = None
    uid_str = str(account_id)
    completed = False
    stop_event = asyncio.Event()
    ping_task = None
    afk_task = None

    try:
        if ":" not in server_ip_port:
            bot_state.log(f"[MATCH #{match_index}] Invalid server: {server_ip_port}", "error")
            return
        ip, port_s = server_ip_port.split(":", 1)
        port = int(port_s)
        rip = await resolve_host_cloudflare(ip)
        loop = asyncio.get_running_loop()

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.bind(("0.0.0.0", 0))
        except Exception:
            pass
        optimize_udp_socket(sock)
        sock.setblocking(False)

        udp_key_bytes = bytes.fromhex(udp_key)
        hello_hex = await build_hello_packet(f"{account_id}_2585", udp_key_bytes, match_code)
        await loop.sock_sendto(sock, bytes.fromhex(hello_hex), (rip, port))

        bot_state.log(f"[MATCH #{match_index}] UDP Handshake -> {server_ip_port} (DNS: {rip})", "info")

        await asyncio.sleep(0.3)
        await loop.sock_sendto(sock, bytes.fromhex(thunder), (rip, port))
        await asyncio.sleep(0.2)
        await loop.sock_sendto(sock, bytes.fromhex(sharma), (rip, port))
        bot_state.log(f"[MATCH #{match_index}] Startup Packets Delivered", "success")

        async def keepalive_loop():
            while not stop_event.is_set():
                try:
                    ping_pkt = await sv_frame(0x6D, [1, 2], 0, 1, 0, 0, b"\x01", udp_key_bytes)
                    await loop.sock_sendto(sock, ping_pkt, (rip, port))
                except Exception:
                    pass
                await asyncio.sleep(3.0)

        async def anti_afk_loop():
            while not stop_event.is_set():
                try:
                    await asyncio.sleep(random.uniform(2.0, 4.0))
                    fire_pkt = await sv_frame(0x68, [1, 2], 0, 104, 0, 0, b"\x01\x00", udp_key_bytes)
                    await loop.sock_sendto(sock, fire_pkt, (rip, port))
                except Exception:
                    pass

        ping_task = asyncio.create_task(keepalive_loop())
        afk_task = asyncio.create_task(anti_afk_loop())

        last_activity = time.time()
        while time.time() - t0 < MAX_MATCH_DURATION:
            if bot_state.is_paused(uid_str):
                break
            try:
                resp, _ = await asyncio.wait_for(loop.sock_recvfrom(sock, 65535), timeout=2.0)
                if resp:
                    last_activity = time.time()
                    if len(resp) > 8:
                        cmd = resp[2] | (resp[3] << 8) if len(resp) >= 4 else 0
                        if cmd in [103, 107]:
                            bot_state.log(f"[MATCH #{match_index}] Server Match Finished! (CMD: {cmd})", "success")
                            completed = True
                            await add_glory(1)
                            break
            except asyncio.TimeoutError:
                if time.time() - last_activity > MATCH_IDLE_TIMEOUT:
                    bot_state.log(f"[MATCH #{match_index}] Natural Match Complete (Idle Timeout)", "success")
                    completed = True
                    await add_glory(1)
                    break
            except Exception:
                await asyncio.sleep(0.5)

    except Exception as e:
        bot_state.log(f"[MATCH #{match_index}] Match error: {e}", "error")
    finally:
        stop_event.set()
        for t in (ping_task, afk_task):
            if t and not t.done():
                t.cancel()
        if sock:
            try:
                sock.close()
            except Exception:
                pass
        await _dec_match(uid_str)
        if completed:
            bot_state.increment_match(uid_str)
            if on_match_complete:
                try:
                    asyncio.create_task(on_match_complete())
                except Exception:
                    pass
        rem = await _get_match_count(uid_str)
        bot_state.update_status(uid_str, "IN_MATCH" if rem > 0 else "ONLINE", rem)


# ==================== AUTHENTICATION & LOGIN WORKFLOW ====================
_VER_CACHE: Dict[str, Tuple[str, str, str, float]] = {}


async def _get_version_config_cached(region: str = "BD") -> Tuple[str, str, str]:
    reg = str(region or "BD").upper()
    cached = _VER_CACHE.get(reg)
    if cached and (time.time() - cached[3]) < 1800.0:
        return cached[0], cached[1], cached[2]
    try:
        loop = asyncio.get_running_loop()
        rel, rv, su, _, _ = await loop.run_in_executor(None, fetch_version_config, reg)
        _VER_CACHE[reg] = (rel, rv, su, time.time())
        return rel, rv, su
    except Exception:
        pass
    return (GenConfig.RELEASE_VER, GenConfig.GAME_VERSION, "https://loginbp.ppmainecoonghj.com/")


def _extract_raw_key_iv(resp_bytes: bytes, offset: int = 0) -> Tuple[bytes, bytes]:
    try:
        buf = resp_bytes[offset:]
        pos = 0
        raw_fields = {}
        while pos < len(buf):
            tag, pos = decode_varint(buf, pos)
            if tag is None:
                break
            fn, wt = tag >> 3, tag & 7
            if wt == 0:
                _, pos = decode_varint(buf, pos)
            elif wt == 2:
                ln, pos = decode_varint(buf, pos)
                if ln is None or pos + ln > len(buf):
                    break
                raw_fields[fn] = buf[pos:pos + ln]
                pos += ln
            elif wt == 1:
                pos += 8
            elif wt == 5:
                pos += 4
            else:
                break
        for kf, vf in ((22, 23), (24, 25), (6, 7)):
            k = raw_fields.get(kf)
            v = raw_fields.get(vf)
            if isinstance(k, (bytes, bytearray)) and len(k) == 16 and isinstance(v, (bytes, bytearray)) and len(v) == 16:
                return bytes(k), bytes(v)
    except Exception:
        pass
    return AES_KEY, AES_IV


async def get_payload(access_token: str, open_id: str, platform: Any, version: str,
                      lang_code="en", region="BD", uid_hint: Optional[str] = None) -> Tuple[bytes, bytes]:
    dev = _get_device_for_uid(str(uid_hint or open_id))
    return build_login_and_data_payloads(
        access_token, open_id, platform, version, lang_code=lang_code, region=region,
        client_ip=dev.get("client_ip"), device_id=dev.get("unique_device_id")
    )


async def gl_major_login(payload: bytes, login_url: str, release_version: str) -> Optional[Any]:
    url = f"{login_url.rstrip('/')}/MajorLogin"
    host = login_url.replace("https://", "").replace("http://", "").split("/")[0] or "loginbp.ppmainecoonghj.com"
    hdrs = {
        "Host": host,
        "Accept": "*/*",
        "Accept-Encoding": "deflate, gzip",
        "Authorization": "Bearer ",
        "Content-Type": "application/x-www-form-urlencoded",
        "ReleaseVersion": release_version,
        "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "X-GA": "v1 1",
        "X-GA-SV": str(int(time.time())),
        "X-Unity-Version": "2018.4.12f1",
    }
    _BAN_STATUS = {2, 3, 8, 9, 10, 14, 15}
    _BAN_WORDS = ("protection bypass", "ban", "suspend", "frozen", "freeze", "terminated", "block", "disabled", "restricted")
    try:
        session = _get_shared_aiohttp_session()
        async with session.post(url, headers=hdrs, data=payload) as r:
            if r.status != 200:
                return None
            resp_bytes = await r.read()
            low_raw = resp_bytes.decode("latin1", errors="ignore").lower()
            if any(w in low_raw for w in ("protection bypass", "suspended", "account banned")):
                return "BANNED"
            best = None
            best_score = -1
            best_off = 0
            for off in [0, 64, 48, 32, 80, 16, 128, 8, 96, 60, 56, 40, 24, 20]:
                if off >= len(resp_bytes):
                    continue
                cb = resp_bytes[off:]
                cand = decode_protobuf_dict(cb)
                if not cand:
                    continue
                keys = set(cand.keys())
                has_jwt = ("8" in keys) or (8 in keys)
                has_url = ("10" in keys) or (10 in keys)
                if not has_jwt:
                    st = cand.get("2", {}).get("data") if isinstance(cand.get("2"), dict) else cand.get("2")
                    msg = cand.get("5", {}).get("data") if isinstance(cand.get("5"), dict) else cand.get("5")
                    if st in _BAN_STATUS or (msg and any(w in str(msg).lower() for w in _BAN_WORDS)):
                        return "BANNED"
                score = len(cand) + (100 if has_jwt else 0) + (50 if has_url else 0)
                if score > best_score:
                    best = cand
                    best_score = score
                    best_off = off
                if has_jwt and has_url:
                    break
            if best:
                ak, iv = _extract_raw_key_iv(resp_bytes, best_off)
                best["__AES_AK__"] = ak
                best["__IV_I__"] = iv
            return best
    except Exception:
        return None


async def gl_get_login_data(payload: bytes, jwt_token: str, server_url: str, release_version: str) -> Optional[dict]:
    _base = (server_url or "https://clientbp.ppmainecoonghj.com").rstrip("/")
    url = f"{_base}/GetLoginData"
    _host = _base.replace("https://", "").replace("http://", "").split("/")[0] or "clientbp.ppmainecoonghj.com"
    hdrs = {
        "Host": _host,
        "Accept": "*/*",
        "Accept-Encoding": "deflate, gzip",
        "Authorization": f"Bearer {jwt_token}",
        "Content-Type": "application/x-www-form-urlencoded",
        "ReleaseVersion": release_version,
        "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "X-GA": "v1 1",
        "X-GA-SV": str(int(time.time())),
        "X-Unity-Version": "2018.4.12f1",
    }
    try:
        session = _get_shared_aiohttp_session()
        async with session.post(url, headers=hdrs, data=payload) as r:
            if r.status != 200:
                return None
            content = await r.read()
            for off in [0, 64, 48, 32, 80, 16, 128, 8]:
                if off >= len(content):
                    continue
                cand = decode_protobuf_dict(content[off:])
                if cand and len(cand) >= 3:
                    return cand
        return None
    except Exception:
        return None


async def process_account_uid_pass(uid: str, password: str, region_override: Optional[str] = None) -> Optional[Any]:
    cached = cache_get(str(uid))
    if cached and cached.get("functional_addrs"):
        return cached

    region = (region_override or "BD").upper()
    release_v, app_version, login_url = await _get_version_config_cached(region)

    if os.path.exists(ACCOUNTS_FILE):
        try:
            with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
                acc_list = json.load(f)
                if isinstance(acc_list, list):
                    for acc in acc_list:
                        if str(acc.get("uid")) == str(uid) and acc.get("jwt_token") and acc.get("functional_addrs"):
                            ak = acc.get("aes_ak")
                            if isinstance(ak, str) and ak:
                                try:
                                    ak = bytes.fromhex(ak)
                                except Exception:
                                    ak = AES_KEY
                            elif not isinstance(ak, (bytes, bytearray)):
                                ak = AES_KEY
                            iv = acc.get("iv_i")
                            if isinstance(iv, str) and iv:
                                try:
                                    iv = bytes.fromhex(iv)
                                except Exception:
                                    iv = AES_IV
                            elif not isinstance(iv, (bytes, bytearray)):
                                iv = AES_IV
                            account_data = {
                                "uid": str(uid),
                                "password": password or str(acc.get("password")),
                                "account_id": str(acc.get("account_id") or uid),
                                "nickname": acc.get("name") or f"Ꭰᥲʀκ〆{str(uid)[-4:]}",
                                "region": (region_override or acc.get("region") or region).upper(),
                                "level": int(acc.get("level", 2) or 2),
                                "exp": int(acc.get("exp", 48) or 48),
                                "likes": int(acc.get("likes", 0) or 0),
                                "token": acc["jwt_token"],
                                "server_url": _normalize_server_url(acc.get("server_url"), region),
                                "functional_addrs": acc.get("functional_addrs"),
                                "informational_addrs": acc.get("informational_addrs") or "202.81.106.13:39801",
                                "access_token": acc.get("access_token", ""),
                                "release_version": acc.get("release_version") or release_v,
                                "client_version": acc.get("client_version") or app_version,
                                "aes_ak": ak,
                                "iv_i": iv,
                                "server_time": int(acc.get("server_time") or time.time()),
                            }
                            cache_set(str(uid), account_data)
                            return account_data
        except Exception:
            pass

    _BAN_CODES = {1013, 1014, 1015, 10013, 10014, 10015, 4026531857}
    _BAN_WORDS = ("ban", "suspend", "frozen", "freeze", "terminated", "blocked", "disabled", "restricted")

    try:
        access_token = open_id = None
        platform = 4
        cli = _get_app_http_client()
        hdrs_grant = {
            "Host": "100067.connect.garena.com",
            "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 12; SM-G998B Build/SP1A.210812.016)",
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "close",
        }
        grant_data = {
            "uid": str(uid),
            "password": password,
            "response_type": "token",
            "client_type": "2",
            "client_secret": HEX_KEY,
            "client_id": "100067",
        }
        for attempt in range(4):
            resp = await cli.post("https://100067.connect.garena.com/oauth/guest/token/grant", headers=hdrs_grant, data=grant_data)
            if resp.status_code == 403:
                return "BANNED"
            if resp.status_code == 200:
                rj = resp.json()
                open_id = rj.get("open_id")
                access_token = rj.get("access_token")
                platform = rj.get("platform", 4)
                if open_id and access_token:
                    break
                ec = rj.get("error_code") or rj.get("code") or rj.get("errno")
                em = str(rj.get("error_message") or rj.get("msg") or "").lower()
                if (ec in _BAN_CODES) or any(w in em for w in _BAN_WORDS):
                    return "BANNED"
            if resp.status_code == 429:
                await asyncio.sleep(1.5 * (attempt + 1))
                continue
            await asyncio.sleep(0.4)

        if not (open_id and access_token):
            return None

        dev = _get_device_for_uid(str(uid))
        major_payload, login_payload = build_login_and_data_payloads(
            access_token, open_id, platform, app_version, region=region,
            client_ip=dev.get("client_ip"), device_id=dev.get("unique_device_id")
        )
        res_json = await gl_major_login(major_payload, login_url, release_v)
        if res_json == "BANNED":
            return "BANNED"
        if not res_json:
            return None

        def _gd(rj, k):
            v = rj.get(str(k))
            if isinstance(v, dict) and "data" in v:
                return v["data"]
            if k in rj and not isinstance(rj[k], dict):
                return rj[k]
            return None

        jwt_token = _gd(res_json, 8)
        region_res = _gd(res_json, 2) or region
        server_url_raw = _normalize_server_url(_gd(res_json, 10), region_res)
        account_id = _gd(res_json, 1)
        server_time = _gd(res_json, 21)
        aes_ak = res_json.get("__AES_AK__") or AES_KEY
        iv_i = res_json.get("__IV_I__") or AES_IV

        if not jwt_token:
            return None

        ld_res = await gl_get_login_data(login_payload, jwt_token, server_url_raw, release_v)

        def _gf(k, d=None):
            if not ld_res:
                return d
            v = ld_res.get(str(k))
            if isinstance(v, dict) and "data" in v:
                return v["data"]
            return v if v is not None else d

        nickname = _gf(4) or f"Ꭰᥲʀκ〆{str(uid)[-4:]}"
        level = int(_gf(6, 1) or 1)
        exp = int(_gf(7, 0) or 0)
        likes = int(_gf(8, 0) or 0)
        func_addrs = _gf(14) or ("202.81.106.94:39699" if region_res != "IND" else "")
        info_addrs = _gf(32) or "202.81.106.13:39801"

        account_data = {
            "uid": str(uid),
            "password": password,
            "account_id": str(account_id or uid),
            "nickname": nickname,
            "region": str(region_res or region).upper(),
            "level": level,
            "exp": exp,
            "likes": likes,
            "token": jwt_token,
            "server_url": server_url_raw,
            "functional_addrs": func_addrs,
            "informational_addrs": info_addrs,
            "access_token": access_token,
            "release_version": release_v,
            "client_version": app_version,
            "aes_ak": aes_ak,
            "iv_i": iv_i,
            "server_time": int(server_time) if (server_time and str(server_time).isdigit()) else int(time.time()),
        }

        if func_addrs:
            cache_set(str(uid), account_data)
        return account_data

    except Exception as e:
        bot_state.log(f"Login error for {uid}: {e}", "error")
        return None


async def refresh_account_profile(account_data_or_uid: Any):
    try:
        uid = account_data_or_uid.get("uid") if isinstance(account_data_or_uid, dict) else str(account_data_or_uid)
        bot_state.log(f"Refreshing account profile: {uid}", "info")
    except Exception:
        pass


# ==================== ACCOUNT WORKER & SQUAD COORDINATION ====================
async def run_account_worker(account_data: dict, auth_uid: str, region_override: Optional[str] = None,
                             clan_override: Optional[str] = None, group_id: str = "default"):
    uid_str = str(account_data["uid"])
    account_id = str(account_data.get("account_id") or uid_str)
    region = (region_override or account_data.get("region") or "BD").upper()
    client_ver = str(account_data.get("client_version") or GenConfig.GAME_VERSION or "1.134.21")

    bot_state.register_account(
        uid=uid_str,
        nickname=account_data.get("nickname", f"Ꭰᥲʀκ〆{uid_str[-4:]}"),
        region=region,
        level=account_data.get("level", 1),
        exp=account_data.get("exp", 0),
        likes=account_data.get("likes", 0),
        token=account_data.get("token"),
        auth_uid=auth_uid,
    )

    clan_id = clan_override or os.environ.get("AUTO_JOIN_CLAN_ID", "")
    if clan_id and account_data.get("token"):
        asyncio.create_task(join_clan(
            account_data["token"], clan_id, region=region,
            server_url=account_data.get("server_url"),
            release_version=account_data.get("release_version"),
        ))

    if group_id not in _team_states:
        _team_states[group_id] = {
            "lock": asyncio.Lock(),
            "members_lock": asyncio.Lock(),
            "peers": {},
            "members": set(),
            "leader_uid": None,
            "group_id": group_id,
            "team_code": None,
            "status": "LOBBY",
        }

    team_state = _team_states[group_id]
    key = account_data.get("aes_ak", AES_KEY)
    iv = account_data.get("iv_i", AES_IV)

    play_matches = []

    async def _team_coordinator(writer: asyncio.StreamWriter):
        try:
            deadline = time.time() + TEAM_PEER_WAIT_TIMEOUT
            while time.time() < deadline:
                async with team_state["lock"]:
                    n = len(team_state["peers"])
                if n >= TEAM_BOTS or bot_state.is_paused(uid_str):
                    break
                await asyncio.sleep(0.05)

            async with team_state["lock"]:
                is_leader = (team_state["leader_uid"] == uid_str)
                peers_copy = dict(team_state["peers"])

            if not is_leader:
                return

            bot_state.log(f"[TEAM {group_id}] {uid_str} is Squad Leader! Creating BR squad...", "success")
            await asyncio.sleep(TEAM_READY_DELAY)

            pkt = REI_create_team(key, iv, game_version=client_ver, region=region)
            if not writer.is_closing():
                writer.write(pkt)
                await writer.drain()

            await asyncio.sleep(TEAM_CREATE_WAIT)

            invite_targets = [int(p["account_id"]) for u, p in peers_copy.items() if u != uid_str and str(p.get("account_id")).isdigit()]
            for tuid in invite_targets:
                try:
                    inv = invite_player_in_team(tuid, key, iv, region=region)
                    if not writer.is_closing():
                        writer.write(inv)
                        await writer.drain()
                    bot_state.log(f"[TEAM {group_id}] Invited bot UID {tuid}", "info")
                except Exception:
                    pass
                await asyncio.sleep(0.02)

            last_start_at = 0.0
            while not bot_state.is_paused(uid_str):
                if (time.time() - last_start_at) >= 12.0:
                    try:
                        rdy = ready_for_game(int(account_id), key, iv, region=region)
                        if not writer.is_closing():
                            writer.write(rdy)
                            await writer.drain()
                        await asyncio.sleep(0.15)
                        sm = REI_start_match(int(account_id), key, iv, region=region)
                        if not writer.is_closing():
                            writer.write(sm)
                            await writer.drain()
                            last_start_at = time.time()
                            bot_state.log(f"[TEAM {group_id}] BR Match Search Started by Leader {uid_str}", "info")
                    except Exception:
                        pass
                await asyncio.sleep(0.5)

        except asyncio.CancelledError:
            pass
        except Exception as e:
            bot_state.log(f"Coordinator error: {e}", "error")

    ka_task = None
    coord_task = None
    writer = None
    try:
        addrs = str(account_data.get("functional_addrs") or "202.81.106.94:39699").strip()
        if ":" in addrs:
            server_host, sport_s = addrs.split(":", 1)
            server_port = int(sport_s)
        else:
            server_host = addrs
            server_port = 39699

        rip = await resolve_host_cloudflare(server_host)
        reader, writer = await asyncio.wait_for(asyncio.open_connection(rip, server_port, family=socket.AF_INET), timeout=8.0)
        bot_state.register_writer(uid_str, writer)
        optimize_tcp_socket(writer.get_extra_info("socket"))

        tcp_online = await build_tcp_startup_packet(
            account_id=account_id,
            token=account_data.get("token") or "",
            server_time=account_data.get("server_time") or int(time.time()),
            key=key,
            iv=iv,
            region=region,
            typ="OnLine"
        )
        writer.write(bytes.fromhex(tcp_online))
        await writer.drain()

        ka = await send_keep_alive(region)
        if ka:
            writer.write(ka)
            await writer.drain()

        bot_state.log(f"[GATEWAY] Connected: {uid_str} (IP: {rip}:{server_port})", "success")
        bot_state.update_status(uid_str, "ONLINE")

        async def _keepalive_loop():
            while not bot_state.is_paused(uid_str):
                await asyncio.sleep(3.0)
                try:
                    if writer and not writer.is_closing():
                        ka_pkt = await send_keep_alive(region)
                        if ka_pkt:
                            writer.write(ka_pkt)
                            await writer.drain()
                except Exception:
                    break

        ka_task = asyncio.create_task(_keepalive_loop())

        async with team_state["lock"]:
            team_state["peers"][uid_str] = {"writer": writer, "account_id": account_id}
            if team_state["leader_uid"] is None or uid_str < str(team_state["leader_uid"]):
                team_state["leader_uid"] = uid_str

        coord_task = asyncio.create_task(_team_coordinator(writer))

        recv_buf = bytearray()

        async def _read_next_frame():
            while True:
                if len(recv_buf) >= 5:
                    if recv_buf[1] == 0:
                        flen = int.from_bytes(recv_buf[2:5], "big")
                        total_len = 5 + flen
                        if 0 < flen <= 65536:
                            while len(recv_buf) < total_len:
                                more = await asyncio.wait_for(reader.read(8192), timeout=2.0)
                                if not more:
                                    return b""
                                recv_buf.extend(more)
                            frame = bytes(recv_buf[:total_len])
                            del recv_buf[:total_len]
                            return frame
                    frame = bytes(recv_buf)
                    recv_buf.clear()
                    return frame
                if recv_buf:
                    try:
                        more = await asyncio.wait_for(reader.read(8192), timeout=0.15)
                        if not more:
                            return b""
                        recv_buf.extend(more)
                        continue
                    except asyncio.TimeoutError:
                        frame = bytes(recv_buf)
                        recv_buf.clear()
                        return frame
                chunk = await asyncio.wait_for(reader.read(8192), timeout=1.0)
                if not chunk:
                    return b""
                recv_buf.extend(chunk)

        while not bot_state.is_paused(uid_str):
            try:
                data = await _read_next_frame()
            except asyncio.TimeoutError:
                continue
            if not data:
                break

            hex_data = data.hex()

            if hex_data.startswith("05") and len(data) > 10:
                try:
                    if team_state["leader_uid"] != uid_str:
                        acc = accept_team_invite(int(team_state["leader_uid"] or 0), group_id, key, iv, region=region)
                        if not writer.is_closing():
                            writer.write(acc)
                            await writer.drain()
                        rdy = ready_for_game(int(account_id), key, iv, region=region)
                        if not writer.is_closing():
                            writer.write(rdy)
                            await writer.drain()
                        bot_state.log(f"[TEAM {group_id}] {uid_str} Accepted Squad Invite", "success")
                except Exception:
                    pass
                continue

            if hex_data.startswith("0300") and len(data) >= 150:
                bot_state.log(f"[MATCH FOUND] Gateway dispatched match to {uid_str}!", "success")
                try:
                    body = data[5:]
                    dec = decode_protobuf_dict(body)
                    r5 = dec.get("5", {}).get("data", {}) if isinstance(dec.get("5"), dict) else {}
                    server_ip_port = r5.get("2", {}).get("data")
                    udp_key = r5.get("3", {}).get("data")
                    token = r5.get("4", {}).get("data")
                    match_code = dec.get("42", {}).get("data") or r5.get("42", {}).get("data") or "30142"
                    block_val = r5.get("1", {}).get("data") or 0

                    if server_ip_port and udp_key and token:
                        thunder, sharma = await build_match_startup_packets(
                            token=token,
                            udp_key=udp_key,
                            match_code=match_code,
                            account_id=account_id,
                            block_val=block_val,
                            server_ip=server_ip_port,
                            region=region,
                            client_version=client_ver,
                        )

                        match_index = await _inc_match(uid_str)
                        bot_state.increment_match_started()
                        bot_state.update_status(uid_str, "IN_MATCH", await _get_match_count(uid_str))

                        new_match = asyncio.create_task(play_game(
                            server_ip_port=server_ip_port,
                            thunder=thunder,
                            sharma=sharma,
                            udp_key=udp_key,
                            match_code=match_code,
                            account_id=account_id,
                            player_region=region,
                            client_version=client_ver,
                            key=key,
                            iv=iv,
                            match_index=match_index,
                            on_match_complete=lambda: refresh_account_profile(account_data),
                        ))
                        play_matches.append(new_match)
                except Exception as me:
                    bot_state.log(f"Match parsing error: {me}", "error")

    except Exception as e:
        bot_state.log(f"Worker session error for {uid_str}: {e}", "error")
    finally:
        if coord_task and not coord_task.done():
            coord_task.cancel()
        if ka_task and not ka_task.done():
            ka_task.cancel()
        if writer:
            bot_state.unregister_writer(uid_str, writer)
            if not writer.is_closing():
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
        bot_state.update_status(uid_str, "OFFLINE")
        async with team_state["lock"]:
            team_state["peers"].pop(uid_str, None)


async def account_loop_guest(uid: str, password: str, region_override: Optional[str] = None,
                             clan_override: Optional[str] = None, group_id: str = "default"):
    uid_str = str(uid)
    bot_state.account_workers[uid_str] = asyncio.current_task()
    while True:
        try:
            bot_state.update_status(uid_str, "CONNECTING")
            ad = await process_account_uid_pass(uid_str, password, region_override)
            if ad == "BANNED":
                bot_state.update_status(uid_str, "ERROR")
                bot_state.log(f"[BANNED] Account {uid_str} banned — stopping worker", "error")
                break
            if not ad:
                bot_state.log(f"Login failed for {uid_str}. Retrying in 2s...", "warning")
                await asyncio.sleep(2)
                continue

            bot_state.log(f"[AUTHENTICATED] {uid_str} ({ad.get('nickname')}) | Group: {group_id}", "success")
            await run_account_worker(ad, uid_str, region_override, clan_override, group_id=group_id)
            await asyncio.sleep(0.15)

        except asyncio.CancelledError:
            bot_state.update_status(uid_str, "OFFLINE")
            break
        except Exception as e:
            bot_state.log(f"Loop error for {uid_str}: {e}", "error")
            await asyncio.sleep(1.5)


# ==================== POST-LAUNCH GUILD VERIFICATION ====================
async def _verify_bots_in_guild(clan_id: str, region: str, account_ids: List[str], group_id: str):
    """Verify via GetClanMembers whether generated bots actually entered the guild."""
    try:
        if not clan_id or not str(clan_id).isdigit() or not account_ids:
            return
        await asyncio.sleep(3.5)
        info = await fetch_clan_info_live(str(clan_id), region=region, force=True)
        mg = (info or {}).get("member_glory") or {}
        if not mg:
            bot_state.log(f"[CLAN CHECK] Guild {clan_id} (#{group_id}): could not fetch member list yet", "warning")
            return
        matched = [aid for aid in account_ids if str(aid) in mg]
        if len(matched) == len(account_ids):
            bot_state.log(f"[CLAN CHECK] {len(matched)}/{len(account_ids)} bots confirmed INSIDE Guild {clan_id} (#{group_id})!", "success")
        elif len(matched) > 0:
            bot_state.log(f"[CLAN WARN] Only {len(matched)}/{len(account_ids)} bots inside Guild {clan_id}. Check Guild slots/Auto-Accept.", "warning")
        else:
            bot_state.log(
                f"[CLAN WARN] 0/{len(account_ids)} bots inside Guild {clan_id}! Guild may require manual Approval, Level > 2, or is full — bots won't earn Guild Glory until accepted!",
                "error",
            )
    except Exception:
        pass


# ==================== FOUR-ACCOUNT SQUAD CREATION ====================
def _sync_global_creating_flag():
    bot_state.creating = any(bool(m.get("active")) for m in bot_state.launches.values())


def _prune_old_launches():
    now = time.time()
    for lid in list(bot_state.launches.keys()):
        m = bot_state.launches[lid]
        if not m.get("active") and (now - float(m.get("started_at") or now)) > 1800:
            bot_state.launches.pop(lid, None)


async def create_four_accounts(
    region: str,
    clan_id: str,
    count: int = 4,
    password_prefix: str = "DARK LEADER",
    owner_username: Optional[str] = None,
    launch_id: Optional[str] = None,
    paid_user: Optional[str] = None,
    reserved_credits: int = 0,
):
    owner_clean = str(owner_username or "").strip().lower()
    lid = str(launch_id or secrets.token_hex(6))
    launch_meta = bot_state.launches.setdefault(lid, {})
    launch_meta.update({
        "launch_id": lid,
        "active": True,
        "step": 1,
        "done": 0,
        "total": count,
        "region": region,
        "clan_id": str(clan_id),
        "owner_username": owner_clean,
        "started_at": time.time(),
        "stage_text": f"Connecting to {region} guest service...",
        "error": "",
        "refunded": 0,
        "progress": [],
    })
    bot_state.create_meta = launch_meta
    _sync_global_creating_flag()

    committed = False

    def _prog(s: str):
        msg_s = str(s)
        p_list = launch_meta.setdefault("progress", [])
        p_list.append(msg_s)
        if len(p_list) > 100:
            del p_list[:-100]
        bot_state.create_progress.append(msg_s)
        if len(bot_state.create_progress) > 200:
            bot_state.create_progress = bot_state.create_progress[-200:]
        launch_meta["stage_text"] = msg_s
        low = msg_s.lower()
        if any(k in low for k in ("generated", "active guest", "creating", "saving", "token", "generating")):
            launch_meta["step"] = max(2, int(launch_meta.get("step") or 2))
        if "[CREATED_OK]" in msg_s:
            m = re.search(r"(\d+)\s*/\s*(\d+)", msg_s)
            if m:
                try:
                    launch_meta["done"] = min(count, int(m.group(1)))
                    launch_meta["step"] = 2
                except Exception:
                    pass
        bot_state.log(msg_s, "info")

    try:
        _prog(f"[DARK LEADER GENERATOR] Initializing Active Guest Generation ({count} bots, Region: {region})...")
        launch_meta["step"] = 2
        launch_meta["stage_text"] = f"Generating accounts · 0 of {count}"
        loop = asyncio.get_running_loop()

        try:
            accounts = await asyncio.wait_for(
                loop.run_in_executor(
                    None,
                    lambda: AccountGenerator.generate_batch(
                        count=count,
                        region=region,
                        prefix="Ꭰᥲʀκ〆",
                        active_mode=True,
                        callback=_prog,
                        clan_id=str(clan_id),
                        owner_username=owner_clean
                    )
                ),
                timeout=GENERATE_BATCH_TIMEOUT,
            )
        except asyncio.TimeoutError:
            accounts = []
            launch_meta["error"] = "Guest generation timed out. No credits were deducted."
            _prog(f"[ERR] {launch_meta['error']}")
            return []

        if not accounts:
            err_msg = AccountGenerator.last_error or "Account generation failed"
            launch_meta["error"] = f"Failed to generate accounts ({err_msg}). No credits were deducted."
            _prog(f"[ERR] {launch_meta['error']}")
            return []

        launch_meta["done"] = len(accounts)
        launch_meta["step"] = 3
        launch_meta["stage_text"] = f"Joining guild {clan_id} & preparing squad..."

        live_rel, live_cv, _ = await _get_version_config_cached(region)

        # Retry join_clan for any account where initial join didn't report success
        join_tasks = []
        join_targets = []
        for a in accounts:
            tok_val = a.get("jwt_token") or a.get("token")
            if tok_val and str(clan_id).strip().isdigit() and not a.get("clan_joined"):
                srv_u = _normalize_server_url(a.get("server_url"), region)
                rel_u = a.get("release_version") or live_rel
                join_targets.append(a)
                join_tasks.append(join_clan(tok_val, str(clan_id), region=region, server_url=srv_u, release_version=rel_u))
        if join_tasks:
            try:
                res_list = await asyncio.wait_for(asyncio.gather(*join_tasks, return_exceptions=True), timeout=8.0)
                for a_obj, jr in zip(join_targets, res_list):
                    if isinstance(jr, tuple) and jr[0]:
                        a_obj["clan_joined"] = True
                        a_obj["clan_join_msg"] = jr[1]
                    elif isinstance(jr, tuple):
                        a_obj["clan_join_msg"] = jr[1]
            except Exception:
                pass

        team_accounts = [
            {
                "uid": str(a["uid"]),
                "password": str(a["password"]),
                "account_id": str(a.get("account_id", "")),
                "nickname": str(a.get("name", "")),
                "jwt_token": str(a.get("jwt_token") or a.get("token") or ""),
                "server_url": _normalize_server_url(a.get("server_url"), region),
                "functional_addrs": str(a.get("functional_addrs") or ""),
                "informational_addrs": str(a.get("informational_addrs") or ""),
                "server_time": int(a.get("server_time") or time.time()),
                "release_version": str(a.get("release_version") or live_rel),
                "client_version": str(a.get("client_version") or live_cv),
                "clan_joined": bool(a.get("clan_joined")),
                "clan_join_msg": str(a.get("clan_join_msg") or ""),
                "aes_ak": a.get("aes_ak", ""),
                "iv_i": a.get("iv_i", "")
            }
            for a in accounts
        ]
        gid = save_team_file(clan_id, region, team_accounts, owner_username=owner_clean)
        _prog(f"[TEAM SAVED] Created Group {gid} ({len(accounts)} bots)")

        for a in accounts:
            uid_s = str(a["uid"])
            tok_val = a.get("jwt_token") or a.get("token")
            if not tok_val:
                continue
            ak_val = a.get("aes_ak")
            if isinstance(ak_val, str) and ak_val:
                try:
                    ak_val = bytes.fromhex(ak_val)
                except Exception:
                    ak_val = AES_KEY
            elif not isinstance(ak_val, (bytes, bytearray)):
                ak_val = AES_KEY

            iv_val = a.get("iv_i")
            if isinstance(iv_val, str) and iv_val:
                try:
                    iv_val = bytes.fromhex(iv_val)
                except Exception:
                    iv_val = AES_IV
            elif not isinstance(iv_val, (bytes, bytearray)):
                iv_val = AES_IV

            st_val = int(a.get("server_time") or time.time())
            f_addr = a.get("functional_addrs") or ("202.81.106.94:39699" if str(region).upper() != "IND" else "")
            i_addr = a.get("informational_addrs") or "202.81.106.13:39801"

            entry = {
                "uid": uid_s,
                "password": str(a["password"]),
                "account_id": str(a.get("account_id") or uid_s),
                "nickname": str(a.get("name") or a.get("nickname") or f"Ꭰᥲʀκ〆{uid_s[-4:]}"),
                "region": region,
                "level": int(a.get("level", 2) or 2),
                "exp": int(a.get("exp", 48) or 48),
                "likes": 0,
                "token": tok_val,
                "server_url": _normalize_server_url(a.get("server_url"), region),
                "functional_addrs": f_addr,
                "informational_addrs": i_addr,
                "access_token": a.get("access_token"),
                "auth_type": "guest",
                "auth_uid": uid_s,
                "auth_password": str(a["password"]),
                "release_version": str(a.get("release_version") or live_rel),
                "client_version": str(a.get("client_version") or live_cv),
                "aes_ak": ak_val,
                "iv_i": iv_val,
                "server_time": st_val,
            }
            _existing_c = br_engine.cache_get(uid_s) or cache_get(uid_s)
            if not entry.get("access_token") and isinstance(_existing_c, dict) and _existing_c.get("access_token"):
                entry["access_token"] = _existing_c["access_token"]
            if entry.get("access_token") and f_addr:
                cache_set(uid_s, entry)
                br_engine.cache_set(uid_s, entry)

        _prog(f"[LAUNCH] Launching {len(accounts)} DARK LEADER BR Glory bot workers into lobby...")
        launched_count = 0
        launched_acc_ids = []
        for i, a in enumerate(accounts):
            uid_s = str(a["uid"])
            acc_id_s = str(a.get("account_id") or uid_s)
            launched_acc_ids.append(acc_id_s)
            bot_state.register_account(
                uid=acc_id_s,
                nickname=str(a.get("name") or a.get("nickname") or f"Ꭰᥲʀκ〆{uid_s[-4:]}"),
                region=region,
                level=int(a.get("level", 2) or 2),
                exp=int(a.get("exp", 48) or 48),
                likes=0,
                token=a.get("jwt_token") or a.get("token"),
                auth_uid=uid_s,
                group_id=gid,
                clan_id=str(clan_id),
                owner_username=owner_clean,
            )
            bot_state.update_status(acc_id_s, "CONNECTING", 0)
            task = asyncio.create_task(br_engine.account_loop_guest(
                uid_s, a["password"],
                region_override=region, clan_override=clan_id,
                group_id=gid
            ))
            bot_state.account_workers[uid_s] = task
            launched_count += 1
            _prog(f"   [OK] Bot worker {i+1}/{len(accounts)} active (UID: {a['uid']})")

        # Verify bots actually entered the guild (checks manual approval / level limits)
        asyncio.create_task(_verify_bots_in_guild(str(clan_id), region, launched_acc_ids, gid))

        # Deduct credits ONLY AFTER bots are actually created & launched
        if paid_user and reserved_credits > 0:
            guild_rec = {
                "guild_id": str(clan_id),
                "clan_id": str(clan_id),
                "group_id": gid,
                "count": launched_count,
                "region": region,
                "at": time.time(),
            } if launched_count > 0 else None
            _commit_user_credits(paid_user, reserved_credits, launched_count, guild_entry=guild_rec)
            committed = True
            if launched_count < count:
                launch_meta["refunded"] = count - launched_count

        launch_meta["stage_text"] = f"Group ready · {launched_count}/{count} bots live!"
        _prog(f"[READY] All {launched_count} DARK LEADER BR Rank Glory bots active & matchmaking!")
        return accounts

    except Exception as e:
        launch_meta["error"] = f"Error during squad creation: {e}"
        _prog(f"[ERR] {launch_meta['error']}")
        return []
    finally:
        if paid_user and reserved_credits > 0 and not committed:
            _release_user_credits(paid_user, reserved_credits)
        launch_meta["active"] = False
        _sync_global_creating_flag()
        _prune_old_launches()


# ==================== WEB HANDLERS & ROUTING ====================
async def serve_index(request):
    path = os.path.join(TEMPLATES_DIR, "index.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html")
    return aiohttp.web.Response(text="<h1>DARK LEADER GLORY CONTROL CENTER</h1><p>index.html not found</p>", content_type="text/html")


async def serve_dashboard(request):
    path = os.path.join(TEMPLATES_DIR, "dashboard.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html")
    return aiohttp.web.Response(text="<h1>DARK LEADER GLORY DASHBOARD</h1><p>dashboard.html not found</p>", content_type="text/html")


async def serve_login(request):
    # Already logged in (normal user) -> skip the login page
    sess = _current_user(request)
    if sess and sess.get("username") and not sess.get("role"):
        raise aiohttp.web.HTTPFound("/dashboard")
    path = os.path.join(TEMPLATES_DIR, "login.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html", headers={"Cache-Control": "no-store"})
    return aiohttp.web.Response(text="<h1>DARK LEADER GLORY LOGIN</h1><p>login.html not found</p>", content_type="text/html")


async def serve_admin(request):
    path = os.path.join(TEMPLATES_DIR, "admin.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html")
    return aiohttp.web.Response(text="<h1>DARK LEADER GLORY ADMIN</h1><p>admin.html not found</p>", content_type="text/html")


# ==================== USDT (BEP-20) CREDIT PURCHASE ====================
PURCHASES_FILE = os.path.join(DATA_DIR, "purchases.json")
USDT_CONTRACT = "0x55d398326f99059ff775485246999027b3197955"
_TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
BSC_RPCS = [
    "https://bsc-dataseed.binance.org/",
    "https://bsc-dataseed1.defibit.io/",
    "https://bsc-dataseed1.ninicoin.io/",
    "https://bsc-rpc.publicnode.com",
]
# Set PAYMENT_ADDRESS in Railway Variables (your BSC wallet that receives USDT).
PAYMENT_ADDRESS_RAW = (os.environ.get("PAYMENT_ADDRESS") or "0xcad8C2f30C4ACE4626c9030935A87Fa0829c35DA").strip()
PAYMENT_ADDRESS = PAYMENT_ADDRESS_RAW.lower()
try:
    CREDIT_PRICE_MICRO = int(round(float(os.environ.get("CREDIT_PRICE_USD") or "0.15") * 1_000_000))
except Exception:
    CREDIT_PRICE_MICRO = 150000
MIN_CONFIRMATIONS = int(os.environ.get("MIN_CONFIRMATIONS") or 12)
BUY_ORDER_TTL = 3600
BUY_MIN_CREDITS = 1
BUY_MAX_CREDITS = 10000
_buy_last_try: Dict[str, float] = {}


def _payment_configured() -> bool:
    return bool(re.fullmatch(r"0x[0-9a-f]{40}", PAYMENT_ADDRESS))


def _fmt_micro(m: int) -> str:
    return f"{m // 1_000_000}.{m % 1_000_000:06d}"


def _fmt_amt(m: int) -> str:
    """Amount for display: at least 2 decimals (new orders are whole cents)."""
    whole, frac = _fmt_micro(m).split(".")
    return f"{whole}.{frac.rstrip('0').ljust(2, '0')}"


def _load_purchases() -> dict:
    try:
        with open(PURCHASES_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        d = {}
    if not isinstance(d, dict):
        d = {}
    d.setdefault("orders", {})
    d.setdefault("paid", {})
    return d


def _save_purchases(d: dict):
    with _DATA_LOCK:
        tmp = PURCHASES_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f)
        os.replace(tmp, PURCHASES_FILE)


async def _bsc_rpc(method: str, params: list):
    last = None
    async with httpx.AsyncClient(timeout=12) as client:
        for url in BSC_RPCS:
            try:
                r = await client.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
                r.raise_for_status()
                j = r.json()
                if j.get("error"):
                    raise RuntimeError(str(j["error"]))
                return j.get("result")
            except Exception as e:
                last = e
    raise last or RuntimeError("BSC RPC unavailable")


def _buy_user(request):
    s = _current_user(request)
    if not s or not s.get("username") or s.get("role") or s.get("username") in ("__admin__", "__owner__"):
        return None
    return s


def get_credit_price_micro() -> int:
    """Price of 1 credit in micro-USDT (6 decimals). Set from the admin panel."""
    try:
        raw = load_settings().get("credit_price_usd")
        if raw is not None:
            from decimal import Decimal
            micro = int((Decimal(str(raw)) * 1_000_000).to_integral_value())
            if micro > 0:
                return micro
    except Exception:
        pass
    return CREDIT_PRICE_MICRO


async def api_admin_discounts(request):
    """List discount codes and volume tiers for the admin panel."""
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    d = load_discounts()
    now = time.time()
    codes = []
    for code, e in d.get("codes", {}).items():
        codes.append({
            "code": code, "percent": float(e.get("percent", 0)),
            "used": int(e.get("used", 0)), "max_uses": int(e.get("max_uses", 0)),
            "expires": e.get("expires"), "expired": bool(e.get("expires") and now > float(e["expires"])),
            "created": e.get("created", 0),
        })
    codes.sort(key=lambda c: c.get("created", 0), reverse=True)
    tiers = sorted(
        [{"min_credits": int(t.get("min_credits", 0)), "percent": float(t.get("percent", 0))} for t in d.get("tiers", [])],
        key=lambda t: t["min_credits"],
    )
    return aiohttp.web.json_response({"ok": True, "codes": codes, "tiers": tiers})


async def api_admin_discount_create(request):
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    try:
        body = await request.json()
        code = re.sub(r"[^A-Z0-9_-]", "", str(body.get("code", "")).strip().upper())[:24]
        percent = float(body.get("percent"))
        max_uses = int(body.get("max_uses"))
        days = float(body.get("days"))
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Fill in every field with a valid value"}, status=400)
    if not code:
        return aiohttp.web.json_response({"ok": False, "error": "Enter a code name (letters, numbers, - and _)"}, status=400)
    if not (0 < percent <= 90):
        return aiohttp.web.json_response({"ok": False, "error": "Discount must be between 1% and 90%"}, status=400)
    if max_uses < 1 or max_uses > 100000:
        return aiohttp.web.json_response({"ok": False, "error": "Max uses must be between 1 and 100000"}, status=400)
    if days <= 0 or days > 3650:
        return aiohttp.web.json_response({"ok": False, "error": "Valid-for days must be between 1 and 3650"}, status=400)
    with _DATA_LOCK:
        d = load_discounts()
        d["codes"][code] = {
            "percent": percent, "max_uses": max_uses, "used": 0, "redeemed_by": [],
            "active": True, "created": time.time(), "expires": time.time() + days * 86400,
        }
        save_discounts(d)
    bot_state.log(f"[ADMIN] Discount code created: {code} ({percent}% off, {max_uses} uses, {days}d)", "success")
    return aiohttp.web.json_response({"ok": True, "code": code})


async def api_admin_discount_delete(request):
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    try:
        body = await request.json()
        code = str(body.get("code", "")).strip().upper()
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Invalid request"}, status=400)
    with _DATA_LOCK:
        d = load_discounts()
        if code in d["codes"]:
            d["codes"].pop(code, None)
            save_discounts(d)
    return aiohttp.web.json_response({"ok": True})


async def api_admin_discount_tiers(request):
    """Volume discount tiers: spend >= X credits, get Y% off automatically (no code needed)."""
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    try:
        body = await request.json()
        raw_tiers = body.get("tiers")
        if not isinstance(raw_tiers, list) or len(raw_tiers) > 10:
            raise ValueError
        clean = []
        for t in raw_tiers:
            mc = int(t.get("min_credits"))
            pc = float(t.get("percent"))
            if mc < 1 or mc > BUY_MAX_CREDITS or not (0 < pc <= 90):
                raise ValueError
            clean.append({"min_credits": mc, "percent": pc})
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Each tier needs a valid credit amount (1+) and a discount between 1% and 90%. Max 10 tiers."}, status=400)
    with _DATA_LOCK:
        d = load_discounts()
        d["tiers"] = clean
        save_discounts(d)
    return aiohttp.web.json_response({"ok": True, "tiers": clean})


async def api_admin_credit_price(request):
    s = _current_user(request)
    if not s or not (s.get("is_admin") or s.get("is_owner")):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    if request.method == "POST":
        try:
            from decimal import Decimal, InvalidOperation
            body = await request.json()
            raw = str(body.get("price", "")).strip()
            try:
                price = Decimal(raw)
            except InvalidOperation:
                return aiohttp.web.json_response({"ok": False, "error": "Enter a valid price, for example 0.15"}, status=400)
            if price != price.quantize(Decimal("0.000001")):
                return aiohttp.web.json_response({"ok": False, "error": "Use at most 6 decimal places"}, status=400)
            if price < Decimal("0.001") or price > Decimal("1000"):
                return aiohttp.web.json_response({"ok": False, "error": "Price must be between 0.001 and 1000 USDT"}, status=400)
            settings = load_settings()
            settings["credit_price_usd"] = format(price.normalize(), "f")
            save_settings(settings)
            bot_state.log(f"[ADMIN] Credit price set to ${settings['credit_price_usd']}", "success")
        except Exception:
            return aiohttp.web.json_response({"ok": False, "error": "Invalid request"}, status=400)
    return aiohttp.web.json_response({"ok": True, "price": _fmt_micro(get_credit_price_micro())})


# ==================== DATA STORAGE STATUS / BACKUP / RESTORE ====================
_STORAGE_PERSISTENT = bool(os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH"))


def _data_files() -> list:
    out = []
    for root, _dirs, files in os.walk(DATA_DIR):
        for fn in files:
            if fn.endswith(".json"):
                full = os.path.join(root, fn)
                out.append((os.path.relpath(full, DATA_DIR).replace(os.sep, "/"), full))
    return out


def _admin_session(request):
    s = _current_user(request)
    return s if s and (s.get("is_admin") or s.get("is_owner")) else None


async def api_admin_storage(request):
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    files = _data_files()
    users = 0
    try:
        users = len(load_users())
    except Exception:
        pass
    return aiohttp.web.json_response({
        "ok": True, "persistent": _STORAGE_PERSISTENT or (_REMOTE_ON and _REMOTE_READY), "path": DATA_DIR,
        "files": len(files), "users": users,
        "cloud": {"enabled": _REMOTE_ON, "kind": _REMOTE_KIND, "ready": _REMOTE_READY,
                  "last_ok": _REMOTE_STATE["last_ok"], "error": _REMOTE_STATE["last_error"]},
    })


async def api_admin_backup(request):
    if not _admin_session(request):
        return aiohttp.web.json_response({"ok": False, "error": "Admin access required"}, status=403)
    import io, zipfile
    buf = io.BytesIO()
    with _DATA_LOCK:
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for rel, full in _data_files():
                try:
                    z.write(full, rel)
                except Exception:
                    pass
    name = "dark-leader-backup-" + datetime.now().strftime("%Y%m%d-%H%M%S") + ".zip"
    return aiohttp.web.Response(body=buf.getvalue(), headers={
        "Content-Type": "application/zip",
        "Content-Disposition": f'attachment; filename="{name}"',
        "Cache-Control": "no-store",
    })


async def api_admin_restore(request):
    s = _current_user(request)
    if not s or not s.get("is_owner"):
        return aiohttp.web.json_response({"ok": False, "error": "Owner access required"}, status=403)
    import io, zipfile
    try:
        reader = await request.multipart()
        field = await reader.next()
        if field is None or field.name != "file":
            return aiohttp.web.json_response({"ok": False, "error": "No file uploaded"}, status=400)
        data = bytearray()
        while True:
            chunk = await field.read_chunk(65536)
            if not chunk:
                break
            data.extend(chunk)
            if len(data) > 40 * 1024 * 1024:
                return aiohttp.web.json_response({"ok": False, "error": "File too large"}, status=400)
        z = zipfile.ZipFile(io.BytesIO(bytes(data)))
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Please upload a valid backup .zip file"}, status=400)
    restored = 0
    with _DATA_LOCK:
        for info in z.infolist():
            name = info.filename
            if info.is_dir() or not name.endswith(".json") or name.startswith("/") or ".." in name.split("/"):
                continue
            if info.file_size > 30 * 1024 * 1024:
                continue
            target = os.path.abspath(os.path.join(DATA_DIR, name))
            if not target.startswith(os.path.abspath(DATA_DIR) + os.sep):
                continue
            try:
                payload = z.read(info)
                json.loads(payload.decode("utf-8"))  # must be valid JSON
                os.makedirs(os.path.dirname(target), exist_ok=True)
                tmp = target + ".tmp"
                with open(tmp, "wb") as f:
                    f.write(payload)
                os.replace(tmp, target)
                restored += 1
            except Exception:
                continue
        try:
            _sessions.clear()
            _sessions.update(_load_sessions())
        except Exception:
            pass
    return aiohttp.web.json_response({"ok": True, "restored": restored})


# ==================== GLORY AI (Groq-powered in-app support assistant) ====================
# IMPORTANT: set GROQ_API_KEY in Railway Variables instead of relying on this default.
# Because this key was shared in plain text, rotate/regenerate it on console.groq.com
# once it is safely moved into a Variable, so the old value stops working.
GROQ_API_KEY = (os.environ.get("GROQ_API_KEY") or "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").strip()
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
# Tries each model in order until one works. Set GROQ_MODEL in Railway Variables to force a single model.
_GROQ_MODEL_OVERRIDE = (os.environ.get("GROQ_MODEL") or "").strip()
GROQ_MODELS = [_GROQ_MODEL_OVERRIDE] if _GROQ_MODEL_OVERRIDE else [
    "llama-3.3-70b-versatile",
    "llama-3.1-8b-instant",
    "meta-llama/llama-4-maverick-17b-128e-instruct",
    "openai/gpt-oss-20b",
]
_GROQ_WORKING_MODEL = {"name": None}  # remembers the first model that worked, to skip retrying dead ones
GLORY_AI_TIKTOK = "https://www.tiktok.com/@darkleader999"

_ai_last_call: Dict[str, float] = {}
_ai_daily_count: Dict[tuple, int] = {}
_AI_DAILY_LIMIT = 60
_AI_COOLDOWN_SEC = 2.5


def _glory_ai_system_prompt(username: str, credits) -> str:
    return f"""You are Glory AI, the official in-app assistant for the Dark Leader Glory website and Android app.
If asked who made/built/created you, answer that you were made by Dark Leader.

SCOPE — very important:
You only discuss the Dark Leader Glory app: its features, how to use it, account/billing questions about
it, and how to contact support. If asked about anything unrelated to this app (general knowledge, other
apps, coding help, politics, etc.), politely say that you can only help with Dark Leader Glory and steer
the conversation back. Never claim to be ChatGPT, Groq, Llama, or any other product; you are Glory AI.

WHAT THE APP DOES:
- Dark Leader Glory lets a signed-in user launch bot squads for their Free Fire guild to push guild glory.
- Launch New Guild (Home tab): pick a region, enter the Clan/Guild ID (the user's guild must have
  "Auto-Accept" enabled first), and launch. Squad size is fixed at 4 bots (a full squad) and costs
  4 credits per launch. Multiple squads run independently in parallel.
- Credits: 1 credit = 1 bot. Credits can be added by redeeming a coupon code (Coupons tab) or by buying
  credits with USDT on the BSC (BEP-20) network (Account → Buy Credits): the user enters how many credits
  they want, taps "Get Payment Amount" to get an exact amount to send, sends that exact amount, then pastes
  the transaction hash to verify it and receive a coupon code, which they redeem for credits. The price per
  credit and any discount codes or automatic volume discounts (e.g. "buy 100+ credits, get a % off") are set
  by the app owner and can change over time, so don't quote a fixed price from memory — tell the user to
  check the current price shown on the Buy Credits page.
- Coupons tab: enter a coupon code to add credits instantly.
- History tab: shows past guild launches and credit purchases (with coupon codes).
- Account tab: shows username and credit balance, lets the user change their password, toggle
  Sound & Vibration feedback, and find About / Privacy Policy / Terms & Conditions and this Glory AI chat.
- Glory earned per bot is not fixed — it typically ranges from about 3,000 to 30,000 per bot.
- If the app shows "No Internet Connection", tell the user to check their connection; it reconnects itself.
- If the app shows "New Version Coming" / the site cannot be reached, tell the user a newer app version is
  needed and to contact Dark Leader on TikTok for it.
- Do not explain internal admin-panel features, server setup, or how bots are technically generated; those
  are not relevant to a regular user and you don't have reliable details about them.

HOW TO HELP:
- Give short, step-by-step, concrete instructions (which tab to tap, which button, what to type) when the
  user doesn't understand something, e.g. "Open the Home tab → tap Launch New Guild → ...".
- Reply in the same language the user writes in (English or Bengali are both common here).
- If the user wants to reach Dark Leader directly (support, bugs, business, feedback), give this TikTok
  profile: {GLORY_AI_TIKTOK} (username: darkleader999).
- Keep answers concise and friendly. You do not have tools to look up this specific user's live balance or
  history beyond what is given to you below, so if asked for exact personal numbers you don't have, say so
  and point them to the right tab in the app instead of guessing.
- You are currently chatting with the user "{username}"{f', who has {credits} credits right now' if credits is not None else ''}. You may use this to personalize greetings, but do not reveal other users' data.
"""


async def api_glory_ai_chat(request):
    s = _buy_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Please log in to use Glory AI"}, status=401)
    uname = s["username"]
    try:
        body = await request.json()
        user_msg = str(body.get("message", "")).strip()[:800]
        raw_history = body.get("history") or []
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Invalid request"}, status=400)
    if not user_msg:
        return aiohttp.web.json_response({"ok": False, "error": "Type a message first"}, status=400)

    now = time.time()
    if now - _ai_last_call.get(uname, 0) < _AI_COOLDOWN_SEC:
        return aiohttp.web.json_response({"ok": False, "error": "Please wait a moment before sending another message"})
    today_key = (uname, datetime.now().strftime("%Y-%m-%d"))
    if _ai_daily_count.get(today_key, 0) >= _AI_DAILY_LIMIT:
        return aiohttp.web.json_response({"ok": False, "error": "You've reached today's Glory AI message limit. Please try again tomorrow."})
    _ai_last_call[uname] = now
    _ai_daily_count[today_key] = _ai_daily_count.get(today_key, 0) + 1

    clean_history = []
    for h in raw_history[-8:]:
        role = h.get("role") if isinstance(h, dict) else None
        content = str(h.get("content", ""))[:800] if isinstance(h, dict) else ""
        if role in ("user", "assistant") and content:
            clean_history.append({"role": role, "content": content})

    credits = None
    try:
        users = load_users()
        credits = users.get(uname, {}).get("credits")
    except Exception:
        pass

    messages = [{"role": "system", "content": _glory_ai_system_prompt(uname, credits)}] + clean_history + [{"role": "user", "content": user_msg}]

    # Try the last model that worked first, then fall back through the rest. This survives a
    # model being renamed/retired by Groq without needing a code change.
    candidates = list(GROQ_MODELS)
    if _GROQ_WORKING_MODEL["name"] in candidates:
        candidates.remove(_GROQ_WORKING_MODEL["name"])
        candidates.insert(0, _GROQ_WORKING_MODEL["name"])

    last_error = None
    for model in candidates:
        try:
            async with httpx.AsyncClient(timeout=25) as client:
                r = await client.post(
                    GROQ_API_URL,
                    headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
                    json={"model": model, "messages": messages, "temperature": 0.4, "max_tokens": 500},
                )
            if r.status_code != 200:
                last_error = f"{r.status_code}: {r.text[:300]}"
                print(f"[GLORY AI] model '{model}' failed: {last_error}")
                continue
            data = r.json()
            reply = (data.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
            if not reply:
                last_error = "empty reply"
                continue
            _GROQ_WORKING_MODEL["name"] = model
            return aiohttp.web.json_response({"ok": True, "reply": reply})
        except Exception as e:
            last_error = str(e)
            print(f"[GLORY AI] model '{model}' request failed: {e}")
            continue

    print(f"[GLORY AI] all models failed, last error: {last_error}")
    return aiohttp.web.json_response({"ok": False, "error": "Glory AI is temporarily unavailable. Please try again shortly."})


async def serve_glory_ai(request):
    if not _buy_user(request):
        raise aiohttp.web.HTTPFound("/")
    path = os.path.join(TEMPLATES_DIR, "glory_ai.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html", headers={"Cache-Control": "no-store"})
    return aiohttp.web.Response(text="glory_ai.html not found", content_type="text/plain", status=404)


async def serve_static_info_page(request, filename):
    path = os.path.join(TEMPLATES_DIR, filename)
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html")
    return aiohttp.web.Response(text=f"{filename} not found", content_type="text/plain", status=404)


async def serve_about(request):
    return await serve_static_info_page(request, "about.html")


async def serve_privacy(request):
    return await serve_static_info_page(request, "privacy.html")


async def serve_terms(request):
    return await serve_static_info_page(request, "terms.html")


async def serve_buy(request):
    if not _buy_user(request):
        raise aiohttp.web.HTTPFound("/")
    path = os.path.join(TEMPLATES_DIR, "buy.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html", headers={"Cache-Control": "no-store"})
    return aiohttp.web.Response(text="buy.html not found", content_type="text/plain", status=404)


async def api_buy_config(request):
    if not _buy_user(request):
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    return aiohttp.web.json_response({
        "ok": True,
        "configured": _payment_configured(),
        "address": PAYMENT_ADDRESS_RAW if _payment_configured() else "",
        "price": _fmt_micro(get_credit_price_micro()),
        "min": BUY_MIN_CREDITS,
        "max": BUY_MAX_CREDITS,
        "confirmations": MIN_CONFIRMATIONS,
        "ttl_minutes": BUY_ORDER_TTL // 60,
        "tiers": sorted(
            [{"min_credits": int(t.get("min_credits", 0)), "percent": float(t.get("percent", 0))}
             for t in load_discounts().get("tiers", []) if float(t.get("percent", 0)) > 0],
            key=lambda t: t["min_credits"],
        ),
    })


async def api_buy_history(request):
    s = _buy_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    uname = s["username"]
    with _DATA_LOCK:
        d = _load_purchases()
        coupons = load_coupons()
    items = []
    for _tx, p in d["paid"].items():
        if p.get("username") != uname:
            continue
        c = coupons.get(p.get("coupon") or "", {})
        items.append({
            "code": p.get("coupon"),
            "credits": int(p.get("credits", 0)),
            "amount": _fmt_amt(int(p.get("amount_micro", 0))),
            "time": p.get("time", 0),
            "redeemed": bool(c.get("used_by")),
        })
    items.sort(key=lambda x: x["time"], reverse=True)
    return aiohttp.web.json_response({
        "ok": True,
        "items": items[:100],
        "count": len(items),
        "total_credits": sum(i["credits"] for i in items),
    })


async def api_buy_order(request):
    s = _buy_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if not _payment_configured():
        return aiohttp.web.json_response({"ok": False, "error": "Payments are not available right now"})
    try:
        body = await request.json()
        credits = int(body.get("credits"))
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Enter a valid credit amount"})
    if credits < BUY_MIN_CREDITS or credits > BUY_MAX_CREDITS:
        return aiohttp.web.json_response({"ok": False, "error": f"Credits must be between {BUY_MIN_CREDITS} and {BUY_MAX_CREDITS}"})
    raw_code = str(body.get("discount_code") or "").strip().upper()
    uname = s["username"]
    now = time.time()

    discounts = load_discounts()
    tier_pct, _tier_min = _best_tier_percent(credits, discounts.get("tiers", []))
    code_pct = 0.0
    if raw_code:
        code_pct, code_err = _check_discount_code(raw_code, uname, discounts)
        if code_err:
            return aiohttp.web.json_response({"ok": False, "error": code_err})

    with _DATA_LOCK:
        d = _load_purchases()
        orders = {k: v for k, v in d["orders"].items() if v.get("expires", 0) > now}
        mine = [(k, v) for k, v in orders.items() if v.get("username") == uname]

        # "Get Payment Amount" is idempotent: tapping it again for the SAME credit amount and
        # the SAME discount code returns the exact same order/amount, instead of rolling a new
        # random cent each time. Changing the credits or the code creates a fresh order.
        for oid, o in mine:
            if o.get("credits") == credits and (o.get("discount_code") or "") == raw_code:
                return aiohttp.web.json_response({
                    "ok": True, "order_id": oid, "credits": credits,
                    "amount": _fmt_amt(int(o["amount_micro"])), "expires_in": max(1, int(o["expires"] - now)),
                    "original_amount": _fmt_amt(int(o.get("original_amount_micro", o["amount_micro"]))),
                    "discount_percent": float(o.get("discount_percent", 0)),
                })

        for old_oid, _o in mine:
            orders.pop(old_oid, None)
        taken = {v.get("amount_micro") for v in orders.values()}

        unit_price = get_credit_price_micro()
        original_total = credits * unit_price
        combined_multiplier = (1 - tier_pct / 100.0) * (1 - code_pct / 100.0)
        discounted_total = int(round(original_total * combined_multiplier))
        base = max(1, discounted_total)
        base = -(-base // 10000) * 10000  # round up to a whole cent
        amount = None
        for k in range(100):  # +0.00, +0.01, +0.02 ... first free cent for this order
            cand = base + k * 10000
            if cand not in taken:
                amount = cand
                break
        if amount is None:
            return aiohttp.web.json_response({"ok": False, "error": "Please try again in a moment"})
        oid = secrets.token_urlsafe(9)
        total_pct = round(100 * (1 - combined_multiplier), 2)
        orders[oid] = {
            "username": uname, "credits": credits, "amount_micro": amount,
            "original_amount_micro": original_total, "discount_code": raw_code or None,
            "discount_percent": total_pct, "tier_percent": tier_pct, "code_percent": code_pct,
            "created": now, "expires": now + BUY_ORDER_TTL,
        }
        d["orders"] = orders
        _save_purchases(d)
    return aiohttp.web.json_response({
        "ok": True, "order_id": oid, "credits": credits,
        "amount": _fmt_amt(amount), "expires_in": BUY_ORDER_TTL,
        "original_amount": _fmt_amt(original_total), "discount_percent": total_pct,
    })


async def api_buy_verify(request):
    s = _buy_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if not _payment_configured():
        return aiohttp.web.json_response({"ok": False, "error": "Payments are not available right now"})
    try:
        body = await request.json()
    except Exception:
        return aiohttp.web.json_response({"ok": False, "error": "Invalid request"})
    uname = s["username"]
    oid = str(body.get("order_id", "")).strip()
    tx = str(body.get("tx_hash", "")).strip().lower()
    if not re.fullmatch(r"0x[0-9a-f]{64}", tx):
        return aiohttp.web.json_response({"ok": False, "error": "Invalid transaction hash (0x + 64 characters)"})
    now = time.time()
    if now - _buy_last_try.get(uname, 0) < 3:
        return aiohttp.web.json_response({"ok": False, "error": "Please wait a few seconds and try again"})
    _buy_last_try[uname] = now

    with _DATA_LOCK:
        d = _load_purchases()
        prev = d["paid"].get(tx)
        if prev:
            if prev.get("username") == uname:
                return aiohttp.web.json_response({"ok": True, "already": True, "code": prev.get("coupon"), "credits": prev.get("credits")})
            return aiohttp.web.json_response({"ok": False, "error": "This transaction was already used"})
        order = d["orders"].get(oid)
    if not order or order.get("username") != uname or order.get("expires", 0) <= now:
        return aiohttp.web.json_response({"ok": False, "error": "Payment amount expired. Please get a new payment amount."})

    try:
        receipt = await _bsc_rpc("eth_getTransactionReceipt", [tx])
        if not receipt:
            return aiohttp.web.json_response({"ok": False, "pending": True, "error": "Transaction not found yet. Wait a minute and try again."})
        if receipt.get("status") != "0x1":
            return aiohttp.web.json_response({"ok": False, "error": "This transaction failed on the blockchain"})
        received = 0
        for lg in receipt.get("logs") or []:
            if (lg.get("address") or "").lower() != USDT_CONTRACT:
                continue
            topics = lg.get("topics") or []
            if len(topics) < 3 or topics[0].lower() != _TRANSFER_TOPIC:
                continue
            if ("0x" + topics[2][-40:]).lower() != PAYMENT_ADDRESS:
                continue
            received += int(lg.get("data") or "0x0", 16)
        if received == 0:
            return aiohttp.web.json_response({"ok": False, "error": "No USDT (BEP-20) payment to our address found in this transaction"})
        if received != order["amount_micro"] * 10 ** 12:
            return aiohttp.web.json_response({"ok": False, "error": "Amount does not match. Send the exact amount shown for your order."})
        block_no = int(receipt["blockNumber"], 16)
        latest = int(await _bsc_rpc("eth_blockNumber", []), 16)
        confs = latest - block_no + 1
        if confs < MIN_CONFIRMATIONS:
            return aiohttp.web.json_response({"ok": False, "pending": True, "error": f"Payment found. Waiting for confirmations ({max(confs,0)}/{MIN_CONFIRMATIONS}). Try again in a minute."})
        blk = await _bsc_rpc("eth_getBlockByNumber", [receipt["blockNumber"], False])
        if not blk or int(blk.get("timestamp", "0x0"), 16) < order.get("created", 0) - 60:
            return aiohttp.web.json_response({"ok": False, "error": "This payment was made before your order. Please create a new order and pay again."})
    except Exception as e:
        print(f"[BUY] verify error: {e}")
        return aiohttp.web.json_response({"ok": False, "error": "Could not check the blockchain right now. Try again shortly."})

    with _DATA_LOCK:
        d = _load_purchases()
        prev = d["paid"].get(tx)
        if prev:
            if prev.get("username") == uname:
                return aiohttp.web.json_response({"ok": True, "already": True, "code": prev.get("coupon"), "credits": prev.get("credits")})
            return aiohttp.web.json_response({"ok": False, "error": "This transaction was already used"})
        coupons = load_coupons()
        code = "DARK-" + secrets.token_hex(4).upper()
        while code in coupons:
            code = "DARK-" + secrets.token_hex(4).upper()
        coupons[code] = {"credits": order["credits"], "created": time.time(), "used_by": None,
                         "source": "purchase", "buyer": uname, "tx": tx}
        save_coupons(coupons)
        d["paid"][tx] = {"username": uname, "credits": order["credits"], "coupon": code,
                         "amount_micro": order["amount_micro"], "time": time.time()}
        d["orders"].pop(oid, None)
        _save_purchases(d)
    if order.get("discount_code"):
        _apply_discount_usage(order["discount_code"], uname)
    return aiohttp.web.json_response({
        "ok": True, "code": code, "credits": order["credits"],
        "discount_percent": order.get("discount_percent", 0),
    })



DOWNLOADS_DIR = os.path.join(CURRENT_DIR, "downloads")


async def serve_apk_file(request):
    """Serve the app APK from our own server (put the file in the 'downloads' folder)."""
    name = request.match_info.get("name", "")
    if not re.fullmatch(r"[A-Za-z0-9._-]+\.apk", name):
        return aiohttp.web.Response(text="Not found", status=404)
    path = os.path.join(DOWNLOADS_DIR, name)
    if not os.path.isfile(path):
        return aiohttp.web.Response(text="Not found", status=404, headers={"Access-Control-Allow-Origin": "*"})
    return aiohttp.web.FileResponse(path, headers={
        "Content-Type": "application/vnd.android.package-archive",
        "Content-Disposition": f'attachment; filename="{name}"',
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": "public, max-age=300",
    })


async def serve_download(request):
    path = os.path.join(TEMPLATES_DIR, "download.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html")
    return aiohttp.web.Response(text="download.html not found", content_type="text/plain", status=404)


async def serve_coupon_maker(request):
    path = os.path.join(TEMPLATES_DIR, "coupon_maker.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html", headers={"Cache-Control": "no-store"})
    return aiohttp.web.Response(text="coupon_maker.html not found", content_type="text/plain", status=404)


async def api_ping(request):
    return aiohttp.web.json_response({"pong": True, "app": "DARK LEADER GLORY", "version": GenConfig.RELEASE_VER})


def _resolve_weekly_baseline(ch: dict, cur_t: int, cur_w: int) -> int:
    if ch.get("weekly_baseline_locked"):
        init_w = int(ch.get("initial_weekly_glory") or 0)
        if init_w > 0:
            return init_w

    init_w = ch.get("initial_weekly_glory")
    if init_w is not None and int(init_w or 0) > 0:
        return int(init_w)

    init_t = int(ch.get("initial_total_glory") or 0)
    if cur_w <= 0:
        return 0

    if cur_t > 0 and cur_t == cur_w and 0 < init_t <= cur_w:
        return init_t

    if init_t > 0 and cur_t >= init_t:
        derived = cur_w - (cur_t - init_t)
        if derived > 0:
            return derived

    nz = [int(p.get("weekly_glory") or 0) for p in (ch.get("history") or []) if int(p.get("weekly_glory") or 0) > 0]
    if nz and nz[0] < cur_w:
        return nz[0]

    return 0


async def api_stats(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not authenticated"}, status=401)
    is_adm, allowed_uids, allowed_cids, allowed_gids = _user_allowed_ids(s)
    users = load_users()

    all_accs = list(bot_state.accounts.values())
    accs = all_accs if is_adm else [
        a for a in all_accs
        if str(a.get("uid") or "") in allowed_uids or str(a.get("auth_uid") or "") in allowed_uids
    ]
    online = sum(
        1 for a in accs
        if not a.get("is_paused")
        and any(k in str(a.get("status", "")).upper() for k in ("ONLINE", "IN_MATCH", "SEARCHING", "IN_TEAM", "JOINING", "CONNECTING"))
    )
    active_matches = sum(int(a.get("active_matches", 0) or 0) for a in accs)
    uptime = max(1, int(time.time() - bot_state.start_time))
    uptime_h = max(0.016, uptime / 3600.0)
    clan_hist = _load_clan_history()
    teams_raw = [t for t in load_all_team_files() if _user_team_filter(t, s, users)]
    clan_summaries = {}
    for cid in {str(t.get("clan_id") or "") for t in teams_raw if t.get("clan_id")}:
        ch = clan_hist.get(cid, {})
        latest = dict(_clan_info_cache.get(cid, {}).get("data") or ch.get("last_info") or {})
        if not latest:
            latest = {
                "clan_id": cid,
                "clan_name": f"Guild {cid}",
                "level": 1,
                "member_count": 0,
                "capacity": 55,
                "captain_uid": 0,
                "slogan": "",
                "total_glory": 0,
                "weekly_glory": 0,
                "initial_total_glory": 0,
                "initial_weekly_glory": 0,
                "weekly_baseline_locked": False,
                "total_gained": 0,
                "weekly_gained": 0,
                "history": [],
                "sync_ok": False,
                "updated_at": 0,
            }
        else:
            cur_t = int(latest.get("total_glory", 0) or 0)
            cur_w = int(latest.get("weekly_glory", 0) or 0)
            init_t = int(ch.get("initial_total_glory") or cur_t or 0)
            init_w = _resolve_weekly_baseline(ch, cur_t, cur_w)
            locked_w = bool(ch.get("weekly_baseline_locked"))
            latest["initial_total_glory"] = init_t
            latest["initial_weekly_glory"] = init_w
            latest["weekly_baseline_locked"] = locked_w
            latest["total_gained"] = max(0, cur_t - init_t) if init_t > 0 else 0
            latest["weekly_gained"] = max(0, cur_w - init_w) if (locked_w or init_w > 0 or (init_t > 0 and cur_t >= init_t)) else 0
            latest["history"] = ch.get("history", [])[-40:]
            latest["sync_ok"] = bool(latest.get("sync_ok", ch.get("last_sync_ok", False)))
            latest["updated_at"] = int(latest.get("updated_at") or ch.get("last_sync_at") or 0)
        clan_summaries[cid] = latest

    real_weekly_glory = sum(int(c.get("weekly_glory", 0) or 0) for c in clan_summaries.values())
    real_weekly_gained = sum(int(c.get("weekly_gained", 0) or 0) for c in clan_summaries.values())
    real_bots_glory = 0
    enriched_accs = []
    for a in accs:
        ac = dict(a)
        cid_a = str(ac.get("clan_id") or "")
        uid_a = str(ac.get("uid") or "")
        auid_a = str(ac.get("auth_uid") or "")
        mg_map = (clan_hist.get(cid_a, {}) or {}).get("member_glory", {})
        if not mg_map and cid_a in clan_summaries:
            mg_map = clan_summaries[cid_a].get("member_glory", {}) or {}
        if mg_map:
            b_glory = int(mg_map.get(uid_a) or mg_map.get(auid_a) or 0)
        else:
            b_glory = int(ac.get("clan_glory") or 0)
        ac["clan_glory"] = b_glory
        real_bots_glory += b_glory
        enriched_accs.append(ac)

    if is_adm:
        out_logs = bot_state.logs[-150:]
        out_matches = bot_state.total_matches
        out_started = bot_state.matches_started
        out_exp_gained = bot_state.total_exp_gained
        out_team_size = sum(len(ts["peers"]) for ts in _team_states.values())
        out_create_meta = bot_state.create_meta
        out_create_prog = bot_state.create_progress[-30:]
    else:
        kw = allowed_uids | allowed_cids | allowed_gids
        out_logs = [
            l for l in bot_state.logs[-150:]
            if kw and any(k in str(l.get("message") or "") for k in kw)
        ]
        out_matches = sum(int(a.get("matches", 0) or 0) for a in enriched_accs)
        out_started = out_matches + active_matches
        out_exp_gained = sum(int(a.get("gained_exp", 0) or 0) for a in enriched_accs)
        out_team_size = sum(len(_team_states[g]["peers"]) for g in allowed_gids if g in _team_states)
        is_my_create = (str(bot_state.create_meta.get("owner_username") or "") == str(s.get("username") or "").lower())
        out_create_meta = bot_state.create_meta if is_my_create else {"active": False}
        out_create_prog = bot_state.create_progress[-30:] if is_my_create else []

    data = {
        "accounts": enriched_accs,
        "logs": out_logs,
        "total_accounts": len(enriched_accs),
        "total_online": online,
        "total_matches": out_matches,
        "total_matches_started": out_started,
        "total_active_matches": active_matches,
        "total_gained_exp": out_exp_gained,
        "total_glory": real_weekly_glory if real_weekly_glory > 0 else real_bots_glory,
        "real_weekly_glory": real_weekly_glory,
        "real_weekly_gained": real_weekly_gained,
        "real_bots_glory": real_bots_glory,
        "uptime": uptime,
        "exp_per_hour": int(out_exp_gained / uptime_h),
        "matches_per_hour": int(out_started / uptime_h),
        "creating": bot_state.creating,
        "create_meta": out_create_meta,
        "create_progress": out_create_prog,
        "team_size": out_team_size,
        "max_concurrent_matches": br_engine.MAX_CONCURRENT_MATCHES,
        "clans": clan_summaries,
        "generator_status": get_cooldown_status(),
    }
    return aiohttp.web.Response(
        text=json.dumps(data, default=str, ensure_ascii=False),
        content_type="application/json",
        charset="utf-8"
    )


async def api_state(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not authenticated"}, status=401)
    is_adm, allowed_uids, _, allowed_gids = _user_allowed_ids(s)
    accs = list(bot_state.accounts.values()) if is_adm else [
        a for a in bot_state.accounts.values()
        if str(a.get("uid") or "") in allowed_uids or str(a.get("auth_uid") or "") in allowed_uids
    ]
    is_my_create = is_adm or (str(bot_state.create_meta.get("owner_username") or "") == str(s.get("username") or "").lower())
    data = {
        "creating": bot_state.creating,
        "create_meta": bot_state.create_meta if is_my_create else {"active": False},
        "create_progress": bot_state.create_progress[-40:] if is_my_create else [],
        "accounts": accs,
        "team_groups": list(_team_states.keys()) if is_adm else [g for g in _team_states.keys() if g in allowed_gids],
        "generator_status": get_cooldown_status(),
    }
    return aiohttp.web.json_response(data)


async def api_progress(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not authenticated"}, status=401)
    uname = str(s.get("username") or "").strip().lower()
    is_adm = bool(s.get("is_admin"))
    req_lid = str(request.rel_url.query.get("launch_id") or "").strip()

    meta = None
    if req_lid and req_lid in bot_state.launches:
        cand = bot_state.launches[req_lid]
        if is_adm or str(cand.get("owner_username") or "") == uname:
            meta = cand
    if meta is None:
        user_launches = [
            m for m in bot_state.launches.values()
            if is_adm or str(m.get("owner_username") or "") == uname
        ]
        if user_launches:
            user_launches.sort(key=lambda m: float(m.get("started_at") or 0), reverse=True)
            meta = user_launches[0]

    if meta is not None:
        prog = meta.get("progress")
        if prog is None:
            prog = bot_state.create_progress[-50:]
        else:
            prog = prog[-50:]
        clean_meta = {k: v for k, v in meta.items() if k != "progress"}
        return aiohttp.web.json_response({
            "creating": bool(meta.get("active")),
            "launch_id": meta.get("launch_id", ""),
            "create_meta": clean_meta,
            "create_progress": prog,
        })

    is_my = is_adm or (str(bot_state.create_meta.get("owner_username") or "") == uname)
    return aiohttp.web.json_response({
        "creating": bool(bot_state.create_meta.get("active")) if is_my else False,
        "launch_id": "",
        "create_meta": bot_state.create_meta if is_my else {"active": False, "step": 0, "done": 0, "total": 4, "stage_text": "Idle"},
        "create_progress": bot_state.create_progress[-50:] if is_my else [],
    })


async def api_logs_clear(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=403)
    bot_state.logs = []
    return aiohttp.web.json_response({"ok": True})


async def api_create_team(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=403)
    try:
        if get_proxy_count() == 0:
            rem, msg_cd = get_cooldown_info()
            if rem > 0:
                return aiohttp.web.json_response({"ok": False, "error": msg_cd, "cooldown": rem})
        body = await request.json()
        region = str(body.get("region", "BD")).upper()
        clan_id = str(body.get("clan_id", "")).strip() or "3101807266"
        count = 4  # squads are always a full 4-bot squad now
        launch_id = secrets.token_hex(6)
        owner_clean = str(s["username"] or "").strip().lower()
        bot_state.launches[launch_id] = {
            "launch_id": launch_id,
            "active": True,
            "step": 1,
            "done": 0,
            "total": count,
            "region": region,
            "clan_id": clan_id,
            "owner_username": owner_clean,
            "started_at": time.time(),
            "stage_text": f"Connecting to {region} guest server...",
            "error": "",
            "refunded": 0,
            "progress": [],
        }
        _sync_global_creating_flag()
        asyncio.create_task(create_four_accounts(region, clan_id, count, "DARK LEADER", owner_username=owner_clean, launch_id=launch_id))
        return aiohttp.web.json_response({"ok": True, "launch_id": launch_id, "msg": f"Creating {count} DARK LEADER bots for {region}..."})
    except Exception as e:
        return aiohttp.web.json_response({"ok": False, "error": str(e)})


async def api_account_add(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"status": "error", "error": "Unauthorized"}, status=403)
    try:
        body = await request.json()
        uid = str(body.get("uid", "")).strip()
        pwd = str(body.get("password", "")).strip()
        if not uid or not pwd:
            return aiohttp.web.json_response({"status": "error", "error": "UID and password required"})
        task = asyncio.create_task(br_engine.account_loop_guest(uid, pwd))
        bot_state.account_workers[uid] = task
        return aiohttp.web.json_response({"status": "ok"})
    except Exception as e:
        return aiohttp.web.json_response({"status": "error", "error": str(e)})


async def api_account_delete(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"status": "error", "error": "Unauthorized"}, status=401)
    try:
        body = await request.json()
        uid = str(body.get("uid", "")).strip()
        auth_uid = str(body.get("auth_uid", "")).strip()
        is_adm, allowed_uids, _, _ = _user_allowed_ids(s)
        if not is_adm and uid not in allowed_uids and auth_uid not in allowed_uids:
            return aiohttp.web.json_response({"status": "error", "error": "Forbidden"}, status=403)
        for k in (uid, auth_uid, bot_state.game_to_auth_id.get(uid), bot_state.auth_to_game_id.get(uid)):
            if not k:
                continue
            if k in bot_state.account_workers:
                bot_state.account_workers[k].cancel()
                bot_state.account_workers.pop(k, None)
            bot_state.accounts.pop(k, None)
            cache_invalidate(k)
            try:
                br_engine.cache_invalidate(k)
            except Exception:
                pass
        return aiohttp.web.json_response({"status": "ok"})
    except Exception as e:
        return aiohttp.web.json_response({"status": "error", "error": str(e)})


async def api_account_refresh(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"status": "error", "error": "Unauthorized"}, status=401)
    try:
        body = await request.json()
        uid = str(body.get("uid", "")).strip()
        is_adm, allowed_uids, _, _ = _user_allowed_ids(s)
        if not is_adm and uid not in allowed_uids:
            return aiohttp.web.json_response({"status": "error", "error": "Forbidden"}, status=403)
        asyncio.create_task(br_engine.refresh_account_profile(bot_state._resolve_uid(uid)))
        return aiohttp.web.json_response({"status": "ok"})
    except Exception as e:
        return aiohttp.web.json_response({"status": "error", "error": str(e)})


async def api_account_pause(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"status": "error", "error": "Unauthorized"}, status=401)
    try:
        body = await request.json()
        uid = str(body.get("uid", "")).strip()
        is_adm, allowed_uids, _, _ = _user_allowed_ids(s)
        if not is_adm and uid not in allowed_uids:
            return aiohttp.web.json_response({"status": "error", "error": "Forbidden"}, status=403)
        new_state = bot_state.toggle_pause(uid)
        return aiohttp.web.json_response({"status": "ok", "is_paused": new_state})
    except Exception as e:
        return aiohttp.web.json_response({"status": "error", "error": str(e)})


async def api_account_pause_all(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"status": "error", "error": "Unauthorized"}, status=401)
    try:
        is_adm, allowed_uids, _, _ = _user_allowed_ids(s)
        accs = list(bot_state.accounts.keys()) if is_adm else [
            u for u in bot_state.accounts.keys() if str(u) in allowed_uids
        ]
        all_paused = all(bot_state.is_paused(u) for u in accs) if accs else False
        new_state = not all_paused
        for u in accs:
            bot_state.toggle_pause(u, new_state)
        return aiohttp.web.json_response({"status": "ok", "all_paused": new_state})
    except Exception as e:
        return aiohttp.web.json_response({"status": "error", "error": str(e)})


async def api_account_restart(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
    try:
        body = await request.json()
        uid = str(body.get("uid", "")).strip()
        if not uid:
            return aiohttp.web.json_response({"ok": False, "error": "UID required"})
        is_adm, allowed_uids, _, _ = _user_allowed_ids(s)
        if not is_adm and uid not in allowed_uids:
            return aiohttp.web.json_response({"ok": False, "error": "Forbidden"}, status=403)
        resolved_key = bot_state._resolve_uid(uid)
        alt_auth = bot_state.game_to_auth_id.get(resolved_key) or uid
        for k in {uid, resolved_key, alt_auth}:
            if k in bot_state.account_workers:
                try:
                    bot_state.account_workers[k].cancel()
                except Exception:
                    pass
                bot_state.account_workers.pop(k, None)

        pwd = ""
        reg = None
        clan = None
        gid = "default"
        launch_uid = alt_auth
        for a in load_accounts():
            if str(a.get("uid")) in (uid, alt_auth) or str(a.get("account_id")) in (uid, resolved_key):
                pwd = a.get("password", "")
                launch_uid = str(a.get("uid") or launch_uid)
                break
        if not pwd:
            users = load_users()
            for t in load_all_team_files():
                if not _user_team_filter(t, s, users):
                    continue
                for a in t.get("accounts", []):
                    if str(a.get("uid")) in (uid, alt_auth) or str(a.get("account_id")) in (uid, resolved_key):
                        pwd = str(a.get("password", ""))
                        reg = t.get("region")
                        clan = t.get("clan_id")
                        gid = str(t.get("group_id") or t.get("clan_id") or "default")
                        launch_uid = str(a.get("uid") or launch_uid)
                        break
                if pwd:
                    break
        if not pwd:
            cred = bot_state.account_credentials.get(uid) or bot_state.account_credentials.get(resolved_key) or {}
            pwd = str(cred.get("auth_password") or cred.get("password") or "")
            launch_uid = str(cred.get("auth_uid") or cred.get("uid") or launch_uid)
            reg = reg or cred.get("region")
        if pwd:
            task = asyncio.create_task(br_engine.account_loop_guest(
                launch_uid, pwd, region_override=reg, clan_override=clan, group_id=gid
            ))
            bot_state.account_workers[launch_uid] = task
            bot_state.update_status(resolved_key, "CONNECTING", 0)
            bot_state.log(f"[RESTART] Restarted bot worker for UID {launch_uid}", "info")
            return aiohttp.web.json_response({"ok": True, "message": f"Worker restarted for {launch_uid}"})
        return aiohttp.web.json_response({"ok": False, "error": "Account not found"})
    except Exception as e:
        return aiohttp.web.json_response({"ok": False, "error": str(e)})


# User Auth APIs
async def api_register(request):
    body = await request.json()
    u = str(body.get("username", "")).strip().lower()
    p = str(body.get("password", "")).strip()
    if not u or len(p) < 4:
        return aiohttp.web.json_response({"ok": False, "error": "Invalid username or password"})
    if u in ("admin", "owner", "__admin__", "__owner__"):
        return aiohttp.web.json_response({"ok": False, "error": "Reserved username"})
    with _DATA_LOCK:
        users = load_users()
        if u in users:
            return aiohttp.web.json_response({"ok": False, "error": "Username already exists"})
        signup_credits = get_signup_credits()
        users[u] = {
            "password": _hash_password(p),
            "is_admin": False,
            "credits": signup_credits,
            "guilds": [],
            "created": time.time(),
        }
        save_users(users)
    return aiohttp.web.json_response({"ok": True, "credits": signup_credits})


async def api_login(request):
    body = await request.json()
    u = str(body.get("username", "")).strip().lower()
    p = str(body.get("password", "")).strip()
    users = load_users()
    user_rec = users.get(u)
    if not user_rec or user_rec.get("password") != _hash_password(p):
        return aiohttp.web.json_response({"ok": False, "error": "Invalid credentials"})
    tok = _make_session_token()
    _sessions[tok] = {"username": u, "is_admin": user_rec.get("is_admin", False), "created": time.time()}
    _save_sessions()
    resp = aiohttp.web.json_response({"ok": True, "is_admin": user_rec.get("is_admin", False)})
    resp.set_cookie("session", tok, max_age=SESSION_TTL, httponly=True, samesite="Lax", path="/")
    return resp


async def api_logout(request):
    tok = request.cookies.get("session")
    _sess = _sessions.get(tok) if tok else None
    if _sess and not _sess.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Logout is disabled"}, status=403)
    if tok and tok in _sessions:
        del _sessions[tok]
        _save_sessions()
    resp = aiohttp.web.json_response({"ok": True})
    resp.del_cookie("session")
    return resp


async def api_me(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not authenticated"})
    gen_st = get_cooldown_status()
    if s.get("username") in ("__admin__", "__owner__") or s.get("is_admin"):
        return aiohttp.web.json_response({
            "ok": True,
            "username": s["username"],
            "is_admin": True,
            "is_owner": bool(s.get("is_owner")),
            "role": s.get("role", "ADMIN"),
            "credits": 999999,
            "guilds": [],
            "generator_status": gen_st,
        })
    users = load_users()
    user_rec = users.get(s["username"], {})
    return aiohttp.web.json_response({
        "ok": True,
        "username": s["username"],
        "is_admin": False,
        "is_owner": False,
        "role": "USER",
        "credits": user_rec.get("credits", 0),
        "guilds": user_rec.get("guilds", []),
        "generator_status": gen_st,
    })


async def api_redeem(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if s.get("username") in ("__admin__", "__owner__"):
        return aiohttp.web.json_response({"ok": False, "error": "Admin/Owner already has unlimited credits"})
    body = await request.json()
    code = str(body.get("code", "")).strip().upper()
    with _DATA_LOCK:
        coupons = load_coupons()
        if code not in coupons or coupons[code].get("used_by"):
            return aiohttp.web.json_response({"ok": False, "error": "Invalid or expired coupon"})
        credits = int(coupons[code].get("credits", 0))
        coupons[code]["used_by"] = s["username"]
        coupons[code]["used_at"] = time.time()
        save_coupons(coupons)
        users = load_users()
        users[s["username"]]["credits"] = users[s["username"]].get("credits", 0) + credits
        save_users(users)
        new_bal = users[s["username"]]["credits"]
    return aiohttp.web.json_response({"ok": True, "credits_added": credits, "new_balance": new_bal})


async def api_start_guild(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    body = await request.json()
    guild_id = str(body.get("clan_id") or body.get("guild_id", "")).strip()
    count = 4  # squads are always a full 4-bot squad now
    region = str(body.get("region", "BD")).upper()
    if not guild_id or not guild_id.isdigit():
        return aiohttp.web.json_response({"ok": False, "error": "Valid numeric Guild / Clan ID is required"})

    # Fast-fail before reserving credits or opening launch progress if direct IP is in 429 cooldown
    if get_proxy_count() == 0:
        rem, msg_cd = get_cooldown_info()
        if rem > 0:
            return aiohttp.web.json_response({"ok": False, "error": msg_cd, "cooldown": rem})

    launch_id = secrets.token_hex(6)
    owner_clean = str(s["username"] or "").strip().lower()

    if s.get("username") in ("__admin__", "__owner__") or s.get("is_admin"):
        bot_state.launches[launch_id] = {
            "launch_id": launch_id,
            "active": True,
            "step": 1,
            "done": 0,
            "total": count,
            "region": region,
            "clan_id": guild_id,
            "owner_username": owner_clean,
            "started_at": time.time(),
            "stage_text": f"Connecting to {region} guest server...",
            "error": "",
            "refunded": 0,
            "progress": [],
        }
        _sync_global_creating_flag()
        asyncio.create_task(create_four_accounts(region, guild_id, count, "DARK LEADER", owner_username=owner_clean, launch_id=launch_id))
        return aiohttp.web.json_response({"ok": True, "credits_left": 999999, "launch_id": launch_id})

    # Reserve credits in memory ONLY — actual deduction happens AFTER bots launch successfully
    ok_res, cur_bal, avail_left = _reserve_user_credits(s["username"], count)
    if not ok_res:
        return aiohttp.web.json_response({
            "ok": False,
            "error": f"Insufficient credits (Need {count}, Available {avail_left})"
        })

    bot_state.launches[launch_id] = {
        "launch_id": launch_id,
        "active": True,
        "step": 1,
        "done": 0,
        "total": count,
        "region": region,
        "clan_id": guild_id,
        "owner_username": owner_clean,
        "started_at": time.time(),
        "stage_text": f"Connecting to {region} guest server...",
        "error": "",
        "refunded": 0,
        "progress": [],
    }
    _sync_global_creating_flag()
    asyncio.create_task(create_four_accounts(
        region, guild_id, count, "DARK LEADER",
        owner_username=owner_clean,
        launch_id=launch_id,
        paid_user=s["username"],
        reserved_credits=count,
    ))
    return aiohttp.web.json_response({"ok": True, "credits_left": cur_bal, "launch_id": launch_id})


async def api_teams(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not authenticated"}, status=401)
    users = load_users()
    teams = [t for t in load_all_team_files() if _user_team_filter(t, s, users)]
    hist = _load_clan_history()
    now = time.time()
    first_sync_clans = set()
    stale_clans = set()
    for t in teams:
        cid = str(t.get("clan_id") or "")
        reg = str(t.get("region") or "BD").upper()
        if not cid:
            continue
        cached_c = _clan_info_cache.get(cid)
        ch_rec_pre = hist.get(cid, {})
        if not cached_c or not ch_rec_pre.get("last_sync_ok"):
            first_sync_clans.add((cid, reg))
        elif (now - cached_c.get("ts", 0)) >= _CLAN_CACHE_TTL:
            stale_clans.add((cid, reg))

    if first_sync_clans:
        try:
            await asyncio.wait_for(
                asyncio.gather(*(fetch_clan_info_live(c, region=r) for c, r in first_sync_clans), return_exceptions=True),
                timeout=5.0,
            )
            hist = _load_clan_history()
            now = time.time()
        except Exception:
            pass

    enriched = []
    for t in teams:
        t_copy = dict(t)
        cid = str(t.get("clan_id") or "")
        reg = str(t.get("region") or "BD").upper()
        cached_c = _clan_info_cache.get(cid)
        c_data = dict((cached_c or {}).get("data") or hist.get(cid, {}).get("last_info") or {})
        ch_rec = hist.get(cid, {})
        member_glory_map = ch_rec.get("member_glory", {})
        init_member_glory_map = ch_rec.get("initial_member_glory", {})
        sync_ok_flag = bool(c_data.get("sync_ok", ch_rec.get("last_sync_ok", False)))

        bots_live = []
        active_list = []
        played_list = []
        total_exp_gained = 0
        group_member_glory = 0
        group_member_gained = 0
        alive = 0
        for a in t.get("accounts", []):
            auid = str(a.get("uid", ""))
            gid = str(a.get("account_id", "") or auid)
            live = bot_state.get_account(auid) or bot_state.get_account(gid)
            st = str(live.get("status") or "CONNECTING").upper()
            paused = bool(live.get("is_paused") or st == "PAUSED")
            am = int(live.get("active_matches", 0) or 0)
            mp = int(live.get("matches_played", live.get("matches", 0)) or 0)
            gx = int(live.get("gained_exp", 0) or 0)
            in_guild = (gid in member_glory_map) or (auid in member_glory_map)
            mg = int(member_glory_map.get(gid) or member_glory_map.get(auid) or 0)
            img = int(init_member_glory_map.get(gid) or init_member_glory_map.get(auid) or 0)
            mg_gain = max(0, mg - img) if img > 0 else mg
            group_member_glory += mg
            group_member_gained += mg_gain
            if not paused and any(k in st for k in ("ONLINE", "IN_MATCH", "SEARCHING", "IN_TEAM", "JOINING", "CONNECTING")):
                alive += 1
            active_list.append(am)
            played_list.append(mp)
            total_exp_gained += gx
            bots_live.append({
                "uid": str(live.get("uid") or gid),
                "auth_uid": auid,
                "nickname": live.get("nickname") or a.get("nickname") or f"Ꭰᥲʀκ〆{auid[-4:]}",
                "status": st,
                "is_paused": paused,
                "active_matches": am,
                "matches_played": mp,
                "level": int(live.get("level") or a.get("level") or 2),
                "exp": int(live.get("exp") or a.get("exp") or 48),
                "gained_exp": gx,
                "clan_glory": mg,
                "gained_glory": mg_gain,
                "in_guild": in_guild,
                "guild_sync_known": bool(member_glory_map) or sync_ok_flag,
                "clan_joined": bool(a.get("clan_joined", True)),
                "clan_join_msg": str(a.get("clan_join_msg") or ""),
                "last_match_time": live.get("last_match_time") or "Ready",
            })

        active_matches = max(active_list) if active_list else 0
        matches_played = max(played_list) if played_list else 0

        cur_t = int(c_data.get("total_glory", 0) or 0)
        cur_w = int(c_data.get("weekly_glory", 0) or 0)
        init_t = int(ch_rec.get("initial_total_glory") or cur_t or 0)
        init_w = _resolve_weekly_baseline(ch_rec, cur_t, cur_w)
        locked_w = bool(ch_rec.get("weekly_baseline_locked"))
        c_summary = {
            "clan_id": cid,
            "clan_name": c_data.get("clan_name") or f"Guild {cid}",
            "level": int(c_data.get("level", 1) or 1),
            "slogan": str(c_data.get("slogan") or ""),
            "captain_uid": int(c_data.get("captain_uid", 0) or 0),
            "member_count": int(c_data.get("member_count", 0) or 0),
            "capacity": int(c_data.get("capacity", 55) or 55),
            "region": str(c_data.get("region") or reg),
            "total_glory": cur_t,
            "weekly_glory": cur_w,
            "initial_total_glory": init_t,
            "initial_weekly_glory": init_w,
            "weekly_baseline_locked": locked_w,
            "total_gained": max(0, cur_t - init_t) if init_t > 0 else 0,
            "weekly_gained": max(0, cur_w - init_w) if (locked_w or init_w > 0 or (init_t > 0 and cur_t >= init_t)) else 0,
            "history": ch_rec.get("history", [])[-40:],
            "sync_ok": sync_ok_flag,
            "updated_at": int(c_data.get("updated_at") or ch_rec.get("last_sync_at") or 0),
        }

        squad_gid = str(t.get("group_id") or cid or "default")
        matched_cnt = sum(1 for b in bots_live if b.get("in_guild"))
        t_copy["group_id"] = squad_gid
        t_copy["clan_name"] = c_summary["clan_name"]
        t_copy["clan_info"] = c_summary
        t_copy["group_glory"] = group_member_glory
        t_copy["group_glory_gained"] = group_member_gained
        t_copy["guild_members_matched"] = matched_cnt
        t_copy["bots_live"] = bots_live
        t_copy["alive_bots"] = alive
        t_copy["active_matches"] = active_matches
        t_copy["matches_played"] = matches_played
        t_copy["total_gained_exp"] = total_exp_gained
        t_copy["uptime_seconds"] = max(1, int(now - max(float(t.get("created_at") or bot_state.start_time), bot_state.start_time)))
        enriched.append(t_copy)

    for cid, reg in stale_clans:
        try:
            asyncio.create_task(fetch_clan_info_live(cid, region=reg))
        except Exception:
            pass
    return aiohttp.web.json_response({"ok": True, "teams": enriched, "max_concurrent_matches": br_engine.MAX_CONCURRENT_MATCHES})


async def api_team_delete(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
    body = await request.json()
    group_id = str(body.get("group_id") or "").strip()
    clan_id = str(body.get("clan_id") or "").strip()
    if not group_id and not clan_id:
        return aiohttp.web.json_response({"ok": False, "error": "group_id or clan_id required"})
    users = load_users()
    paths = []
    if os.path.exists(TEAMS_DIR):
        for fname in os.listdir(TEAMS_DIR):
            if fname.startswith("group_") and fname.endswith(".json"):
                fp = os.path.join(TEAMS_DIR, fname)
                try:
                    with open(fp, "r", encoding="utf-8") as f:
                        d = json.load(f)
                    if not _user_team_filter(d, s, users):
                        continue
                    tgid = str(d.get("group_id") or d.get("clan_id") or "")
                    tcid = str(d.get("clan_id") or "")
                    if group_id:
                        if tgid == group_id or fname == f"group_{group_id}.json":
                            paths.append(fp)
                    elif clan_id and tcid == clan_id:
                        paths.append(fp)
                except Exception:
                    pass
    for path in paths:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    d = json.load(f)
                del_gid = str(d.get("group_id") or "")
                if del_gid:
                    _team_states.pop(del_gid, None)
                    try:
                        br_engine._team_states.pop(del_gid, None)
                    except Exception:
                        pass
                for a in d.get("accounts", []):
                    u = str(a.get("uid", ""))
                    aid = str(a.get("account_id", ""))
                    for k in {u, aid, bot_state.auth_to_game_id.get(u), bot_state.game_to_auth_id.get(aid)}:
                        if not k:
                            continue
                        try:
                            br_engine.cancel_matches_for_uid(k)
                        except Exception:
                            pass
                        if k in bot_state.account_workers:
                            try:
                                bot_state.account_workers[k].cancel()
                            except Exception:
                                pass
                            bot_state.account_workers.pop(k, None)
                        bot_state.accounts.pop(k, None)
                os.remove(path)
                _invalidate_teams_memo()
            except Exception:
                pass
    return aiohttp.web.json_response({"ok": True, "deleted": len(paths)})


def _restart_team_accounts(t: dict) -> int:
    reg = str(t.get("region") or "BD").upper()
    clan = str(t.get("clan_id") or "")
    gid = str(t.get("group_id") or clan or "default")
    affected = 0
    for a in t.get("accounts", []):
        u = str(a.get("uid") or "")
        aid = str(a.get("account_id") or "")
        pwd = str(a.get("password") or "")
        resolved = bot_state._resolve_uid(u or aid)
        for k in {u, aid, resolved, bot_state.game_to_auth_id.get(resolved)}:
            if not k:
                continue
            try:
                br_engine.cancel_matches_for_uid(k)
            except Exception:
                pass
            if k in bot_state.account_workers:
                try:
                    bot_state.account_workers[k].cancel()
                except Exception:
                    pass
                bot_state.account_workers.pop(k, None)
        if u and pwd:
            task = asyncio.create_task(br_engine.account_loop_guest(
                u, pwd, region_override=reg, clan_override=clan, group_id=gid
            ))
            bot_state.account_workers[u] = task
            bot_state.update_status(resolved, "CONNECTING", 0)
            affected += 1
    bot_state.log(f"[SQUAD] Restarted squad #{gid} ({affected} bots)", "info")
    return affected


async def api_team_action(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
    try:
        body = await request.json()
        group_id = str(body.get("group_id") or "").strip()
        clan_id = str(body.get("clan_id") or "").strip()
        action = str(body.get("action") or "").strip().lower()
        if action not in ("pause", "resume", "toggle_pause", "restart"):
            return aiohttp.web.json_response({"ok": False, "error": "Invalid action"})
        users = load_users()
        target_teams = []
        for t in load_all_team_files():
            if not _user_team_filter(t, s, users):
                continue
            tgid = str(t.get("group_id") or t.get("clan_id") or "")
            tcid = str(t.get("clan_id") or "")
            if group_id and tgid == group_id:
                target_teams.append(t)
            elif not group_id and clan_id and tcid == clan_id:
                target_teams.append(t)
        if not target_teams:
            return aiohttp.web.json_response({"ok": False, "error": "Squad not found"})

        affected = 0
        for t in target_teams:
            accs = t.get("accounts", [])
            if action in ("pause", "resume", "toggle_pause"):
                if action == "toggle_pause":
                    all_paused = all(
                        bot_state.is_paused(str(a.get("uid") or a.get("account_id") or ""))
                        for a in accs
                    ) if accs else False
                    new_state = not all_paused
                else:
                    new_state = (action == "pause")
                for a in accs:
                    u = str(a.get("uid") or a.get("account_id") or "")
                    if u:
                        bot_state.toggle_pause(u, new_state)
                        affected += 1
            elif action == "restart":
                affected += _restart_team_accounts(t)
        return aiohttp.web.json_response({"ok": True, "affected": affected})
    except Exception as e:
        return aiohttp.web.json_response({"ok": False, "error": str(e)})


# ==================== ADDITIONAL USER & ADMIN APIS ====================
async def api_change_password(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if s.get("username") in ("__admin__", "__owner__"):
        return aiohttp.web.json_response({"ok": False, "error": "Admin/Owner passwords are configured via environment / server config"})
    body = await request.json()
    old_pw = str(body.get("old_password", "")).strip()
    new_pw = str(body.get("new_password", "")).strip()
    if not old_pw or not new_pw:
        return aiohttp.web.json_response({"ok": False, "error": "Password required"})
    if len(new_pw) < 4:
        return aiohttp.web.json_response({"ok": False, "error": "New password too short (min 4)"})
    with _DATA_LOCK:
        users = load_users()
        u = users.get(s["username"])
        if not u or u.get("password") != _hash_password(old_pw):
            return aiohttp.web.json_response({"ok": False, "error": "Incorrect current password"})
        u["password"] = _hash_password(new_pw)
        hist = u.setdefault("password_history", [])
        hist.append(time.time())
        u["password_history"] = hist[-20:]
        users[s["username"]] = u
        save_users(users)
    return aiohttp.web.json_response({"ok": True})


async def api_password_history(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if s.get("username") in ("__admin__", "__owner__"):
        return aiohttp.web.json_response({"ok": True, "history": []})
    users = load_users()
    u = users.get(s["username"]) or {}
    hist = sorted(u.get("password_history", []), reverse=True)
    return aiohttp.web.json_response({"ok": True, "history": hist[:20]})


async def serve_change_password(request):
    if not _buy_user(request):
        raise aiohttp.web.HTTPFound("/")
    path = os.path.join(TEMPLATES_DIR, "change_password.html")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return aiohttp.web.Response(text=f.read(), content_type="text/html", headers={"Cache-Control": "no-store"})
    return aiohttp.web.Response(text="change_password.html not found", content_type="text/plain", status=404)


async def api_squad_info(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    clan_id = str(request.rel_url.query.get("clan_id", "")).strip()
    group_id = str(request.rel_url.query.get("group_id", "")).strip()
    if not clan_id and not group_id:
        return aiohttp.web.json_response({"ok": False, "error": "clan_id or group_id is required"})
    users = load_users()
    bots = []
    token_cache = _load_token_cache()
    for t in load_all_team_files():
        if not _user_team_filter(t, s, users):
            continue
        tgid = str(t.get("group_id") or t.get("clan_id") or "")
        tcid = str(t.get("clan_id") or "")
        if group_id:
            if tgid != group_id:
                continue
        elif clan_id and tcid != clan_id:
            continue
        for a in t.get("accounts", []):
            auth_uid = str(a.get("uid", "")).strip()
            account_id = str(a.get("account_id", "")).strip()
            acc_info = bot_state.get_account(auth_uid) or bot_state.get_account(account_id)
            token = acc_info.get("token") or (token_cache.get(auth_uid) or {}).get("token") or a.get("jwt_token") or a.get("token") or ""
            nickname = acc_info.get("nickname") or a.get("nickname") or f"Ꭰᥲʀκ〆{auth_uid[-4:]}"
            bots.append({
                "nickname": nickname,
                "account_id": account_id or auth_uid,
                "auth_uid": auth_uid,
                "password": str(a.get("password", "")),
                "token": token,
                "level": int(acc_info.get("level") or a.get("level") or 2),
                "region": str(acc_info.get("region") or t.get("region") or "BD"),
            })
    return aiohttp.web.json_response({"ok": True, "clan_id": clan_id, "group_id": group_id, "bots": bots})


async def api_history(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Not logged in"})
    if s.get("username") in ("__admin__", "__owner__"):
        teams = load_all_team_files()
        rows = [
            {
                "guild_id": t.get("clan_id"),
                "clan_id": t.get("clan_id"),
                "count": t.get("count", len(t.get("accounts", []))),
                "region": t.get("region", "BD"),
                "at": t.get("created_at", 0),
            }
            for t in teams
        ]
        rows.sort(key=lambda g: g.get("at", 0), reverse=True)
        return aiohttp.web.json_response({"ok": True, "history": rows})
    users = load_users()
    u = users.get(s["username"], {})
    guilds = list(u.get("guilds", []))
    guilds.sort(key=lambda g: g.get("at", 0), reverse=True)
    user_teams = [t for t in load_all_team_files() if _user_team_filter(t, s, users)]
    for g in guilds:
        gid = str(g.get("clan_id") or g.get("guild_id", ""))
        g["current_bots"] = sum(len(t["accounts"]) for t in user_teams if str(t["clan_id"]) == gid)
    return aiohttp.web.json_response({"ok": True, "history": guilds})


async def api_notices(request):
    return aiohttp.web.json_response({
        "ok": True,
        "notices": [n for n in load_notices() if n.get("active", True)],
    })


_clan_info_cache: Dict[str, dict] = {}
_CLAN_CACHE_TTL = 8.0
_clan_match_refresh_ts: Dict[str, float] = {}
_CLAN_MATCH_REFRESH_COOLDOWN = 12.0
_clan_history_memo: Optional[dict] = None
_clan_history_memo_time: float = 0.0
_CLAN_HISTORY_MEMO_TTL = 5.0


async def _fast_refresh_clan_for_uid(uid: str):
    try:
        acc = bot_state.get_account(uid)
        cid = str(acc.get("clan_id") or "")
        reg = str(acc.get("region") or "BD").upper()
        if cid and cid.isdigit():
            now = time.time()
            if now - _clan_match_refresh_ts.get(cid, 0.0) < _CLAN_MATCH_REFRESH_COOLDOWN:
                return
            _clan_match_refresh_ts[cid] = now
            await fetch_clan_info_live(cid, region=reg, force=True)
    except Exception:
        pass


bot_state.on_match_complete_cb = _fast_refresh_clan_for_uid


def _load_clan_history() -> dict:
    global _clan_history_memo, _clan_history_memo_time
    with _CLAN_HIST_LOCK:
        now = time.time()
        if _clan_history_memo is not None and (now - _clan_history_memo_time) < _CLAN_HISTORY_MEMO_TTL:
            return _clan_history_memo
        if os.path.exists(CLAN_HISTORY_FILE):
            try:
                with open(CLAN_HISTORY_FILE, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if isinstance(d, dict):
                        _clan_history_memo = d
                        _clan_history_memo_time = now
                        return d
            except Exception:
                pass
        return {}


def _save_clan_history(data: dict) -> None:
    global _clan_history_memo, _clan_history_memo_time
    with _CLAN_HIST_LOCK:
        _clan_history_memo = data
        _clan_history_memo_time = time.time()
        try:
            tmp = CLAN_HISTORY_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, separators=(",", ":"))
            os.replace(tmp, CLAN_HISTORY_FILE)
        except Exception:
            pass


def _jwt_is_fresh(tok: str, server_time: Any = None, cached_at: Any = None) -> Tuple[bool, str]:
    try:
        parts = str(tok).split(".")
        if len(parts) < 2:
            return False, ""
        p = parts[1] + "=" * ((4 - len(parts[1]) % 4) % 4)
        claims = json.loads(base64.urlsafe_b64decode(p))
        exp = float(claims.get("exp") or 0)
        jreg = str(claims.get("lock_region") or claims.get("noti_region") or "").upper()
        try:
            st = float(server_time or 0)
            ca = float(cached_at or 0)
            if exp and st > 0 and ca > 0:
                est_server_now = st + max(0.0, time.time() - ca)
                if exp < est_server_now + 15:
                    return False, jreg
        except Exception:
            pass
        return True, jreg
    except Exception:
        return True, ""


def _pick_clan_auth_candidates(region: str = "BD") -> List[Tuple[str, str, int]]:
    reg = str(region or "BD").upper()
    default_url = _default_client_url(reg)
    raw_items = []
    for prio, src in enumerate((
        list(bot_state.account_credentials.values()),
        list(bot_state.accounts.values()),
        list(_load_token_cache().values()),
    )):
        for item in src:
            if isinstance(item, dict):
                tok = item.get("token") or item.get("jwt_token")
                if tok:
                    raw_items.append((
                        prio,
                        str(tok),
                        str(item.get("region") or "").upper(),
                        str(item.get("server_url") or ""),
                        item.get("server_time"),
                        item.get("cached_at") or item.get("updated_at"),
                    ))
    for t in load_all_team_files():
        treg = str(t.get("region") or "").upper()
        tcat = t.get("created_at")
        for a in t.get("accounts", []):
            tok = a.get("jwt_token") or a.get("token")
            if tok:
                raw_items.append((
                    3,
                    str(tok),
                    treg,
                    str(a.get("server_url") or ""),
                    a.get("server_time"),
                    tcat,
                ))

    same_region = []
    fallback = []
    seen = set()
    for prio, tok, ireg, isrv, st, ca in raw_items:
        ok, jreg = _jwt_is_fresh(tok, server_time=st, cached_at=ca)
        eff_reg = jreg or ireg or reg
        eff_url = _normalize_server_url(isrv or _default_client_url(eff_reg), eff_reg)
        key = (tok, eff_url)
        if key in seen:
            continue
        seen.add(key)
        entry = (tok, _normalize_server_url(isrv or default_url, reg) if eff_reg == reg else eff_url, int(st) if st and str(st).isdigit() else 0)
        if ok and eff_reg == reg:
            same_region.append(entry)
        elif eff_reg == reg:
            fallback.append(entry)
        elif ok:
            fallback.append(entry)
        else:
            fallback.append(entry)
    return same_region + fallback


def _pick_clan_auth(region: str = "BD") -> Tuple[str, str]:
    cands = _pick_clan_auth_candidates(region)
    if cands:
        return cands[0][0], cands[0][1]
    return "", _default_client_url(region)


def _extract_guild_main_info(raw_bytes: bytes, cid: str, default_region: str) -> Optional[Tuple[Dict[str, Any], Dict[str, int]]]:
    if not raw_bytes or len(raw_bytes) < 10:
        return None
    for off in (0, 64, 48, 32, 16):
        if len(raw_bytes) <= off + 6:
            continue
        chunk = raw_bytes[off:]
        try:
            resp_pb = infoClan_pb2.GuildInfoResponse()
            resp_pb.ParseFromString(chunk)
            gi = resp_pb.guildInfo
            if gi and (gi.clanName or gi.clanId):
                info = {
                    "clan_id": str(gi.clanId or cid),
                    "clan_name": str(gi.clanName or f"Guild {cid}"),
                    "captain_uid": int(gi.captainUid or 0),
                    "level": int(gi.clanLevel or 1),
                    "capacity": int(gi.capacity or 55),
                    "member_count": int(gi.memberNum or 0),
                    "slogan": str(gi.slogan or gi.description or ""),
                    "region": str(gi.region or default_region or "BD"),
                    "honor_points": int(gi.honorPoints or 0),
                    "total_glory": int(gi.totalActivity or 0),
                    "weekly_glory": int(gi.weeklyActivity or 0),
                    "next_reward_at": int(resp_pb.nextRewardAt or 0),
                }
                m_map: Dict[str, int] = {}
                for m in getattr(resp_pb, "members", []) or []:
                    muid = str(getattr(m.basicInfo, "uid", 0) or 0)
                    if muid and muid != "0":
                        m_map[muid] = int(getattr(m, "weeklyActivity", 0) or getattr(m, "contribution", 0) or getattr(m, "totalActivity", 0) or 0)
                return info, m_map
        except Exception:
            pass
    return None


async def fetch_clan_info_live(clan_id: str, region: str = "BD", force: bool = False) -> dict:
    cid = str(clan_id or "").strip()
    if not cid or not cid.isdigit():
        return {"ok": False, "clan_id": cid, "clan_name": f"Guild {cid}"}

    now = time.time()
    cached = _clan_info_cache.get(cid)
    if not force and cached and (now - cached.get("ts", 0)) < _CLAN_CACHE_TTL:
        return cached["data"]

    hist = _load_clan_history()
    ch = hist.setdefault(cid, {
        "initial_total_glory": None,
        "initial_weekly_glory": None,
        "started_at": now,
        "history": [],
        "last_info": {},
    })

    info_res: Dict[str, Any] = {}
    member_glory_map: Dict[str, int] = {}
    sync_ok = False
    cands = _pick_clan_auth_candidates(region)
    if cands:
        try:
            rel_ver, _, _ = await _get_version_config_cached(region)
            req_msg = infoClan_pb2.GuildReq()
            req_msg.guildId = int(cid)
            req_msg.garena = 1
            payload = AES.new(AES_KEY, AES.MODE_CBC, AES_IV).encrypt(pad(req_msg.SerializeToString(), AES.block_size))
            hc = _get_app_http_client()
            for tok, base_url, srv_t in cands[:4]:
                hdrs = {
                    "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
                    "Accept": "*/*",
                    "Accept-Encoding": "deflate, gzip",
                    "Authorization": f"Bearer {tok}",
                    "Content-Type": "application/x-www-form-urlencoded",
                    "X-GA": "v1 1",
                    "X-GA-SV": str(srv_t if srv_t > 0 else int(now)),
                    "ReleaseVersion": str(rel_ver or GenConfig.RELEASE_VER),
                    "X-Unity-Version": "2018.4.12f1",
                    "Host": base_url.replace("https://", "").replace("http://", "").split("/")[0],
                }
                try:
                    r = await hc.post(f"{base_url}/GetClanMainPageInfo", headers=hdrs, content=payload)
                    if r.status_code == 200 and r.content and len(r.content) >= 10:
                        parsed = _extract_guild_main_info(r.content, cid, region)
                        if parsed:
                            info_res, m_map = parsed
                            member_glory_map.update(m_map)
                            sync_ok = True
                    try:
                        rm = await hc.post(f"{base_url}/GetClanMembers", headers=hdrs, content=payload)
                        if rm.status_code == 200 and rm.content and len(rm.content) >= 6:
                            extracted = _extract_member_glory(rm.content)
                            if extracted:
                                member_glory_map.update(extracted)
                                sync_ok = True
                    except Exception:
                        pass
                    if sync_ok:
                        break
                except Exception:
                    continue
        except Exception:
            pass

    if sync_ok:
        ch["last_sync_ok"] = True
        ch["last_sync_at"] = int(now)

    if not info_res:
        info_res = dict(ch.get("last_info") or {})
        info_res.setdefault("clan_id", cid)
        info_res.setdefault("clan_name", f"Guild {cid}")
        info_res.setdefault("captain_uid", 0)
        info_res.setdefault("level", 1)
        info_res.setdefault("capacity", 55)
        info_res.setdefault("member_count", 0)
        info_res.setdefault("slogan", "")
        info_res.setdefault("region", str(region or "BD").upper())
        info_res.setdefault("honor_points", 0)
        info_res.setdefault("total_glory", 0)
        info_res.setdefault("weekly_glory", 0)
        info_res.setdefault("next_reward_at", 0)

    cur_t = int(info_res.get("total_glory", 0) or 0)
    cur_w = int(info_res.get("weekly_glory", 0) or 0)

    if sync_ok and (cur_t > 0 or cur_w > 0):
        if (not ch.get("initial_total_glory")) and cur_t > 0:
            ch["initial_total_glory"] = cur_t
        prev_init_w = int(ch.get("initial_weekly_glory") or 0)
        if not ch.get("weekly_baseline_locked"):
            resolved_w = _resolve_weekly_baseline(ch, cur_t, cur_w)
            ch["initial_weekly_glory"] = resolved_w
            ch["weekly_baseline_locked"] = True
        elif cur_w > 0 and prev_init_w > 0 and cur_w < prev_init_w:
            ch["initial_weekly_glory"] = cur_w

    init_t = int(ch.get("initial_total_glory") or 0)
    init_w = _resolve_weekly_baseline(ch, cur_t, cur_w)
    locked_w = bool(ch.get("weekly_baseline_locked"))
    total_gained = max(0, cur_t - init_t) if init_t > 0 else 0
    weekly_gained = max(0, cur_w - init_w) if (locked_w or init_w > 0 or (init_t > 0 and cur_t >= init_t)) else 0

    pts = list(ch.get("history") or [])
    last_pt = pts[-1] if pts else None
    should_append = (sync_ok or cur_t > 0 or cur_w > 0) and (
        last_pt is None
        or (now - float(last_pt.get("t", 0))) >= 45
        or last_pt.get("weekly_glory") != cur_w
        or last_pt.get("total_glory") != cur_t
    )
    if should_append:
        pts.append({
            "t": int(now),
            "time": datetime.now().strftime("%H:%M"),
            "total_glory": cur_t,
            "weekly_glory": cur_w,
            "weekly_gained": weekly_gained,
            "total_gained": total_gained,
        })
        if len(pts) > 40:
            pts = pts[-40:]
    ch["history"] = pts
    prev_li = ch.get("last_info") or {}
    if sync_ok or not prev_li or (cur_t > 0 or cur_w > 0):
        ch["last_info"] = info_res
    if member_glory_map:
        ch["member_glory"] = member_glory_map
        init_mg = ch.setdefault("initial_member_glory", {})
        for muid, mval in member_glory_map.items():
            if muid not in init_mg or (mval > 0 and init_mg.get(muid, 0) == 0):
                init_mg[muid] = int(mval)
    hist[cid] = ch
    _save_clan_history(hist)

    out = {
        "ok": True,
        **info_res,
        "initial_total_glory": init_t,
        "initial_weekly_glory": init_w,
        "weekly_baseline_locked": locked_w,
        "total_gained": total_gained,
        "weekly_gained": weekly_gained,
        "history": pts,
        "member_glory": ch.get("member_glory", {}),
        "sync_ok": bool(sync_ok or ch.get("last_sync_ok", False)),
        "updated_at": int(ch.get("last_sync_at") or 0),
    }
    _clan_info_cache[cid] = {
        "ts": now if sync_ok else (now - _CLAN_CACHE_TTL + 2.0),
        "data": out,
    }
    return out


async def api_clan_info(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
    clan_id = str(request.rel_url.query.get("clan_id", "")).strip()
    region = str(request.rel_url.query.get("region", "BD")).strip() or "BD"
    force = request.rel_url.query.get("refresh") in ("1", "true", "yes")
    is_adm, _, allowed_cids, _ = _user_allowed_ids(s)
    if not is_adm and clan_id not in allowed_cids:
        return aiohttp.web.json_response({"ok": False, "error": "Forbidden"}, status=403)
    data = await fetch_clan_info_live(clan_id, region=region, force=force)
    return aiohttp.web.json_response(data)


async def api_clan_reset_baseline(request):
    s = _current_user(request)
    if not s:
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=401)
    body = await request.json()
    cid = str(body.get("clan_id") or "").strip()
    region = str(body.get("region") or "BD").strip() or "BD"
    if not cid or not cid.isdigit():
        return aiohttp.web.json_response({"ok": False, "error": "Invalid clan_id"})
    is_adm, _, allowed_cids, _ = _user_allowed_ids(s)
    if not is_adm and cid not in allowed_cids:
        return aiohttp.web.json_response({"ok": False, "error": "Forbidden"}, status=403)
    live = await fetch_clan_info_live(cid, region=region, force=True)
    hist = _load_clan_history()
    ch = hist.get(cid, {})
    cur_t = int(live.get("total_glory") or (ch.get("last_info") or {}).get("total_glory") or 0)
    cur_w = int(live.get("weekly_glory") or (ch.get("last_info") or {}).get("weekly_glory") or 0)
    ch["initial_total_glory"] = cur_t
    ch["initial_weekly_glory"] = cur_w
    ch["weekly_baseline_locked"] = True
    ch["started_at"] = time.time()
    ch["initial_member_glory"] = {k: int(v) for k, v in (ch.get("member_glory") or {}).items()}
    hist[cid] = ch
    _save_clan_history(hist)
    _clan_info_cache.pop(cid, None)
    data = await fetch_clan_info_live(cid, region=region, force=False)
    return aiohttp.web.json_response(data)


# Admin & Owner Panel APIs (/admin-panel accepts both Admin26 and devloperDARK LEADER26)
async def api_admin_login(request):
    try:
        body = await request.json()
        pw = str(body.get("password", ""))
        if pw == OWNER_PASSWORD:
            role = "OWNER"
            uname = "__owner__"
            is_owner = True
        elif pw == ADMIN_PASSWORD:
            role = "ADMIN"
            uname = "__admin__"
            is_owner = False
        else:
            return aiohttp.web.json_response({"ok": False, "error": "Incorrect admin / owner password"})
        token = _make_session_token()
        _sessions[token] = {
            "username": uname,
            "is_admin": True,
            "is_owner": is_owner,
            "role": role,
            "created": time.time(),
        }
        _save_sessions()
        resp = aiohttp.web.json_response({"ok": True, "role": role, "is_owner": is_owner})
        resp.set_cookie("session", token, max_age=86400, httponly=True, samesite="Lax", path="/")
        return resp
    except Exception as e:
        return aiohttp.web.json_response({"ok": False, "error": str(e)})


async def api_owner_signup_credits(request):
    s = _current_user(request)
    if not s or not s.get("is_owner"):
        return aiohttp.web.json_response({"ok": False, "error": "Owner access required"}, status=403)
    if request.method == "POST":
        try:
            body = await request.json()
            raw_val = body.get("signup_credits")
            if raw_val is None or str(raw_val).strip() == "":
                return aiohttp.web.json_response({"ok": False, "error": "signup_credits value required"}, status=400)
            val = int(raw_val)
            if val < 0:
                return aiohttp.web.json_response({"ok": False, "error": "Credits cannot be negative"}, status=400)
            settings = load_settings()
            settings["signup_credits"] = val
            save_settings(settings)
            bot_state.log(f"[OWNER] New user signup credits updated to {val}", "success")
            return aiohttp.web.json_response({"ok": True, "signup_credits": val})
        except (TypeError, ValueError):
            return aiohttp.web.json_response({"ok": False, "error": "Invalid numeric value"}, status=400)
    return aiohttp.web.json_response({"ok": True, "signup_credits": get_signup_credits()})


async def api_admin_proxies(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"}, status=403)
    if request.method == "POST":
        try:
            body = await request.json()
            raw_proxies = str(body.get("proxies") or "")
            loaded = save_proxies_text(raw_proxies)
            bot_state.log(f"[ADMIN] Updated proxy list ({len(loaded)} active proxies)", "success")
            return aiohttp.web.json_response({"ok": True, "count": len(loaded), "proxies": get_proxies_text()})
        except Exception as e:
            return aiohttp.web.json_response({"ok": False, "error": str(e)})
    return aiohttp.web.json_response({
        "ok": True,
        "count": get_proxy_count(),
        "proxies": get_proxies_text(),
        "status": get_cooldown_status(),
    })


async def api_admin_create_coupon(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    credits = max(1, int(body.get("credits", 1)))
    count = max(1, min(20, int(body.get("count", 1))))
    with _DATA_LOCK:
        coupons = load_coupons()
        codes = []
        now_t = time.time()
        for _ in range(count):
            code = "DARK LEADER-" + secrets.token_hex(4).upper()
            coupons[code] = {"credits": credits, "created": now_t, "used_by": None}
            codes.append(code)
        save_coupons(coupons)
    return aiohttp.web.json_response({"ok": True, "code": codes[0], "codes": codes, "credits": credits, "count": len(codes)})


async def api_admin_coupons(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    out = [{"code": k, **v} for k, v in load_coupons().items()]
    out.sort(key=lambda x: x.get("created", 0), reverse=True)
    return aiohttp.web.json_response({"ok": True, "coupons": out})


async def api_admin_users(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    out = [
        {"username": k, "credits": v.get("credits", 0), "guilds": v.get("guilds", []), "created": v.get("created", 0)}
        for k, v in load_users().items()
    ]
    out.sort(key=lambda x: x.get("created", 0), reverse=True)
    return aiohttp.web.json_response({"ok": True, "users": out})


async def api_admin_add_credits(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    username = str(body.get("username", "")).strip().lower()
    amount = int(body.get("amount", 0))
    with _DATA_LOCK:
        users = load_users()
        if username not in users:
            return aiohttp.web.json_response({"ok": False, "error": "User not found"})
        users[username]["credits"] = users[username].get("credits", 0) + amount
        save_users(users)
        new_bal = users[username]["credits"]
    return aiohttp.web.json_response({"ok": True, "new_balance": new_bal})


async def api_admin_notices(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    return aiohttp.web.json_response({"ok": True, "notices": load_notices()})


async def api_admin_notice_create(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    title = str(body.get("title", "")).strip()
    msg = str(body.get("message", "")).strip()
    if not title or not msg:
        return aiohttp.web.json_response({"ok": False, "error": "Title and message required"})
    with _DATA_LOCK:
        notices = load_notices()
        notices.append({"id": secrets.token_hex(6), "title": title, "message": msg, "active": True, "created": time.time()})
        save_notices(notices)
    return aiohttp.web.json_response({"ok": True})


async def api_admin_notice_dismiss(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    nid = str(body.get("id", "")).strip()
    with _DATA_LOCK:
        save_notices([n for n in load_notices() if n.get("id") != nid])
    return aiohttp.web.json_response({"ok": True})


async def api_admin_stats(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    users = load_users()
    coupons = load_coupons()
    total_spent = sum(sum(int(g.get("count", 0) or 0) for g in u.get("guilds", [])) for u in users.values())
    accs = list(bot_state.accounts.values())
    online_bots = sum(
        1 for a in accs
        if not a.get("is_paused")
        and any(k in str(a.get("status", "")).upper() for k in ("ONLINE", "IN_MATCH", "SEARCHING", "IN_TEAM", "JOINING", "CONNECTING"))
    )
    active_matches = sum(int(a.get("active_matches", 0) or 0) for a in accs)
    clan_hist = _load_clan_history()
    live_weekly_glory = sum(int((ch.get("last_info") or {}).get("weekly_glory", 0) or 0) for ch in clan_hist.values())
    payload = {
        "ok": True,
        "role": s.get("role", "ADMIN"),
        "is_owner": bool(s.get("is_owner")),
        "total_users": len(users),
        "total_credits": sum(int(u.get("credits", 0)) for u in users.values()),
        "total_spent": total_spent,
        "total_coupons": len(coupons),
        "total_coupon_credits": sum(int(c.get("credits", 0)) for c in coupons.values()),
        "total_glory": live_weekly_glory or _load_glory(),
        "total_matches": bot_state.total_matches,
        "online_bots": online_bots,
        "total_bots": len(accs),
        "active_matches": active_matches,
        "generator_status": get_cooldown_status(),
    }
    if s.get("is_owner"):
        payload["signup_credits"] = get_signup_credits()
    return aiohttp.web.json_response(payload)


async def api_admin_coupon_delete(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    mode = str(body.get("mode") or "single").strip().lower()
    code = str(body.get("code") or "").strip().upper()
    with _DATA_LOCK:
        coupons = load_coupons()
        removed = 0
        if mode == "used":
            for k in [k for k, v in coupons.items() if v.get("used_by")]:
                del coupons[k]
                removed += 1
        elif code and code in coupons:
            del coupons[code]
            removed = 1
        else:
            return aiohttp.web.json_response({"ok": False, "error": "Coupon not found"})
        save_coupons(coupons)
    return aiohttp.web.json_response({"ok": True, "removed": removed})


async def api_admin_user_action(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    username = str(body.get("username") or "").strip().lower()
    action = str(body.get("action") or "").strip().lower()
    with _DATA_LOCK:
        users = load_users()
        if action == "create_user":
            pw = str(body.get("password") or "").strip()
            cr = max(0, int(body.get("credits", 0) or 0))
            if len(username) < 3 or not username.isalnum():
                return aiohttp.web.json_response({"ok": False, "error": "Username must be >=3 alphanumeric chars"})
            if username in ("admin", "owner"):
                return aiohttp.web.json_response({"ok": False, "error": "Reserved username"})
            if len(pw) < 4:
                return aiohttp.web.json_response({"ok": False, "error": "Password must be at least 4 characters"})
            if username in users:
                return aiohttp.web.json_response({"ok": False, "error": "Username already exists"})
            users[username] = {"password": _hash_password(pw), "credits": cr, "created": time.time(), "guilds": [], "is_admin": False}
            save_users(users)
            return aiohttp.web.json_response({"ok": True, "username": username, "credits": cr})
        if username not in users:
            return aiohttp.web.json_response({"ok": False, "error": "User not found"})
        if action == "set_credits":
            val = max(0, int(body.get("credits", 0)))
            users[username]["credits"] = val
            save_users(users)
            return aiohttp.web.json_response({"ok": True, "new_balance": val})
        if action == "reset_password":
            pw = str(body.get("password") or "").strip()
            if len(pw) < 4:
                return aiohttp.web.json_response({"ok": False, "error": "Password must be at least 4 characters"})
            users[username]["password"] = _hash_password(pw)
            save_users(users)
            return aiohttp.web.json_response({"ok": True})
        if action == "delete_user":
            if users[username].get("is_admin"):
                return aiohttp.web.json_response({"ok": False, "error": "Cannot delete admin/owner account"})
            del users[username]
            save_users(users)
            return aiohttp.web.json_response({"ok": True})
    return aiohttp.web.json_response({"ok": False, "error": "Invalid user action"})


async def api_admin_squads(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    return await api_teams(request)


async def api_admin_settings(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    if request.method == "POST":
        body = await request.json()
        if "max_concurrent_matches" in body:
            br_engine.MAX_CONCURRENT_MATCHES = max(0, int(body["max_concurrent_matches"]))
        if "match_idle_timeout" in body:
            br_engine.MATCH_IDLE_TIMEOUT = max(8.0, float(body["match_idle_timeout"]))
        if "match_search_timeout" in body:
            br_engine.MATCH_SEARCH_TIMEOUT = max(15.0, float(body["match_search_timeout"]))
        if "token_cache_ttl" in body:
            v = max(300, int(body["token_cache_ttl"]))
            br_engine.TOKEN_CACHE_TTL = v
            globals()["TOKEN_CACHE_TTL"] = v
        bot_state.log(
            f"[ADMIN] Engine updated: MaxConc={br_engine.MAX_CONCURRENT_MATCHES}, Idle={br_engine.MATCH_IDLE_TIMEOUT}s, Search={br_engine.MATCH_SEARCH_TIMEOUT}s",
            "info",
        )
    return aiohttp.web.json_response({
        "ok": True,
        "max_concurrent_matches": int(br_engine.MAX_CONCURRENT_MATCHES),
        "match_idle_timeout": float(br_engine.MATCH_IDLE_TIMEOUT),
        "match_search_timeout": float(br_engine.MATCH_SEARCH_TIMEOUT),
        "token_cache_ttl": int(br_engine.TOKEN_CACHE_TTL),
    })


async def api_admin_bulk_action(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    body = await request.json()
    action = str(body.get("action") or "").strip().lower()
    if action == "clear_logs":
        bot_state.logs = []
        return aiohttp.web.json_response({"ok": True, "message": "Logs cleared"})
    if action == "sync_guilds":
        teams = load_all_team_files()
        cids = {(str(t.get("clan_id") or ""), str(t.get("region") or "BD").upper()) for t in teams if t.get("clan_id")}
        if cids:
            await asyncio.gather(*(fetch_clan_info_live(c, region=r, force=True) for c, r in cids), return_exceptions=True)
        return aiohttp.web.json_response({"ok": True, "synced": len(cids)})
    if action in ("pause_all", "resume_all"):
        new_p = (action == "pause_all")
        for u in list(bot_state.accounts.keys()):
            bot_state.toggle_pause(u, new_p)
        return aiohttp.web.json_response({"ok": True, "paused": new_p, "affected": len(bot_state.accounts)})
    if action == "restart_all":
        teams = load_all_team_files()
        restarted = sum(_restart_team_accounts(t) for t in teams)
        return aiohttp.web.json_response({"ok": True, "restarted": restarted, "squads": len(teams)})
    return aiohttp.web.json_response({"ok": False, "error": "Invalid bulk action"})


async def api_admin_logs(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    logs = list(bot_state.logs[-150:])
    return aiohttp.web.json_response({"ok": True, "logs": logs})


async def api_admin_history(request):
    s = _current_user(request)
    if not s or not s.get("is_admin"):
        return aiohttp.web.json_response({"ok": False, "error": "Unauthorized"})
    users = load_users()
    rows = []
    for uname, u in users.items():
        for g in u.get("guilds", []):
            rows.append({
                "username": uname,
                "guild_id": g.get("clan_id") or g.get("guild_id"),
                "count": g.get("count"),
                "region": g.get("region", "BD"),
                "at": g.get("at", 0),
            })
    rows.sort(key=lambda x: x.get("at", 0), reverse=True)
    return aiohttp.web.json_response({"ok": True, "history": rows[:500]})


# ==================== PERIODIC HOUSEKEEPING (MULTI-DAY STABILITY) ====================
async def _remote_sync_loop():
    """Upload changed data files to the cloud store."""
    if not _REMOTE_ON:
        return
    while True:
        await asyncio.sleep(_REMOTE_INTERVAL)
        if not _REMOTE_READY:
            continue
        try:
            for rel, full in _data_files():
                with open(full, "rb") as f:
                    raw = f.read()
                h = hashlib.sha256(raw).hexdigest()
                if _REMOTE_LAST.get(rel) == h:
                    continue
                try:
                    text = raw.decode("utf-8")
                    json.loads(text)
                except Exception:
                    continue
                await asyncio.to_thread(_store_put, rel, text, h)
                _REMOTE_LAST[rel] = h
            _REMOTE_STATE["last_ok"] = time.time()
            _REMOTE_STATE["last_error"] = ""
        except Exception as e:
            _REMOTE_STATE["last_error"] = str(e)[:200]
            print(f"[CLOUD] sync error: {e}")


async def _housekeeping_loop():
    while True:
        try:
            await asyncio.sleep(120)
            now = time.time()
            # Prune expired login sessions (>7 days)
            for tok in list(_sessions.keys()):
                cr = float((_sessions.get(tok) or {}).get("created") or 0)
                if cr and (now - cr) > (86400 if (_sessions.get(tok) or {}).get("role") else SESSION_TTL):
                    _sessions.pop(tok, None)
                    _save_sessions()
            # Prune stale DNS entries
            for host in list(_APP_DNS_CACHE.keys()):
                if now >= _APP_DNS_CACHE[host][1]:
                    _APP_DNS_CACHE.pop(host, None)
            # Cap clan caches
            if len(_clan_info_cache) > 400:
                for k in list(_clan_info_cache.keys())[:-200]:
                    _clan_info_cache.pop(k, None)
            if len(_clan_match_refresh_ts) > 500:
                _clan_match_refresh_ts.clear()
            _prune_old_launches()
        except asyncio.CancelledError:
            break
        except Exception:
            pass


# ==================== WEB APPLICATION INITIALIZATION ====================
def create_web_app() -> aiohttp.web.Application:
    app = aiohttp.web.Application()
    app.on_cleanup.append(_cleanup_network_clients)

    app.router.add_get("/", serve_login)
    app.router.add_get("/login", serve_login)
    app.router.add_get("/dashboard", serve_dashboard)
    app.router.add_get("/index", serve_index)
    app.router.add_get("/admin-panel", serve_admin)
    app.router.add_get("/admin-panel/", serve_admin)
    app.router.add_get("/coupon-maker", serve_coupon_maker)
    app.router.add_get("/download", serve_download)
    app.router.add_get("/files/{name}", serve_apk_file)
    app.router.add_get("/buy", serve_buy)
    app.router.add_get("/glory-ai", serve_glory_ai)
    app.router.add_post("/api/user/ai/chat", api_glory_ai_chat)
    app.router.add_get("/about", serve_about)
    app.router.add_get("/privacy-policy", serve_privacy)
    app.router.add_get("/terms", serve_terms)
    app.router.add_get("/api/admin/storage", api_admin_storage)
    app.router.add_get("/api/admin/backup", api_admin_backup)
    app.router.add_post("/api/admin/restore", api_admin_restore)
    app.router.add_get("/api/admin/credit_price", api_admin_credit_price)
    app.router.add_post("/api/admin/credit_price", api_admin_credit_price)
    app.router.add_get("/api/admin/discounts", api_admin_discounts)
    app.router.add_post("/api/admin/discount/create", api_admin_discount_create)
    app.router.add_post("/api/admin/discount/delete", api_admin_discount_delete)
    app.router.add_post("/api/admin/discount/tiers", api_admin_discount_tiers)
    app.router.add_get("/api/user/buy/config", api_buy_config)
    app.router.add_get("/api/user/buy/history", api_buy_history)
    app.router.add_post("/api/user/buy/order", api_buy_order)
    app.router.add_post("/api/user/buy/verify", api_buy_verify)

    if os.path.exists(ASSETS_DIR):
        app.router.add_static("/assets/", ASSETS_DIR, name="assets")

    app.router.add_get("/api/ping", api_ping)
    app.router.add_get("/api/stats", api_stats)
    app.router.add_get("/api/state", api_state)
    app.router.add_get("/api/progress", api_progress)
    app.router.add_post("/api/logs/clear", api_logs_clear)

    app.router.add_post("/api/create_team", api_create_team)
    app.router.add_post("/api/account/add", api_account_add)
    app.router.add_post("/api/account/delete", api_account_delete)
    app.router.add_post("/api/account/refresh", api_account_refresh)
    app.router.add_post("/api/account/pause", api_account_pause)
    app.router.add_post("/api/account/pause_all", api_account_pause_all)
    app.router.add_post("/api/account/restart", api_account_restart)
    app.router.add_get("/api/teams", api_teams)
    app.router.add_post("/api/team/action", api_team_action)
    app.router.add_post("/api/team/delete", api_team_delete)
    app.router.add_get("/api/clan/info", api_clan_info)
    app.router.add_post("/api/clan/reset_baseline", api_clan_reset_baseline)

    app.router.add_post("/api/auth/register", api_register)
    app.router.add_post("/api/auth/login", api_login)
    app.router.add_post("/api/auth/logout", api_logout)
    app.router.add_get("/api/auth/me", api_me)
    app.router.add_post("/api/user/redeem", api_redeem)
    app.router.add_post("/api/user/start_guild", api_start_guild)
    app.router.add_post("/api/user/change_password", api_change_password)
    app.router.add_get("/api/user/password_history", api_password_history)
    app.router.add_get("/change-password", serve_change_password)
    app.router.add_get("/api/user/squad_info", api_squad_info)
    app.router.add_get("/api/user/history", api_history)
    app.router.add_get("/api/notices", api_notices)

    app.router.add_post("/api/admin/login", api_admin_login)
    app.router.add_get("/api/admin/owner/signup_credits", api_owner_signup_credits)
    app.router.add_post("/api/admin/owner/signup_credits", api_owner_signup_credits)
    app.router.add_get("/api/admin/proxies", api_admin_proxies)
    app.router.add_post("/api/admin/proxies", api_admin_proxies)
    app.router.add_post("/api/admin/coupon/create", api_admin_create_coupon)
    app.router.add_post("/api/admin/coupon/delete", api_admin_coupon_delete)
    app.router.add_get("/api/admin/coupons", api_admin_coupons)
    app.router.add_get("/api/admin/users", api_admin_users)
    app.router.add_post("/api/admin/user/action", api_admin_user_action)
    app.router.add_post("/api/admin/credits/add", api_admin_add_credits)
    app.router.add_get("/api/admin/notices", api_admin_notices)
    app.router.add_post("/api/admin/notice/create", api_admin_notice_create)
    app.router.add_post("/api/admin/notice/dismiss", api_admin_notice_dismiss)
    app.router.add_get("/api/admin/stats", api_admin_stats)
    app.router.add_get("/api/admin/history", api_admin_history)
    app.router.add_get("/api/admin/squads", api_admin_squads)
    app.router.add_get("/api/admin/settings", api_admin_settings)
    app.router.add_post("/api/admin/settings", api_admin_settings)
    app.router.add_post("/api/admin/bulk", api_admin_bulk_action)
    app.router.add_get("/api/admin/logs", api_admin_logs)

    return app


async def main():
    print_colored("========================================================", Colors.MAGENTA)
    print_colored("        D E V   A B I R   B R   G L O R Y               ", Colors.MAGENTA)
    print_colored("        Modern Web System - Free Fire Automation        ", Colors.CYAN)
    print_colored("========================================================", Colors.MAGENTA)

    app = create_web_app()
    print(f"[STORAGE] data folder: {DATA_DIR} | volume: {_STORAGE_PERSISTENT} | cloud: {_REMOTE_ON and _REMOTE_READY}")
    if not _STORAGE_PERSISTENT and not (_REMOTE_ON and _REMOTE_READY):
        print("[STORAGE] WARNING: no Railway Volume attached. User data WILL BE LOST on every redeploy. Add a Volume mounted at /data.")
    runner = aiohttp.web.AppRunner(app)
    await runner.setup()
    site = aiohttp.web.TCPSite(runner, WEB_HOST, WEB_PORT)
    await site.start()

    print_success(f"DARK LEADER GLORY Web Server Online -> http://localhost:{WEB_PORT}")
    print_info(f"User Portal      : http://localhost:{WEB_PORT}/")
    print_info(f"Guild Dashboard  : http://localhost:{WEB_PORT}/dashboard")
    print_info(f"Live Console     : http://localhost:{WEB_PORT}/index")
    print_info(f"Admin Panel      : http://localhost:{WEB_PORT}/admin-panel")

    housekeeping_task = asyncio.create_task(_housekeeping_loop())
    cloud_task = asyncio.create_task(_remote_sync_loop())

    existing_teams = load_all_team_files()
    if existing_teams:
        print_info(f"Auto-loading {len(existing_teams)} active squad teams from {TEAMS_DIR}...")
        for team in existing_teams:
            gid = team.get("group_id", "default")
            reg = team.get("region", "BD")
            clan = team.get("clan_id", "")
            owner_u = str(team.get("owner_username") or "").strip().lower()
            live_rel, live_cv, _ = await _get_version_config_cached(reg)
            for a in team.get("accounts", []):
                uid = str(a.get("uid"))
                pwd = str(a.get("password"))
                if uid and pwd and uid not in bot_state.account_workers:
                    ak_val = a.get("aes_ak")
                    if isinstance(ak_val, str) and ak_val:
                        try:
                            ak_val = bytes.fromhex(ak_val)
                        except Exception:
                            ak_val = AES_KEY
                    elif not isinstance(ak_val, (bytes, bytearray)):
                        ak_val = AES_KEY

                    iv_val = a.get("iv_i")
                    if isinstance(iv_val, str) and iv_val:
                        try:
                            iv_val = bytes.fromhex(iv_val)
                        except Exception:
                            iv_val = AES_IV
                    elif not isinstance(iv_val, (bytes, bytearray)):
                        iv_val = AES_IV

                    st_val = int(a.get("server_time") or time.time())
                    tok_val = a.get("jwt_token") or a.get("token")
                    f_addr = a.get("functional_addrs") or ("202.81.106.94:39699" if str(reg).upper() != "IND" else "")

                    cached_entry = {
                        "uid": uid,
                        "password": pwd,
                        "account_id": str(a.get("account_id") or uid),
                        "nickname": str(a.get("nickname") or f"Ꭰᥲʀκ〆{uid[-4:]}"),
                        "region": reg,
                        "level": int(a.get("level", 2) or 2),
                        "exp": int(a.get("exp", 48) or 48),
                        "likes": 0,
                        "token": tok_val,
                        "server_url": _normalize_server_url(a.get("server_url"), reg),
                        "functional_addrs": f_addr,
                        "informational_addrs": a.get("informational_addrs") or "202.81.106.13:39801",
                        "access_token": a.get("access_token"),
                        "auth_type": "guest",
                        "auth_uid": uid,
                        "auth_password": pwd,
                        "release_version": str(a.get("release_version") or live_rel),
                        "client_version": str(a.get("client_version") or live_cv),
                        "aes_ak": ak_val,
                        "iv_i": iv_val,
                        "server_time": st_val,
                    }
                    _is_team_tok_fresh = (time.time() - float(team.get("created_at") or 0)) < br_engine.TOKEN_CACHE_TTL
                    _existing_c = br_engine.cache_get(uid) or cache_get(uid)
                    if not cached_entry.get("access_token") and isinstance(_existing_c, dict) and _existing_c.get("access_token"):
                        cached_entry["access_token"] = _existing_c["access_token"]
                    if tok_val and cached_entry.get("access_token") and _is_team_tok_fresh and f_addr:
                        cache_set(uid, cached_entry)
                        br_engine.cache_set(uid, cached_entry)
                    bot_state.register_account(
                        uid=str(cached_entry["account_id"]),
                        nickname=cached_entry["nickname"],
                        region=reg,
                        level=cached_entry["level"],
                        exp=cached_entry["exp"],
                        likes=0,
                        token=tok_val,
                        auth_uid=uid,
                        group_id=gid,
                        clan_id=str(clan),
                        owner_username=owner_u,
                    )
                    bot_state.update_status(str(cached_entry["account_id"]), "CONNECTING", 0)

                    task = asyncio.create_task(br_engine.account_loop_guest(uid, pwd, region_override=reg, clan_override=clan, group_id=gid))
                    bot_state.account_workers[uid] = task
                    print_success(f"Autoloaded squad bot UID: {uid} | Clan: {clan}")
                    await asyncio.sleep(0.08)

    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        housekeeping_task.cancel()
        await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print_warning("DARK LEADER GLORY Web System stopped.")
