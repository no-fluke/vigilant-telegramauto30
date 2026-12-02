"""
scheduler.py — Auto-Update Scheduler for AppX Bot
Built on main.py's core functions. Topic-wise supergroup threads.

Commands: /addauto, /myautos, /delauto, /runnow

Flow:
  /addauto  → user picks api_domain, login, course, subjects,
              what to track (lectures/pdfs/quizzes/tests), supergroup,
              time in IST.
            → Bot auto-creates one supergroup topic per APPX TOPIC
              (not per subject) inside the chosen supergroup.
            → Saves everything to MongoDB.

  Scheduler → fires every minute, checks which autos are due (IST HH:MM match).
            → For each topic thread: fetches latest lectures, skips already-seen IDs,
              downloads & sends new items using the EXACT same captions as manual flow.

  /myautos  → lists all configured autos.
  /delauto  → delete entire auto or specific subjects.
  /runnow   → trigger immediately.

Captions used (identical to run_lecture_loop in main.py):
  Video → [🎥] `NNN) Title [quality]`\n<blockquote>Batch: CourseName</blockquote>\nExtracted by ➤ Brand
  PDF   → [📕] `NNN) Title.pdf`\n<blockquote>Batch: CourseName</blockquote>\nExtracted by ➤ Brand
  Quiz  → 📝 `Title`\n`N questions`\n`i/total` | Batch: CourseName
  Test  → 📝 `TestTitle`\n`N questions`\nSeries: SeriesName | Brand
"""


import os
import re
import asyncio
import logging
import random
import tempfile
import subprocess
import time
import functools
import aiohttp
from math import ceil
import requests

from datetime import datetime, timezone, timedelta
from pyromod import listen as _pyromod_listen  # patches Client with .listen()
from pyrogram import Client, filters, enums
from pyrogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
from pyrogram.errors import FloodWait
from pyrogram.handlers import MessageHandler, CallbackQueryHandler

from telethon import TelegramClient
from telethon.tl.types import InputPeerChannel, DocumentAttributeVideo
from telethon.errors import FloodWaitError

# Optional: older Telethon versions don't have these. Without them the bot just
# skips the "does this topic already exist in the group?" lookup.
try:
    from telethon.errors import BotMethodInvalidError
except ImportError:                                   # pragma: no cover
    class BotMethodInvalidError(Exception):
        pass
# The topic-list call moved between Telegram API versions:
#   new Telethon: telethon.tl.functions.messages.GetForumTopicsRequest(peer=…)
#   old Telethon: telethon.tl.functions.channels.GetForumTopicsRequest(channel=…)
_FT_PEER_ARG = "peer"
try:
    from telethon.tl.functions.messages import GetForumTopicsRequest
except ImportError:
    try:
        from telethon.tl.functions.channels import GetForumTopicsRequest
        _FT_PEER_ARG = "channel"
    except ImportError:                               # pragma: no cover
        GetForumTopicsRequest = None

import devgagantools
from devgagantools import fast_upload, progress_bar_str

HTML = enums.ParseMode.HTML   # shorthand used throughout this file

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from db import db
from vars import CREDIT, BOT_TOKEN, API_ID, API_HASH, OWNER

MAX_AUTOS_PER_USER = 100
IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger(__name__)

# Tracks active /runnow tasks so they can be cancelled cleanly on restart
_active_runnow_tasks: dict = {}


def _m():
    import sys
    # When run as `python main.py`, the module is registered as '__main__',
    # not 'main'. Doing `import main` would re-execute main.py and crash.
    return sys.modules.get('main') or sys.modules['__main__']


# ── MongoDB helpers ──────────────────────────────────────────────────────────

def _aw():
    return db.db["auto_watch"]

def _ensure_indexes():
    try:
        _aw().create_index(
            [("user_id", 1), ("auto_id", 1)], unique=True,
            name="auto_watch_identity"
        )
    except Exception:
        pass

def _next_auto_id(user_id: int):
    used = {doc["auto_id"] for doc in _aw().find({"user_id": user_id}, {"auto_id": 1})}
    for i in range(1, MAX_AUTOS_PER_USER + 1):
        if i not in used:
            return i
    return None

def _get_autos(user_id: int) -> list:
    return list(_aw().find({"user_id": user_id}, {"_id": 0}).sort("auto_id", 1))

def _get_auto(user_id: int, auto_id: int):
    return _aw().find_one({"user_id": user_id, "auto_id": auto_id}, {"_id": 0})

def _save_auto(doc: dict):
    _aw().update_one(
        {"user_id": doc["user_id"], "auto_id": doc["auto_id"]},
        {"$set": doc},
        upsert=True
    )

def _delete_auto(user_id: int, auto_id: int):
    _aw().delete_one({"user_id": user_id, "auto_id": auto_id})

def _mark_seen(user_id: int, auto_id: int, subj_id: str, topic_id: str,
               field: str, item_id: str):
    """
    Atomically add item_id to the seen-IDs list for a specific topic.
    Called immediately after a successful send so a crash never causes re-download.
    field is one of: last_lecture_ids, last_pdf_ids, last_quiz_ids
    """
    try:
        _aw().update_one(
            {"user_id": user_id, "auto_id": auto_id},
            {"$addToSet": {
                f"subjects.$[s].topics.$[t].{field}": item_id
            }},
            array_filters=[
                {"s.subject_id": subj_id},
                {"t.topic_id":   topic_id},
            ]
        )
    except Exception as e:
        logger.error(f"[Scheduler] _mark_seen failed uid={user_id} auto={auto_id} "
                     f"subj={subj_id} topic={topic_id} field={field} id={item_id}: {e}")

def _mark_test_seen(user_id: int, auto_id: int, subj_id: str, test_id: str):
    """Atomically add test_id to subject-level last_test_ids."""
    try:
        _aw().update_one(
            {"user_id": user_id, "auto_id": auto_id},
            {"$addToSet": {"subjects.$[s].last_test_ids": test_id}},
            array_filters=[{"s.subject_id": subj_id}]
        )
    except Exception as e:
        logger.error(f"[Scheduler] _mark_test_seen failed uid={user_id} auto={auto_id} "
                     f"subj={subj_id} test={test_id}: {e}")


def _persist_new_topic(user_id: int, auto_id: int, subj_id: str, topic_doc: dict):
    """Save a freshly created topic to MongoDB IMMEDIATELY. Without this the new
    thread only lives in memory until the end of the run, so a restart before
    that point makes the next run create the same topic again."""
    try:
        _aw().update_one(
            {"user_id": user_id, "auto_id": auto_id},
            {"$push": {"subjects.$[s].topics": topic_doc}},
            array_filters=[{
                "s.subject_id": subj_id,
                "s.topics.topic_id": {"$ne": topic_doc["topic_id"]},   # never twice
            }]
        )
    except Exception as e:
        logger.error(f"[Scheduler] _persist_new_topic failed auto={auto_id} "
                     f"subj={subj_id} topic={topic_doc.get('topic_id')}: {e}")


def _persist_ts_topic(user_id: int, auto_id: int, subj_id: str,
                      series_id: str, thread_id: int):
    """Same as above for test-series topics (subject-level ts_topic_map)."""
    if not series_id or "." in series_id or series_id.startswith("$"):
        return                                   # not a safe Mongo key
    try:
        _aw().update_one(
            {"user_id": user_id, "auto_id": auto_id},
            {"$set": {f"subjects.$[s].ts_topic_map.{series_id}": thread_id}},
            array_filters=[{"s.subject_id": subj_id}]
        )
    except Exception as e:
        logger.error(f"[Scheduler] _persist_ts_topic failed auto={auto_id} "
                     f"subj={subj_id} series={series_id}: {e}")


def _claimed_thread_ids(supergroup_id: int) -> set:
    """Every thread id already assigned to some auto in this supergroup."""
    claimed = set()
    try:
        for d in _aw().find({"supergroup_id": supergroup_id},
                            {"subjects.topics.topic_thread_id": 1,
                             "subjects.ts_topic_map": 1}):
            for sj in d.get("subjects", []):
                for t in sj.get("topics", []):
                    if t.get("topic_thread_id"):
                        claimed.add(int(t["topic_thread_id"]))
                for v in (sj.get("ts_topic_map") or {}).values():
                    if v:
                        claimed.add(int(v))
    except Exception as e:
        logger.error(f"[Scheduler] _claimed_thread_ids failed: {e}")
    return claimed


# ── Fresh login (non-interactive) ────────────────────────────────────────────

async def _fresh_login(session, api_base, phone, password):
    main = _m()
    headers = {**main.APPX_HEADERS, "content-type": "application/x-www-form-urlencoded"}
    for endpoint in [
        f"{api_base}/post/userLogin",
        f"{api_base}/post/userLogin?extra_details=0",
        f"{api_base}/api/v2/user/login",
    ]:
        try:
            async with session.post(
                endpoint, headers=headers,
                data={"email": phone, "phone": phone, "password": password,
                      "source": "website", "extra_details": "1"},
                timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                r = await resp.json(content_type=None)
                d = r.get("data") or {}
                token = d.get("token") or r.get("token", "")
                if token:
                    uid = str(d.get("userid") or d.get("user_id") or
                              main._extract_user_id_from_jwt(token) or "")
                    return token, uid
        except Exception:
            continue
    return None, None

async def _validate_token(session, api_base, token, appx_uid) -> bool:
    main = _m()
    hdr = main.make_headers(token, appx_uid)
    await _throttle(api_base)
    courses = await main.get_courses(session, api_base, appx_uid, hdr)
    return bool(courses)


# ── Thumbnail ────────────────────────────────────────────────────────────────

def _make_thumb(video_path: str):
    thumb = video_path + "_thumb.jpg"
    try:
        result = subprocess.run(
            ["ffmpeg", "-y", "-ss", "00:00:03", "-i", video_path,
             "-vframes", "1", "-vf", "scale=320:-1", "-q:v", "5", thumb],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30
        )
        if result.returncode == 0 and os.path.exists(thumb):
            return thumb
    except Exception:
        pass
    return None


def _get_video_duration(path: str) -> int:
    """Return video duration in seconds via ffprobe, or 0 on failure."""
    try:
        result = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", path],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30
        )
        return int(float(result.stdout.strip()))
    except Exception:
        return 0





# ── AppX API rate-limit helper ───────────────────────────────────────────────

# NOTE: main.py's api_get() has a 0.3s delay + 429 backoff, but that only
# throttles a single call site. It has no idea scheduler.py is about to fire
# the SAME kind of call for the next topic, the next subject, or another
# user's auto on the same AppX domain two seconds later. With many topics/
# subjects (the common "just checking, nothing new" case) those 0.3s gaps
# stack into a burst, which is what trips AppX's rate limit.
#
# Fix: a per-domain async throttle that every AppX list/metadata call goes
# through, so calls to the SAME api_base are spaced out no matter which
# topic, subject, or auto triggered them.

TOPIC_ITER_DELAY     = 1.0   # seconds between processing each topic/subject iteration
DOMAIN_DELAY_MIN     = 4.0   # randomized min seconds between ANY two AppX API calls to a domain
DOMAIN_DELAY_MAX     = 8.0   # randomized max seconds between ANY two AppX API calls to a domain

_domain_locks: dict = {}       # api_base -> asyncio.Lock
_domain_last_call: dict = {}   # api_base -> monotonic timestamp of last call

async def _throttle(api_base: str,
                     min_delay: float = DOMAIN_DELAY_MIN,
                     max_delay: float = DOMAIN_DELAY_MAX):
    """
    Serialize + space out every AppX API call (every "checking for new
    files" call) per domain, with a random 4-8s gap each time rather than
    a fixed one — a fixed delay is easy for rate limiting to still catch
    in a pattern, a jittered one isn't. Call this immediately before any
    main.get_*/fetch_*/resolve_video call.
    """
    lock = _domain_locks.setdefault(api_base, asyncio.Lock())
    async with lock:
        last     = _domain_last_call.get(api_base, 0.0)
        required = random.uniform(min_delay, max_delay)
        wait     = required - (time.monotonic() - last)
        if wait > 0:
            await asyncio.sleep(wait)
        _domain_last_call[api_base] = time.monotonic()


# ── Folder-based course support ───────────────────────────────────────────────
# Folder courses have no subjects/topics, so we map them onto the same shapes:
#   subject = top-level folder (a single wrapper like "Home" is skipped)
#   topic   = every folder that directly contains files (path shown as A › B)
# Everything downstream (threads, seen-IDs, captions) then works unchanged.

_folder_cache: dict = {}        # (api_base, course_id, folder_id) -> (ts, files)
_FOLDER_CACHE_TTL = 1800        # seconds


def _is_folder_item(x: dict) -> bool:
    return x.get("material_type") == "FOLDER"


def _mark_files(items: list) -> list:
    files = [x for x in items if not _is_folder_item(x)]
    for it in files:
        it["_folder"] = True
    return files


async def _folder_root(session, api_base, course_id, hdr,
                       throttle_first: bool = False):
    """Root listing, descending through single wrapper folders. -> (items, base_id)"""
    main    = _m()
    base_id = -1
    if throttle_first:
        await _throttle(api_base)
    data = await main.get_folder_contents(session, api_base, course_id, base_id, hdr, delay=False)
    while data:
        fs = [x for x in data if _is_folder_item(x)]
        fl = [x for x in data if not _is_folder_item(x)]
        if len(fs) == 1 and not fl:
            await _throttle(api_base)
            inner = await main.get_folder_contents(
                session, api_base, course_id, fs[0]["id"], hdr, delay=False)
            if not inner:
                break
            base_id, data = fs[0]["id"], inner
        else:
            break
    return data or [], base_id


async def _is_folder_course(session, api_base, course_id, hdr) -> bool:
    await _throttle(api_base)
    data = await _m().get_folder_contents(session, api_base, course_id, -1, hdr, delay=False)
    return bool(data)


async def _folder_subjects(session, api_base, course_id, hdr,
                           throttle_first: bool = False) -> list:
    main = _m()
    data, base_id = await _folder_root(
        session, api_base, course_id, hdr, throttle_first)
    subjects = [{"subjectid":     str(f["id"]),
                 "subject_name":  main._folder_name(f),
                 "_folder":       True}
                for f in data if _is_folder_item(f)]
    if any(not _is_folder_item(x) for x in data):
        subjects.append({"subjectid":    f"root:{base_id}",
                         "subject_name": "Course Files",
                         "_folder":      True})
    return subjects


async def _walk_folder(session, api_base, course_id, folder_id, hdr,
                       path: list, out: list, first_call: bool):
    main = _m()
    if not first_call:
        await _throttle(api_base)
    items = await main.get_folder_contents(session, api_base, course_id, folder_id, hdr, delay=False)
    files = _mark_files(items)
    if files:
        _folder_cache[(api_base, str(course_id), str(folder_id))] = (time.monotonic(), files)
        out.append({"topicid":    str(folder_id),
                    "topic_name": " › ".join(path) or "General",
                    "_folder":    True})
    for f in items:
        if _is_folder_item(f):
            await _walk_folder(session, api_base, course_id, f["id"], hdr,
                               path + [main._folder_name(f)], out, False)


async def _folder_topics(session, api_base, course_id, subject_id, hdr,
                         throttle_first: bool = False) -> list:
    """Topics of a folder-subject. Caches each folder's files so the lecture
    step does not have to list the same folder a second time."""
    if str(subject_id).startswith("root:"):
        return [{"topicid": str(subject_id), "topic_name": "Files", "_folder": True}]
    if throttle_first:
        await _throttle(api_base)
    out: list = []
    await _walk_folder(session, api_base, course_id, subject_id, hdr, [], out, True)
    return out


async def _folder_lectures(session, api_base, course_id, topic_id, hdr) -> list:
    main = _m()
    tid  = str(topic_id)
    if tid.startswith("root:"):
        base = int(tid.split(":", 1)[1])
        return _mark_files(
            await main.get_folder_contents(session, api_base, course_id, base, hdr, delay=False))
    cached = _folder_cache.pop((api_base, str(course_id), tid), None)
    if cached and time.monotonic() - cached[0] < _FOLDER_CACHE_TTL:
        return cached[1]
    return _mark_files(
        await main.get_folder_contents(session, api_base, course_id, tid, hdr, delay=False))


# ── Supergroup topic helpers ──────────────────────────────────────────────────

_handed_out_threads: set = set()   # threads given out in this process (not yet in DB)
# Lookup needs a Telethon that has GetForumTopicsRequest; flips to False if
# Telegram refuses the call for bots.
_topic_lookup_ok = GetForumTopicsRequest is not None
if not _topic_lookup_ok:
    logger.warning("[Scheduler] Installed Telethon has no GetForumTopicsRequest — "
                   "topic lookup disabled (upgrade telethon to enable it)")


async def _find_existing_topic(supergroup_id: int, full_name: str):
    """Return the id of a topic with this exact title that already exists in the
    group and is not assigned to another topic yet. None if there is none (or the
    lookup is not possible)."""
    global _topic_lookup_ok
    if not _topic_lookup_ok:
        return None
    try:
        tl  = await _get_tl_client()
        res = await tl(GetForumTopicsRequest(
            **{_FT_PEER_ARG: supergroup_id},
            offset_date=None, offset_id=0, offset_topic=0,
            limit=100, q=full_name))
    except BotMethodInvalidError:
        _topic_lookup_ok = False
        logger.warning("[Scheduler] Topic lookup not allowed for bots — "
                       "falling back to DB-only duplicate protection")
        return None
    except Exception as e:
        logger.warning(f"[Scheduler] Topic lookup failed ({e}) — creating new topic")
        return None

    taken   = _claimed_thread_ids(supergroup_id) | _handed_out_threads
    matches = sorted(
        t.id for t in getattr(res, "topics", [])
        if (getattr(t, "title", "") or "").strip() == full_name.strip()
        and t.id not in taken
    )
    return matches[0] if matches else None


async def _create_topic(supergroup_id: int, name: str):
    """Create a forum topic — but only if the group does not already have an
    unassigned topic with the same title (e.g. one created just before a restart)."""
    full_name = f"📚 {name}"
    existing  = await _find_existing_topic(supergroup_id, full_name)
    if existing:
        logger.info(f"[Scheduler] Reusing existing topic {existing} for '{name}'")
        _handed_out_threads.add(existing)
        return existing
    thread_id = await _create_topic_raw(supergroup_id, name)
    if thread_id:
        _handed_out_threads.add(thread_id)
    return thread_id


# Telegram rate-limits createForumTopic hard (HTTP 429 "retry after N").
# 1) every creation waits a random 5-10 s after the previous one, and
# 2) a 429 is waited out (retry_after + a little) and retried, not given up on.
_TOPIC_GAP_RANGE      = (5, 10)     # seconds between two topic creations
_TOPIC_MAX_ATTEMPTS   = 6
_topic_create_lock    = asyncio.Lock()
_last_topic_created_at = 0.0


def _post_create_topic(supergroup_id: int, name: str) -> dict:
    return requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/createForumTopic",
        json={"chat_id": supergroup_id, "name": f"📚 {name}"},
        timeout=15
    ).json()


async def _create_topic_raw(supergroup_id: int, name: str):
    global _last_topic_created_at
    async with _topic_create_lock:            # one creation at a time, bot-wide
        gap  = random.uniform(*_TOPIC_GAP_RANGE)
        wait = _last_topic_created_at + gap - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)

        try:
            for attempt in range(1, _TOPIC_MAX_ATTEMPTS + 1):
                try:
                    r = await asyncio.to_thread(_post_create_topic, supergroup_id, name)
                except Exception as e:
                    logger.error(f"[Scheduler] Topic creation error: {e}")
                    await asyncio.sleep(random.uniform(*_TOPIC_GAP_RANGE))
                    continue

                if r.get("ok"):
                    return r["result"]["message_thread_id"]

                if r.get("error_code") == 429:
                    retry_after = int((r.get("parameters") or {}).get("retry_after", 20))
                    pause = retry_after + random.uniform(2, 5)
                    logger.warning(
                        f"[Scheduler] Topic creation rate-limited — waiting "
                        f"{pause:.0f}s (attempt {attempt}/{_TOPIC_MAX_ATTEMPTS})")
                    await asyncio.sleep(pause)
                    continue

                logger.error(f"[Scheduler] Topic creation failed: {r}")
                return None                   # real error (permissions etc.) — don't retry

            logger.error(f"[Scheduler] Topic creation gave up after "
                         f"{_TOPIC_MAX_ATTEMPTS} attempts: '{name}'")
            return None
        finally:
            _last_topic_created_at = time.monotonic()

async def _delete_topic(supergroup_id: int, thread_id: int):
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/deleteForumTopic",
            json={"chat_id": supergroup_id, "message_thread_id": thread_id},
            timeout=10
        )
    except Exception:
        pass


async def _get_or_create_topic(supergroup_id: int, name: str,
                                topic_map: dict, map_key: str):
    """
    FIX #duplicate-threads: return existing thread_id from topic_map if
    already created, otherwise create a new one and store it in the map.
    Prevents duplicate Telegram topics on every scheduler run.
    """
    existing = topic_map.get(str(map_key))
    if existing:
        return existing
    thread_id = await _create_topic(supergroup_id, name)
    if thread_id:
        topic_map[str(map_key)] = thread_id
    return thread_id


# ── Telethon client for uploads ──────────────────────────────────────────────
# Telethon resolves peer IDs automatically — no peer cache needed.
# Used ONLY for send_video / send_document in _send_to_topic.
# The Pyrogram bot (passed as `bot`) is still used for all commands/messages.

_tl_client: TelegramClient = None

async def _get_tl_client() -> TelegramClient:
    """Return a connected Telethon bot client, creating it if needed."""
    global _tl_client
    if _tl_client is None:
        _tl_client = TelegramClient(
            "scheduler_uploader", API_ID, API_HASH,
            connection_retries=5,
        )
        await _tl_client.start(bot_token=BOT_TOKEN)
        logger.info("[Scheduler] Telethon upload client started")
    elif not _tl_client.is_connected():
        await _tl_client.connect()
        logger.info("[Scheduler] Telethon upload client reconnected")
    return _tl_client


# ── Progress message helpers (mirrors main.py safe_progress_edit) ─────────────

async def _safe_progress_edit(bot, chat_id: int, msg, text: str, **kwargs):
    """
    Edit a progress message.  If it was deleted, send a new one and return it
    so the caller can keep updating it — identical pattern to main.py.
    """
    try:
        await msg.edit_text(text, **kwargs)
        return msg
    except Exception:
        try:
            await msg.delete()
        except Exception:
            pass
        try:
            new_msg = await bot.send_message(chat_id, text, **kwargs)
            return new_msg
        except Exception as e:
            logger.error(f"[Scheduler] _safe_progress_edit send failed: {e}")
            return msg


def _fmt_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.1f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / (1024**2):.1f} MB"
    return f"{size_bytes / (1024**3):.2f} GB"


def _make_progress_bar(current: int, total: int, width: int = 10) -> str:
    if total <= 0:
        return "░" * width
    filled = int(width * current / total)
    return "█" * filled + "░" * (width - filled)


# ── Large-video splitting (Telegram bot upload limit is 2000 MiB) ─────────────

_TG_MAX_BYTES     = 2000 * 1024 * 1024   # anything above this cannot be uploaded
_SPLIT_PART_BYTES = 1900 * 1024 * 1024   # target size per part (safety margin)


def _split_video_sync(file_path: str, _depth: int = 0) -> list:
    """Split a video into parts below the upload limit with ffmpeg (-c copy, no
    re-encode). Returns the sorted list of part paths, or [] on failure."""
    base, ext = os.path.splitext(file_path)
    ext       = ext or ".mp4"
    folder    = os.path.dirname(file_path) or "."
    prefix    = os.path.basename(base) + "_part"

    # Remove leftovers from an earlier failed run
    for f in os.listdir(folder):
        if f.startswith(prefix) and f.endswith(ext):
            try:
                os.remove(os.path.join(folder, f))
            except OSError:
                pass

    try:
        size  = os.path.getsize(file_path)
        probe = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", file_path],
            capture_output=True, text=True, timeout=60,
        )
        total_dur = float(probe.stdout.strip() or 0)
    except Exception as e:
        logger.error(f"[Scheduler] split probe failed: {e}")
        return []
    if total_dur <= 0:
        return []

    n_parts = max(2, ceil(size / _SPLIT_PART_BYTES))
    seg_sec = max(1, ceil(total_dur / n_parts))

    res = subprocess.run(
        ["ffmpeg", "-y", "-i", file_path, "-c", "copy", "-map", "0",
         "-f", "segment", "-segment_time", str(seg_sec),
         "-reset_timestamps", "1", f"{base}_part%03d{ext}"],
        capture_output=True, text=True,
    )
    if res.returncode != 0:
        logger.error(f"[Scheduler] split ffmpeg failed: {res.stderr[-500:]}")
        return []

    parts = sorted(
        os.path.join(folder, f) for f in os.listdir(folder)
        if f.startswith(prefix) and f.endswith(ext)
    )

    # Keyframe cuts can overshoot — split again any part that is still too big
    final = []
    for part in parts:
        if os.path.getsize(part) > _TG_MAX_BYTES and _depth < 2:
            sub = _split_video_sync(part, _depth + 1)
            if sub:
                os.remove(part)
                final.extend(sub)
                continue
        final.append(part)
    return final


async def _send_video_in_parts(bot, supergroup_id, topic_id, file_path, caption,
                               display_name, progress_chat_id, progress_title):
    """Split an oversized video and upload every part. True only if ALL parts sent."""
    size      = os.path.getsize(file_path)
    split_msg = None
    if progress_chat_id:
        try:
            split_msg = await bot.send_message(
                progress_chat_id,
                f"✂️ <b>File is {_fmt_size(size)} — splitting into parts…</b>\n"
                f"<code>{(display_name or os.path.basename(file_path))[:50]}</code>",
                parse_mode=HTML
            )
        except Exception:
            pass

    parts = await asyncio.to_thread(_split_video_sync, file_path)

    if split_msg:
        try:
            await split_msg.delete()
        except Exception:
            pass

    if not parts:
        logger.error(f"[Scheduler] Splitting failed for {file_path}")
        if progress_chat_id:
            try:
                await bot.send_message(
                    progress_chat_id,
                    f"❌ <b>Splitting failed:</b> <code>{(display_name or '')[:50]}</code>",
                    parse_mode=HTML
                )
            except Exception:
                pass
        return False

    stem, ext = os.path.splitext(display_name or os.path.basename(file_path))
    total     = len(parts)
    all_ok    = True
    for idx, part in enumerate(parts, start=1):
        ok = await _send_to_topic(
            bot, supergroup_id, topic_id, part,
            f"{caption}\n\n📦 <b>Part {idx}/{total}</b>",
            is_video=True,
            display_name=f"{stem}_part{idx:03d}{ext}",
            progress_chat_id=progress_chat_id,
            progress_title=f"{progress_title or stem[:40]} (Part {idx}/{total})",
        )
        try:
            os.remove(part)
        except OSError:
            pass
        if not ok:
            all_ok = False
            for rest in parts[idx:]:          # clean up parts we won't send
                try:
                    os.remove(rest)
                except OSError:
                    pass
            break
    return all_ok


# ── Send file to topic WITH progress ─────────────────────────────────────────

async def _send_to_topic(bot, supergroup_id, topic_id, file_path, caption,
                         is_video=False, display_name="",
                         progress_chat_id: int = None,
                         progress_title: str = ""):
    """
    Send a file to a supergroup forum topic.

    Strategy:
      1. devgagantools.fast_upload() — parallel MTProto upload via Telethon,
         gives real multi-MB/s speeds instead of the 0.2 MB/s single-connection cap.
      2. Telethon tl.send_file() with the returned InputFile handle — Telethon
         resolves peer IDs from integer automatically, so no PeerIdInvalid ever.

    Progress bar is shown to the user via the Pyrogram bot (progress_chat_id).
    """
    if not file_path or not os.path.exists(file_path):
        return False
    if not display_name:
        display_name = os.path.basename(file_path)

    # Videos above Telegram's limit are split and sent as parts
    if is_video and os.path.getsize(file_path) > _TG_MAX_BYTES:
        return await _send_video_in_parts(
            bot, supergroup_id, topic_id, file_path, caption,
            display_name, progress_chat_id, progress_title)

    file_size  = os.path.getsize(file_path)
    thumb_path = _make_thumb(file_path) if is_video else None
    prog_msg   = None

    # ── Initial progress message ──────────────────────────────────────────
    if progress_chat_id:
        label = progress_title or display_name[:50]
        try:
            prog_msg = await bot.send_message(
                progress_chat_id,
                f"📤 <b>Uploading…</b>\n<code>{label}</code>\n"
                f"📦 Size: {_fmt_size(file_size)}",
                parse_mode=HTML
            )
        except Exception:
            pass

    try:
        tl = await _get_tl_client()

        # ── Progress state shared between fast_upload callback and edit loop ──
        _progress_state = [0, file_size]  # [done, total]
        _start          = [time.time()]

        def _pgbar(done, total):
            bar   = _make_progress_bar(done, total)
            pct   = done * 100 // total if total else 0
            speed = done / max(time.time() - _start[0], 0.1) / (1024 * 1024)
            return (
                f"📤 <b>Uploading…</b>\n"
                f"<code>{display_name[:45]}</code>\n"
                f"[{bar}] {pct}%\n"
                f"{_fmt_size(done)} / {_fmt_size(total)} @ {speed:.1f} MB/s"
            )

        # FIX #progress-not-showing: fast_upload skips progress_bar_function
        # entirely when reply=None. Instead we use Telethon's native
        # progress_callback on send_file which always fires, and update
        # _progress_state from it so the async edit_loop can render it.
        def _tl_progress(done, total):
            _progress_state[0] = done
            _progress_state[1] = total

        # Background task: edits the Pyrogram message every 3 s.
        # Runs during both fast_upload (upload phase) and tl.send_file (send phase).
        async def _edit_loop():
            nonlocal prog_msg
            while True:
                await asyncio.sleep(3)
                if prog_msg and progress_chat_id:
                    try:
                        done  = _progress_state[0]
                        total = _progress_state[1]
                        if total > 0 and done > 0:
                            prog_msg = await _safe_progress_edit(
                                bot, progress_chat_id, prog_msg,
                                _pgbar(done, total), parse_mode=HTML
                            )
                    except Exception:
                        pass

        # Wrapper for fast_upload's progress_bar_function — also updates state
        # so the edit_loop shows something even if fast_upload does call it.
        def _pgbar_with_state(done, total):
            _progress_state[0] = done
            _progress_state[1] = total
            return _pgbar(done, total)

        # Start background edit loop — covers both upload and send phases
        edit_task = asyncio.create_task(_edit_loop())

        try:
            # ── FAST UPLOAD via devgagantools parallel MTProto ────────────
            uploaded_file = await fast_upload(
                client=tl,
                file_location=file_path,
                reply=None,                        # we handle progress ourselves
                name=display_name,
                progress_bar_function=_pgbar_with_state,
                user_id=progress_chat_id,
            )
        finally:
            edit_task.cancel()
            try:
                await edit_task
            except asyncio.CancelledError:
                pass

        logger.info(f"[Scheduler] Fast upload done: {display_name} ({_fmt_size(file_size)})")

        # ── Compute video duration once, before the retry loop ───────────
        # FIX #pdf-fail: computing _duration inside the loop and passing
        # attributes=None / duration=None explicitly to tl.send_file caused
        # Telethon to strip all auto-generated document attributes, which
        # broke the uploaded file's media-type declaration and made Telegram
        # reject subsequent sends (including PDFs that share the same client).
        # Solution: compute duration once outside the loop; never pass
        # attributes or duration when their value would be None/0.
        _duration  = _get_video_duration(file_path) if is_video else 0
        _vid_attrs = (
            [DocumentAttributeVideo(
                duration=_duration,
                w=1280,
                h=720,
                supports_streaming=True,
            )]
            if is_video and _duration
            else []          # empty list → Telethon uses its own defaults
        )

        # Reset progress state for the send phase so the edit loop shows it
        _progress_state[0] = 0
        _progress_state[1] = file_size
        _start[0]          = time.time()
        edit_task = asyncio.create_task(_edit_loop())

        try:
            # ── Send via Telethon using the uploaded file handle ──────────
            # Telethon resolves supergroup_id (int) automatically — no PeerIdInvalid.
            sent_ok = False
            for attempt in range(4):
                try:
                    if is_video:
                        send_kwargs = dict(
                            caption=caption,
                            parse_mode="html",
                            reply_to=topic_id,
                            supports_streaming=True,
                            thumb=thumb_path,
                            video_note=False,
                            # FIX: only pass duration/attributes when we have real values
                            **({"duration": _duration} if _duration else {}),
                            **({"attributes": _vid_attrs} if _vid_attrs else {}),
                        )
                        await tl.send_file(
                            supergroup_id,
                            uploaded_file,
                            progress_callback=_tl_progress,  # FIX #progress-not-showing
                            **send_kwargs,
                        )
                    else:
                        await tl.send_file(
                            supergroup_id,
                            uploaded_file,
                            caption=caption,
                            parse_mode="html",
                            reply_to=topic_id,
                            force_document=True,
                            progress_callback=_tl_progress,  # FIX #progress-not-showing
                        )
                    logger.info(f"[Scheduler] Sent to topic: {display_name}")
                    sent_ok = True
                    break

                except FloodWaitError as fw:
                    logger.warning(f"[Scheduler] FloodWait {fw.seconds}s on send attempt {attempt+1}")
                    await asyncio.sleep(fw.seconds + 2)
                except Exception as e:
                    logger.error(f"[Scheduler] Send error attempt {attempt+1}: {e}")
                    await asyncio.sleep(5)
        finally:
            edit_task.cancel()
            try:
                await edit_task
            except asyncio.CancelledError:
                pass

        if not sent_ok:
            raise RuntimeError("send_file failed after 4 attempts")

        # ── Done ──────────────────────────────────────────────────────────
        # Just clean up the progress message instead of posting a final
        # "✅ Uploaded: ..." line — the file landing in the topic is enough.
        if prog_msg:
            try:
                await prog_msg.delete()
            except Exception:
                pass
        return True

    except Exception as e:
        logger.error(f"[Scheduler] _send_to_topic error: {e}")
        if prog_msg:
            try:
                await prog_msg.edit_text(
                    f"❌ <b>Upload failed:</b> <code>{display_name[:50]}</code>\n{e}"
                )
            except Exception:
                pass
        return False
    finally:
        if thumb_path and os.path.exists(thumb_path):
            try:
                os.remove(thumb_path)
            except Exception:
                pass


# ════════════════════════════════════════════════════════════════════════════
#  CORE AUTO-UPDATE JOB
# ════════════════════════════════════════════════════════════════════════════

async def _run_auto_update(bot, doc):
    main      = _m()
    user_id   = doc["user_id"]
    auto_id   = doc["auto_id"]
    api_base  = doc["api_base"]
    course_id = str(doc["course_id"])
    cname     = doc.get("course_name", "Course")
    sg_id     = doc["supergroup_id"]
    brand     = doc.get("brand", CREDIT)

    phone    = doc.get("phone", "")
    password = doc.get("password", "")
    token    = doc.get("appx_token", "")
    appx_uid = doc.get("appx_user_id", "")

    track_lec   = doc.get("track_lectures",  True)
    track_pdf   = doc.get("track_pdfs",      True)
    track_quiz  = doc.get("track_quizzes",   True)
    track_tests = doc.get("track_tests",     True)
    prefer_q    = doc.get("prefer_quality",  "720p")
    is_folder   = bool(doc.get("is_folder", False))

    tmp_dir = os.path.join(tempfile.gettempdir(), "auto_dl")
    os.makedirs(tmp_dir, exist_ok=True)

    # ── Send job-start progress message to user ───────────────────────────
    prog_msg = None
    try:
        prog_msg = await bot.send_message(
            user_id,
            f"<blockquote><b>🤖 Auto #{auto_id} — {cname}</b>\n"
            f"🔄 Checking for new content…</blockquote>",
            parse_mode=HTML
        )
    except Exception as e:
        logger.error(f"[Scheduler] Could not send start message to user {user_id}: {e}")

    async with aiohttp.ClientSession() as session:

        # ── Token check / refresh ────────────────────────────────────────
        token_ok = False
        if token and appx_uid:
            token_ok = await _validate_token(session, api_base, token, appx_uid)

        if not token_ok:
            if phone and password:
                token, appx_uid = await _fresh_login(session, api_base, phone, password)
                if token:
                    token_ok = True
                    _aw().update_one(
                        {"user_id": user_id, "auto_id": auto_id},
                        {"$set": {"appx_token": token, "appx_user_id": appx_uid}}
                    )
            if not token_ok:
                logger.warning(f"[Scheduler] Re-login failed — auto #{auto_id} paused")
                _aw().update_one(
                    {"user_id": user_id, "auto_id": auto_id},
                    {"$set": {"is_active": False}}
                )
                try:
                    await bot.send_message(
                        user_id,
                        f"⚠️ <b>Auto #{auto_id} — Login Failed!</b>\n\n"
                        f"Could not log in to <code>{api_base}</code>.\n"
                        f"Auto #{auto_id} has been <b>paused</b>.\n"
                        f"Use /addauto to create a new one."
                    )
                except Exception:
                    pass
                if prog_msg:
                    try:
                        await prog_msg.delete()
                    except Exception:
                        pass
                return

        hdr = main.make_headers(token, appx_uid)
        updated_subjects = []
        total_new = 0

        # ── Discover newly-added AppX subjects for this course ────────────
        # /addauto only snapshots the subjects picked at setup time. If AppX
        # adds a whole new subject afterwards, silently auto-adding it would
        # spam a bunch of new topic threads the owner never asked for — so
        # instead we just ask, once per subject, via inline Yes/No buttons.
        # The button handler (_on_subject_decision) does the actual adding;
        # this block only detects + prompts, it never blocks the scheduler.
        tracked_subject_ids = {str(s["subject_id"]) for s in doc.get("subjects", [])}
        pending_subjects    = doc.get("pending_subjects", {}) or {}
        skipped_subject_ids = {str(x) for x in (doc.get("skipped_subjects", []) or [])}

        await _throttle(api_base)
        try:
            if is_folder:
                live_subjects = await _folder_subjects(session, api_base, course_id, hdr)
            else:
                live_subjects = await main.get_subjects(session, api_base, course_id, hdr)
        except Exception as e:
            logger.error(f"[Scheduler] get_subjects failed auto={auto_id}: {e}")
            live_subjects = []

        newly_pending = {}
        for s in live_subjects or []:
            s_id = str(s.get("id") or s.get("subjectid") or s.get("subject_id", ""))
            s_name = s.get("subject_name") or s.get("name") or "Subject"
            if (not s_id or s_id in tracked_subject_ids
                    or s_id in pending_subjects or s_id in skipped_subject_ids):
                continue
            newly_pending[s_id] = {"subject_name": s_name}

        if newly_pending:
            pending_subjects.update(newly_pending)
            _aw().update_one(
                {"user_id": user_id, "auto_id": auto_id},
                {"$set": {"pending_subjects": pending_subjects}}
            )
            for s_id, info in newly_pending.items():
                try:
                    await bot.send_message(
                        user_id,
                        f"🆕 <b>Auto #{auto_id} — {cname}</b>\n"
                        f"New subject found: <b>{info['subject_name']}</b>\n\n"
                        f"Add it to this auto-update?",
                        parse_mode=HTML,
                        reply_markup=InlineKeyboardMarkup([[
                            InlineKeyboardButton(
                                "✅ Yes, add it",
                                callback_data=f"autosubj_add:{auto_id}:{s_id}"
                            ),
                            InlineKeyboardButton(
                                "🚫 No, skip",
                                callback_data=f"autosubj_skip:{auto_id}:{s_id}"
                            ),
                        ]])
                    )
                except Exception as e:
                    logger.error(f"[Scheduler] Could not send new-subject prompt: {e}")

        for subj in doc.get("subjects", []):
            subj_id   = str(subj["subject_id"])
            subj_name = subj["subject_name"]
            updated_topics = []

            ts_topic_map = subj.get("ts_topic_map", {})

            # ── Discover newly-added AppX topics for this subject ─────────
            # /addauto only snapshots the topics that existed at setup time.
            # If AppX adds a new topic to this subject afterwards, it's
            # otherwise never seen. Each run, diff the live topic list
            # against what's stored and auto-create a thread + tracking
            # doc for anything new, so it joins the loop below right away.
            known_topic_ids = {str(t["topic_id"]) for t in subj.get("topics", [])}
            await _throttle(api_base)
            try:
                if is_folder:
                    live_topics = await _folder_topics(
                        session, api_base, course_id, subj_id, hdr)
                else:
                    live_topics = await main.get_topics(
                        session, api_base, course_id, subj_id, hdr
                    )
            except Exception as e:
                logger.error(f"[Scheduler] get_topics failed subj={subj_id}: {e}")
                live_topics = []

            new_topic_docs = []
            for t in live_topics or []:
                t_id   = str(t.get("topicid", ""))
                t_name = t.get("topic_name", "Topic")
                if not t_id or t_id in known_topic_ids:
                    continue
                new_thread_id = await _create_topic(sg_id, f"{subj_name} › {t_name}")
                await asyncio.sleep(0.5)
                if not new_thread_id:
                    logger.warning(
                        f"[Scheduler] Could not create thread for new topic "
                        f"'{t_name}' (subj={subj_id})"
                    )
                    continue
                new_topic_docs.append({
                    "topic_id":         t_id,
                    "topic_name":       t_name,
                    "topic_thread_id":  new_thread_id,
                    "last_lecture_ids": [],
                    "last_pdf_ids":     [],
                    "last_quiz_ids":    [],
                })
                known_topic_ids.add(t_id)
                _persist_new_topic(user_id, auto_id, subj_id, new_topic_docs[-1])

            if new_topic_docs:
                subj["topics"] = subj.get("topics", []) + new_topic_docs
                logger.info(
                    f"[Scheduler] Auto #{auto_id}: +{len(new_topic_docs)} new "
                    f"topic(s) in {subj_name}"
                )
                try:
                    await bot.send_message(
                        user_id,
                        f"🆕 <b>Auto #{auto_id} — {cname}</b>\n"
                        f"Found {len(new_topic_docs)} new topic(s) in "
                        f"<b>{subj_name}</b>:\n"
                        + "\n".join(f"• {t['topic_name']}" for t in new_topic_docs),
                        parse_mode=HTML
                    )
                except Exception:
                    pass

            for topic_doc in subj.get("topics", []):
                topic_id   = str(topic_doc["topic_id"])
                topic_name = topic_doc["topic_name"]
                thread_id  = topic_doc.get("topic_thread_id")

                if not thread_id:
                    updated_topics.append(topic_doc)
                    continue

                # Normalise to str so int IDs stored by main.py still match
                seen_lec_ids  = set(str(x) for x in topic_doc.get("last_lecture_ids", []))
                seen_pdf_ids  = set(str(x) for x in topic_doc.get("last_pdf_ids",     []))
                seen_quiz_ids = set(str(x) for x in topic_doc.get("last_quiz_ids",    []))
                new_lec_ids   = set()
                new_pdf_ids   = set()
                new_quiz_ids  = set()

                await _throttle(api_base)
                if is_folder:
                    lectures = await _folder_lectures(
                        session, api_base, course_id, topic_id, hdr)
                else:
                    lectures = await main.get_lectures(
                        session, api_base, course_id, subj_id, topic_id, hdr
                    )
                total = len(lectures)

                # ── Link prefetch ────────────────────────────────────────
                # Resolve the next few links in the background while the
                # current file downloads/uploads. Every call still goes through
                # _throttle, so the per-domain 4-8s spacing is unchanged.
                _QT = {"QUIZ", "TEST", "ATTEMPT", "EXERCISE", "ASSIGNMENT"}
                _link_tasks: dict = {}

                def _needs_resolve(l: dict) -> bool:
                    lid = str(l.get("id") or "")
                    if not lid:
                        return False
                    m_ = l.get("material_type", "")
                    if m_.upper() in _QT or ("quiz" in m_.lower() and m_.upper() != "VIDEO"):
                        return False
                    return not ((not track_lec or lid in seen_lec_ids) and
                                (not track_pdf or lid in seen_pdf_ids))

                async def _resolve_task(l: dict):
                    await _throttle(api_base)
                    return await main.resolve_video(
                        session, api_base, course_id, str(l.get("id")), hdr,
                        prefer_quality=prefer_q,
                        folder_wise=bool(l.get("_folder")))

                def _prefetch_links(start: int, ahead: int = 3):
                    started = 0
                    for l in lectures[start:]:
                        if started >= ahead:
                            break
                        if not _needs_resolve(l):
                            continue
                        lid = str(l.get("id"))
                        if lid not in _link_tasks:
                            _link_tasks[lid] = asyncio.create_task(_resolve_task(l))
                        started += 1

                for i, lec in enumerate(lectures, 1):
                    lec_id = str(lec.get("id") or "")   # always str for consistent seen-ID checks
                    title  = lec.get("Title") or f"Lecture_{lec_id}"
                    mat    = lec.get("material_type", "")
                    name   = main.safe_filename(title, i)
                    out_path = os.path.join(tmp_dir, name)

                    if not lec_id:
                        continue

                    # ── Live progress update (mirrors run_lecture_loop) ───
                    if prog_msg:
                        prog_msg = await _safe_progress_edit(
                            bot, user_id, prog_msg,
                            f"<blockquote>"
                            f"🤖 <b>Auto #{auto_id} — {cname}</b>\n"
                            f"📚 {subj_name} → {topic_name}\n"
                            f"🔍 Checking {i}/{total}: {title[:45]}"
                            f"</blockquote>",
                            parse_mode=HTML
                        )

                    # ── Captions — IDENTICAL to run_lecture_loop ─────────
                    cc = (
                        f"[🎥] <code>{str(i).zfill(3)}) {title[:60]} [{prefer_q}]</code>\n"
                        f"<blockquote>Batch: {cname}</blockquote>\n"
                        f"Extracted by ➤ {brand}"
                    )
                    cc1 = (
                        f"[📕] <code>{str(i).zfill(3)}) {title[:60]}.pdf</code>\n"
                        f"<blockquote>Batch: {cname}</blockquote>\n"
                        f"Extracted by ➤ {brand}"
                    )

                    # ── Quiz detection — mirrors main.py run_lecture_loop exactly ──
                    QUIZ_TYPES = {"QUIZ", "TEST", "ATTEMPT", "EXERCISE", "ASSIGNMENT"}
                    # Match main.py field names exactly (no "quizid" without underscore)
                    raw_qid = str(lec.get("quiz_title_id") or lec.get("quiz_id") or "")
                    if raw_qid in ("", "0", "-1", "None", "null"):
                        raw_qid = ""

                    is_pure_quiz = (
                        mat.upper() in QUIZ_TYPES
                        or ("quiz" in mat.lower() and mat.upper() != "VIDEO")
                    )
                    # Match main.py: has_quiz is true if pure quiz OR has a quiz ID
                    has_quiz = is_pure_quiz or bool(raw_qid)

                    if has_quiz and track_quiz:
                        quiz_id = raw_qid or lec_id
                        if quiz_id and quiz_id not in seen_quiz_ids:
                            try:
                                await _throttle(api_base)
                                questions = await main.fetch_quiz(
                                    session, api_base, quiz_id, appx_uid, hdr
                                )
                            except Exception as e:
                                logger.error(f"[Scheduler] fetch_quiz qid={quiz_id}: {e}")
                                questions = []
                            if questions:
                                qfile = main.save_quiz_html(
                                    questions, out_path, title, watermark=brand
                                )
                                if qfile and os.path.exists(qfile):
                                    q_cap = (
                                        f"📝 <code>{title[:60]}</code>\n"
                                        f"<code>{len(questions)} questions</code>\n"
                                        f"<code>{i}/{total}</code> | Batch: {cname}"
                                    )
                                    sent = await _send_to_topic(
                                        bot, sg_id, thread_id, qfile, q_cap,
                                        is_video=False,
                                        display_name=main.safe_filename(title) + "_quiz.html",
                                        progress_chat_id=user_id,
                                        progress_title=f"Quiz: {title[:40]}",
                                    )
                                    if sent:
                                        # Mark seen only after confirmed send
                                        new_quiz_ids.add(quiz_id)
                                        seen_quiz_ids.add(quiz_id)
                                        _mark_seen(user_id, auto_id, subj_id, topic_id,
                                                   "last_quiz_ids", quiz_id)
                                        total_new += 1
                                    try:
                                        os.remove(qfile)
                                    except Exception:
                                        pass
                            # If questions is empty or fetch failed → not marked seen → retried next run

                    if is_pure_quiz:
                        continue

                    # ── Early skip — no need to call resolve_video if already seen ──
                    # resolve_video makes 2-3 API calls per lecture. For already-seen
                    # lectures this is wasted time (causes the 3-min delay on /runnow).
                    already_seen_lec = (lec_id in seen_lec_ids)
                    already_seen_pdf = (lec_id in seen_pdf_ids)
                    if (not track_lec or already_seen_lec) and \
                       (not track_pdf or already_seen_pdf):
                        continue   # nothing new to fetch for this lecture

                    # ── Resolve video / PDF URL ───────────────────────────
                    _prefetch_links(i - 1)
                    vtitle, url, xor_key, vtype, class_pdfs, all_cands = \
                        await _link_tasks[lec_id]

                    if not url and not class_pdfs and not all_cands:
                        continue

                    # ── PDF-type lecture ──────────────────────────────────
                    if vtype == "pdf":
                        if track_pdf and lec_id not in seen_pdf_ids:
                            if url:
                                # Show download progress
                                if prog_msg:
                                    prog_msg = await _safe_progress_edit(
                                        bot, user_id, prog_msg,
                                        f"<blockquote>⬇️ <b>Downloading PDF…</b>\n"
                                        f"<code>{str(i).zfill(3)}) {title[:55]}</code>\n"
                                        f"📚 {subj_name} → {topic_name}</blockquote>",
                                        parse_mode=HTML
                                    )
                                pr = await main.download_pdf(url, out_path)
                                if pr and os.path.exists(pr):
                                    sent = await _send_to_topic(
                                        bot, sg_id, thread_id, pr, cc1,
                                        is_video=False,
                                        display_name=main.safe_filename(title) + ".pdf",
                                        progress_chat_id=user_id,
                                        progress_title=f"PDF: {title[:40]}",
                                    )
                                    if sent:
                                        # Mark seen only after confirmed send
                                        new_pdf_ids.add(lec_id)
                                        seen_pdf_ids.add(lec_id)
                                        _mark_seen(user_id, auto_id, subj_id, topic_id,
                                                   "last_pdf_ids", lec_id)
                                        total_new += 1
                                    try:
                                        os.remove(pr)
                                    except Exception:
                                        pass
                                # If download failed or file missing → not marked seen → retried next run
                            for idx2, (suffix, purl) in enumerate(class_pdfs, start=2):
                                if not purl:
                                    continue
                                pid = f"{lec_id}{suffix}"
                                if pid in seen_pdf_ids:
                                    continue
                                pr2 = await main.download_pdf(
                                    purl, f"{out_path}_extra_{idx2}"
                                )
                                if pr2 and os.path.exists(pr2):
                                    cc_extra = (
                                        f"[📕] <code>{str(i).zfill(3)}) "
                                        f"{title[:55]}_p{idx2}.pdf</code>\n"
                                        f"<blockquote>Batch: {cname}</blockquote>\n"
                                        f"Extracted by ➤ {brand}"
                                    )
                                    sent2 = await _send_to_topic(
                                        bot, sg_id, thread_id, pr2, cc_extra,
                                        is_video=False,
                                        display_name=main.safe_filename(
                                            f"{title}_p{idx2}"
                                        ) + ".pdf",
                                        progress_chat_id=user_id,
                                        progress_title=f"PDF p{idx2}: {title[:35]}",
                                    )
                                    if sent2:
                                        new_pdf_ids.add(pid)
                                        seen_pdf_ids.add(pid)
                                        _mark_seen(user_id, auto_id, subj_id, topic_id,
                                                   "last_pdf_ids", pid)
                                        total_new += 1
                                    try:
                                        os.remove(pr2)
                                    except Exception:
                                        pass
                        continue

                    # ── PDFs attached to a video lecture ──────────────────
                    if track_pdf and class_pdfs:
                        for suffix, purl in class_pdfs:
                            if not purl:
                                continue
                            pid = f"{lec_id}{suffix}"
                            if pid in seen_pdf_ids:
                                continue
                            pr = await main.download_pdf(purl, f"{out_path}{suffix}")
                            if pr and os.path.exists(pr):
                                sent = await _send_to_topic(
                                    bot, sg_id, thread_id, pr, cc1,
                                    is_video=False,
                                    display_name=main.safe_filename(title) + ".pdf",
                                    progress_chat_id=user_id,
                                    progress_title=f"PDF: {title[:40]}",
                                )
                                if sent:
                                    new_pdf_ids.add(pid)
                                    seen_pdf_ids.add(pid)
                                    _mark_seen(user_id, auto_id, subj_id, topic_id,
                                               "last_pdf_ids", pid)
                                    total_new += 1
                                try:
                                    os.remove(pr)
                                except Exception:
                                    pass

                    # ── YouTube type — notify topic, skip download ─────────
                    if vtype == "youtube":
                        if track_lec and lec_id not in seen_lec_ids:
                            try:
                                await bot.send_message(
                                    sg_id,
                                    f"🎬 <b>YouTube lecture (manual download needed)</b>\n"
                                    f"<code>{str(i).zfill(3)}) {title[:60]}</code>\n"
                                    f"<blockquote>Batch: {cname}</blockquote>\n"
                                    f"🔗 {url}",
                                    reply_to_message_id=thread_id,
                                )
                                # Mark seen only after confirmed notify
                                new_lec_ids.add(lec_id)
                                seen_lec_ids.add(lec_id)
                                _mark_seen(user_id, auto_id, subj_id, topic_id,
                                           "last_lecture_ids", lec_id)
                                total_new += 1
                            except Exception as e:
                                logger.error(f"[Scheduler] YT notify error: {e}")
                                # Not marked seen → retried next run
                        continue

                    # ── encrypted.m URL — extract key before download ──────
                    if url and "encrypted.m" in url:
                        parts = url.split("*", 1)
                        url   = parts[0]
                        if len(parts) > 1 and not xor_key:
                            xor_key = parts[1]

                    # ── New video lecture ─────────────────────────────────
                    if track_lec and lec_id not in seen_lec_ids and url:

                        # ── Download progress (mirrors run_lecture_loop) ──
                        if prog_msg:
                            prog_msg = await _safe_progress_edit(
                                bot, user_id, prog_msg,
                                f"<blockquote>"
                                f"⬇️ <b>Downloading video…</b>\n"
                                f"<code>{str(i).zfill(3)}) {title[:55]} [{prefer_q}]</code>\n"
                                f"📚 {subj_name} → {topic_name}\n"
                                f"💃 Batch: {cname}"
                                f"</blockquote>",
                                parse_mode=HTML
                            )

                        # Pass class_pdfs=[] and want_pdf=False to download_item so it
                        # only downloads the video — we send class PDFs ourselves below
                        # (so we can track them in seen_pdf_ids and send with proper caption).
                        ok = await main.download_item(
                            vtitle or title, url, xor_key, vtype,
                            out_path, hdr=hdr,
                            class_pdfs=[], want_pdf=False,
                            all_candidates=all_cands
                        )
                        if ok:
                            vid_file = None
                            for ext in ("mp4", "mkv", "webm", "ts"):
                                fp = f"{out_path}.{ext}"
                                if os.path.exists(fp):
                                    vid_file = fp
                                    break
                            if vid_file:
                                file_mb = os.path.getsize(vid_file) / (1024 * 1024)
                                if prog_msg:
                                    prog_msg = await _safe_progress_edit(
                                        bot, user_id, prog_msg,
                                        f"<blockquote>"
                                        f"✅ <b>Downloaded!</b> ({file_mb:.1f} MB)\n"
                                        f"<code>{title[:55]}</code>\n"
                                        f"📤 Uploading to topic…"
                                        f"</blockquote>",
                                        parse_mode=HTML
                                    )
                                vid_ext = os.path.splitext(vid_file)[-1].lstrip(".")
                                sent = await _send_to_topic(
                                    bot, sg_id, thread_id, vid_file, cc,
                                    is_video=True,
                                    display_name=main.safe_filename(title) + f".{vid_ext}",
                                    progress_chat_id=user_id,
                                    progress_title=f"Video: {title[:40]}",
                                )
                                if sent:
                                    # Mark seen only after confirmed send
                                    new_lec_ids.add(lec_id)
                                    seen_lec_ids.add(lec_id)
                                    _mark_seen(user_id, auto_id, subj_id, topic_id,
                                               "last_lecture_ids", lec_id)
                                    total_new += 1
                                try:
                                    os.remove(vid_file)
                                except Exception:
                                    pass
                            # If vid_file not found after download → not marked seen → retried next run

                            # ── Send class PDFs attached to this video lecture ──
                            if track_pdf and class_pdfs:
                                for suffix, purl in class_pdfs:
                                    if not purl:
                                        continue
                                    pid = f"{lec_id}{suffix}"
                                    if pid in seen_pdf_ids:
                                        continue
                                    pr = await main.download_pdf(purl, f"{out_path}{suffix}")
                                    if pr and os.path.exists(pr):
                                        sent = await _send_to_topic(
                                            bot, sg_id, thread_id, pr, cc1,
                                            is_video=False,
                                            display_name=main.safe_filename(title) + ".pdf",
                                            progress_chat_id=user_id,
                                            progress_title=f"PDF: {title[:40]}",
                                        )
                                        if sent:
                                            new_pdf_ids.add(pid)
                                            seen_pdf_ids.add(pid)
                                            _mark_seen(user_id, auto_id, subj_id, topic_id,
                                                       "last_pdf_ids", pid)
                                            total_new += 1
                                        try:
                                            os.remove(pr)
                                        except Exception:
                                            pass
                        else:
                            logger.warning(f"[Scheduler] Download failed: {title}")
                            if prog_msg:
                                prog_msg = await _safe_progress_edit(
                                    bot, user_id, prog_msg,
                                    f"<blockquote>"
                                    f"⚠️ <b>Download failed:</b>\n"
                                    f"<code>{title[:55]}</code>"
                                    f"</blockquote>",
                                    parse_mode=HTML
                                )
                            # Video failed → not marked seen → retried next run
                            # Still try class PDFs even when video download fails
                            if track_pdf and class_pdfs:
                                for suffix, purl in class_pdfs:
                                    if not purl:
                                        continue
                                    pid = f"{lec_id}{suffix}"
                                    if pid in seen_pdf_ids:
                                        continue
                                    pr = await main.download_pdf(purl, f"{out_path}{suffix}")
                                    if pr and os.path.exists(pr):
                                        sent = await _send_to_topic(
                                            bot, sg_id, thread_id, pr, cc1,
                                            is_video=False,
                                            display_name=main.safe_filename(title) + ".pdf",
                                            progress_chat_id=user_id,
                                            progress_title=f"PDF: {title[:40]}",
                                        )
                                        if sent:
                                            new_pdf_ids.add(pid)
                                            seen_pdf_ids.add(pid)
                                            _mark_seen(user_id, auto_id, subj_id, topic_id,
                                                       "last_pdf_ids", pid)
                                            total_new += 1
                                        try:
                                            os.remove(pr)
                                        except Exception:
                                            pass

                    await asyncio.sleep(TOPIC_ITER_DELAY)  # brief pause between lectures

                for _t in _link_tasks.values():
                    if not _t.done():
                        _t.cancel()

                # ── Persist updated seen-ID sets ──────────────────────────
                topic_doc["last_lecture_ids"] = list(seen_lec_ids | new_lec_ids)
                topic_doc["last_pdf_ids"]     = list(seen_pdf_ids | new_pdf_ids)
                topic_doc["last_quiz_ids"]    = list(seen_quiz_ids | new_quiz_ids)
                topic_doc.pop("ts_topic_map", None)
                topic_doc.pop("last_test_ids", None)
                updated_topics.append(topic_doc)

            # ── Test Series ONCE per subject ──────────────────────────────
            seen_test_ids = set(str(x) for x in subj.get("last_test_ids", []))
            new_test_ids  = set()

            if track_tests:
                await _throttle(api_base)
                try:
                    ts_list = await main.get_test_series_list(
                        session, api_base, appx_uid, course_id, hdr
                    )
                except Exception as e:
                    logger.error(f"[Scheduler] get_test_series_list failed auto={auto_id}: {e}")
                    ts_list = []
                if not ts_list:
                    logger.warning(f"[Scheduler] No test series returned for auto={auto_id} "
                                   f"subj='{subj_name}'")

                for ts in ts_list:
                    series_id   = str(ts.get("id") or ts.get("test_series_id", ""))
                    series_name = (ts.get("title") or ts.get("name")
                                   or f"Series_{series_id}")
                    if not series_id:
                        continue

                    _had_ts_thread = str(series_id) in ts_topic_map
                    ts_thread_id = await _get_or_create_topic(
                        sg_id, f"{subj_name} — {series_name}",
                        ts_topic_map, series_id
                    )
                    if ts_thread_id and not _had_ts_thread:
                        _persist_ts_topic(user_id, auto_id, subj_id,
                                          str(series_id), ts_thread_id)
                    if not ts_thread_id:
                        ts_thread_id = next(
                            (t.get("topic_thread_id")
                             for t in updated_topics
                             if t.get("topic_thread_id")),
                            None
                        )
                        if not ts_thread_id:
                            continue
                    await asyncio.sleep(TOPIC_ITER_DELAY)

                    await _throttle(api_base)
                    try:
                        ts_subjects = await main.get_testseries_subjects(
                            session, api_base, series_id, hdr
                        )
                    except Exception as e:
                        logger.error(f"[Scheduler] get_testseries_subjects failed "
                                     f"series={series_id}: {e}")
                        continue
                    def _ts_sid(x):
                        # Same precedence as main.py's manual flow: subjectid first, then id.
                        return str(x.get("subjectid") or x.get("id") or
                                   x.get("subject_id") or "0")

                    # Manual flow (main.py) falls back to a single "All Tests"
                    # entry with subject id 0 when a series lists no subjects.
                    if not ts_subjects:
                        ts_subjects = [{"subjectid": 0, "subject_name": "All Tests", "id": 0}]

                    all_tracked = doc.get("subjects", [])

                    def _owner_subject_id(ts_subj) -> str:
                        """
                        Every test-series sub-subject belongs to exactly ONE tracked
                        subject, so each test is sent once (seen-IDs are per subject):
                          1. first tracked subject whose id/name matches it, else
                          2. the first tracked subject (catch-all) — this makes sure
                             tests under differently-named sub-subjects are NOT dropped,
                             matching what main.py option 5 downloads.
                        """
                        sid_a = str(ts_subj.get("subjectid") or "")
                        sid_b = str(ts_subj.get("id") or "")
                        ts_sname = (ts_subj.get("subject_name") or
                                    ts_subj.get("name") or "").lower().strip()
                        for tsub in all_tracked:
                            t_id   = str(tsub["subject_id"])
                            t_name = (tsub.get("subject_name") or "").lower().strip()
                            if t_id in (sid_a, sid_b) or (
                                    ts_sname and t_name and
                                    (t_name in ts_sname or ts_sname in t_name)):
                                return t_id
                        return str(all_tracked[0]["subject_id"]) if all_tracked else subj_id

                    matched_subjs = [x for x in ts_subjects
                                     if _owner_subject_id(x) == subj_id]
                    if not matched_subjs:
                        continue

                    tests = []
                    _seen_in_series = set()
                    for ms in matched_subjs:
                        matched_sid = _ts_sid(ms)
                        await _throttle(api_base)
                        try:
                            got = await main.get_testseries_tests(
                                session, api_base, series_id, matched_sid, hdr
                            )
                        except Exception as e:
                            logger.error(f"[Scheduler] get_testseries_tests failed "
                                         f"series={series_id} subj={matched_sid}: {e}")
                            got = []
                        for t in got or []:
                            tid = str(t.get("id") or t.get("test_id", ""))
                            if tid and tid not in _seen_in_series:
                                _seen_in_series.add(tid)
                                tests.append(t)
                    logger.info(
                        f"[Scheduler] Tests: '{subj_name}' / '{series_name}' -> "
                        f"{len(tests)} test(s) found, "
                        f"{len([t for t in tests if str(t.get('id') or t.get('test_id','')) in seen_test_ids])} already sent"
                    )

                    for test in tests:
                        test_id    = str(test.get("id") or test.get("test_id", ""))
                        test_title = (test.get("title") or test.get("name")
                                      or f"Test_{test_id}")
                        if not test_id or test_id in seen_test_ids:
                            continue

                        # One bad test must never stop the remaining tests.
                        try:
                            await _throttle(api_base)
                            questions = await main.fetch_testseries_questions(
                                session, api_base, test, hdr
                            )
                            if not questions:
                                # Questions not available yet -> not marked seen -> retried next run
                                logger.warning(f"[Scheduler] Test '{test_title}' ({test_id}): "
                                               f"no questions returned, will retry next run")
                                continue

                            tbase       = os.path.join(tmp_dir, f"test_{test_id}")
                            actual_path = main.save_quiz_html(
                                questions, tbase, test_title, watermark=brand
                            )
                            if not actual_path or not os.path.exists(actual_path):
                                logger.warning(f"[Scheduler] Test '{test_title}' ({test_id}): "
                                               f"could not build HTML file")
                                continue

                            marks    = test.get("marks") or test.get("total_marks") or ""
                            mins     = test.get("time")  or test.get("duration")    or ""
                            meta     = []
                            if marks: meta.append(f"{marks} marks")
                            if mins:  meta.append(f"{mins} min")
                            meta_str = f" <code>[{', '.join(meta)}]</code>" if meta else ""
                            t_cap = (
                                f"📝 <code>{test_title[:55]}</code>{meta_str}\n"
                                f"<code>{len(questions)} questions</code>\n"
                                f"Series: {series_name} | {brand}"
                            )
                            sent = await _send_to_topic(
                                bot, sg_id, ts_thread_id, actual_path, t_cap,
                                is_video=False,
                                display_name=main.safe_filename(test_title) + ".html",
                                progress_chat_id=user_id,
                                progress_title=f"Test: {test_title[:40]}",
                            )
                            if sent:
                                # Mark seen only after confirmed send
                                new_test_ids.add(test_id)
                                seen_test_ids.add(test_id)
                                _mark_test_seen(user_id, auto_id, subj_id, test_id)
                                total_new += 1
                            else:
                                logger.warning(f"[Scheduler] Test '{test_title}' ({test_id}): "
                                               f"send failed, will retry next run")
                            try:
                                os.remove(actual_path)
                            except Exception:
                                pass
                        except Exception as e:
                            logger.error(f"[Scheduler] Test '{test_title}' ({test_id}) "
                                         f"failed: {e}", exc_info=True)
                        await asyncio.sleep(TOPIC_ITER_DELAY)  # brief pause between tests

            # ── Persist subject-level data ────────────────────────────────
            subj["topics"]        = updated_topics
            subj["ts_topic_map"]  = ts_topic_map
            subj["last_test_ids"] = list(seen_test_ids | new_test_ids)
            updated_subjects.append(subj)

        _aw().update_one(
            {"user_id": user_id, "auto_id": auto_id},
            {"$set": {"subjects": updated_subjects, "last_run_at": datetime.utcnow()}}
        )

        # ── Final summary to user (mirrors main.py completion message) ────
        summary = (
            f"<b>-┈━═.•° ✅ Auto #{auto_id} Done °•.═━┈-</b>\n"
            f"<blockquote><b>🎯 Batch: {cname}</b>\n"
            f"📦 New items sent: {total_new}</blockquote>"
        )
        if prog_msg:
            try:
                await prog_msg.edit_text(summary, parse_mode=HTML)
            except Exception:
                try:
                    await bot.send_message(user_id, summary, parse_mode=HTML)
                except Exception:
                    pass
        elif total_new > 0:
            try:
                await bot.send_message(user_id, summary, parse_mode=HTML)
            except Exception:
                pass

        logger.info(f"[Scheduler] ✅ Auto #{auto_id} for user {user_id} done. {total_new} new items.")


async def run_all_due_autos(bot):
    now_ist = datetime.now(IST).strftime("%H:%M")
    due = list(_aw().find({"check_time_ist": now_ist, "is_active": True}))
    if not due:
        return
    logger.info(f"[Scheduler] {len(due)} auto(s) due at {now_ist} IST")
    for doc in due:
        try:
            await _run_auto_update(bot, doc)
        except Exception as e:
            logger.error(f"[Scheduler] Error in auto #{doc.get('auto_id')}: {e}")


# ════════════════════════════════════════════════════════════════════════════
#  /addauto COMMAND
# ════════════════════════════════════════════════════════════════════════════

async def addauto_handler(bot: Client, m: Message):
    uid  = m.from_user.id
    main = _m()

    if _aw().count_documents({"user_id": uid}) >= MAX_AUTOS_PER_USER:
        await m.reply_text(
            f"❌ You have reached the <b>{MAX_AUTOS_PER_USER} auto-updates</b> limit.\n"
            "Use /delauto to remove one first."
        )
        return

    auto_id = _next_auto_id(uid)
    if auto_id is None:
        await m.reply_text("❌ No auto-ID available.")
        return

    # Step 1: Domain
    ask = await m.reply_text(
        "<b>🔧 Auto-Setup — Step 1/7</b>\n\n"
        "🌐 <b>Enter your AppX API domain:</b>\n"
        "<blockquote>e.g. <code>parmaracademyapi.teachx.in</code>\n"
        "Send without <code>https://</code>\n\nSend /cancel to abort.</blockquote>"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=120)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    if (msg.text or "").strip() == "/cancel":
        await m.reply_text("❌ Cancelled.")
        return
    raw_domain = (msg.text or "").strip()
    await msg.delete(); await ask.delete()
    api_base = f"https://{raw_domain}" if not raw_domain.startswith("http") else raw_domain

    # Step 2: Login
    ask = await m.reply_text(
        "<b>🔧 Auto-Setup — Step 2/7</b>\n\n"
        "🔐 <b>Login method:</b>\n\n"
        "<code>1</code> — Phone/Email + Password <i>(recommended — auto-refreshes token)</i>\n"
        "<code>2</code> — JWT Token only\n\nSend <code>1</code> or <code>2</code>:"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    login_choice = (msg.text or "").strip()
    await msg.delete(); await ask.delete()

    phone = password = token = appx_uid = ""

    if login_choice == "2":
        ask = await m.reply_text("<b>Send your JWT Token:</b>")
        try:
            msg = await bot.listen(chat_id=m.chat.id, timeout=120)
        except Exception:
            await ask.edit_text("⏰ Timed out.")
            return
        token = (msg.text or "").strip()
        await msg.delete(); await ask.delete()
        appx_uid = str(main._extract_user_id_from_jwt(token) or "")
        if not appx_uid:
            ask2 = await m.reply_text(
                "⚠️ Could not extract User ID. Send it manually:"
            )
            try:
                msg2 = await bot.listen(chat_id=m.chat.id, timeout=60)
                appx_uid = (msg2.text or "").strip()
                await msg2.delete(); await ask2.delete()
            except Exception:
                await ask2.edit_text("⏰ Timed out.")
                return
    else:
        ask = await m.reply_text("<b>🔧 Step 2a — Phone / Email:</b>")
        try:
            msg = await bot.listen(chat_id=m.chat.id, timeout=120)
        except Exception:
            await ask.edit_text("⏰ Timed out.")
            return
        phone = (msg.text or "").strip()
        await msg.delete(); await ask.delete()

        ask = await m.reply_text("<b>🔧 Step 2b — Password:</b>")
        try:
            msg = await bot.listen(chat_id=m.chat.id, timeout=120)
        except Exception:
            await ask.edit_text("⏰ Timed out.")
            return
        password = (msg.text or "").strip()
        await msg.delete(); await ask.delete()

        wait = await m.reply_text("⏳ Logging in…")
        async with aiohttp.ClientSession() as session:
            token, appx_uid = await _fresh_login(session, api_base, phone, password)
        if not token:
            await wait.edit_text("❌ <b>Login failed.</b> Check credentials.")
            return
        await wait.edit_text("✅ Login successful!")

    # Validate & fetch courses
    wait = await m.reply_text("⏳ Fetching your courses…")
    async with aiohttp.ClientSession() as session:
        hdr     = main.make_headers(token, appx_uid)
        courses = await main.get_courses(session, api_base, appx_uid, hdr)

    if not courses:
        await wait.edit_text("❌ No courses found or token invalid.")
        return

    # Step 3: Course
    ct = "<b>📚 Auto-Setup — Step 3/7 — Select Course</b>\n\nYour courses:\n\n"
    for i, c in enumerate(courses[:20], 1):
        ct += f"<code>{i}.</code> {c.get('course_name') or c.get('title') or f'Course {i}'}\n"
    ct += "\n<b>Send the course number:</b>"
    await wait.edit_text(ct)
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await m.reply_text("⏰ Timed out.")
        return
    try:
        ci = int((msg.text or "").strip()) - 1
        assert 0 <= ci < len(courses)
    except Exception:
        await m.reply_text("❌ Invalid selection.")
        return
    await msg.delete()
    chosen_course = courses[ci]
    course_id     = str(chosen_course.get("id") or chosen_course.get("courseid", ""))
    course_name   = chosen_course.get("course_name") or chosen_course.get("title", "")

    # Step 4: Subjects
    wait2 = await m.reply_text("⏳ Fetching subjects…")
    async with aiohttp.ClientSession() as session:
        hdr      = main.make_headers(token, appx_uid)
        subj_raw = await main.get_subjects(session, api_base, course_id, hdr)
        is_folder = False
        if not subj_raw:
            # No subjects → maybe a folder-based course
            is_folder = await _is_folder_course(session, api_base, course_id, hdr)
            if is_folder:
                await wait2.edit_text(
                    "📁 Folder-based course detected — folders will be used as subjects…")
                subj_raw = await _folder_subjects(
                    session, api_base, course_id, hdr, throttle_first=True)

    if not subj_raw:
        await wait2.edit_text("❌ No subjects found.")
        return

    st = "<b>📖 Auto-Setup — Step 4/7 — Select Subjects</b>\n\nAvailable:\n\n"
    for i, s in enumerate(subj_raw[:30], 1):
        st += f"<code>{i}.</code> {s.get('subject_name','?')}\n"
    st += "\n<i>Send numbers comma-separated, or <code>all</code>:</i>"
    await wait2.edit_text(st)
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await m.reply_text("⏰ Timed out.")
        return
    raw_in = (msg.text or "").strip().lower()
    await msg.delete()

    if raw_in in ("all", ""):
        chosen_subjects = subj_raw
    else:
        try:
            idxs            = [int(x.strip()) - 1 for x in raw_in.split(",")]
            chosen_subjects = [subj_raw[i] for i in idxs if 0 <= i < len(subj_raw)]
        except Exception:
            await m.reply_text("❌ Invalid selection.")
            return
    if not chosen_subjects:
        await m.reply_text("❌ No subjects selected.")
        return

    # Step 5: What to track
    ask = await m.reply_text(
        "<b>🔍 Auto-Setup — Step 5/7 — What to Track</b>\n\n"
        "<code>1</code> 📹 Lectures (videos)\n"
        "<code>2</code> 📄 PDFs\n"
        "<code>3</code> 📝 Lecture Quizzes\n"
        "<code>4</code> 📋 Test Series\n\n"
        "<i>Send numbers comma-separated. e.g. <code>1,2,3,4</code> for everything</i>"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    track_nums = set()
    for x in (msg.text or "").split(","):
        try:
            track_nums.add(int(x.strip()))
        except Exception:
            pass
    await msg.delete(); await ask.delete()

    track_lec   = 1 in track_nums
    track_pdf   = 2 in track_nums
    track_quiz  = 3 in track_nums
    track_tests = 4 in track_nums
    if not any([track_lec, track_pdf, track_quiz, track_tests]):
        await m.reply_text("❌ Nothing selected.")
        return

    # Step 5.5: Video Quality
    ask = await m.reply_text(
        "<b>🎬 Auto-Setup — Step 5.5/7 — Preferred Video Quality</b>\n\n"
        "<code>1</code> — 1080p\n"
        "<code>2</code> — 720p <i>(recommended)</i>\n"
        "<code>3</code> — 480p\n"
        "<code>4</code> — 360p\n\n"
        "<i>Send the number, or /d for default (720p):</i>"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    _q_map = {"1": "1080p", "2": "720p", "3": "480p", "4": "360p"}
    _q_raw = (msg.text or "").strip()
    prefer_q = _q_map.get(_q_raw, "720p") if _q_raw != "/d" else "720p"
    await msg.delete(); await ask.delete()

    # Step 6: Brand
    ask = await m.reply_text(
        "<b>🏷️ Auto-Setup — Step 6/7 — Brand Name</b>\n\n"
        "Send your channel/watermark <i>(e.g. <code>@MyChannel</code>)</i> "
        "or <code>/d</code> for default:"
    )
    try:
        msg    = await bot.listen(chat_id=m.chat.id, timeout=30)
        raw_br = (msg.text or "").strip()
        brand  = CREDIT if raw_br == "/d" else raw_br
        await msg.delete(); await ask.delete()
    except Exception:
        brand = CREDIT
        await ask.delete()

    # Step 7a: Supergroup ID
    ask = await m.reply_text(
        "<b>🏠 Auto-Setup — Step 7a/7 — Supergroup ID</b>\n\n"
        "<blockquote>e.g. <code>-1001234567890</code>\n\n"
        "✅ Bot must be <b>admin</b> with <b>Manage Topics</b> permission.</blockquote>"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    try:
        sg_id = int((msg.text or "").strip())
    except Exception:
        await m.reply_text("❌ Invalid Supergroup ID.")
        return
    await msg.delete(); await ask.delete()

    # Step 7b: Time
    ask = await m.reply_text(
        "<b>🕒 Auto-Setup — Step 7b/7 — Schedule Time (IST)</b>\n\n"
        "<blockquote>HH:MM 24-hour format. e.g. <code>08:00</code> or <code>20:30</code></blockquote>"
    )
    try:
        msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    time_input = (msg.text or "").strip()
    await msg.delete(); await ask.delete()

    if not re.match(r"^\d{2}:\d{2}$", time_input):
        await m.reply_text("❌ Invalid time. Use HH:MM like <code>09:00</code>.")
        return
    h, mi = map(int, time_input.split(":"))
    if not (0 <= h <= 23 and 0 <= mi <= 59):
        await m.reply_text("❌ Invalid time values.")
        return

    # Fetch topics per subject and create Telegram topic threads
    creating = await m.reply_text(
        f"⏳ Fetching topics and creating Telegram threads for "
        f"{len(chosen_subjects)} subject(s)…\n"
        f"<i>(One thread per AppX topic — this may take a moment)</i>"
    )

    subjects_docs  = []
    total_threads  = 0
    failed_threads = []

    async with aiohttp.ClientSession() as session:
        hdr = main.make_headers(token, appx_uid)
        for s in chosen_subjects:
            sname = s.get("subject_name") or s.get("name") or "Subject"
            sid   = str(s.get("id") or s.get("subjectid") or s.get("subject_id", ""))

            if is_folder:
                topics_raw = await _folder_topics(
                    session, api_base, course_id, sid, hdr, throttle_first=True)
            else:
                topics_raw = await main.get_topics(session, api_base, course_id, sid, hdr)
            if not topics_raw:
                topics_raw = [{"topicid": "0", "topic_name": sname}]

            topics_docs = []
            for t in topics_raw:
                tname = t.get("topic_name", "Topic")
                tid   = str(t.get("topicid", ""))

                thread_id = None
                existing_auto = _aw().find_one(
                    {"user_id": uid, "supergroup_id": sg_id,
                     "subjects.topics.topic_id": tid},
                    {"subjects.$": 1}
                )
                if existing_auto:
                    for ex_subj in existing_auto.get("subjects", []):
                        for ex_topic in ex_subj.get("topics", []):
                            if str(ex_topic.get("topic_id")) == tid:
                                thread_id = ex_topic.get("topic_thread_id")
                                break
                        if thread_id:
                            break

                if not thread_id:
                    thread_id = await _create_topic(sg_id, f"{sname} › {tname}")
                    await asyncio.sleep(0.5)

                if thread_id is None:
                    failed_threads.append(f"{sname} › {tname}")
                    continue
                topics_docs.append({
                    "topic_id":         tid,
                    "topic_name":       tname,
                    "topic_thread_id":  thread_id,
                    "last_lecture_ids": [],
                    "last_pdf_ids":     [],
                    "last_quiz_ids":    [],
                })
                total_threads += 1

            if topics_docs:
                subjects_docs.append({
                    "subject_id":    sid,
                    "subject_name":  sname,
                    "topics":        topics_docs,
                    "ts_topic_map":  {},
                    "last_test_ids": [],
                })

    if not subjects_docs:
        await creating.edit_text(
            "❌ Could not create any topic threads.\n"
            "Make sure the bot is <b>admin</b> with <b>Manage Topics</b> permission."
        )
        return

    doc = {
        "user_id":        uid,
        "auto_id":        auto_id,
        "api_base":       api_base,
        "course_id":      course_id,
        "course_name":    course_name,
        "appx_token":     token,
        "appx_user_id":   appx_uid,
        "phone":          phone,
        "password":       password,
        "supergroup_id":  sg_id,
        "check_time_ist": time_input,
        "brand":          brand,
        "prefer_quality": prefer_q,
        "track_lectures": track_lec,
        "track_pdfs":     track_pdf,
        "track_quizzes":  track_quiz,
        "track_tests":    track_tests,
        "subjects":       subjects_docs,
        "is_folder":      is_folder,
        "is_active":      True,
        "added_at":       datetime.utcnow(),
        "last_run_at":    None,
    }
    _save_auto(doc)

    track_labels = []
    if track_lec:   track_labels.append("📹 Lectures")
    if track_pdf:   track_labels.append("📄 PDFs")
    if track_quiz:  track_labels.append("📝 Quizzes")
    if track_tests: track_labels.append("📋 Tests")

    result = (
        f"✅ <b>Auto #{auto_id} Created!</b>\n\n"
        f"📚 <b>Course:</b> {course_name}\n"
        f"🧵 <b>Topic threads created:</b> {total_threads}\n"
        f"📖 <b>Subjects:</b> {len(subjects_docs)}\n"
        f"🔍 <b>Tracking:</b> {' | '.join(track_labels)}\n"
        f"🎬 <b>Quality:</b> <code>{prefer_q}</code>\n"
        f"🕒 <b>Daily at:</b> <code>{time_input}</code> IST\n"
        f"🏠 <b>Supergroup:</b> <code>{sg_id}</code>\n"
        f"🏷️ <b>Brand:</b> <code>{brand}</code>\n"
    )
    if failed_threads:
        result += (
            f"\n⚠️ Thread creation failed for: "
            f"{', '.join(failed_threads[:5])}"
        )
    result += (
        f"\n\n<b>Commands:</b>\n"
        f"/myautos — view all autos\n"
        f"/runnow {auto_id} — run immediately\n"
        f"/delauto — delete an auto"
    )
    await creating.edit_text(result)


# ════════════════════════════════════════════════════════════════════════════
#  /myautos
# ════════════════════════════════════════════════════════════════════════════

async def myautos_handler(bot: Client, m: Message):
    uid   = m.from_user.id
    autos = _get_autos(uid)
    if not autos:
        await m.reply_text(
            "📋 <b>No auto-updates configured yet.</b>\n\nUse /addauto!"
        )
        return

    text = f"📋 <b>Your Auto-Updates ({len(autos)}/{MAX_AUTOS_PER_USER})</b>\n\n"
    for doc in autos:
        subjects      = doc.get("subjects", [])
        total_threads = sum(len(s.get("topics", [])) for s in subjects)
        subj_names    = [s["subject_name"] for s in subjects]
        tracks = []
        if doc.get("track_lectures"):  tracks.append("📹 Lec")
        if doc.get("track_pdfs"):      tracks.append("📄 PDF")
        if doc.get("track_quizzes"):   tracks.append("📝 Quiz")
        if doc.get("track_tests"):     tracks.append("📋 Test")
        status   = "🟢 Active" if doc.get("is_active") else "🔴 Paused"
        last_run = doc.get("last_run_at")
        last_str = (last_run.strftime("%d %b %H:%M UTC")
                    if isinstance(last_run, datetime) else "Never")
        text += (
            f"<b>#{doc['auto_id']} — {doc['course_name']}</b>\n"
            f"  🌐 <code>{doc.get('api_base','?')}</code>\n"
            f"  📖 {', '.join(subj_names[:3])}{'…' if len(subj_names) > 3 else ''}\n"
            f"  🧵 {total_threads} topic thread(s)\n"
            f"  🔍 {' + '.join(tracks) if tracks else 'Nothing'}\n"
            f"  🎬 Quality: <code>{doc.get('prefer_quality', '720p')}</code>\n"
            f"  🕒 <code>{doc.get('check_time_ist','?')}</code> IST | {status}\n"
            f"  🏠 <code>{doc.get('supergroup_id','?')}</code>\n"
            f"  ⏱️ Last run: {last_str}\n\n"
        )
    text += "<i>Use /runnow &lt;id&gt; to trigger now | /delauto to remove</i>"
    await m.reply_text(text)


# ════════════════════════════════════════════════════════════════════════════
#  /runnow
# ════════════════════════════════════════════════════════════════════════════

async def runnow_handler(bot: Client, m: Message):
    uid     = m.from_user.id
    args    = m.text.split()
    auto_id = None
    if len(args) > 1:
        try:
            auto_id = int(args[1])
        except Exception:
            pass

    if auto_id is None:
        autos = _get_autos(uid)
        if not autos:
            await m.reply_text("❌ No autos configured. Use /addauto first.")
            return
        if len(autos) == 1:
            auto_id = autos[0]["auto_id"]
        else:
            list_text = "<b>Which auto do you want to run?</b>\n\n"
            for a in autos:
                list_text += (
                    f"<code>{a['auto_id']}.</code> {a['course_name']} "
                    f"| {a.get('check_time_ist','?')} IST\n"
                )
            list_text += "\nSend the number:"
            ask = await m.reply_text(list_text)
            try:
                msg     = await bot.listen(chat_id=m.chat.id, timeout=30)
                auto_id = int((msg.text or "").strip())
                await msg.delete(); await ask.delete()
            except Exception:
                await ask.edit_text("⏰ Timed out / invalid.")
                return

    doc = _get_auto(uid, auto_id)
    if not doc:
        await m.reply_text(f"❌ Auto #{auto_id} not found.")
        return

    await m.reply_text(
        f"🚀 <b>Running Auto #{auto_id} — {doc['course_name']} now…</b>\n"
        "Progress updates will appear below."
    )

    # Cancel any existing run for this auto_id before starting a new one
    existing = _active_runnow_tasks.get(auto_id)
    if existing and not existing.done():
        existing.cancel()
        try:
            await existing
        except (asyncio.CancelledError, Exception):
            pass

    async def _run_and_catch():
        try:
            await _run_auto_update(bot, doc)
        except asyncio.CancelledError:
            logger.warning(f"[Scheduler] /runnow #{auto_id} cancelled cleanly")
            raise
        except Exception as e:
            logger.error(f"[Scheduler] /runnow crashed for auto #{auto_id}: {e}", exc_info=True)
            try:
                await bot.send_message(
                    uid,
                    f"❌ <b>Auto #{auto_id} crashed:</b>\n<code>{e}</code>",
                    parse_mode=HTML
                )
            except Exception:
                pass
        finally:
            _active_runnow_tasks.pop(auto_id, None)

    task = asyncio.create_task(_run_and_catch())
    _active_runnow_tasks[auto_id] = task


# ════════════════════════════════════════════════════════════════════════════
#  /delauto
# ════════════════════════════════════════════════════════════════════════════

async def delauto_handler(bot: Client, m: Message):
    uid   = m.from_user.id
    autos = _get_autos(uid)
    if not autos:
        await m.reply_text("📋 You have no auto-updates to delete.")
        return

    text = "🗑️ <b>Delete Auto-Update</b>\n\nYour autos:\n\n"
    for doc in autos:
        text += (
            f"<code>{doc['auto_id']}.</code> <b>{doc['course_name']}</b> "
            f"| <code>{doc.get('check_time_ist','?')}</code> IST\n"
        )
    text += "\n<b>Send the auto number to delete:</b>"
    await m.reply_text(text)
    try:
        pick = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await m.reply_text("⏰ Timed out.")
        return
    try:
        auto_id = int((pick.text or "").strip())
    except Exception:
        await m.reply_text("❌ Invalid number.")
        return

    doc = _get_auto(uid, auto_id)
    if not doc:
        await m.reply_text(f"❌ Auto #{auto_id} not found.")
        return

    sg_id = doc.get("supergroup_id")
    ask   = await m.reply_text(
        f"<b>Delete Auto #{auto_id} — {doc['course_name']}</b>\n\n"
        "<code>1</code> — Delete entire auto (removes ALL topic threads)\n"
        "<code>2</code> — Remove specific subjects only\n\n"
        "<b>Send 1 or 2:</b>"
    )
    try:
        choice_msg = await bot.listen(chat_id=m.chat.id, timeout=60)
    except Exception:
        await ask.edit_text("⏰ Timed out.")
        return
    choice = (choice_msg.text or "").strip()
    await choice_msg.delete(); await ask.delete()

    if choice == "1":
        removed = 0
        for subj in doc.get("subjects", []):
            for t in subj.get("topics", []):
                tid = t.get("topic_thread_id")
                if tid and sg_id:
                    await _delete_topic(sg_id, tid)
                    removed += 1
                for ts_tid in t.get("ts_topic_map", {}).values():
                    try:
                        await _delete_topic(sg_id, int(ts_tid))
                        removed += 1
                    except Exception:
                        pass
            for ts_tid in subj.get("ts_topic_map", {}).values():
                try:
                    await _delete_topic(sg_id, int(ts_tid))
                    removed += 1
                except Exception:
                    pass
        _delete_auto(uid, auto_id)
        await m.reply_text(
            f"✅ <b>Auto #{auto_id} deleted.</b>\n"
            f"🗑️ Removed {removed} topic thread(s) including test-series."
        )

    elif choice == "2":
        subjects  = doc.get("subjects", [])
        subj_text = "<b>Select subjects to remove:</b>\n\n"
        for i, s in enumerate(subjects, 1):
            n    = len(s.get("topics", []))
            ts_n = len(s.get("ts_topic_map", {}))
            subj_text += (
                f"<code>{i}.</code> {s['subject_name']} "
                f"({n} topic thread(s)"
                f"{f', {ts_n} test-series thread(s)' if ts_n else ''})\n"
            )
        subj_text += "\n<i>Send numbers comma-separated (e.g. <code>1,3</code>)</i>"
        await m.reply_text(subj_text)
        try:
            subj_pick = await bot.listen(chat_id=m.chat.id, timeout=60)
        except Exception:
            await m.reply_text("⏰ Timed out.")
            return
        try:
            rm_idxs = [int(x.strip()) - 1 for x in (subj_pick.text or "").split(",")]
        except Exception:
            await m.reply_text("❌ Invalid input.")
            return

        removed_names = []
        kept_subjects = []
        for i, s in enumerate(subjects):
            if i in rm_idxs:
                for t in s.get("topics", []):
                    tid = t.get("topic_thread_id")
                    if tid and sg_id:
                        await _delete_topic(sg_id, tid)
                    for ts_tid in t.get("ts_topic_map", {}).values():
                        try:
                            await _delete_topic(sg_id, int(ts_tid))
                        except Exception:
                            pass
                for ts_tid in s.get("ts_topic_map", {}).values():
                    try:
                        await _delete_topic(sg_id, int(ts_tid))
                    except Exception:
                        pass
                removed_names.append(s["subject_name"])
            else:
                kept_subjects.append(s)

        if not kept_subjects:
            _delete_auto(uid, auto_id)
            await m.reply_text(
                f"✅ All subjects removed — <b>Auto #{auto_id} fully deleted.</b>"
            )
        else:
            _aw().update_one(
                {"user_id": uid, "auto_id": auto_id},
                {"$set": {"subjects": kept_subjects}}
            )
            await m.reply_text(
                f"✅ Removed: {', '.join(removed_names)}\n"
                f"📖 Remaining subjects: {len(kept_subjects)}"
            )
    else:
        await m.reply_text("❌ Invalid choice. Use /delauto again.")


# ════════════════════════════════════════════════════════════════════════════
#  NEW-SUBJECT DECISION BUTTONS (from the prompt in _run_auto_update)
# ════════════════════════════════════════════════════════════════════════════

async def _on_subject_decision(bot: Client, cq: CallbackQuery):
    """
    Handles the ✅/🚫 buttons on the "new subject found" prompt.
    callback_data format: "autosubj_add:<auto_id>:<subject_id>"
                        or "autosubj_skip:<auto_id>:<subject_id>"
    """
    try:
        action, auto_id_s, subject_id = cq.data.split(":", 2)
        auto_id = int(auto_id_s)
    except Exception:
        await cq.answer("Malformed button.", show_alert=True)
        return

    uid = cq.from_user.id
    doc = _get_auto(uid, auto_id)
    if not doc:
        await cq.answer("Auto not found (maybe deleted).", show_alert=True)
        return

    pending = doc.get("pending_subjects", {}) or {}
    info    = pending.pop(subject_id, None)
    s_name  = info["subject_name"] if info else subject_id

    if action == "autosubj_skip":
        _aw().update_one(
            {"user_id": uid, "auto_id": auto_id},
            {
                "$set":      {"pending_subjects": pending},
                "$addToSet": {"skipped_subjects": subject_id},  # never ask again
            }
        )
        await cq.answer("Skipped.")
        try:
            await cq.message.edit_text(
                f"🚫 Skipped subject <b>{s_name}</b> for Auto #{auto_id}.",
                parse_mode=HTML
            )
        except Exception:
            pass
        return

    if action != "autosubj_add":
        await cq.answer("Unknown action.", show_alert=True)
        return

    await cq.answer("Adding subject…")
    try:
        await cq.message.edit_text(
            f"⏳ Adding <b>{s_name}</b> to Auto #{auto_id}…\n"
            f"Fetching topics and creating threads.",
            parse_mode=HTML
        )
    except Exception:
        pass

    main      = _m()
    api_base  = doc["api_base"]
    course_id = str(doc["course_id"])
    sg_id     = doc["supergroup_id"]
    token     = doc.get("appx_token", "")
    appx_uid  = doc.get("appx_user_id", "")
    hdr       = main.make_headers(token, appx_uid)

    async with aiohttp.ClientSession() as session:
        await _throttle(api_base)
        try:
            if doc.get("is_folder"):
                topics_raw = await _folder_topics(
                    session, api_base, course_id, subject_id, hdr)
            else:
                topics_raw = await main.get_topics(session, api_base, course_id, subject_id, hdr)
        except Exception as e:
            logger.error(f"[Scheduler] get_topics failed for new subject {subject_id}: {e}")
            topics_raw = []

    if not topics_raw:
        topics_raw = [{"topicid": "0", "topic_name": s_name}]

    topics_docs = []
    for t in topics_raw:
        t_name = t.get("topic_name", "Topic")
        t_id   = str(t.get("topicid", ""))
        thread_id = await _create_topic(sg_id, f"{s_name} › {t_name}")
        await asyncio.sleep(0.5)
        if not thread_id:
            continue
        topics_docs.append({
            "topic_id":         t_id,
            "topic_name":       t_name,
            "topic_thread_id":  thread_id,
            "last_lecture_ids": [],
            "last_pdf_ids":     [],
            "last_quiz_ids":    [],
        })

    if not topics_docs:
        # Put it back in pending so it can be retried instead of silently
        # dropping the subject the owner explicitly asked to add.
        pending[subject_id] = {"subject_name": s_name}
        _aw().update_one(
            {"user_id": uid, "auto_id": auto_id},
            {"$set": {"pending_subjects": pending}}
        )
        try:
            await cq.message.edit_text(
                f"❌ Couldn't create any topic threads for <b>{s_name}</b>.\n"
                f"Make sure the bot is admin with Manage Topics permission, "
                f"then press the button again from this prompt — it's still pending.",
                parse_mode=HTML
            )
        except Exception:
            pass
        return

    new_subject_doc = {
        "subject_id":    subject_id,
        "subject_name":  s_name,
        "topics":        topics_docs,
        "ts_topic_map":  {},
        "last_test_ids": [],
    }
    _aw().update_one(
        {"user_id": uid, "auto_id": auto_id},
        {
            "$push": {"subjects": new_subject_doc},
            "$set":  {"pending_subjects": pending},
            "$pull": {"skipped_subjects": subject_id},
        }
    )
    try:
        await cq.message.edit_text(
            f"✅ <b>{s_name}</b> added to Auto #{auto_id} — "
            f"{len(topics_docs)} topic thread(s) created.",
            parse_mode=HTML
        )
    except Exception:
        pass


# ════════════════════════════════════════════════════════════════════════════
#  SCHEDULER STARTUP — call once from main.py
# ════════════════════════════════════════════════════════════════════════════

def _require_auth(handler):
    """Same access rule as /appx in main.py: only authorised (premium) users.
    Fails closed — if the check itself errors, access is denied."""
    @functools.wraps(handler)
    async def wrapper(bot: Client, update):
        user = getattr(update, "from_user", None)
        uid  = user.id if user else None
        allowed = False
        if uid is not None:
            try:
                me      = await bot.get_me()
                allowed = bool(db.is_user_authorized(uid, me.username))
            except Exception as e:
                logger.error(f"[Scheduler] auth check failed for {uid}: {e}")

        if allowed:
            return await handler(bot, update)

        logger.warning(f"[Scheduler] Access denied for user {uid} "
                       f"({handler.__name__})")
        if isinstance(update, CallbackQuery):
            try:
                await update.answer("❌ Access denied — Premium members only.",
                                    show_alert=True)
            except Exception:
                pass
        else:
            try:
                await update.reply_text(
                    f"<blockquote>❌ **Access Denied!**\n"
                    f"You are not a Premium member.\n"
                    f"Your User ID: `{uid}`</blockquote>\n\n"
                    f"Contact [{CREDIT}](tg://openmessage?user_id={OWNER}) to get access.",
                    disable_web_page_preview=True
                )
            except Exception:
                pass
    return wrapper


async def start_scheduler(bot: Client):
    _ensure_indexes()

    for cmd, handler in [
        ("addauto", addauto_handler),
        ("myautos", myautos_handler),
        ("runnow",  runnow_handler),
        ("delauto", delauto_handler),
    ]:
        bot.add_handler(
            MessageHandler(_require_auth(handler),
                           filters.command(cmd) & filters.private)
        )

    bot.add_handler(
        CallbackQueryHandler(_require_auth(_on_subject_decision),
                             filters.regex(r"^autosubj_(add|skip):"))
    )

    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(
        run_all_due_autos,
        CronTrigger(minute="*"),
        args=[bot],
        id="auto_update_job",
        max_instances=1,
        coalesce=True,
    )
    scheduler.start()
    logger.info("[Scheduler] ✅ Started — topic-wise, checks every minute.")
    print("\033[92m✓ Auto-Update Scheduler started (topic-wise, checks every minute)\033[0m")
