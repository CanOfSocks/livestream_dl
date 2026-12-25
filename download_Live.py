"""
Core livestream downloader.

Overview
--------
``LiveStreamDownloader`` (the coordinator) selects formats, starts one stream downloader per
selected format (video / audio) plus auxiliary/live-chat tasks, then muxes and moves the results.

Stream downloaders (one per format) share a common lifecycle defined in ``StreamDownloaderBase``:

    StreamDownloaderBase            shared lifecycle + template main loop (live_dl)
    ├── DownloadStream              live edge download into an SQLite temp database
    │   └── DownloadStreamDirect    live edge download written directly (in order) to a .ts file
    └── StreamRecovery              re-download of missing segments from (possibly expired) URLs

Segments are numbered by YouTube's sequence number ("sq"). The server reports the newest
available segment via the ``X-Head-Seqnum`` header and the stream duration at that segment via
``X-Head-Time-Sec``, which together are used to estimate the segment duration.

Downloaded segment data is buffered and persisted by a ``SegmentStore``:

    SegmentStore
    ├── SQLiteSegmentStore          batched + verified commits, merged to .ts at the end
    └── DirectTSStore               appends segments in order to the .ts file with a resumable state file

Where to start reading
----------------------
1. LiveStreamDownloader.download_segments: the whole download of one video, start to finish.
2. LiveStreamDownloader._run_stream: runs one stream downloader (live_dl, then finalize).
3. StreamDownloaderBase.live_dl: the main loop (its class docstring lists the steps).
4. DownloadStream: how segments are scheduled at the live edge (_evaluate, _on_idle, ...).

Sections of this file, in order: tunables, generic helpers, MP4 atom cleaning, FileInfo,
segment stores, stream downloaders, FFmpeg merger, coordinator (LiveStreamDownloader).

Threads: the coordinator runs each format's downloader in its own thread, and each downloader
downloads segments with its own thread pool (--threads). A URL refresh (yt-dlp) runs in a
background thread so downloads continue meanwhile; the live chat also has its own thread.
"""
from __future__ import annotations

import concurrent.futures
import contextlib
import copy
import enum
import functools
import gc
import heapq
import itertools
import json
import logging
import math
import os
import random
import re
import shlex
import shutil
import signal
import sqlite3
import struct
import subprocess
import threading
import time
import zipfile
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterable, NamedTuple, Optional, Union
from urllib.parse import urlparse

import httpx
import yt_dlp.utils
import yt_dlp.YoutubeDL

try:
    import getUrls
    import YoutubeURL
    import setup_logger
    import headers as customheaders
    import live_chat
except ModuleNotFoundError:
    from . import getUrls
    from . import YoutubeURL
    from . import setup_logger
    from . import headers as customheaders
    from . import live_chat

# Backward compatibility
setup_logging = setup_logger.setup_logging

LoggerLike = Union[logging.Logger, logging.LoggerAdapter]


class SegmentResult(NamedTuple):
    """The outcome of one segment request (returned by StreamDownloaderBase.download_segment)."""
    head_seq: int                       # newest segment the server reported (X-Head-Seqnum), -1 if unknown
    data: Optional[bytes]               # segment bytes; b"" for a 204 response, None if the download failed
    seg: int                            # the segment (sequence) number that was requested
    status: Optional[int]               # HTTP status code, None if no response was received
    headers: Optional[httpx.Headers]    # response headers, None if no response was received

    @classmethod
    def failed(cls, seg: int, status: Optional[int] = None) -> "SegmentResult":
        return cls(-1, None, int(seg), status, None)


class RefreshOutcome(enum.Enum):
    """What happened when a stream downloader refreshed its URL (see StreamDownloaderBase.refresh_url)."""
    IN_PROGRESS = "in progress"     # a background refresh is still running (only when wait=False)
    NEW_MANIFEST = "new manifest"   # the stream restarted with a new manifest, now downloaded by another thread
    ENDED = "ended"                 # the stream is no longer live
    STILL_LIVE = "still live"       # refreshed (or the refresh failed) and the stream is still live

# --- Tunables ---------------------------------------------------------------------------------
# Seconds before a URL's "expire" time at which it is refreshed (default refresh mode)
URL_REFRESH_EXPIRY_MARGIN: float = 1800.0
# Refresh interval used when a URL has no expire parameter
URL_REFRESH_FALLBACK_INTERVAL: float = 3600.0
# Never schedule periodic refreshes closer together than this
URL_REFRESH_MIN_INTERVAL: float = 60.0
DEFAULT_URL_REFRESH_JITTER: float = 300.0
# Upper bound for the back-off between yt-dlp refresh attempts after rate limiting
MAX_MINIMUM_REFRESH_TIME: float = 1800.0

# Number of wait intervals (WAIT_INTERVAL_SECONDS each) with no new segments between URL refreshes
REFRESH_EVERY_N_WAITS: int = 10
WAIT_INTERVAL_SECONDS: float = 10.0
# Optimistic (live edge) segment requests use this many retries at most. Segment retries used to
# be fixed at 5 regardless of --segment-retries; keeping the optimistic requests at that value
# keeps the end-of-stream detection time unchanged now that --segment-retries is honoured.
OPTIMISTIC_SEGMENT_RETRIES: int = 5
OPTIMISTIC_FAILS_MAX: int = 10
# After a stream ends, the last sequence numbers reported by X-Head-Seqnum often never exist (yt-dlp
# never requests the last 2 of a post-live stream, ytarchive treats a 404 or network error within 2
# of the end as "never created"). Those segments (head - ENDED_TAIL_SEGMENTS + 1 .. head) are still
# tried, but with OPTIMISTIC_SEGMENT_RETRIES and given up after ENDED_TAIL_MAX_SUBMISSIONS failed
# submissions with one of ENDED_TAIL_STATUSES (None = connection error) instead of the full retries.
ENDED_TAIL_SEGMENTS: int = 2
# yt-dlp live_status values meaning the stream is over (a missing or unknown status is treated as live)
ENDED_LIVE_STATUSES = frozenset({'post_live', 'was_live', 'not_live'})
ENDED_TAIL_MAX_SUBMISSIONS: int = 2
ENDED_TAIL_STATUSES = frozenset({None, 204, 404, 503})
# Per-request retries for those segments. YouTube answers them with 204 after holding each request
# for several seconds, so a few attempts are enough to tell
ENDED_TAIL_REQUEST_RETRIES: int = 2
# While live, a segment at the head failing a whole submission like that suggests the stream ended:
# refresh the URL (to learn the live status) if the last refresh is at least this old
TAIL_FAILURE_REFRESH_MIN_INTERVAL: float = 120.0
# YouTube keeps the last 7 days of a live stream (checked Nov 2026 on 60-260 day 24/7 streams: segments
# 6.9 days old answer 200, 7.1 days old answer 500; yt-dlp still assumes 5 days, the ytarchive fork 7).
# Segments older than --dvr-window (default DVR_WINDOW_SECONDS) are not requested. For streams longer
# than DVR_PROBE_MIN_SECONDS, the oldest available segment is found with a short binary search between
# DVR_PROBE_MIN_SECONDS and window + DVR_PROBE_MARGIN_SECONDS, so the constant isn't relied on.
DVR_WINDOW_SECONDS: float = 7 * 24 * 3600.0
DVR_PROBE_MIN_SECONDS: float = 5 * 24 * 3600.0
DVR_PROBE_MARGIN_SECONDS: float = 12 * 3600.0
DVR_PROBE_MAX_REQUESTS: int = 40
# An ended stream with nothing left to download finishes without another yt-dlp refresh if the
# live status came from an extraction at most this old (otherwise one refresh confirms the end)
ENDED_STATUS_MAX_AGE: float = 300.0
# A refresh reporting the video private while its stream URL still works (no 403s) may be a
# degraded extraction: it is only believed when the next refresh, this many seconds later at the
# soonest, reports it again
PRIVATE_CONFIRM_DELAY: float = 60.0
# While a private video is still being recorded with the known URLs, check this often whether it is
# accessible again (its URLs can only be refreshed then)
PRIVATE_RECHECK_INTERVAL: float = 900.0
# A refreshed URL is checked with one header probe before replacing the current URL, unless the
# current URL expires within this many seconds or is already failing (see _refreshed_url_usable)
REFRESH_VALIDATE_EXPIRY_MARGIN: float = 300.0
# Minimum wait before requesting the next (optimistic) segment at the live edge
OPTIMISTIC_MIN_WAIT: float = 2.0
# Refresh the URL once 403 errors have persisted this long since the last refresh
REFRESH_403_AFTER_SECONDS: float = 30.0
# A stream URL that was left because it was refused is not used again for this long, unless every other
# URL is about to expire (see _use_retained_url)
REFUSED_URL_RETRY_SECONDS: float = 300.0
# Once the stream continues under a new manifest, the previous one is finished after this many header
# probes in a row (WAIT_INTERVAL_SECONDS apart) were answered with nothing left to download
SUPERSEDED_IDLE_PROBES: int = 2
# Probes that get no answer (network errors, 5xx) don't count, but it is finished after this many in total
SUPERSEDED_MAX_WAITS: int = 90
# Wait before handing a stream that turned private over to stream recovery (improves success)
RECOVERY_HANDOFF_DELAY: float = 300.0
# Wait for in-flight requests before handing a private stream over to recovery
PRIVATE_DRAIN_WAIT: float = 5.0
# A stream URL that is about to expire without having been refreshed (refreshes failing: rate
# limiting, YouTube's bot check) is handed to stream recovery this many seconds before it expires
# while segments remain, so they are downloaded with more threads before it stops working; with
# nothing left to download, the download finishes (and is merged) this many seconds before expiry
EXPIRY_RECOVERY_MARGIN: float = 600.0
EXPIRY_FINISH_MARGIN: float = 120.0
# Queued segments at least this far behind the head count as a backlog for that hand-off (the
# newest few are only waiting for the live loop's next submission)
EXPIRY_BACKLOG_SEGMENTS: int = 5
# How long the live chat thread gets to stop after its timeout before it is abandoned
LIVE_CHAT_STOP_GRACE: float = 10.0
# How often a live chat that ended early checks for a newer info.json refresh (see _next_live_chat_info)
LIVE_CHAT_RETRY_POLL: float = 2.0
# A live chat that ended is only downloaded again once a segment arrives this long after it ended
# (segments are at most 5s long, so the stream is still going rather than finishing its last ones)
LIVE_CHAT_RETRY_SEGMENT_DELAY: float = 20.0
# A live chat that ended (e.g. failed during a network outage) while segments keep arriving asks the
# stream downloaders for an early URL refresh after this long, as their regular refresh may be hours
# away, and asks again at this interval until a refresh arrives
LIVE_CHAT_REFRESH_REQUEST_DELAY: float = 60.0
LIVE_CHAT_REFRESH_REQUEST_INTERVAL: float = 300.0
# Pause in stream recovery when 401 errors are received
RECOVERY_401_SLEEP: float = 60.0
# Minimum seconds since the last URL refresh before segments that exhausted their retries trigger another one
EXHAUSTED_REFRESH_MIN_INTERVAL: float = 300.0

# SQLite page sizes. Large pages mean fewer overflow pages for large segment BLOBs and align better
# with ZFS' default 128K recordsize; audio segments are small so a smaller page limits the
# partially filled final overflow page of each BLOB.
SQLITE_VIDEO_PAGE_SIZE: int = 65536
SQLITE_AUDIO_PAGE_SIZE: int = 16384
# Checkpoint / truncate the WAL after roughly this many bytes
SQLITE_WAL_TARGET_BYTES: int = 64 * 1024 * 1024
# Max host parameters per statement (SQLite's lowest historical default limit is 999)
SQLITE_MAX_VARIABLES: int = 900
# Number of pending segments after which no new downloads are submitted (e.g. disk full)
STORE_BACKLOG_FACTOR: int = 10
# Direct-to-ts: a failing write (disk full, network share hiccup, file locked by antivirus) is retried
# every loop iteration; the download is given up only after this many consecutive failures spanning
# at least DIRECT_WRITE_GIVE_UP_SECONDS
DIRECT_WRITE_MAX_FAILURES: int = 10
DIRECT_WRITE_GIVE_UP_SECONDS: float = 120.0
DIRECT_WRITE_RETRY_SLEEP: float = 1.0

WRITE_BUFFER_SIZE: int = 1024 * 1024
# File name components are limited to 255 bytes on ext4/ZFS/Btrfs (the Docker image runs on Linux);
# a Japanese title is 3 bytes per character in UTF-8. The output base name is kept short enough for
# the longest suffix added to it (e.g. ".2.140-drc.state.bkup.tmp", ".live_chat.json.part").
FILENAME_MAX_BYTES: int = 255
FILENAME_SUFFIX_RESERVE: int = 40
# Output template fields shortened (with yt-dlp's own "%(field).<N>B" byte limit) when a name is too long
_TITLE_FIELD_RE = re.compile(r'%\((fulltitle|title)\)s')
# Segment bodies are read in chunks of this size so the per-segment time limit can be checked
SEGMENT_READ_CHUNK_SIZE: int = 64 * 1024
ATOM_BASED_EXTENSIONS = frozenset({".mp4", ".m4a", ".mov", ".m4v", ".f4v", ".3gp"})
# Threads of the coordinator's task pool: the auxiliary file download plus one per selected format
COORDINATOR_WORKERS: int = 8

# ANSI terminal colour codes used to highlight some log lines (see colour())
RED, GREEN, YELLOW, DARK_YELLOW = "31", "92", "93", "33"


# ==============================================================================================
# Generic helpers
# ==============================================================================================

def colour(text: Any, code: str) -> str:
    """Wrap text in an ANSI colour code (RED, GREEN, YELLOW or DARK_YELLOW) for terminal output."""
    return f"\033[{code}m{text}\033[0m"


def _opt(options: dict, *keys: str, default: Any = None) -> Any:
    """Return the first non-None value of `keys` in options (supports internal + CLI key names)."""
    for key in keys:
        value = options.get(key)
        if value is not None:
            return value
    return default


@functools.lru_cache(maxsize=1)
def http2_available() -> bool:
    try:
        import h2  # noqa: F401
        return True
    except ImportError:
        return False


def proxy_for_httpx(proxies: Optional[Union[str, dict]]) -> tuple[Optional[str], Optional[dict[str, httpx.HTTPTransport]]]:
    """
    Convert the --proxy option into httpx's (proxy, mounts) arguments.
    A string is a single proxy; a dict maps URL patterns to proxies (https://www.python-httpx.org/advanced/proxies).
    requests-style keys ("http"/"https") are converted to httpx patterns ("http://"/"https://").
    """
    if not proxies:
        return None, None
    if isinstance(proxies, str):
        return proxies.strip() or None, None
    if isinstance(proxies, dict):
        mounts = {}
        for pattern, url in proxies.items():
            pattern = str(pattern)
            if "://" not in pattern:
                pattern = f"{pattern}://"
            mounts[pattern] = httpx.HTTPTransport(proxy=url) if url else None
        return None, mounts
    return None, None


def create_http_client(proxies=None, headers: Optional[dict] = None, max_connections: int = 10,
                       timeout: Optional[httpx.Timeout] = None) -> httpx.Client:
    proxy, mounts = proxy_for_httpx(proxies)
    limits = httpx.Limits(max_keepalive_connections=max_connections, max_connections=max_connections, keepalive_expiry=30)
    return httpx.Client(timeout=timeout or StreamDownloaderBase.timeout_config, limits=limits, proxy=proxy, mounts=mounts,
                        http1=True, http2=http2_available(), follow_redirects=True,
                        headers=headers or customheaders.get_httpx_header())


_httpx_logging_lock = threading.Lock()


def _quiet_httpx_logging(logger: LoggerLike) -> None:
    """Set httpx/httpcore loggers one level above our logger so request lines don't flood output."""
    current_level = logger.getEffectiveLevel()
    target_level = logging.WARNING if current_level == logging.NOTSET else min(current_level + 10, logging.ERROR)
    with _httpx_logging_lock:
        logging.getLogger("httpx").setLevel(target_level)
        logging.getLogger("httpcore").setLevel(target_level)


def parse_content_type(value: Optional[str]) -> tuple[Optional[str], Optional[str]]:
    """Split e.g. 'video/mp4; codecs=...' into ('video', 'mp4'). Returns (None, None) if malformed."""
    if not value or "/" not in str(value):
        return None, None
    major, _, minor = str(value).partition("/")
    minor = minor.split(";", 1)[0].strip()
    return major.strip().lower() or None, minor or None


def _path_components(path: str) -> list[str]:
    return [part for part in re.split(r'[\\/]', str(path)) if part]


def filename_excess_bytes(path: str) -> int:
    """
    Bytes by which `path` exceeds the file name limit: its last component (the base name the
    suffixes are added to) may use FILENAME_MAX_BYTES - FILENAME_SUFFIX_RESERVE bytes, folders
    FILENAME_MAX_BYTES. 0 or less if it fits.
    """
    parts = _path_components(path)
    if not parts:
        return 0
    excess = len(parts[-1].encode('utf-8')) - (FILENAME_MAX_BYTES - FILENAME_SUFFIX_RESERVE)
    for folder in parts[:-1]:
        excess = max(excess, len(folder.encode('utf-8')) - FILENAME_MAX_BYTES)
    return excess


def truncate_filename_bytes(path: str) -> str:
    """Cut the base name of `path` to the allowed bytes without splitting a character."""
    folder, base = os.path.split(str(path))
    limit = FILENAME_MAX_BYTES - FILENAME_SUFFIX_RESERVE
    base = base.encode('utf-8')[:limit].decode('utf-8', 'ignore').rstrip(' .') or "video"
    return os.path.join(folder, base) if folder else base


def describe_ranges(numbers: Iterable[int], limit: int = 20) -> str:
    """'3, 7-9, 12' for [3, 7, 8, 9, 12]; at most `limit` ranges are listed."""
    ranges: list[list[int]] = []
    for n in sorted(set(numbers)):
        if ranges and n == ranges[-1][1] + 1:
            ranges[-1][1] = n
        else:
            ranges.append([n, n])
    text = ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges[:limit])
    return text + (f", ... ({len(ranges) - limit} more ranges)" if len(ranges) > limit else "")


def _int_header(headers: Optional[httpx.Headers], name: str) -> Optional[int]:
    if headers is None:
        return None
    value = headers.get(name)
    if value is None:
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def estimate_segment_duration(head_time_sec: Optional[float], head_seq: Optional[int]) -> Optional[float]:
    """Average segment duration from X-Head-Time-Sec / X-Head-Seqnum. None if it can't be known yet."""
    if head_time_sec is None or head_seq is None or head_seq <= 0 or head_time_sec <= 0:
        return None
    return head_time_sec / head_seq


def is_relative_time(value: Optional[float]) -> bool:
    """
    True if a --start-time/--end-time value is relative to the live edge (negative).
    Uses the sign bit so that -0.0 ("-00:00", i.e. exactly the live edge) also counts as relative.
    """
    return value is not None and math.copysign(1.0, value) < 0


def resolve_window_seconds(start_time: Optional[float], end_time: Optional[float],
                           reference: Optional[float]) -> tuple[float, Optional[float]]:
    """
    Resolve --start-time/--end-time into absolute stream seconds.
    Negative values are relative to `reference` (the live edge's stream time when recording began).
    Returns (start, end) where end may be None (no end limit).
    """
    def absolute(value: Optional[float]) -> Optional[float]:
        if value is None:
            return None
        if is_relative_time(value):
            if reference is None:
                raise ValueError("A live edge reference time is required for negative start/end times")
            return max(0.0, reference + value)
        return float(value)

    start = absolute(start_time) or 0.0
    end = absolute(end_time)
    if end is not None and end <= start:
        raise ValueError(f"End time ({end:.0f}s) must be after start time ({start:.0f}s) of the stream")
    return start, end


def seconds_to_segment_window(start_seconds: float, end_seconds: Optional[float], segment_duration: float) -> tuple[int, float]:
    """Convert absolute seconds into an inclusive (start_seg, end_seg) range. end_seg may be inf."""
    start_seg = int(start_seconds // segment_duration)
    end_seg: float = float('inf') if end_seconds is None else -int(-end_seconds // segment_duration)
    return start_seg, end_seg


def next_refresh_time(now: float, expire: Optional[float], interval_override: Optional[float],
                      jitter: float, margin: float = URL_REFRESH_EXPIRY_MARGIN) -> float:
    """
    When the next periodic URL refresh is due.
    - With an interval override: now + interval - random jitter.
    - Otherwise refresh `margin` seconds before the URL expires, minus random jitter, so that many
      processes started together don't all run yt-dlp at the same moment.
    - Without an expire time: fall back to an hourly refresh.
    """
    jitter_value = random.uniform(0.0, max(0.0, jitter or 0.0))
    if interval_override and interval_override > 0:
        return now + max(URL_REFRESH_MIN_INTERVAL, interval_override - jitter_value)
    if expire:
        return max(now + URL_REFRESH_MIN_INTERVAL, float(expire) - margin - jitter_value)
    return now + max(URL_REFRESH_MIN_INTERVAL, URL_REFRESH_FALLBACK_INTERVAL - jitter_value)


def base_output_path(options: dict, info_dict: dict) -> str:
    """Temp path prefix (without extension) for files of this video: <temp or download folder>/<filename>."""
    filename = options.get('filename') or info_dict.get('id')
    # Without --temp-folder, files are created in the download (output) folder, not the current directory
    folder = options.get("temp_folder") or options.get("download_folder")
    return os.path.join(folder, filename) if folder else filename


# Image types a thumbnail can be embedded as as-is, with the extension each is saved with
EMBEDDABLE_IMAGE_TYPES = {'image/jpeg': ('.jpg', '.jpeg'), 'image/png': ('.png',)}


def _sniff_image_type(path) -> Optional[str]:
    """
    MIME type of an image from its first bytes (JPEG, PNG or WebP), None if unknown or unreadable.
    The extension can't be trusted: YouTube may send WebP data for a .jpg URL, and yt-dlp names the
    file after the URL.
    """
    try:
        with open(path, 'rb') as f:
            head = f.read(12)
    except OSError:
        return None
    if head.startswith(b'\xff\xd8\xff'):
        return 'image/jpeg'
    if head.startswith(b'\x89PNG\r\n\x1a\n'):
        return 'image/png'
    if head[:4] == b'RIFF' and head[8:12] == b'WEBP':
        return 'image/webp'
    return None


def _remove_file(path: Optional[str], logger: Optional[LoggerLike] = None) -> None:
    if not path:
        return
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError as e:
        if logger:
            logger.warning(f"Unable to remove {path}: {e}")


# ==============================================================================================
# MP4 atom cleaning (via ytarchive)
# ==============================================================================================
# Each fragmented MP4 segment carries its own ftyp/moov header atoms and a sidx index. When
# segments are concatenated, only the first segment's headers are kept and every sidx is dropped.

def get_atoms(data) -> dict[str, dict[str, int]]:
    """Parse top level atoms -> {name: {"ofs", "len"}} (last occurrence wins, as before)."""
    return {name: {"ofs": ofs, "len": length} for name, ofs, length in iter_atoms(data)}


def iter_atoms(data) -> Iterable[tuple[str, int, int]]:
    """Yield (name, offset, length) for each top level atom until the data stops looking like MP4."""
    ofs = 0
    data_len = len(data)
    view = memoryview(data)
    while ofs + 8 <= data_len:
        # '>I' reads 4 bytes as a Big-Endian Unsigned Int (the standard MP4 length format)
        alen = struct.unpack_from('>I', view, ofs)[0]
        # Length can't be smaller than the 8 byte header (this also stops at size 0 "to end of file"
        # and size 1 "64-bit size" atoms, which are left untouched).
        if alen < 8 or ofs + alen > data_len:
            break
        aname = view[ofs + 4:ofs + 8].tobytes().decode(errors='ignore')
        yield aname, ofs, alen
        ofs += alen


def clean_segment_parts(data, first: bool = True) -> list[memoryview]:
    """
    Return zero-copy slices of `data` with the unwanted atoms removed.
    sidx is always removed; ftyp and moov are only kept for the first segment.
    """
    bad_atoms = {"sidx"} if first else {"sidx", "ftyp", "moov"}
    view = memoryview(data)
    parts: list[memoryview] = []
    cursor = 0
    for name, ofs, length in iter_atoms(data):
        if name in bad_atoms:
            if ofs > cursor:
                parts.append(view[cursor:ofs])
            cursor = ofs + length
    if cursor == 0:
        return [view]
    if cursor < len(data):
        parts.append(view[cursor:])
    return parts


def clean_segment(data, first: bool = True) -> bytes:
    """Cleaned copy of a segment (prefer write_segment for writing to files, which avoids the copy)."""
    return b"".join(clean_segment_parts(data, first=first))


def write_segment(f: BinaryIO, data, clean: bool, first: bool) -> int:
    """Write a segment to f, optionally cleaning atoms. Returns the number of bytes written."""
    if not clean:
        return f.write(data)
    return sum(f.write(part) for part in clean_segment_parts(data, first=first))


def should_clean(ext: Optional[str]) -> bool:
    """Atom cleaning only applies to MP4 style containers (unknown extensions are assumed MP4)."""
    if not ext:
        return True
    ext = str(ext).lower()
    if not ext.startswith("."):
        ext = f".{ext}"
    return ext in ATOM_BASED_EXTENSIONS


# ==============================================================================================
# FileInfo
# ==============================================================================================

class FileInfo(Path):
    """
    A Path to a produced file that also records what it contains (file_type, e.g. 'video',
    'thumbnail' or 'merged'; and for streams the format ID, codecs, language and protocol),
    which the muxing and moving steps use.
    """
    _file_type: str = None
    _format: str = None
    _acodec: str = None
    _vcodec: str = None
    _language: str = None
    _protocol: str = None

    def __new__(cls, *args, **kwargs):
        # 1. Pop custom arguments so they don't go to Path.__new__
        file_type = kwargs.pop("file_type", None)
        format = kwargs.pop("format", None)
        acodec = kwargs.pop("acodec", None)
        vcodec = kwargs.pop("vcodec", None)
        language = kwargs.pop("language", None)
        protocol = kwargs.pop("protocol", None)
        # 2. Create the instance using Path's machinery
        instance = super().__new__(cls, *args, **kwargs)

        # 3. Store the values on the instance
        instance._file_type = file_type
        instance._format = format
        instance._acodec = acodec
        instance._vcodec = vcodec
        instance._language = language
        instance._protocol = protocol
        return instance

    def __init__(self, *args, **kwargs):
        # 4. Overriding __init__ is CRITICAL.
        # We must NOT pass file_type or format to super().__init__
        for key in ("file_type", "format", "acodec", "vcodec", "language", "protocol"):
            kwargs.pop(key, None)
        super().__init__(*args, **kwargs)

    @property
    def file_type(self):
        return self._file_type

    @file_type.setter
    def file_type(self, value):
        self._file_type = value

    def __repr__(self):
        return f"{super().__repr__()} (file_type={self._file_type})"

    def to_dict(self):
        return {
            "filename": str(self),
            "filetype": str(self._file_type),
            "format": str(self._format)
        }


# ==============================================================================================
# Segment stores
# ==============================================================================================

class SegmentStore:
    """
    Buffers downloaded segments and persists them. `downloaded` contains only segments confirmed
    to be on disk; `pending` holds downloaded segments not yet confirmed.
    """
    def __init__(self, logger: LoggerLike, batch_size: int = 5):
        self.logger = logger
        self.batch_size: int = max(1, int(batch_size or 1))
        self.downloaded: set[int] = set()
        self.pending: dict[int, bytes] = {}

    def add(self, seg: int, data: bytes) -> None:
        """Buffer a segment, keeping the larger copy if it was downloaded more than once."""
        existing = self.pending.get(seg)
        if existing is None or len(data) > len(existing):
            self.pending[seg] = data

    def has(self, seg: int) -> bool:
        return seg in self.downloaded or seg in self.pending

    def count(self) -> int:
        return len(self.downloaded) + sum(1 for seg in self.pending if seg not in self.downloaded)

    def is_backlogged(self) -> bool:
        """True if persisting is failing (e.g. disk full) and new downloads should pause."""
        return len(self.pending) >= max(self.batch_size * STORE_BACKLOG_FACTOR, 50)

    def first_needed(self) -> int:
        """Lowest segment number that may still need downloading."""
        return 0

    def flush(self, force: bool = False) -> None:
        raise NotImplementedError

    def size_on_disk(self) -> int:
        raise NotImplementedError

    def close(self) -> None:
        pass


class SQLiteSegmentStore(SegmentStore):
    """
    Segments stored as BLOBs in an SQLite database (one row per segment, keyed by sequence number).

    Commits are batched (--batch-size) and every commit is verified by reading back the IDs and
    BLOB lengths of the batch; only verified segments leave the in-memory buffer.
    """
    UPSERT_SQL = '''
        INSERT INTO segments (id, segment_data)
        VALUES (?, ?)
        ON CONFLICT(id) DO UPDATE SET
            segment_data = excluded.segment_data
        WHERE LENGTH(excluded.segment_data) > LENGTH(segments.segment_data);
    '''

    def __init__(self, path: str, logger: LoggerLike, batch_size: int = 5, page_size: int = SQLITE_VIDEO_PAGE_SIZE,
                 journal_mode: str = "wal"):
        super().__init__(logger=logger, batch_size=batch_size)
        self.path: str = path
        self.in_memory: bool = path == ':memory:'
        self.page_size: int = page_size
        self.journal_mode: str = str(journal_mode or "wal").lower()
        if self.journal_mode not in ("wal", "truncate"):
            raise ValueError(f"Unsupported journal mode: {journal_mode}")
        self._failed_flushes: int = 0
        self.conn: Optional[sqlite3.Connection] = None
        self.open()

    def open(self) -> None:
        # isolation_level=None: autocommit mode, transactions are managed explicitly in flush()
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        if not self.in_memory:
            # page_size only takes effect before the database is initialised, so it MUST be set before
            # journal_mode (switching to WAL initialises the file). Ignored for existing databases.
            conn.execute(f'PRAGMA page_size = {int(self.page_size)};')
            conn.execute(f'PRAGMA journal_mode = {self.journal_mode.upper()};')
            conn.execute('PRAGMA synchronous = NORMAL;')
            conn.execute('PRAGMA temp_store = MEMORY;')
            # No memory mapping: on ZFS mmap'd files are cached twice (ARC + page cache), and the only
            # large read (the final merge) is sequential so it gains nothing from mmap elsewhere.
            conn.execute('PRAGMA mmap_size = 0;')
            conn.execute('PRAGMA cache_size = -4000;')
            if self.journal_mode == "wal":
                actual_page_size = conn.execute('PRAGMA page_size;').fetchone()[0] or self.page_size
                conn.execute(f'PRAGMA wal_autocheckpoint = {max(1000, SQLITE_WAL_TARGET_BYTES // actual_page_size)};')
            # Keep the WAL / journal file from staying at its peak size after a checkpoint
            conn.execute(f'PRAGMA journal_size_limit = {SQLITE_WAL_TARGET_BYTES};')
        conn.execute('''
            CREATE TABLE IF NOT EXISTS segments (
                id INTEGER PRIMARY KEY,
                segment_data BLOB
            )
        ''')
        self.conn = conn
        self.downloaded = {row[0] for row in conn.execute("SELECT id FROM segments")}

    def flush(self, force: bool = False) -> None:
        if not self.pending or self.conn is None:
            return
        if len(self.pending) < self.batch_size and not force:
            return

        self.logger.debug(f"Writing {len(self.pending)} segments to file...")
        # Sort by ID for linear B-Tree insertion (avoids page splitting)
        batch = sorted(self.pending.items())
        try:
            self.conn.execute('BEGIN')
            self.conn.executemany(self.UPSERT_SQL, batch)
            self.conn.execute('COMMIT')
        except Exception:
            self._failed_flushes += 1
            # Log the full trace once, then only briefly so a persistent failure (disk full) doesn't flood logs
            if self._failed_flushes <= 1 or self._failed_flushes % 50 == 0:
                self.logger.exception(f"Batch insert failed ({self._failed_flushes} consecutive failures), segments kept in memory for retry")
            with contextlib.suppress(Exception):
                self.conn.execute('ROLLBACK')
            return

        self._failed_flushes = 0
        verified = self._verify(batch)
        for seg, _ in batch:
            if seg in verified:
                self.pending.pop(seg, None)
                self.downloaded.add(seg)
        unverified = len(batch) - len(verified)
        if unverified:
            self.logger.warning(f"{unverified} segment(s) could not be verified in {self.path} after commit, they will be written again")

    def _verify(self, batch: list[tuple[int, bytes]]) -> set[int]:
        """Return the segment IDs from batch that are present with at least the inserted length."""
        expected = {seg: len(data) for seg, data in batch}
        verified: set[int] = set()
        ids = list(expected.keys())
        try:
            for i in range(0, len(ids), SQLITE_MAX_VARIABLES):
                chunk = ids[i:i + SQLITE_MAX_VARIABLES]
                placeholders = ",".join("?" * len(chunk))
                rows = self.conn.execute(
                    f"SELECT id, length(segment_data) FROM segments WHERE id IN ({placeholders})", chunk)
                for seg, stored_len in rows:
                    # The upsert keeps the longer copy, so a longer stored BLOB is also valid
                    if (stored_len or 0) >= expected[seg]:
                        verified.add(seg)
        except Exception:
            self.logger.exception("Unable to verify committed segments")
        return verified

    def size_on_disk(self) -> int:
        if self.in_memory:
            return 0
        total = 0
        for path in (self.path, f"{self.path}-wal"):
            with contextlib.suppress(OSError):
                total += os.path.getsize(path)
        return total

    def merge_to_file(self, output_file: str, clean: bool) -> str:
        """
        Write all segments in order into output_file. Segments that could not be committed are
        merged from memory so that nothing that was downloaded is lost.
        """
        self.flush(force=True)
        if self.pending:
            self.logger.error(f"{len(self.pending)} segment(s) could not be written to {self.path}, merging them from memory")
        if not self.in_memory and self.journal_mode == "wal":
            # Fold the WAL into the main file first so the merge read is a plain sequential read
            with contextlib.suppress(Exception):
                self.conn.execute('PRAGMA wal_checkpoint(TRUNCATE);')

        leftovers = sorted((seg, data) for seg, data in self.pending.items() if seg not in self.downloaded)
        leftover_idx = 0
        is_first = True
        with open(output_file, 'wb', buffering=WRITE_BUFFER_SIZE) as f:
            # Iterating the cursor directly streams rows instead of loading everything into memory
            for seg, segment_data in self.conn.execute('SELECT id, segment_data FROM segments ORDER BY id'):
                # Interleave in-memory leftovers that belong before this row
                while leftover_idx < len(leftovers) and leftovers[leftover_idx][0] < seg:
                    write_segment(f, leftovers[leftover_idx][1], clean, is_first)
                    is_first = False
                    leftover_idx += 1
                pending_copy = self.pending.get(seg)
                if pending_copy is not None and len(pending_copy) > len(segment_data or b""):
                    segment_data = pending_copy
                write_segment(f, segment_data or b"", clean, is_first)
                is_first = False
            for _, data in leftovers[leftover_idx:]:
                write_segment(f, data, clean, is_first)
                is_first = False
        return output_file

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.flush(force=True)
            except Exception:
                self.logger.exception("Unable to flush segments while closing database")
            with contextlib.suppress(Exception):
                self.conn.close()
            self.conn = None

    def delete(self) -> None:
        self.close()
        if not self.in_memory:
            for path in (self.path, f"{self.path}-wal", f"{self.path}-shm", f"{self.path}-journal"):
                _remove_file(path, self.logger)


class DirectTSStore(SegmentStore):
    """
    Writes segments straight to the .ts file in sequence order. Out-of-order segments wait in
    memory until the gap before them is filled (or skipped after exceeding retries).
    Progress is recorded in a JSON state file (with a backup copy) so a restart can resume.
    """
    def __init__(self, ts_path: str, state_path: str, backup_path: str, logger: LoggerLike, clean: bool,
                 batch_size: int = 1):
        super().__init__(logger=logger, batch_size=batch_size)
        self.ts_path: str = ts_path
        self.state_path: str = state_path
        self.backup_path: str = backup_path
        self.clean: bool = clean
        self.state: dict[str, int] = {'last_written': -1, 'file_size': 0}
        # Truncate once after resuming, as the file may contain data written after the last state save
        self._needs_truncate: bool = True
        # Segments given up (gaps in the .ts file), for the end-of-download report
        self.skipped: list[int] = []
        # Consecutive failed writes and when the first of them happened (see flush)
        self._failed_writes: int = 0
        self._first_failed_write: Optional[float] = None
        self._load_existing_state()

    @property
    def last_written(self) -> int:
        return int(self.state.get('last_written', -1))

    def _load_existing_state(self) -> None:
        """Restore download progress if a state file exists and agrees with the .ts file."""
        if not os.path.exists(self.ts_path):
            return
        ts_size = os.path.getsize(self.ts_path)
        # The newest state file is tried first. It is only valid if the .ts file is at least as
        # large as the recorded size (it may not be after an OS crash), otherwise the backup is used.
        for path in (self.state_path, self.backup_path):
            if not os.path.exists(path):
                continue
            try:
                with open(path, "r") as file:
                    loaded = json.load(file)
                if ts_size >= loaded.get('file_size', 0) and loaded.get('last_written', None) is not None:
                    self.state = {'last_written': int(loaded['last_written']), 'file_size': int(loaded.get('file_size', 0))}
                    self.logger.debug(f"Resumed state: {self.state}")
                    return
            except Exception as e:
                self.logger.warning(f"Failed to load state file {path}: {e}")

    def _save_state(self) -> None:
        """Atomically write the state file, keeping the previous one as a backup."""
        tmp_path = f"{self.state_path}.tmp"
        try:
            with open(tmp_path, "w") as f:
                json.dump(self.state, f, indent=4)
            if os.path.exists(self.state_path):
                os.replace(self.state_path, self.backup_path)
            os.replace(tmp_path, self.state_path)
        except Exception as e:
            self.logger.warning(f"Failed to save state file: {e}")

    def is_fresh(self) -> bool:
        return self.state.get('file_size', 0) == 0 and self.last_written < 0

    def set_start(self, start_seg: int) -> None:
        """
        Begin writing at start_seg (used for --start-time) if nothing has been written yet. Only moves
        forward: the start may already have been moved to the oldest available segment (advance_to).
        """
        if self.state.get('file_size', 0) == 0 and start_seg - 1 > self.last_written:
            self.state['last_written'] = start_seg - 1
            for old in [s for s in self.pending if s < start_seg]:
                self.pending.pop(old, None)

    def has(self, seg: int) -> bool:
        return seg <= self.last_written or seg in self.pending

    def count(self) -> int:
        return max(0, self.last_written + 1) + len(self.pending)

    def first_needed(self) -> int:
        return self.last_written + 1

    def add(self, seg: int, data: bytes) -> None:
        if seg > self.last_written:
            super().add(seg, data)

    def advance_to(self, seg: int) -> None:
        """Continue writing at segment seg: the segments before it are no longer available."""
        if seg > self.last_written + 1:
            if not self.is_fresh():
                self.logger.warning(f"Segments {self.last_written + 1}-{seg - 1} are no longer available, continuing at segment {seg}")
                self.skipped.extend(range(self.last_written + 1, seg))
            self.state['last_written'] = seg - 1
            for old in [s for s in self.pending if s < seg]:
                self.pending.pop(old, None)
            self.flush()

    def skip_to(self, seg: int) -> None:
        """Give up on segment `seg` (exceeded retries) so later segments can be written."""
        if seg == self.last_written + 1:
            self.state['last_written'] = seg
            self.skipped.append(seg)
            self.flush()

    def is_backlogged(self) -> bool:
        """
        Pause new downloads only while writes are failing. Buffered RAM is already bounded by the
        downloader's reorder window, and pausing because of the buffer size alone can stall forever:
        the segment filling the gap would never be submitted again, so nothing could be written.
        """
        return self._failed_writes > 0

    def flush(self, force: bool = False) -> bool:
        """
        Write all consecutive buffered segments after last_written. Segments leave the buffer only
        once the file is closed successfully. A failed write is rolled back (the file is truncated
        to the last good size on the next attempt) and retried later. Returns False if the write
        failed; raises the error once writes have failed for too long.
        """
        if self.pending.get(self.last_written + 1) is None:
            return True
        saved_state = dict(self.state)
        written: list[int] = []
        try:
            mode = 'wb' if self.state.get('file_size', 0) == 0 else 'r+b'
            is_first = self.state.get('file_size', 0) == 0
            with open(self.ts_path, mode, buffering=WRITE_BUFFER_SIZE) as f:
                if mode != 'wb':
                    f.seek(self.state['file_size'])
                    if self._needs_truncate:
                        f.truncate()
                # Write all available consecutive segments
                while self.pending.get(self.last_written + 1) is not None:
                    seg = self.last_written + 1
                    write_segment(f, self.pending[seg], self.clean, is_first)
                    is_first = False
                    written.append(seg)
                    self.state['last_written'] = seg
                    self.state['file_size'] = f.tell()
        except OSError as e:
            self.state = saved_state
            self._needs_truncate = True
            self._on_write_failed(e)
            return False
        self._needs_truncate = False
        if self._failed_writes:
            self.logger.warning(f"Writing to {self.ts_path} succeeded again after {self._failed_writes} failed attempt(s)")
        self._failed_writes = 0
        self._first_failed_write = None
        for seg in written:
            self.pending.pop(seg, None)
        if written:
            self.logger.debug(f"Written segments {written[0]}-{written[-1]}, file size: {self.state['file_size']} bytes")
            self._save_state()
        # Drop anything that can no longer be written (at or before last_written)
        for seg in [s for s in self.pending if s <= self.last_written]:
            self.pending.pop(seg, None)
        return True

    def _on_write_failed(self, error: OSError) -> None:
        now = time.monotonic()
        self._failed_writes += 1
        if self._first_failed_write is None:
            self._first_failed_write = now
        failing_for = now - self._first_failed_write
        if self._failed_writes >= DIRECT_WRITE_MAX_FAILURES and failing_for >= DIRECT_WRITE_GIVE_UP_SECONDS:
            self.logger.error(f"Writing to {self.ts_path} failed {self._failed_writes} times over {failing_for:.0f}s, giving up. "
                              f"The state file keeps the progress up to segment {self.last_written}")
            raise error
        # Log the full trace once, then only briefly so a persistent failure doesn't flood the logs
        if self._failed_writes == 1:
            self.logger.exception(f"Writing segment {self.last_written + 1} to {self.ts_path} failed, it will be retried")
        elif self._failed_writes % 10 == 0:
            self.logger.warning(f"Writing to {self.ts_path} still failing ({self._failed_writes} consecutive failures): {error}")

    def _flush_until_written(self) -> None:
        """Flush, retrying a failing write (used at the end, where no loop iteration retries it)."""
        while not self.flush(force=True):
            time.sleep(DIRECT_WRITE_RETRY_SLEEP)

    def write_remaining(self) -> None:
        """At the end of a download, write buffered segments after gaps in order (gaps are skipped)."""
        self._flush_until_written()
        if not self.pending:
            return
        self.logger.warning(f"Writing {len(self.pending)} buffered segment(s) after missing segment(s) {self.last_written + 1}")
        for seg in sorted(self.pending):
            if seg not in self.pending or seg <= self.last_written:
                continue
            if seg > self.last_written + 1:
                self.skipped.extend(range(self.last_written + 1, seg))
                self.state['last_written'] = seg - 1
            self._flush_until_written()

    def size_on_disk(self) -> int:
        return int(self.state.get('file_size', 0))

    def delete_state_files(self) -> None:
        for path in (self.state_path, self.backup_path, f"{self.state_path}.tmp"):
            _remove_file(path, self.logger)


# ==============================================================================================
# Stream downloaders
# ==============================================================================================

class LoopAction(enum.Enum):
    PROCEED = 0    # carry on to submitting downloads this iteration
    CONTINUE = 1   # skip submitting this iteration
    BREAK = 2      # leave the download loop


class BackgroundRefresh:
    """
    A yt-dlp URL refresh running in a background thread, so segment downloads continue while
    yt-dlp works (an extraction can take many seconds). At most one runs per stream downloader.
    """
    def __init__(self) -> None:
        self._thread: Optional[threading.Thread] = None
        self._result: Optional[tuple[dict, str]] = None
        self._error: Optional[BaseException] = None

    @property
    def started(self) -> bool:
        """True from start() until the result is collected (even if the thread already finished)."""
        return self._thread is not None

    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, fetch: Callable[[], tuple[dict, str]]) -> None:
        def run() -> None:
            try:
                self._result = fetch()
            except BaseException as e:  # KeyboardInterrupt from an interrupted wait is also stored
                self._error = e

        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()

    def wait(self, timeout: Optional[float] = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def collect(self) -> tuple[Optional[tuple[dict, str]], Optional[BaseException]]:
        """Wait for the refresh to finish and return (result, error), ready for the next refresh."""
        self.wait()
        result, error = self._result, self._error
        self._thread = self._result = self._error = None
        return result, error


class StreamPaths:
    """All file paths used for one format of one stream."""
    def __init__(self, options: dict, video_id: str, format_id: str, in_memory: bool):
        # 'file_name' and 'folder' are legacy keys that were used inconsistently by older code paths
        self.filename: str = str(_opt(options, 'filename', 'file_name', default=video_id))
        self.folder: Optional[str] = _opt(options, 'download_folder', 'folder', default=None) or None
        if self.folder:
            os.makedirs(self.folder, exist_ok=True)

        def in_folder(name: str) -> str:
            return os.path.join(self.folder, name) if self.folder else name

        self.file_base_name: str = in_folder(self.filename)
        self.merged_file_name: str = in_folder(f"{self.filename}.{format_id}.ts")
        self.temp_db_file: str = ':memory:' if in_memory else in_folder(f'{self.filename}.{format_id}.temp')
        self.state_file: str = in_folder(f"{self.filename}.{format_id}.state")
        self.state_backup: str = in_folder(f"{self.filename}.{format_id}.state.bkup")


class StreamDownloaderBase:
    """
    Shared lifecycle for downloading the segments of a single format (one video or audio stream).

    Use as a context manager, then call live_dl() followed by finalize():

        with DownloadStream(info_dict, stream_url, options, livestream_coordinator) as stream:
            stream.live_dl()
            ts_file = stream.finalize()

    live_dl() runs the main loop, shared by all subclasses. Each iteration:

        check for kill / graceful stop
        _pre_iteration()            e.g. start or collect a background URL refresh
        _collect_results()          wait for finished downloads -> _on_segment_result()
        store.flush()               persist buffered segments (in batches)
        _evaluate()                 BREAK / CONTINUE / PROCEED (may wait for new segments)
        _submit_segments()          start downloads for _next_segments()

    Subclasses provide the storage (_make_store), the scheduling (_next_segments), the handling
    of results (_on_segment_result), the per-iteration decisions (_evaluate) and finalize().
    """
    timeout_config = httpx.Timeout(10.0, connect=5.0)
    ATOM_BASED_EXTENSIONS = ATOM_BASED_EXTENSIONS
    # 30-second hard limit for the entire download of one segment per attempt
    MAX_SEGMENT_DURATION: float = 30.0
    STATUS_FORCELIST = frozenset({204, 400, 401, 403, 404, 408, 413, 429, 500, 502, 503, 504})
    # Per segment request retry back-off: min(BACKOFF_MAX, BACKOFF_FACTOR * 2**attempt) seconds
    BACKOFF_FACTOR: float = 1.0
    BACKOFF_MAX: float = 4.0
    # Poll interval while waiting for futures
    POLL_INTERVAL: float = 1.0
    mode_name: str = "stream"

    def __init__(self, info_dict: dict, stream_url: Optional[YoutubeURL.YoutubeURL], options: Optional[dict] = None,
                 livestream_coordinator: Optional["LiveStreamDownloader"] = None, **kwargs):
        self.livestream_coordinator = livestream_coordinator
        if self.livestream_coordinator:
            self.logger: LoggerLike = self.livestream_coordinator.logger
            self.kill_all: threading.Event = self.livestream_coordinator.kill_all
            self.kill_this: threading.Event = self.livestream_coordinator.kill_this
        else:
            self.logger = logging.getLogger()
            self.kill_all = threading.Event()
            self.kill_this = threading.Event()
        self._local_stats: dict = {}
        # The stats of this download once another one uses the coordinator's entry (see _retire_stats)
        self._retired_stats: Optional[dict] = kwargs.get('stats')

        self.options: dict = dict(options or {})
        self.info_dict: dict = info_dict
        self.live_status: Optional[str] = info_dict.get('live_status') or kwargs.get('live_status')
        self._read_options()

        # --- Stream URL(s) ---
        self.stream_urls: list[YoutubeURL.YoutubeURL] = self._initial_stream_urls(stream_url, kwargs)
        if not self.stream_urls:
            raise ValueError(f"Stream URL not found for {self.resolution}, unable to continue")
        self.stream_url: YoutubeURL.YoutubeURL = self._choose_initial_url()
        self.id: str = info_dict.get('id') or self.stream_url.id
        # A stream with a video codec is video, everything else is audio
        self.type: str = "video" if (stream_url or self.stream_url).vcodec else "audio"
        self.format = self.stream_url.format_id
        self.ext: Optional[str] = self.stream_url.ext
        self.logger.debug(f"{self.id} stream URL parameters: {json.dumps(self.stream_url.url_parameters)}")
        self._validate_urls()

        self.paths = StreamPaths(self.options, self.id, self.format, self.database_in_memory)
        self._init_state()

        _quiet_httpx_logging(self.logger)
        self.client: httpx.Client = self._create_client()
        self.store: SegmentStore = self._make_store()
        self.already_downloaded: set[int] = self.store.downloaded

        try:
            self.update_latest_segment()
        except BaseException:
            # Don't leak the open database / HTTP client if construction fails
            self.close()
            raise
        self.url_checked: float = time.time()
        # Consecutive URL refreshes that gave no URL for this format (see refresh_url)
        self.failed_url_refreshes: int = 0
        # Whether the refresh being processed gave a URL for this format (see _use_refreshed_url)
        self._refresh_found_url: bool = False
        # The URL whose backlog was handed to recovery before it expired (once per URL, see _on_url_expiring)
        self._expiry_recovery_url: Optional[str] = None
        self._schedule_next_refresh()
        self._stats()["latest_sequence"] = self.latest_sequence

    def _read_options(self) -> None:
        """Copy the options this class uses into attributes (internal key names first, then CLI names)."""
        self.batch_size: int = int(_opt(self.options, 'batch_size', default=10))
        self.max_workers: int = max(1, int(_opt(self.options, 'max_workers', 'threads', default=2)))
        self.fragment_retries: int = int(_opt(self.options, 'fragment_retries', 'segment_retries', default=10))
        self.yt_dlp_options: Optional[dict] = _opt(self.options, 'ytdlp_options', 'yt_dlp_options')
        self.include_dash: bool = bool(_opt(self.options, 'include_dash', 'dash', default=False))
        self.include_m3u8: bool = bool(_opt(self.options, 'include_m3u8', 'm3u8', default=False))
        self.force_m3u8: bool = bool(self.options.get('force_m3u8', False))
        # --no-live-from-start-fallback turns off the second extraction (see getUrls._live_from_start_fallback)
        self.live_from_start_fallback: bool = bool(self.options.get('live_from_start_fallback', True))
        self.resolution: str = self.options.get("resolution") or "bv+ba/best"
        self.yt_dlp_sort: Optional[str] = _opt(self.options, 'custom_sort', 'yt_dlp_sort')
        self.wait_limit: int = int(self.options.get("wait_limit") or 0)
        self.cookies: Optional[str] = self.options.get('cookies')
        self.proxies = _opt(self.options, 'proxies', 'proxy')
        self.database_in_memory: bool = bool(self.options.get('database_in_memory', False))
        self.url_refresh_interval: Optional[float] = self.options.get('url_refresh_interval')
        self.url_refresh_jitter: float = float(_opt(self.options, 'url_refresh_jitter', default=DEFAULT_URL_REFRESH_JITTER))
        self.recovery_thread_multiplier: int = int(self.options.get('recovery_thread_multiplier', 2))
        # --start-time / --end-time in seconds (negative = relative to the live edge), None if not set
        self.start_time: Optional[float] = self.options.get('start_time')
        self.end_time: Optional[float] = self.options.get('end_time')
        # --capture-duration: stop this many seconds of stream time after the live edge when recording started
        capture = self.options.get('capture_duration')
        self.capture_duration: Optional[float] = float(capture) if capture is not None else None
        # --dvr-window (hours): segments older than this are not requested (0 disables the limit)
        dvr_hours = self.options.get('dvr_window')
        self.dvr_window: float = DVR_WINDOW_SECONDS if dvr_hours is None else max(0.0, float(dvr_hours) * 3600.0)

    def _init_state(self) -> None:
        """Initial values of the state that changes while downloading."""
        # Newest segment number the server has reported, and the estimated duration of one segment.
        # yt-dlp's target_duration (when the format has one) is the first estimate; the estimate
        # from the response headers replaces it once one arrives.
        self.latest_sequence: int = -1
        self.estimated_segment_duration: float = float(getattr(self.stream_url, "target_duration", None) or 0)
        self.is_403: bool = False
        self.is_401: bool = False
        self.is_private: bool = False
        # Consecutive refreshes reporting the video private while its URL still worked
        self._private_reports: int = 0
        self.is_members_error: bool = False
        self.refresh_retries: int = 0
        self.following_manifest_thread: Optional[threading.Thread] = None
        # Set once the stream continues under a new manifest: this one gets no more segments or URLs,
        # so the ones still available are downloaded with the known URLs (see _finish_superseded)
        self.manifest_superseded: bool = False
        # URLs left because they were refused, and when (time.monotonic(), see _use_retained_url).
        # Stream recovery still uses them
        self._abandoned_urls: dict[str, float] = {}
        # Status of the last header probe (None: no answer), see get_Headers
        self._last_probe_status: Optional[int] = None
        self._background_refresh = BackgroundRefresh()
        self._last_head_time: Optional[float] = None
        # SQLite connections may only be used by the thread that created them
        self.sqlite_thread = threading.get_ident()

        # The requested time window as segment numbers (inclusive). It can only be calculated once
        # the segment duration is known, see _try_resolve_window.
        self.start_seg: int = 0
        self.end_seg: float = float('inf')
        self._window_seconds: Optional[tuple[float, Optional[float]]] = None
        # Set if the stream restarted after the end of the window (see _window_for_new_manifest)
        self._window_ended: bool = False
        self._window_resolved: bool = self.start_time is None and self.end_time is None and self.capture_duration is None
        # Oldest segment YouTube still keeps (see _apply_dvr_window); start_seg never goes below it
        self._dvr_floor: int = 0
        # Set while the DVR floor couldn't be worked out yet (stream head unknown), see _retry_dvr_window
        self._dvr_pending: bool = False

    # --- Construction hooks (called by __init__, overridden by subclasses) ---

    def _initial_stream_urls(self, stream_url: Optional[YoutubeURL.YoutubeURL], kwargs: dict) -> list[YoutubeURL.YoutubeURL]:
        """All URLs this downloader may use. StreamRecovery uses several; the others only one."""
        return [stream_url] if stream_url is not None else []

    def _choose_initial_url(self) -> YoutubeURL.YoutubeURL:
        """The URL used for header probes and (by default) segment downloads."""
        return self.stream_urls[0]

    def _validate_urls(self) -> None:
        """Raise if the URLs can't be used (StreamRecovery: all of them have expired)."""
        pass

    def _make_store(self) -> SegmentStore:
        """Where downloaded segments are stored. Default: the SQLite temp database (or in memory)."""
        if self.database_in_memory:
            return SQLiteSegmentStore(':memory:', logger=self.logger, batch_size=self.batch_size)
        page_size = SQLITE_VIDEO_PAGE_SIZE if self.type == "video" else SQLITE_AUDIO_PAGE_SIZE
        journal_mode = self.options.get("temp_db_journal") or "wal"
        return SQLiteSegmentStore(self.paths.temp_db_file, logger=self.logger, batch_size=self.batch_size,
                                  page_size=page_size, journal_mode=journal_mode)

    # --- Context management ---

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def close(self) -> None:
        self.close_connection()
        with contextlib.suppress(Exception):
            self.client.close()

    def close_connection(self) -> None:
        """Close the segment store (flushing buffered segments). Kept under its historical name."""
        store = getattr(self, "store", None)
        if store is not None and threading.get_ident() == self.sqlite_thread:
            store.close()

    # --- Small helpers ---

    def _create_client(self) -> httpx.Client:
        return create_http_client(proxies=self.proxies, headers=self.info_dict.get("http_headers"),
                                  max_connections=self.max_workers + 2, timeout=self.timeout_config)

    def _ensure_client(self) -> httpx.Client:
        if self.client is None or self.client.is_closed:
            self.client = self._create_client()
        return self.client

    def _stats(self) -> dict:
        """Stats dictionary of this format (shared with the coordinator for printing)."""
        if self._retired_stats is not None:
            return self._retired_stats
        if self.livestream_coordinator:
            return self.livestream_coordinator.stats.setdefault(self.type, {})
        return self._local_stats.setdefault(self.type, {})

    def _retire_stats(self) -> None:
        """The progress shown is the new manifest's from now on: keep this download's stats apart from it."""
        if self.livestream_coordinator and self._retired_stats is None:
            self._retired_stats = self.livestream_coordinator.retire_stats(self.type)

    def _graceful_stop_requested(self) -> bool:
        return bool(self.livestream_coordinator and self.livestream_coordinator.graceful_stop.is_set())

    def get_expire_time(self, url: YoutubeURL.YoutubeURL) -> Optional[int]:
        return url.expire

    def _url_is_valid(self, url: YoutubeURL.YoutubeURL, now: Optional[float] = None) -> bool:
        """URLs without an expire parameter are assumed to stay valid."""
        expire = self.get_expire_time(url)
        return expire is None or expire > (now or time.time())

    def unique_stream_urls(self, stream_urls: list) -> list:
        return list({str(stream_url): stream_url for stream_url in stream_urls}.values())

    def smart_sleep(self, timeout: float) -> None:
        """Sleep, but wake up early if a graceful stop or kill is requested."""
        deadline = time.monotonic() + max(0.0, timeout)
        graceful = self.livestream_coordinator.graceful_stop if self.livestream_coordinator else None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or self.kill_all.is_set() or self.kill_this.is_set():
                return
            if graceful is not None:
                if graceful.wait(min(remaining, 0.5)):
                    return
            else:
                time.sleep(min(remaining, 0.5))

    def check_kill(self, executor: Optional[concurrent.futures.ThreadPoolExecutor] = None, tasks=None) -> None:
        """Checks kill flags. If set, cancels outstanding work and raises KeyboardInterrupt."""
        if self.kill_all.is_set() or self.kill_this.is_set():
            try:
                self.logger.debug("Kill command detected, ending...")
                if executor is not None:
                    executor.shutdown(wait=True, cancel_futures=True)
                if tasks is not None:
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                self.close_connection()
            except Exception:
                self.logger.exception("Unable to perform cleanup")
            raise KeyboardInterrupt("Kill command executed")

    # --- HTTP ---

    def _probe_headers(self, client: httpx.Client, url: str) -> httpx.Response:
        """
        Request the response headers of `url` (the stream head: X-Head-Seqnum / X-Head-Time-Sec)
        without downloading a body. Uses HEAD, as yt-dlp and ytarchive do, so no segment bytes are
        sent and the connection is kept for reuse. Falls back to a GET closed before its body is
        read if HEAD doesn't report the stream head (remembered for this stream), as with HTTP/1.1
        closing a GET early discards its connection. If the GET fallback answers without the stream
        head too, it isn't sent again until the stream URL changes (see _use_refreshed_url).
        """
        use_head = getattr(self, "_head_probe_ok", None) is not False
        if use_head:
            response = client.head(url)
            status = response.status_code
            if "X-Head-Seqnum" in response.headers:
                self._head_probe_ok = True
                return response
            # An error status is the answer a GET would give too, once HEAD is known to work
            if status >= 400 and status not in (405, 501) and (getattr(self, "_head_probe_ok", None) or status not in (401, 403)):
                return response
            if getattr(self, "_get_fallback_useless", False):
                return response
        with client.stream("GET", url) as response:
            if "X-Head-Seqnum" in response.headers:
                if use_head:
                    self.logger.info(f"({self.format}) HEAD requests don't report the stream head, using GET for header probes")
                    self._head_probe_ok = False
            elif use_head and response.status_code in (200, 204):
                self.logger.debug(f"({self.format}) Neither HEAD nor GET report the stream head, probing with HEAD only")
                self._get_fallback_useless = True
            return response

    def get_Headers(self, url, client: Optional[httpx.Client] = None) -> Optional[httpx.Headers]:
        """Probe `url` for its response headers (see _probe_headers) and track 401/403 responses."""
        client = client if (client is not None and not client.is_closed) else self._ensure_client()
        self._last_probe_status = None
        try:
            response = self._probe_headers(client, str(url))
            self._last_probe_status = response.status_code
            # 200 and 204 responses appear to have valid headers so far
            if response.status_code in (200, 204):
                self.is_403 = self.is_401 = False
            elif response.status_code == 403:
                self.logger.warning("Received 403 error, marking for URL refresh...")
                self.is_403 = True
            elif response.status_code == 401:
                self.is_401 = True
            else:
                self.logger.debug(f"Error retrieving headers: {response.status_code}")
                self.logger.debug(json.dumps(dict(response.headers), indent=4))
            return response.headers
        except httpx.TimeoutException as e:
            self.logger.info(f"Timed out updating fragments: {e}")
        except Exception as e:
            self.logger.exception(colour(e, RED))
        return None

    def _url_problem(self, url: YoutubeURL.YoutubeURL) -> Optional[str]:
        """Why `url` can't be used, found with one header probe (None: it works). Raises on network errors."""
        response = self._probe_headers(self._ensure_client(), str(url))
        status = response.status_code
        if status in (401, 403, 404, 410):
            return f"answers {status}"
        if status in (200, 204) and _int_header(response.headers, "X-Head-Seqnum") is None:
            return "doesn't report the stream head"
        return None

    def _current_url_refused(self) -> Optional[bool]:
        """
        Check the current URL after a 401/403, which may have been a single segment's: with a header
        probe and a request for the newest segment (closed before its body is read), as a URL can
        pass the probe while its segments are refused. If it works, the 401/403 flags are cleared.
        Returns None if it can't be told (network error).
        """
        try:
            if self._url_problem(self.stream_url) is not None:
                return True
            if self.latest_sequence >= 0:
                with self._ensure_client().stream("GET", self.stream_url.segment(self.latest_sequence)) as response:
                    if response.status_code in (401, 403):
                        return True
        except KeyboardInterrupt:
            raise
        except Exception as e:
            self.logger.debug(f"({self.format}) Unable to check the current URL: {e}")
            return None
        self.is_403 = self.is_401 = False
        return False

    def _leave_refused_url(self) -> bool:
        """
        After 401/403s: move to an earlier URL, unless the current one works after all.
        Returns False if no URL is known to work.
        """
        if self._current_url_refused() is False:
            self.logger.debug(f"({self.format}) The current URL still works")
            return True
        return self._use_retained_url()

    def _use_retained_url(self, min_left: float = 0.0) -> bool:
        """
        Switch to another URL of this format that works, the one valid for longest first. Every URL
        used is kept in stream_urls until it expires, as an older one often keeps working when the
        newest is refused (a broken extraction, the video turning private or members-only).
        min_left: the current URL is about to expire: only consider URLs valid for at least this many
            more seconds. Without it the current URL was refused, and a URL that was refused in the
            last REFUSED_URL_RETRY_SECONDS isn't considered, so it can't alternate between failing URLs.
        """
        usable_until = time.time() + min_left
        refused_since = time.monotonic() - REFUSED_URL_RETRY_SECONDS

        def recently_refused(url: YoutubeURL.YoutubeURL) -> bool:
            return min_left <= 0 and self._abandoned_urls.get(str(url), float('-inf')) > refused_since

        def expiry(url: YoutubeURL.YoutubeURL) -> float:
            expire = self.get_expire_time(url)
            return float('inf') if expire is None else float(expire)

        for url in sorted(reversed(self.stream_urls), key=expiry, reverse=True):
            if str(url) == str(self.stream_url) or recently_refused(url) or not self._url_is_valid(url, usable_until):
                continue
            try:
                # Anything but a success (e.g. a 5xx) is no reason to switch
                response = self._probe_headers(self._ensure_client(), str(url))
            except KeyboardInterrupt:
                raise
            except Exception as e:
                self.logger.debug(f"({self.format}) Unable to check earlier URL {url!r}: {e}")
                continue
            if response.status_code not in (200, 204) or _int_header(response.headers, "X-Head-Seqnum") is None:
                continue
            self.logger.warning(f"({self.format}) Continuing with an earlier stream URL that still works: {url!r}")
            if min_left <= 0:
                self._abandoned_urls[str(self.stream_url)] = time.monotonic()
            self.stream_url = url
            self.is_403 = self.is_401 = False
            self._apply_head_headers(response.headers)
            return True
        return False

    def _refreshed_url_usable(self, new_url: YoutubeURL.YoutubeURL) -> bool:
        """
        Check a refreshed URL before it replaces the current one. A broken extraction (a missing
        PO token, a client change) often returns URLs that answer 403. While the current URL is
        unexpired and working, it is kept if the new URL is refused or doesn't report the stream
        head. If the current URL is expiring or failing there is nothing to lose, so the new one
        is used. An inconclusive check (network error) accepts the new URL.
        """
        now = time.time()
        if not self._url_is_valid(self.stream_url, now + REFRESH_VALIDATE_EXPIRY_MARGIN) or self.is_403 or self.is_401:
            return True
        try:
            reason = self._url_problem(new_url)
        except KeyboardInterrupt:
            raise
        except Exception as e:
            self.logger.debug(f"({self.format}) Unable to check the refreshed URL ({e}), using it")
            return True
        if reason:
            expires = datetime.fromtimestamp(int(self.stream_url.expire)).strftime('%Y-%m-%d %H:%M:%S') if self.stream_url.expire else "unknown"
            self.logger.warning(f"({self.format}) The refreshed URL {reason}; keeping the current URL, which still works (expires {expires})")
            return False
        return True

    def download_segment(self, segment_url: str, segment_order: int, client: Optional[httpx.Client] = None,
                         immediate_403s: bool = False, max_retries: Optional[int] = None) -> SegmentResult:
        """
        Download one segment, retrying failed requests up to `max_retries` times (default
        --segment-retries). Runs in the worker threads of live_dl's thread pool.
        """
        total_retries = self.fragment_retries if max_retries is None else max_retries

        for attempt in range(total_retries + 1):
            if self._graceful_stop_requested():
                return SegmentResult.failed(segment_order)
            if client is None or client.is_closed:
                client = self._ensure_client()
            is_last_attempt = attempt >= total_retries
            try:
                self.check_kill()
                return self._request_segment(client, segment_url, segment_order, immediate_403s,
                                             retry_on_error_status=not is_last_attempt)
            except httpx.ConnectTimeout:
                if is_last_attempt:
                    raise
            except (httpx.RequestError, httpx.HTTPStatusError, httpx.TimeoutException) as e:
                if is_last_attempt:
                    self.logger.warning(f"({self.format}) Unexpected error downloading segment {segment_order} file after {attempt} attempts {e}")
                    response = getattr(e, 'response', None) if isinstance(e, httpx.HTTPStatusError) else None
                    return SegmentResult.failed(segment_order, getattr(response, 'status_code', None))
            except KeyboardInterrupt:
                raise
            except Exception as e:
                self.logger.exception(f"Unknown error: {e}")
                if is_last_attempt:
                    return SegmentResult.failed(segment_order)

            # Exponential backoff with jitter so parallel workers don't retry in lock-step
            sleep_time = min(self.BACKOFF_MAX, self.BACKOFF_FACTOR * (2 ** attempt)) * random.uniform(0.75, 1.0)
            self.smart_sleep(sleep_time)
        return SegmentResult.failed(segment_order)

    def _request_segment(self, client: httpx.Client, segment_url: str, segment_order: int, immediate_403s: bool,
                         retry_on_error_status: bool) -> SegmentResult:
        """
        One GET request for a segment. Raises httpx.HTTPStatusError for a status in STATUS_FORCELIST
        while retries remain (retry_on_error_status), so download_segment retries it.
        """
        start_time = time.monotonic()
        with client.stream("GET", segment_url) as response:
            status = response.status_code
            headers = response.headers
            head_seq = _int_header(headers, "X-Head-Seqnum")
            head_seq = -1 if head_seq is None else head_seq

            if status == 403 and immediate_403s:
                # Recovery mode reacts to the first 403, not only once retries are used up
                self.is_403 = True
            if (status in self.STATUS_FORCELIST and retry_on_error_status
                    and not (status == 204 and self._empty_is_final(segment_order))):
                raise httpx.HTTPStatusError("Retryable Status", request=response.request, response=response)
            self._note_auth_status(status, segment_order)

            if status == 200:
                chunks: list[bytes] = []
                # Read in chunks to regularly check progress against the hard time limit
                for chunk in response.iter_bytes(chunk_size=SEGMENT_READ_CHUNK_SIZE):
                    if (time.monotonic() - start_time) > self.MAX_SEGMENT_DURATION:
                        raise httpx.TimeoutException(f"Download exceeded hard limit of {self.MAX_SEGMENT_DURATION}")
                    chunks.append(chunk)
                # A single join is the only copy of the data
                return SegmentResult(head_seq, b"".join(chunks), int(segment_order), status, headers)
            if status == 204:
                return SegmentResult(head_seq, b"", int(segment_order), status, headers)
            self.logger.warning(f"({self.format}) Unexpected status returned {status}")
            return SegmentResult(head_seq, None, int(segment_order), status, headers)

    def _note_auth_status(self, status: int, segment_order: int) -> None:
        """Track 401/403 responses (they trigger URL refreshes / recovery back-off); success clears them."""
        if status == 403:
            self.is_403 = True
            self.logger.warning(f"({self.format}) Encountered 403 status when downloading segment {segment_order}")
        elif status == 401:
            self.is_401 = True
            self.logger.warning(f"({self.format}) Encountered 401 status when downloading segment {segment_order}. This can be cause by using too many threads.")
        elif status in (200, 204):
            self.is_403 = self.is_401 = False

    def _apply_head_headers(self, headers: Optional[httpx.Headers], set_type_from_content: bool = False) -> None:
        """Update latest sequence, segment duration and extension from response headers."""
        if headers is None:
            return
        head_seq = _int_header(headers, "X-Head-Seqnum")
        if head_seq is not None and head_seq > self.latest_sequence:
            self._on_head_advanced(self.latest_sequence, head_seq)
            self.latest_sequence = head_seq
            self.logger.debug(f"Latest sequence: {self.latest_sequence}")

        head_time = _int_header(headers, "X-Head-Time-Sec")
        if head_time is not None:
            self._last_head_time = float(head_time)
            # Prefer the response's own head sequence; guards against dividing by a zero sequence
            duration = estimate_segment_duration(head_time, head_seq if head_seq else self.latest_sequence)
            if duration:
                self.estimated_segment_duration = duration
                self._recalculate_window()

        file_type, ext = parse_content_type(headers.get('Content-Type'))
        if file_type in ("video", "audio"):
            if set_type_from_content:
                self.type, self.ext = file_type, ext
            elif not self.ext:
                self.ext = ext

    def _on_head_advanced(self, old_head: int, new_head: int) -> None:
        """Called before latest_sequence moves from old_head to new_head."""
        pass

    def update_latest_segment(self, client: Optional[httpx.Client] = None, url=None) -> None:
        # Kill if keyboard interrupt is detected
        self.check_kill()
        headers = self.get_Headers(url=url or self.stream_url, client=client)
        self._apply_head_headers(headers)
        self._stats()["latest_sequence"] = self._window_latest()

    # --- Time window (--start-time / --end-time) ---

    def _time_reference(self, head_time: float) -> float:
        """Shared live-edge reference so video and audio resolve negative times identically."""
        if self.livestream_coordinator:
            return self.livestream_coordinator.resolve_time_reference(head_time)
        if not hasattr(self, "_own_time_reference"):
            self._own_time_reference = head_time
        return self._own_time_reference

    def _try_resolve_window(self) -> bool:
        """Resolve the requested time window into segment numbers. Returns True once resolved."""
        if self._window_resolved:
            return True
        if self.estimated_segment_duration <= 0:
            headers = self.get_Headers(url=self.stream_url)
            self._apply_head_headers(headers)
            if self.estimated_segment_duration <= 0:
                return False
        reference = None
        if is_relative_time(self.start_time) or is_relative_time(self.end_time) or self.capture_duration is not None:
            if self._last_head_time is None:
                return False
            reference = self._time_reference(self._last_head_time)
        end_time = self.end_time
        if self.capture_duration is not None:
            # Same as an end time capture_duration after the live edge (shared by all formats)
            end_time = reference + self.capture_duration
            self.logger.info(f"({self.format}) Recording until {end_time:.0f}s of stream time ({self.capture_duration:.0f}s after the current live edge)")
        self._window_seconds = resolve_window_seconds(self.start_time, end_time, reference)
        self._window_resolved = True
        self._recalculate_window()
        self.logger.debug(f"Segments calculated: Start={self.start_seg}, End={self.end_seg}")
        self._on_window_resolved()
        return True

    def _recalculate_window(self) -> None:
        # The estimate is refined as more segments arrive, so the segment window is recalculated
        if self._window_seconds is None or self.estimated_segment_duration <= 0:
            return
        self.start_seg, self.end_seg = seconds_to_segment_window(*self._window_seconds, self.estimated_segment_duration)
        self.start_seg = max(self.start_seg, self._dvr_floor)

    def _on_window_resolved(self) -> None:
        pass

    # --- DVR window (oldest segment YouTube keeps) ---

    def _segment_available(self, url: YoutubeURL.YoutubeURL, seg: int) -> Optional[bool]:
        """
        One GET for segment seg, closed before the body is read (HEAD answers 200 even for
        segments that are gone). True if it exists; False if gone (YouTube answers 500 for an
        expired segment, asked again once in case it was transient, or 404/410); None if the
        answer says nothing (403, a transient 502/503/504 that repeats, network error).
        """
        client = self._ensure_client()
        for attempt in range(2):
            try:
                with client.stream("GET", url.segment(seg)) as response:
                    status = response.status_code
            except KeyboardInterrupt:
                raise
            except Exception as e:
                self.logger.debug(f"({self.format}) DVR check of segment {seg} failed: {e}")
                return None
            if status == 200:
                return True
            if status in (404, 410):
                return False
            if status >= 500:
                if attempt == 0:
                    continue
                # Only 500 is YouTube's answer for an expired segment; other 5xx are transient
                return False if status == 500 else None
            return None
        return None

    def _find_dvr_floor(self) -> Optional[int]:
        """
        Oldest segment to request: 0 unless the stream is longer than the DVR window. None if it
        can't be worked out yet (stream head or segment duration unknown).
        """
        head, duration, window = self.latest_sequence, self.estimated_segment_duration, self.dvr_window
        if window <= 0:
            return 0
        if head < 0 or duration <= 0:
            return None
        constant = max(0, head - math.ceil(window / duration) + 1)
        if window < DVR_PROBE_MIN_SECONDS:
            # A short window was asked for (--dvr-window): use it as given
            return constant
        if head * duration <= DVR_PROBE_MIN_SECONDS:
            return 0
        oldest = max(0, head - math.ceil((window + DVR_PROBE_MARGIN_SECONDS) / duration) + 1)
        newest = max(0, head - math.ceil(min(window, DVR_PROBE_MIN_SECONDS) / duration) + 1)
        url = self.stream_url
        requests = 0

        def available(seg: int) -> Optional[bool]:
            nonlocal requests
            requests += 1
            return self._segment_available(url, seg)

        if available(oldest):
            floor = oldest
        elif available(newest) is not True:
            self.logger.debug(f"({self.format}) DVR check inconclusive, assuming the last {window / 3600:.0f} hours are available")
            return constant
        else:
            # Invariant: `oldest` is gone, `newest` exists
            floor = newest
            while newest - oldest > 1 and requests < DVR_PROBE_MAX_REQUESTS:
                middle = (oldest + newest) // 2
                result = available(middle)
                if result is None:
                    # Inconclusive: keep the older bound so nothing that may exist is skipped
                    floor = oldest
                    break
                if result:
                    newest = floor = middle
                else:
                    oldest = middle
        self.logger.debug(f"({self.format}) Oldest available segment {floor} (head {head}), found with {requests} request(s)")
        return floor

    def _dvr_floor_segment(self) -> Optional[int]:
        """The DVR floor, found once per stream manifest and shared between formats (None: not known yet)."""
        if self.livestream_coordinator:
            return self.livestream_coordinator.shared_dvr_floor((self.id, self.stream_url.manifest), self._find_dvr_floor)
        return self._find_dvr_floor()

    def _apply_dvr_window(self) -> None:
        """
        Don't request segments YouTube no longer has: raise start_seg to the oldest available one.
        If the stream head isn't known yet, _dvr_pending stays set and this is tried again later
        (see _retry_dvr_window).
        """
        floor = self._dvr_floor_segment()
        self._dvr_pending = floor is None
        if floor is None or floor <= 0:
            return
        self._dvr_floor = floor
        if floor > self.start_seg:
            hours = (self.latest_sequence - floor + 1) * self.estimated_segment_duration / 3600
            requested = "the requested start time" if self.start_time is not None else "the stream start"
            self.logger.warning(f"({self.format}) YouTube only keeps the last {hours:.1f} hours of this stream: downloading from "
                                f"segment {floor} instead of {requested} (segment {self.start_seg})")
            self.start_seg = floor
            self._on_dvr_floor(floor)

    def _on_dvr_floor(self, floor: int) -> None:
        """Called when the DVR floor raised start_seg (subclasses adjust their state)."""
        pass

    def _retry_dvr_window(self) -> None:
        """Apply the DVR window once the stream head and segment duration are known (if they weren't at the start)."""
        if getattr(self, "_dvr_pending", False) and self.latest_sequence >= 0 and self.estimated_segment_duration > 0:
            self._apply_dvr_window()

    def _window_limited(self) -> bool:
        return self.start_seg != 0 or self.end_seg != float('inf')

    def _in_window(self, seg: int) -> bool:
        return self.start_seg <= seg <= self.end_seg

    def _window_latest(self) -> int:
        """Latest sequence number expressed relative to the window (for stats)."""
        if self._window_limited():
            return int(max(0, min(self.latest_sequence, self.end_seg) - self.start_seg))
        return self.latest_sequence

    # --- URL refresh ---

    def _schedule_next_refresh(self) -> None:
        self.next_refresh_at: float = next_refresh_time(time.time(), self.get_expire_time(self.stream_url),
                                                        self.url_refresh_interval, self.url_refresh_jitter)

    def refresh_Check(self, wait: bool = True) -> Optional[RefreshOutcome]:
        """
        Refresh URLs if a periodic refresh is due, 403s persist, or no unexpired URL remains.
        Returns None if no refresh was needed, otherwise the outcome of refresh_url.
        """
        now = time.time()
        self.stream_urls = [url for url in self.unique_stream_urls(self.stream_urls) if self._url_is_valid(url, now)]

        # The live chat asks for an early refresh (see LiveStreamDownloader.request_refresh)
        requested = (self.livestream_coordinator is not None
                     and getattr(self.livestream_coordinator, "refresh_requested_at", 0.0) > self.url_checked)
        due = now >= self.next_refresh_at or requested
        recent_403 = (now - self.url_checked >= REFRESH_403_AFTER_SECONDS and self.is_403)
        # A private video keeps being downloaded with the known URLs: only check now and then whether it
        # is accessible again (see PRIVATE_RECHECK_INTERVAL)
        if due or ((recent_403 or len(self.stream_urls) <= 0) and not self.is_private):
            return self.refresh_url(wait=wait)
        return None

    def _fetch_refreshed_info(self, ignore_no_formats: bool) -> tuple[dict, str]:
        common = dict(cookies=self.cookies, additional_options=self.yt_dlp_options, include_dash=self.include_dash,
                      include_m3u8=(self.include_m3u8 or self.force_m3u8), ignore_no_formats=ignore_no_formats,
                      logger=self.logger, live_from_start_fallback=self.live_from_start_fallback)
        if self.livestream_coordinator:
            # The coordinator shares one extraction between all formats (and rate limits them)
            return self.livestream_coordinator.refresh_info_json(
                update_threshold=min(900.0, time.time() - self.url_checked), id=self.id, proxy=self.proxies, **common)
        return getUrls.get_Video_Info(self.id, wait=False, proxy=self.proxies, **common)

    def refresh_url(self, follow_manifest: bool = True, wait: bool = True, ignore_no_formats: bool = False) -> RefreshOutcome:
        """
        Refresh the stream URL with a yt-dlp extraction, which runs in a background thread.

        With wait=False this returns IN_PROGRESS while the extraction runs; call it again on a later
        loop iteration to collect the result. With wait=True it blocks until the result is in.
        """
        refresh = self._background_refresh
        # No new extraction once the stream continues under a new manifest or the download is stopping
        if (not refresh.started and self.following_manifest_thread is None and not self.manifest_superseded
                and not self._graceful_stop_requested()):
            self.logger.info(f"Starting background URL refresh for {self.format}")
            refresh.start(lambda: self._fetch_refreshed_info(ignore_no_formats))

        result = error = None
        if refresh.started:
            if refresh.is_running() and not wait:
                return RefreshOutcome.IN_PROGRESS
            result, error = refresh.collect()

        if self.following_manifest_thread is None and (error is not None or result is not None):
            self._refresh_found_url = False
            if self._process_refresh_result(result, error, follow_manifest):
                return RefreshOutcome.NEW_MANIFEST
            # Refreshes that gave no URL for this format (failed, rate limited, stream ended); see
            # _url_expiring. A URL that was found but not used yet (see _refreshed_url_usable) doesn't
            # count: it is used without a check once the current URL is close to expiry.
            self.failed_url_refreshes = 0 if self._refresh_found_url else self.failed_url_refreshes + 1

        if (self.is_403 or self.is_401) and len(self.stream_urls) > 1:
            # Requests were being refused: if that is still so with the URL used now, an earlier one may work
            if self._current_url_refused():
                self._use_retained_url()

        self.url_checked = time.time()
        self._schedule_next_refresh()
        if self._private_reports == 1:
            # Confirm an unconfirmed "private" report soon (see _on_video_inaccessible)
            self.next_refresh_at = min(self.next_refresh_at, self.url_checked + PRIVATE_CONFIRM_DELAY)
        if self.is_private:
            self.next_refresh_at = self.url_checked + PRIVATE_RECHECK_INTERVAL

        if self.live_status not in ['is_live', 'is_upcoming']:
            self.logger.debug("Livestream has ended.")
            return RefreshOutcome.ENDED

        # An expired URL of a replaced manifest can't be refreshed; _url_expiring finishes that download
        if not self.manifest_superseded and not self._url_is_valid(self.stream_url) and not self._use_retained_url():
            raise TimeoutError(f"Video is unavailable and stream url for {self.format} has expired, unable to continue...")

        return RefreshOutcome.STILL_LIVE

    def _process_refresh_result(self, result: Optional[tuple[dict, str]], error: Optional[BaseException],
                                follow_manifest: bool) -> bool:
        """Apply a refresh result. Returns True if a new manifest was detected."""
        try:
            if error:
                # Re-raised so the extraction errors below are handled in one place
                raise error
            info_dict, live_status = result
            self._private_reports = 0

            if live_status:
                self.live_status = live_status
            # Only a live (or upcoming) stream can have a new manifest. Once it has ended its live
            # formats are no longer listed, so searching for one would only fail with warnings.
            still_live = self.live_status in ('is_live', 'is_upcoming')

            if still_live and self.detect_manifest_change(info_json=info_dict, follow_manifest=follow_manifest) is True:
                return True

            if self._use_refreshed_url(info_dict, expected=still_live, follow_manifest=follow_manifest):
                return True
            if info_dict:
                self.info_dict = info_dict

        except getUrls.VideoInaccessibleError as e:
            self._on_video_inaccessible(e)
        except getUrls.VideoUnavailableError as e:
            self.logger.warning(f"Video unavailable; treating the active recording as post-live: {e}")
            self.live_status = "post_live"
        except getUrls.VideoProcessedError as e:
            # Livestream has been processed
            self.logger.exception(f"Error refreshing URL: {e}")
            self.logger.info("Livestream has ended and processed.")
            self.live_status = "was_live"
        except getUrls.LivestreamError:
            self.logger.debug("Livestream has ended.")
            self.live_status = "post_live"
        except getUrls.RateLimitException as e:
            # Expected now and then (the coordinator backs off); no traceback for each attempt
            self.logger.warning(f"({self.format}) URL refresh failed: {e}")
        except KeyboardInterrupt:
            raise
        except Exception as e:
            self.logger.exception(f"Error: {e}")
        return False

    def _use_refreshed_url(self, info_dict: dict, expected: bool = True, follow_manifest: bool = True) -> bool:
        """
        Switch to the fresh URL of this stream's format from a new extraction.
        expected=False (the stream has ended) logs a missing URL at debug rather than as a warning.
        Returns True if the URL belongs to a new manifest, which is downloaded separately instead.
        """
        resolution = self._same_format_selector()
        try:
            stream_url = YoutubeURL.Formats(logger=self.logger).getFormatURL(
                info_json=info_dict, resolution=resolution, sort=self.yt_dlp_sort, include_dash=self.include_dash,
                include_m3u8=self.include_m3u8, force_m3u8=self.force_m3u8, stream_type=self.type, logger=self.logger)
        except (yt_dlp.utils.ExtractorError, ValueError) as e:
            # Expected once a stream has ended: its live formats are no longer listed
            self.logger.debug(f"No refreshed URL for format {self.format}: {e}")
            stream_url = None
        if stream_url is None:
            message = f"Unable to refresh URLs for {self.id} on format {resolution} ({self.format})"
            if expected:
                self.logger.warning(message)
            else:
                self.logger.debug(message)
            return False
        if stream_url.url_kind != self.stream_url.url_kind:
            # Never expected (the selector matches the kind), but never mix kinds in one download
            self.logger.warning(f"Ignoring refreshed URL of {self.format}: {stream_url.url_kind} URL, downloading {self.stream_url.url_kind}")
            return False
        if stream_url.manifest and stream_url.manifest != self.stream_url.manifest:
            # The stream restarted and ended again before this refresh. The new manifest has its own
            # sequence numbers, so its segments must never be mixed into this download.
            self.logger.warning(f"({self.id}) New manifest for format {self.format} detected after the stream ended, starting a new instance for the new manifest")
            self._start_new_manifest(info_dict, stream_url, stream_url.manifest, follow_manifest)
            return True
        self._refresh_found_url = True
        if self.is_private:
            self.logger.info(f"{self.id} is accessible again, it is no longer treated as private")
            self.is_private = False
        if str(stream_url) != str(self.stream_url) and not self._refreshed_url_usable(stream_url):
            return False
        if stream_url.protocol != self.stream_url.protocol:
            self.logger.info(f"({self.format}) yt-dlp now lists this format as '{stream_url.protocol}' (was '{self.stream_url.protocol}'), "
                             f"the same {stream_url.url_kind} stream URL, continuing")
        if str(stream_url) != str(self.stream_url):
            # A new URL may report the stream head where the old one didn't (see _probe_headers)
            self._get_fallback_useless = False
        self.stream_url = stream_url
        self.stream_urls.append(stream_url)
        now = time.time()
        self.stream_urls = [url for url in self.unique_stream_urls(self.stream_urls) if self._url_is_valid(url, now)]
        self.refresh_retries = 0
        self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, f"Refreshed stream URL with {stream_url.format_id} - {stream_url.format_note}")
        self.is_members_error = False
        return False

    def _on_video_inaccessible(self, error: Exception) -> None:
        """
        The video can't be extracted any more. Work out why from the error message:
        private (or 403s already seen) -> stop / hand over to recovery once segments run out;
        members-only / premium -> keep downloading with the current URL until it returns 403s;
        anything else -> treat the stream as ended (post-live).
        """
        error_msg = str(error).lower()
        self.logger.warning(f"Video Inaccessible error: {error}")
        if "private" in error_msg and not self.is_403 and not self.is_401:
            self._private_reports += 1
            if self._private_reports < 2:
                # Seen in practice: one degraded extraction ("No title found in player responses")
                # reporting a working stream as private. Check again before stopping.
                self.logger.warning(f"{self.id} was reported private, but its stream URL still works. Checking again before treating it as private")
                self.next_refresh_at = time.time() + PRIVATE_CONFIRM_DELAY
                return
        if "private" in error_msg or self.is_403:
            self.logger.warning(f"{self.id} is Inaccessible and is either private or experiencing 403 errors. Marking as private.")
            self.is_private = True
        elif "membership" in error_msg or "premium" in error_msg:
            self.logger.warning(f"{self.id} is now members only or premium. Continuing until 403 errors")
            self.is_members_error = True
        else:
            if "recording is not available" in error_msg:
                self.logger.warning("Recording is not available, marking as post-live")
            else:
                self.logger.warning("Stream is inaccessible but not encountering 403 errors. Marking as post-live.")
            self.live_status = "post_live"

    # --- New manifest handling ---

    def _window_for_new_manifest(self) -> Optional[dict]:
        """
        The time window options for the manifest that replaces this one. The new manifest's time
        starts at 0 again, so what is left of the window is counted from where this one ended.
        None if the window ended before that: nothing of the new manifest was asked for.
        """
        if not self._window_resolved:
            # Replaced before the first segment was requested
            with contextlib.suppress(ValueError):
                self._try_resolve_window()
        if self._window_seconds is None:
            # No window, or nothing is known of this manifest: the options apply as they are
            return {}
        head_time = self._last_head_time
        if head_time is None:
            head_time = max(0, self.latest_sequence) * self.estimated_segment_duration
        if self.livestream_coordinator:
            head_time = self.livestream_coordinator.manifest_end_time((self.id, self.stream_url.manifest), head_time)
        start, end = self._window_seconds
        if end is not None and end <= head_time:
            return None
        return {
            "start_time": max(0.0, start - head_time) or None,
            "end_time": None if end is None else end - head_time,
            "capture_duration": None,
        }

    def _follow_new_manifest(self, info_json: dict, new_url: YoutubeURL.YoutubeURL, manifest_key, extra_options: Optional[dict] = None) -> None:
        """Start a thread downloading `new_url` into its own files, registered under manifest_key."""
        self.store.flush(force=True)
        new_options = copy.copy(self.options)
        new_options.update(extra_options or {})
        # Distinct file name (without folder; the folder is applied separately) so the new manifest
        # never shares a temp database / state file with this one
        new_options.update({
            "filename": f"{self.paths.filename}.{new_url.manifest}",
            "download_folder": self.paths.folder,
        })
        new_options.pop("file_name", None)
        new_params = {
            "info_dict": info_json,
            "stream_url": new_url,
            "manifest": manifest_key,
            "options": new_options,
        }
        download_function: Optional[Callable] = new_options.get("download_function")
        if download_function is not None:
            target, kwargs = download_function, new_params
        else:
            stream_cls = self.__class__
            coordinator = self.livestream_coordinator

            def run_standalone():
                # The instance must be created inside the thread: its SQLite connection can only be
                # used by the thread that created it
                with stream_cls(info_dict=info_json, stream_url=new_url, options=new_options,
                                livestream_coordinator=coordinator) as instance:
                    instance.live_dl()
                    instance.finalize()

            target, kwargs = run_standalone, {}
        self.following_manifest_thread = threading.Thread(target=target, kwargs=kwargs, daemon=True)
        self.following_manifest_thread.start()

    def _same_format_selector(self) -> str:
        """
        yt-dlp format selector matching this stream's format (itag) and URL kind. The kind, not
        yt-dlp's protocol label, is matched: a live adaptive format relabelled http_dash_segments
        after the stream ended is the same stream URL, while URLs of a different kind (DASH
        manifest, HLS) are never mixed into one download.
        """
        return (f"(bv/ba/best)[format_id~='^{self.stream_url.itag}(?:-.*)?$']"
                f"[{YoutubeURL.URL_KIND_FIELD}={self.stream_url.url_kind}]")

    def _find_format_url(self, info_json: dict, resolution: str, sort: Optional[str] = None) -> Optional[YoutubeURL.YoutubeURL]:
        return YoutubeURL.Formats().getFormatURL(info_json=info_json, resolution=resolution, sort=sort,
                                                 include_dash=self.include_dash, include_m3u8=self.include_m3u8,
                                                 force_m3u8=self.force_m3u8, stream_type=self.type)

    def _start_new_manifest(self, info_json: dict, new_url: YoutubeURL.YoutubeURL, manifest_key, follow_manifest: bool,
                            extra_options: Optional[dict] = None) -> None:
        self.manifest_superseded = True
        window = self._window_for_new_manifest()
        if window is None:
            self.logger.info(f"({self.format}) The requested time window ends before the new manifest, not downloading it")
            self._window_ended = True
        if follow_manifest and window is not None:
            self._retire_stats()
            self._follow_new_manifest(info_json, new_url, manifest_key=manifest_key, extra_options={**(extra_options or {}), **window})
        else:
            self.store.flush(force=True)

    def detect_manifest_change(self, info_json, follow_manifest: bool = True) -> bool:
        """
        A restarted stream gets a new manifest number in its URLs and restarts sequence numbers.
        Detect that and download the new manifest in a separate thread (and separate files).
        Returns True if a new manifest was found.
        """
        # 1. Look for the same format (itag) under a new manifest number
        resolution = self._same_format_selector()
        try:
            self.logger.debug(f"Searching for new manifest of same format {resolution}")
            new_url = self._find_format_url(info_json, resolution)
            if new_url is not None:
                is_new_manifest = (new_url.itag is not None and new_url.itag == self.stream_url.itag
                                   and new_url.url_kind == self.stream_url.url_kind
                                   and new_url.manifest != self.stream_url.manifest)
                if is_new_manifest:
                    self.logger.warning(f"({self.id}) New manifest for format {self.format} detected, starting a new instance for the new manifest")
                    self._start_new_manifest(info_json, new_url, new_url.manifest, follow_manifest)
                return is_new_manifest
        except (yt_dlp.utils.ExtractorError, ValueError):
            self.logger.warning(f"Unable to find stream of same format ({resolution}) for {self.id}")

        # 2. The same format is no longer available. Try the same resolution, then the best stream.
        searches = [(self.resolution, "resolution", {})]
        if self.resolution != "audio_only":
            searches.append(("bv+ba/best", "best", {"resolution": "bv+ba/best"}))
        for search_resolution, description, extra_options in searches:
            try:
                new_url = self._find_format_url(info_json, search_resolution, sort=self.yt_dlp_sort)
                if new_url is None:
                    continue
                self.logger.debug(f"Searching for new manifest of same {description} {search_resolution}")
                if new_url.itag is None or new_url.itag == self.stream_url.itag:
                    return False
                self.logger.warning(f"({self.id}) New manifest for {description} {search_resolution} detected, but not the same format as {self.format}, starting a new instance for the new manifest")
                # Register under the new manifest number. If the manifest number is unchanged
                # (only the format changed) use the old itag so this format's files aren't replaced.
                manifest_key = self.stream_url.itag if self.stream_url.manifest == new_url.manifest else new_url.manifest
                self._start_new_manifest(info_json, new_url, manifest_key, follow_manifest, extra_options)
                return True
            except (yt_dlp.utils.ExtractorError, ValueError):
                self.logger.warning(f"Unable to find any stream for {self.id} when searching {description} {search_resolution}")
        return False

    # --- Main loop hooks (called by live_dl, overridden by subclasses) ---

    def _on_start(self) -> None:
        """Called once before the first iteration. Subclasses set up their scheduling state here."""
        self._stats()['status'] = "recording"

    def _pre_iteration(self) -> None:
        """Called at the start of every iteration, before finished downloads are collected."""
        pass

    def _on_segment_result(self, seg: Optional[int], result: Optional[SegmentResult], error: Optional[BaseException]) -> None:
        """
        Called for every finished download_segment task. `result` is None if the task raised
        `error`. Store the data (self.store.add) or schedule a retry.
        """
        raise NotImplementedError

    def _evaluate(self) -> LoopAction:
        """
        Decide what the loop does next, after results are collected and stored:
        BREAK to finish, CONTINUE to skip submitting new downloads, PROCEED to submit them.
        May sleep (e.g. while waiting for new segments at the live edge).
        """
        raise NotImplementedError

    def _next_segments(self, capacity: int) -> list[int]:
        """Return up to `capacity` segment numbers to download next."""
        raise NotImplementedError

    def _url_for_segment(self, seg: int) -> str:
        return self.stream_url.segment(seg)

    def _download_args(self, seg: int) -> tuple:
        """Positional arguments for download_segment."""
        return (self._url_for_segment(seg), seg, self.client)

    def _on_finish(self) -> None:
        """Called once after the loop ends (also after a graceful stop)."""
        if self.following_manifest_thread is not None:
            self.following_manifest_thread.join()

    def _loop_result(self):
        """The value live_dl returns."""
        return True

    def _collect_results(self) -> tuple[int, int]:
        """Wait for finished downloads (or sleep if none are running) and process them."""
        if not self.future_to_seg:
            # concurrent.futures.wait returns immediately for an empty set, which would busy-loop
            self.smart_sleep(self.POLL_INTERVAL)
            return 0, 0
        done, not_done = concurrent.futures.wait(self.future_to_seg, timeout=self.POLL_INTERVAL,
                                                 return_when=concurrent.futures.FIRST_COMPLETED)
        for future in done:
            seg = self.future_to_seg.pop(future, None)
            result = error = None
            try:
                result = future.result()
            except BaseException as e:
                error = e
            try:
                if result is not None:
                    self._learn_from_response(result)
                    if result.data and self.livestream_coordinator is not None:
                        self.livestream_coordinator.note_segment_downloaded()
                else:
                    self._log_download_error(seg, error)
                self._on_segment_result(result.seg if result is not None else seg, result, error)
            except Exception:
                self.logger.exception(f"An unknown error occurred processing segment {seg}")
            finally:
                self.submitted_segments.discard(seg)
                if result is not None:
                    self.submitted_segments.discard(result.seg)
        return len(done), len(not_done)

    def _learn_from_response(self, result: SegmentResult) -> None:
        """Every segment response reports the stream head, which may reveal new segments."""
        size = "None" if result.data is None else f"{len(result.data)} bytes"
        self.logger.debug(colour(f"Format: {self.format}, Segnum: {result.seg}, Status: {result.status}, Data: {size}", GREEN))
        self._apply_head_headers(result.headers)
        if result.head_seq > self.latest_sequence:
            self.logger.debug(f"More segments available: {result.head_seq}, previously {self.latest_sequence}")
            self._on_head_advanced(self.latest_sequence, result.head_seq)
            self.latest_sequence = result.head_seq

    def _log_download_error(self, seg: Optional[int], error: Optional[BaseException]) -> None:
        """Log an exception raised by a download_segment task (KeyboardInterrupt means it was killed)."""
        if isinstance(error, httpx.ConnectTimeout):
            self.logger.warning(f'({self.format}) Experienced connection timeout while fetching segment {seg}')
        elif error is not None and not isinstance(error, KeyboardInterrupt):
            self.logger.error(f"An unknown error occurred downloading segment {seg}: {error}", exc_info=error)

    def _submit_segments(self, executor: concurrent.futures.ThreadPoolExecutor, done_count: int, not_done_count: int) -> None:
        # Grow the submission window while all submitted work completes quickly, shrink otherwise
        if not_done_count <= 0 and done_count > 0:
            self.thread_window_size = min(3 * self.thread_window_size, max(10, 20 * self.max_workers))
        else:
            self.thread_window_size = max(self.thread_window_size // 2, 2 * self.max_workers)
        limit = max(10, 2 * self.max_workers, self.thread_window_size)
        if self.store.is_backlogged():
            # Segments can't be persisted (e.g. disk full); don't download more into memory
            return
        capacity = limit - len(self.future_to_seg) + 1
        if capacity <= 0:
            return
        for seg in self._next_segments(capacity):
            self._submit(executor, seg)

    def _submit(self, executor: concurrent.futures.ThreadPoolExecutor, seg: int, max_retries: Optional[int] = None) -> None:
        if max_retries is None:
            max_retries = self._max_retries_for(seg)
        args = self._download_args(seg)
        future = executor.submit(self.download_segment, *args, max_retries=max_retries) if max_retries is not None \
            else executor.submit(self.download_segment, *args)
        self.future_to_seg[future] = seg
        self.submitted_segments.add(seg)

    def _max_retries_for(self, seg: int) -> Optional[int]:
        """Per-request retries for segment seg (None = --segment-retries)."""
        return None

    def stream_has_ended(self) -> bool:
        """
        True once yt-dlp reported the stream over (an info dict without live_status counts as live)
        or it continues under a new manifest, which ends this one.
        """
        return self.manifest_superseded or self.live_status in ENDED_LIVE_STATUSES

    def outcome(self) -> str:
        """
        Why a finished download stopped, for the channel monitor: 'window' (everything asked for with
        --end-time / --capture-duration is there), 'ended' (the stream is over) or 'incomplete' (it may
        still continue, e.g. its URL expired and couldn't be refreshed).
        """
        if self._graceful_stop_requested():
            return 'incomplete'
        if self._window_ended or (self.end_seg != float('inf') and self.latest_sequence >= self.end_seg):
            return 'window'
        return 'ended' if self.stream_has_ended() else 'incomplete'

    def _is_tail_segment(self, seg: int) -> bool:
        """One of the newest ENDED_TAIL_SEGMENTS sequence numbers reported by the server."""
        return self.latest_sequence >= 0 and seg > self.latest_sequence - ENDED_TAIL_SEGMENTS

    def _empty_is_final(self, seg: int) -> bool:
        """
        A 204 (no content) for one of the newest segments of an ended stream is YouTube's answer for
        a segment that was never created, so it isn't retried. Checked on every attempt: requests
        already retrying when the end is detected stop at their next response (each 204 is held for
        about 7.6 s, so retrying them delayed the end of a download by minutes).
        """
        return self.stream_has_ended() and self._is_tail_segment(seg)

    def live_dl(self):
        self.logger.info(colour(f"Starting download of live fragments ({self.format} - {self.stream_url.format_note}) [{self.mode_name}]", DARK_YELLOW))
        self.future_to_seg: dict[concurrent.futures.Future, int] = {}
        self.submitted_segments: set[int] = set()
        self.thread_window_size: int = 2 * self.max_workers
        self._on_start()

        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers,
                                                   thread_name_prefix=f"{self.id}-{self.format}") as executor:
            self._executor = executor
            try:
                while True:
                    self.check_kill(executor)
                    if self._graceful_stop_requested():
                        self.logger.info(f"Graceful stop triggered for {self.format}. Finalizing downloaded segments...")
                        break

                    self._pre_iteration()
                    done_count, not_done_count = self._collect_results()
                    self.store.flush()
                    self._update_progress_stats()

                    action = self._evaluate()
                    if action is LoopAction.BREAK:
                        break
                    if action is LoopAction.CONTINUE:
                        continue
                    self._submit_segments(executor, done_count, not_done_count)
            finally:
                self._executor = None
            self.store.flush(force=True)
        self._update_progress_stats()
        self._on_finish()
        return self._loop_result()

    def _update_progress_stats(self) -> None:
        stats = self._stats()
        stats["latest_sequence"] = self._window_latest()
        stats["downloaded_segments"] = self.store.count()
        stats["current_filesize"] = self.store.size_on_disk()

    # --- Finalisation ---

    def finalize(self) -> FileInfo:
        """
        Called once after live_dl() returns: produce the format's .ts file and return its FileInfo
        (the coordinator then deletes or keeps the temp database, see LiveStreamDownloader._run_stream).
        """
        raise NotImplementedError

    def _file_info(self, file_name: str) -> FileInfo:
        return FileInfo(file_name, file_type=self.type, format=self.format, vcodec=self.stream_url.vcodec,
                        acodec=self.stream_url.acodec, language=self.stream_url.language, protocol=self.stream_url.protocol)

    def combine_segments_to_file(self, output_file: str) -> str:
        """Write all segments of the SQLite store, in order, to output_file (the format's .ts file)."""
        self._stats()['status'] = "merging"
        self.logger.debug(f"Merging segments to {output_file}")
        self.store.merge_to_file(output_file, clean=should_clean(self.ext))
        self._stats()['status'] = "merged"
        return output_file

    def delete_temp_database(self) -> None:
        if isinstance(self.store, SQLiteSegmentStore):
            self.store.delete()

    # --- Backward-compatible aliases (not used by livestream_dl itself) ---

    @property
    def folder(self) -> Optional[str]:
        return self.paths.folder

    @property
    def file_base_name(self) -> str:
        return self.paths.file_base_name

    @property
    def merged_file_name(self) -> str:
        return self.paths.merged_file_name

    @property
    def temp_db_file(self) -> str:
        return self.paths.temp_db_file

    def should_clean(self, ext=None) -> bool:
        return should_clean(ext)

    def get_atoms(self, data):
        return get_atoms(data)

    def clean_segments(self, data, first=True):
        return clean_segment(data, first=first)


class DownloadStream(StreamDownloaderBase):
    """Downloads a live stream from the live edge (and any available DVR history) into SQLite."""
    mode_name = "Database"
    # Whether this mode can hand over to StreamRecovery when the stream turns private
    supports_recovery_handoff: bool = True
    new_manifest_message: str = "The stream continues under a new manifest, finishing the available segments of the previous one"

    # --- Live edge scheduling ---

    def _on_start(self) -> None:
        super()._on_start()
        self.latest_downloaded_segment: int = -1
        self.optimistic_fails: int = 0
        self.optimistic_seg: int = 0
        self.wait: int = 0
        self.segment_retries: dict[int, int] = {}
        # Min-heap of segment numbers waiting to be submitted, plus a membership set. New segment
        # numbers are added incrementally as the head advances, rather than rebuilding the full
        # range every iteration (which would cost O(stream length) per loop).
        self._queue: list[int] = []
        self._queued: set[int] = set()
        # Segments that exceeded their retries; re-queued if the stream URL changes
        self._exhausted: set[int] = set()
        # Newest segments of an ended stream that were given up as never created (see _on_tail_failure).
        # Not re-queued by a new URL; re-queued only if the head advances past them after all.
        self._given_up_tail: set[int] = set()
        # Segments the server answered with 204 (no content): nothing to write for them
        self._empty_segments: set[int] = set()
        self._frontier: int = self.store.first_needed()
        self._refresh_result = None
        # Whether the missing segments of a replaced manifest got their last attempt (see _finish_superseded)
        self._superseded_retried: bool = False
        # Header probes the server answered since the last activity (see _wait_for_segments)
        self._answered_probes: int = 0
        self._apply_dvr_window()
        self._enqueue_up_to(max(self.latest_sequence, self.latest_downloaded_segment))

    def _enqueue(self, seg: int) -> None:
        if (seg not in self._queued and not self.store.has(seg) and seg not in self._exhausted
                and seg not in self._given_up_tail):
            heapq.heappush(self._queue, seg)
            self._queued.add(seg)

    def _enqueue_up_to(self, top: int) -> None:
        """Queue all segments from the frontier up to `top` (inclusive)."""
        if not hasattr(self, "_frontier"):
            return
        start = max(self._frontier, self.start_seg)
        upper = top if self.end_seg == float('inf') else min(top, int(self.end_seg))
        for seg in range(start, upper + 1):
            self._enqueue(seg)
        self._frontier = max(self._frontier, top + 1)

    def _on_head_advanced(self, old_head: int, new_head: int) -> None:
        self._enqueue_up_to(new_head)
        revived = [seg for seg in getattr(self, "_given_up_tail", ()) if seg <= new_head - ENDED_TAIL_SEGMENTS]
        if revived:
            # The stream continued after all, so these segments were not the end of it
            self.logger.info(f"({self.format}) Stream head advanced to {new_head}, retrying segment(s) {revived} given up as missing")
            self._given_up_tail.difference_update(revived)
            self._empty_segments.difference_update(revived)
            for seg in revived:
                self.segment_retries.pop(seg, None)
                self._enqueue(seg)

    def _on_window_resolved(self) -> None:
        # Drop queued segments now outside the window and queue any that are now inside it
        if hasattr(self, "_queue"):
            self._queue = [seg for seg in self._queue if self._in_window(seg)]
            heapq.heapify(self._queue)
            self._queued = set(self._queue)
            self._frontier = min(self._frontier, max(self.start_seg, self.store.first_needed()))
            self._enqueue_up_to(max(self.latest_sequence, self.latest_downloaded_segment))

    def _reset_retries(self, reason: str) -> None:
        """A new stream URL may succeed where the old one failed, so retry exhausted segments."""
        self.logger.info(f"({self.format}) {reason}, resetting segment retry log")
        self.segment_retries.clear()
        exhausted, self._exhausted = self._exhausted, set()
        for seg in exhausted:
            self._enqueue(seg)

    def _pre_iteration(self) -> None:
        previous_url = self.stream_url
        self._refresh_result = self.refresh_Check(wait=False)
        if self._refresh_result is RefreshOutcome.NEW_MANIFEST:
            self.logger.info(self.new_manifest_message)
            # Check for new segments again before deciding that the previous manifest is complete
            self.wait = 0
        if previous_url != self.stream_url:
            self.logger.debug("Stream URL has been updated, reseting segment retry counts")
            self._reset_retries("New stream URL detected")

    def _on_segment_result(self, seg: Optional[int], result: Optional[SegmentResult], error: Optional[BaseException]) -> None:
        if seg is None:
            return
        status = result.status if result is not None else None
        data = result.data if result is not None else None

        # Track success of optimistic (beyond the known head) requests
        if seg >= self.optimistic_seg and status != 200:
            self.optimistic_fails += 1
            self.logger.debug(f"Unable to optimistically grab segment {seg} for {self.format}. Up to {self.optimistic_fails} attempts")
        elif seg >= self.optimistic_seg and status == 200:
            self.optimistic_fails = 0
            self.latest_downloaded_segment = max(self.latest_downloaded_segment, seg)

        if status == 204 and data is not None and not data and self._empty_is_final(seg):
            # One of the last segments of an ended stream, never created. Given up rather than
            # stored empty, so it is downloaded after all if the head advances (the end was wrong).
            self.segment_retries.pop(seg, None)
            if seg not in self._given_up_tail:
                self.logger.info(f"({self.format}) Segment {seg} at the end of the ended stream has no content (204), it was probably never created")
            self._given_up_tail.add(seg)
            self._empty_segments.add(seg)
            return

        if data is not None:
            self.store.add(seg, data)
            self.segment_retries.pop(seg, None)
            if not data:
                self._empty_segments.add(seg)
            if status == 204 and not data and seg <= self.latest_sequence and not self.stream_has_ended():
                # Seen at the end of real streams: the last reported segments answer 204 (no content)
                # after every retry. Learn whether the stream ended rather than idling for minutes.
                self._on_tail_failure(seg, status)
            if status == 200 and seg > self.latest_downloaded_segment:
                self.latest_downloaded_segment = seg
                self._enqueue_up_to(seg)
        elif seg > self.latest_sequence:
            # A segment beyond the known head may simply not exist yet (optimistic request). Those
            # failures are tracked by optimistic_fails only; counting them as retries would make
            # the end of every stream look like "all segments exhausted" and trigger URL refreshes.
            pass
        elif status != 200:
            self.segment_retries[seg] = self.segment_retries.get(seg, 0) + 1
            self.logger.debug(f"Unable to download {seg} ({self.format}). Currently at {self.segment_retries.get(seg)} retries")
            if self._on_tail_failure(seg, status):
                return
            if self.segment_retries[seg] > self.fragment_retries:
                self._exhausted.add(seg)
            elif self._in_window(seg) and seg <= max(self.latest_sequence, self.latest_downloaded_segment):
                self._enqueue(seg)

    def _on_finish(self) -> None:
        super()._on_finish()
        self._report_download()

    def _missing_segments(self, start: int, top: int) -> list[int]:
        return [seg for seg in range(start, top + 1) if not self.store.has(seg)]

    def _report_download(self) -> None:
        """Log the segments of the window that could not be downloaded (and record counts in the stats)."""
        top = self.latest_sequence if self.end_seg == float('inf') else min(self.latest_sequence, int(self.end_seg))
        start = max(0, int(self.start_seg))
        if top < start:
            return
        try:
            missing = self._missing_segments(start, top)
        except Exception as e:
            self.logger.debug(f"Unable to work out missing segments: {e}")
            return
        total = top - start + 1
        empty_set = {seg for seg in getattr(self, "_empty_segments", ()) if start <= seg <= top}
        empty = sorted(empty_set)
        # Segments that answered 204 at the end of an ended stream aren't stored, but aren't missing either
        missing = [seg for seg in missing if seg not in empty_set]
        stats = self._stats()
        stats['manifest'] = self.stream_url.manifest
        if self._graceful_stop_requested():
            # Stopped by the user: the segments not reached yet weren't failures
            stats['segments_written'] = total - len(missing)
            self.logger.info(f"({self.format}) Stopped with {total - len(missing)} of {total} segments ({start}-{top}) downloaded")
            return
        stats['segments_written'] = total - len(missing)
        stats['missing_segments'] = len(missing)
        stats['empty_segments'] = len(empty)
        # The newest segments of an ended stream usually answer 204: they were never created
        empty_note = f" ({len(empty)} had no content: {describe_ranges(empty)})" if empty else ""
        if missing:
            self.logger.warning(f"({self.format}) {len(missing)} of {total} segments ({start}-{top}) could not be downloaded: "
                                f"{describe_ranges(missing)}{empty_note}")
        else:
            self.logger.info(f"({self.format}) All {total} segments ({start}-{top}) downloaded{empty_note}")

    def _max_retries_for(self, seg: int) -> Optional[int]:
        if self.stream_has_ended() and self._is_tail_segment(seg):
            return min(self.fragment_retries, ENDED_TAIL_REQUEST_RETRIES)
        return None

    def _on_tail_failure(self, seg: int, status: Optional[int]) -> bool:
        """
        A newest segment failed a submission in a way that suggests it will never exist. After the
        stream ended, give up on it after ENDED_TAIL_MAX_SUBMISSIONS; while it still looks live,
        ask for an early URL refresh to learn whether it ended. Returns True if given up.
        """
        if status not in ENDED_TAIL_STATUSES or not self._is_tail_segment(seg):
            return False
        if self.stream_has_ended():
            if self.segment_retries.get(seg, 0) >= ENDED_TAIL_MAX_SUBMISSIONS:
                self.logger.info(f"({self.format}) Segment {seg} at the end of the ended stream was not found "
                                 f"(status {status or 'connection error'}), it was probably never created. Skipping it")
                self._given_up_tail.add(seg)
                return True
        elif time.time() - self.url_checked >= TAIL_FAILURE_REFRESH_MIN_INTERVAL and hasattr(self, "next_refresh_at"):
            self.logger.debug(f"({self.format}) Newest segment {seg} failed (status {status}), refreshing to check whether the stream ended")
            self.next_refresh_at = min(self.next_refresh_at, time.time())
        return False

    def _next_segments(self, capacity: int) -> list[int]:
        """Pop the lowest queued segments that still need downloading."""
        limit = self._submission_limit()
        segments: list[int] = []
        while self._queue and len(segments) < capacity:
            seg = self._queue[0]
            if seg > limit:
                break
            heapq.heappop(self._queue)
            self._queued.discard(seg)
            if seg in self.submitted_segments or self.store.has(seg) or not self._in_window(seg):
                continue
            if self.segment_retries.get(seg, 0) > self.fragment_retries:
                self._exhausted.add(seg)
                continue
            segments.append(seg)
        return segments

    def _submission_limit(self) -> float:
        return self.end_seg

    def _has_queued_work(self) -> bool:
        limit = self._submission_limit()
        return bool(self._queue) and self._queue[0] <= limit

    def _submit_optimistic(self) -> None:
        """
        Request the segment after the newest known one before the server reports it. Its response
        headers report the new head, which is how new segments are discovered at the live edge.
        Only attempted a limited number of times in a row so it can't loop at the end of a stream.
        """
        self.optimistic_seg = max(self.latest_sequence, self.latest_downloaded_segment) + 1
        if self.stream_has_ended() and self.latest_sequence >= 0:
            # The head of an ended stream is final: segments beyond it will never exist. (Should
            # the stream continue after all, the head probes while idle still discover it.)
            return
        opt = self.optimistic_seg
        if (self.max_workers > 1 or not self._has_queued_work()) and self.optimistic_fails < OPTIMISTIC_FAILS_MAX \
                and not self.store.has(opt) and opt not in self.submitted_segments \
                and self._in_window(opt) and opt <= self._submission_limit():
            # Wait estimated fragment time +0.1s to make sure it would exist. Wait a minimum of 2s if no segments are to be submitted
            if not self._has_queued_work():
                self.smart_sleep(max(self.estimated_segment_duration, OPTIMISTIC_MIN_WAIT) + 0.1)
            self.logger.debug(colour(f"Adding segment {opt} optimistically ({self.format}). Currently at {self.optimistic_fails} fails", YELLOW))
            self._submit(self._executor, opt, max_retries=min(self.fragment_retries, OPTIMISTIC_SEGMENT_RETRIES))
            # Ensure wait isn't triggered while optimistic segments is enabled
            self.wait = 0

    def _evaluate(self) -> LoopAction:
        # Resolve --start-time/--end-time before downloading anything (needs the segment duration)
        if not self._window_resolved:
            if not self._try_resolve_window():
                self.logger.debug("Unable to determine segment duration, retrying...")
                self.smart_sleep(2)
                return LoopAction.CONTINUE

        self._retry_dvr_window()
        self._before_evaluate()

        if self._url_expiring():
            # Checked before an in-progress refresh (which may be waiting out a rate limit back-off)
            # and before optimistic requests, which would keep requests in flight on every loop
            return self._on_url_expiring()

        self._submit_optimistic()

        if self._refresh_result is RefreshOutcome.IN_PROGRESS:
            if not self._has_queued_work() and not self.submitted_segments:
                # Wait up to 0.5 seconds if there's no work, to prevent excessive loop processing
                self._background_refresh.wait(0.5)
            return LoopAction.PROCEED

        if self.is_private and (self.is_403 or self.is_401) and (self._has_queued_work() or self._exhausted):
            # Segments remain (including ones that exhausted their retries on 403s) but the video is
            # private and the URL is refused: use an earlier URL or hand over to stream recovery. While
            # the URL still works, recording continues (recovery would end once it has caught up).
            return self._on_private_with_remaining()

        if not self._has_queued_work() and not self.future_to_seg:
            return self._on_idle()

        if self._exhausted and not self._has_queued_work():
            # Everything still missing has exceeded its retries (only in-flight requests remain)
            return self._on_all_exhausted()

        self.wait = 0
        return LoopAction.PROCEED

    def _before_evaluate(self) -> None:
        pass

    def _on_idle(self) -> LoopAction:
        """No segments queued or in flight: wait for new segments, refreshing the URL periodically."""
        if max(self.latest_sequence, self.latest_downloaded_segment) >= self.end_seg:
            self.logger.info("All segments in range downloaded, ending...")
            return LoopAction.BREAK

        self.logger.debug(f"No new fragments available for {self.format}, attempted {self.wait} times...")

        if self.manifest_superseded and self.wait > 0 and (self._answered_probes >= SUPERSEDED_IDLE_PROBES
                                                           or self.wait >= SUPERSEDED_MAX_WAITS):
            return self._finish_superseded()

        # If waited for more than (non-zero) wait limit break. Zero wait limit is intended to keep checking until stream ends
        if self.wait_limit > 0 and self.wait > self.wait_limit and not self.manifest_superseded:
            self.logger.debug("Wait time for new fragment exceeded, ending download...")
            return LoopAction.BREAK

        # Every REFRESH_EVERY_N_WAITS wait loops, get page for new URL and update status if necessary.
        # Once the stream is known to have ended, confirm it at the first wait instead (after one
        # more probe of the head found nothing new) rather than idling for minutes.
        periodic = self.wait % REFRESH_EVERY_N_WAITS == 0 and self.wait > 0
        if self.manifest_superseded:
            # Its URLs can't be refreshed any more: only check for segments not reported yet
            return self._wait_for_segments()
        if self.wait >= 1 and self.stream_has_ended() and time.time() - self.url_checked < ENDED_STATUS_MAX_AGE:
            # A recent extraction already said the stream ended, and a head probe found nothing new
            self.logger.debug("Stream has ended and no outstanding segments remain. Ending download process.")
            return self._end_or_recover()
        if periodic or (self.wait == 1 and self.stream_has_ended()):
            previous_url = self.stream_url
            refresh = self.refresh_url(ignore_no_formats=True)
            if (self.is_private or self.is_members_error) and previous_url != self.stream_url:
                # No longer accessible, but an earlier URL still works (see _use_retained_url)
                self._reset_retries("Earlier stream URL still works")
                self.wait = 0
            elif self.is_private:
                self.logger.debug("Video is private and no more segments are available. Ending...")
                return self._end_or_recover()
            elif self.is_members_error:
                self.logger.debug("Video turned members only, not accessible and no more segments are available. Ending...")
                return self._end_or_recover()
            elif refresh is RefreshOutcome.ENDED:
                self.logger.debug("Stream has ended and no outstanding segments remain. Ending download process.")
                return self._end_or_recover()
            elif refresh is RefreshOutcome.NEW_MANIFEST:
                self.logger.info(self.new_manifest_message)
                self.wait = 0
                return LoopAction.CONTINUE
            elif previous_url != self.stream_url:
                self._reset_retries("New stream URL detected")
        return self._wait_for_segments()

    def _wait_for_segments(self) -> LoopAction:
        """
        Wait one interval, then ask the server whether there are new segments. For a replaced
        manifest, which ends when there are none, only probes that were answered count: after a
        network error there may be segments nobody has reported yet.
        """
        if self.wait == 0:
            self._answered_probes = 0
        self.smart_sleep(WAIT_INTERVAL_SECONDS)
        self.update_latest_segment(client=self.client)
        self.wait += 1
        status = self._last_probe_status
        if self.manifest_superseded and status in (401, 403):
            previous_url = self.stream_url
            if not self._leave_refused_url():
                # Every known URL is refused: nothing more can be learned
                self._answered_probes += 1
            elif previous_url != self.stream_url:
                self._reset_retries("Earlier stream URL still works")
                self.wait = 0
        elif status is not None and status < 500:
            self._answered_probes += 1
        return LoopAction.CONTINUE

    def _end_or_recover(self) -> LoopAction:
        """
        Nothing is left to try in the live loop. If the stream became inaccessible while segments
        are still missing, they go to stream recovery (with every URL kept) instead of being lost.
        """
        if self._exhausted and (self.is_private or self.is_members_error or self.is_403):
            return self._on_private_with_remaining()
        return LoopAction.BREAK

    def _finish_superseded(self) -> LoopAction:
        """
        The stream continues under a new manifest (downloaded by another thread) and this one
        reports no new segments. Segments that ran out of retries get one last attempt, with stream
        recovery where supported, before this download ends.
        """
        if self._queue and self._queue[0] <= self.end_seg:
            # Direct mode: segments waiting behind a gap, which is skipped one segment per iteration
            return LoopAction.CONTINUE
        if self._exhausted and not self._superseded_retried:
            self._superseded_retried = True
            if self._can_hand_over_to_recovery():
                self.logger.warning(f"({self.format}) {len(self._exhausted)} segment(s) of the previous manifest are missing, moving them to stream recovery")
                self._handoff_to_recovery(delay=0.0)
                self._after_recovery()
            else:
                if self.is_403 or self.is_401:
                    self._leave_refused_url()
                self._reset_retries("Last attempt for the previous manifest")
            return LoopAction.CONTINUE
        self.logger.info(f"({self.format}) Finished downloading the previous manifest ({self.stream_url.manifest})")
        return LoopAction.BREAK

    def _on_all_exhausted(self) -> LoopAction:
        if self.manifest_superseded:
            # Let in-flight requests finish, then _finish_superseded retries what is missing
            return LoopAction.PROCEED
        # Don't re-run yt-dlp over and over for segments that are simply gone: only refresh for
        # exhausted segments if the URL hasn't been refreshed recently.
        if time.time() - self.url_checked < EXHAUSTED_REFRESH_MIN_INTERVAL:
            return LoopAction.PROCEED
        self.logger.warning("All remaining segments have exceeded the retry threshold, attempting URL refresh...")
        previous_url = self.stream_url
        refresh = self.refresh_url(ignore_no_formats=True)
        if refresh is RefreshOutcome.NEW_MANIFEST:
            self.logger.info(self.new_manifest_message)
            self.wait = 0
            return LoopAction.CONTINUE
        if previous_url != self.stream_url:
            # If stream URL has changed, refresh retry count and continue
            self._reset_retries("New stream URL detected")
            return LoopAction.CONTINUE
        if self.is_private or refresh is RefreshOutcome.ENDED or self.is_members_error:
            if self.future_to_seg:
                # Let in-flight requests finish first
                return LoopAction.PROCEED
            self.logger.warning("Failed to refresh URL or stream is private/members only, ending...")
            return self._end_or_recover()
        # Same URL and still live: segments may simply not be available yet, try them again
        self._reset_retries("URL refreshed")
        return LoopAction.PROCEED

    def _on_private_with_remaining(self) -> LoopAction:
        if self.future_to_seg:
            self.logger.debug("Video is private, waiting for remaining threads to finish before going to stream recovery")
            self.smart_sleep(PRIVATE_DRAIN_WAIT)
            return LoopAction.CONTINUE
        if self.is_403 or self.is_401:
            previous_url = self.stream_url
            if self._leave_refused_url():
                if previous_url != self.stream_url:
                    self._reset_retries("Earlier stream URL still works")
                return LoopAction.CONTINUE
        if self._can_hand_over_to_recovery():
            self.logger.debug("Video is private and still has segments remaining, moving to stream recovery")
            self._handoff_to_recovery()
        else:
            self.logger.warning(f"{self.format} - Stream is now inaccessible and segments remain. The current download mode or stream protocol does not support stream recovery, ending...")
        return LoopAction.BREAK

    def _url_expiry_left(self) -> Optional[float]:
        """Seconds until the current stream URL expires (None if it has no expire time)."""
        expire = self.get_expire_time(self.stream_url)
        return None if expire is None else float(expire) - time.time()

    def _has_backlog(self) -> bool:
        """
        Segments worth handing to stream recovery: queued well behind the head (not the few the
        last response just reported, which the live loop is about to request) or out of retries.
        """
        behind = self.latest_sequence - EXPIRY_BACKLOG_SEGMENTS
        return bool(self._exhausted) or (bool(self._queue) and self._queue[0] <= behind)

    def _url_expiring(self) -> bool:
        """
        The current URL is about to expire and the last refresh didn't give a new one. URLs are
        normally refreshed URL_REFRESH_EXPIRY_MARGIN before they expire, so the refreshes have been
        failing: rate limiting, YouTube's bot check, a broken extraction. A URL that was close to
        expiry from the start (e.g. an old info.json) is refreshed first.
        Within EXPIRY_RECOVERY_MARGIN when a backlog can still be handed to recovery (once per URL),
        otherwise within EXPIRY_FINISH_MARGIN.
        """
        left = self._url_expiry_left()
        if left is None or left > EXPIRY_RECOVERY_MARGIN or (self.failed_url_refreshes < 1 and not self.manifest_superseded):
            return False
        return left <= EXPIRY_FINISH_MARGIN or self._recovery_useful()

    def _recovery_useful(self) -> bool:
        # Without recovery (direct mode, DASH/m3u8 URLs) there is nothing to gain by stopping early
        return (self._can_hand_over_to_recovery() and self._expiry_recovery_url != str(self.stream_url)
                and self._has_backlog())

    def _can_hand_over_to_recovery(self) -> bool:
        # Recovery opens the database itself, so an in-memory one (lost when closed) can't be handed over
        return (self.supports_recovery_handoff and not self.database_in_memory
                and self.stream_url.url_kind == YoutubeURL.URL_KIND_ADAPTIVE)

    def _on_url_expiring(self) -> LoopAction:
        """
        With a backlog: download it with stream recovery (more threads, every known URL) while the
        URL still works, then carry on recording, as a refresh may still succeed in the meantime.
        Shortly before expiry: finish, so everything downloaded is merged (instead of failing with
        TimeoutError at expiry). In-flight requests are finished first (no new ones are started).
        """
        if self.future_to_seg:
            self.smart_sleep(min(PRIVATE_DRAIN_WAIT, 1.0))
            return LoopAction.CONTINUE
        if self._use_retained_url(min_left=EXPIRY_RECOVERY_MARGIN):
            # An earlier URL is valid for longer (URLs of different extractions can expire at different times)
            self._reset_retries("Earlier stream URL still valid")
            return LoopAction.CONTINUE
        left = max(0.0, self._url_expiry_left() or 0.0)
        if self._recovery_useful():
            self._expiry_recovery_url = str(self.stream_url)
            self.logger.warning(f"({self.format}) The stream URL expires in {math.ceil(left / 60):.0f} minutes and couldn't be "
                                f"refreshed, moving the remaining segments to stream recovery")
            self._handoff_to_recovery(delay=0.0)
            self._after_recovery()
            if (self._url_expiry_left() or 0.0) > EXPIRY_FINISH_MARGIN and not self._graceful_stop_requested():
                return LoopAction.CONTINUE
            left = max(0.0, self._url_expiry_left() or 0.0)
        self.logger.warning(f"({self.format}) The stream URL expires in {left:.0f}s and couldn't be refreshed, "
                            f"finishing with the segments downloaded so far")
        return LoopAction.BREAK

    def _after_recovery(self) -> None:
        """Continue the live download after stream recovery wrote into the database."""
        self._exhausted = {seg for seg in self._exhausted if not self.store.has(seg)}
        try:
            # Recovery followed the stream head; learn where it is now
            self.update_latest_segment(client=self.client)
        except KeyboardInterrupt:
            raise
        except Exception as e:
            self.logger.debug(f"({self.format}) Unable to check the stream head after recovery: {e}")

    def _handoff_to_recovery(self, delay: Optional[float] = None) -> None:
        """
        Download the remaining segments with StreamRecovery into the SAME database. The store is
        closed while recovery has the database open, then reopened so finalize() merges everything.
        delay: seconds to wait first (default RECOVERY_HANDOFF_DELAY, but never past the point where
            the URL has EXPIRY_RECOVERY_MARGIN left).
        """
        if delay is None:
            delay = RECOVERY_HANDOFF_DELAY
            left = self._url_expiry_left()
            if left is not None:
                delay = max(0.0, min(delay, left - EXPIRY_RECOVERY_MARGIN))
        self.store.close()
        try:
            remaining = delay
            while remaining > 0:
                self.logger.debug(f"Waiting {math.ceil(remaining / 60):.0f} minutes before starting stream recovery to improve chances of success")
                step = min(60.0, remaining)
                self.smart_sleep(step)
                remaining -= step
                if self._graceful_stop_requested():
                    return
            self.logger.warning(f"Sending stream URLs of {self.format} to stream recovery: {self.stream_urls}")
            recovery_options = dict(self.options)
            recovery_options.update({
                "max_workers": max((self.recovery_thread_multiplier * self.max_workers * len(self.stream_urls)), self.recovery_thread_multiplier),
                "filename": self.paths.filename,
                "download_folder": self.paths.folder,
                "no_merge": True,
                "recovery": True,
                # The URLs are already known; keep the window already resolved for this stream
                "start_time": None, "end_time": None, "capture_duration": None,
            })
            recovery_options.pop("file_name", None)
            try:
                with StreamRecovery(info_dict=self.info_dict, stream_url=self.stream_url, options=recovery_options,
                                    livestream_coordinator=self.livestream_coordinator, stream_urls=self.stream_urls,
                                    live_status=self.live_status, stats=self._retired_stats,
                                    segment_range=(self.start_seg, self.end_seg)) as recovery:
                    recovery.type = self.type
                    recovery.live_dl()
            except KeyboardInterrupt:
                raise
            except Exception:
                self.logger.exception("An error occurred while trying to recover the stream")
        finally:
            self.smart_sleep(1)
            self.store = self._make_store()
            self.already_downloaded = self.store.downloaded

    def finalize(self) -> FileInfo:
        file_name = self.combine_segments_to_file(self.paths.merged_file_name)
        return self._file_info(file_name)

    def delete_ts_file(self) -> None:
        _remove_file(self.paths.merged_file_name, self.logger)

    # --- Backward-compatible aliases (not used by livestream_dl itself) ---

    @property
    def conn(self):
        return getattr(self.store, "conn", None)

    def commit_segments(self, force: bool = False) -> None:
        self.store.flush(force=force)

    def commit_batch(self, conn=None) -> None:
        self.store.flush(force=True)

    def segment_exists_batch(self) -> set:
        return set(self.store.downloaded)


class DownloadStreamDirect(DownloadStream):
    """Live edge download written directly to the .ts file in sequence order (no database)."""
    mode_name = "Direct Mode"
    supports_recovery_handoff = False

    def __init__(self, info_dict, stream_url: YoutubeURL.YoutubeURL, options=None, livestream_coordinator: LiveStreamDownloader = None, **kwargs):
        super().__init__(info_dict=info_dict, stream_url=stream_url, options=options, livestream_coordinator=livestream_coordinator, **kwargs)
        self.state_file_name = self.paths.state_file
        self.state_file_backup = self.paths.state_backup
        self.logger.debug(f"DownloadStreamDirect initialized for {self.id} ({self.format})")

    def _make_store(self) -> SegmentStore:
        return DirectTSStore(self.paths.merged_file_name, self.paths.state_file, self.paths.state_backup,
                             logger=self.logger, clean=should_clean(self.ext), batch_size=1)

    @property
    def state(self) -> dict:
        return self.store.state

    def _reorder_window(self) -> int:
        """How far beyond the last written segment downloads may run ahead (bounds buffered RAM)."""
        return max(50, 10 * self.max_workers)

    def _submission_limit(self) -> float:
        return min(self.end_seg, self.store.last_written + self._reorder_window())

    def _on_window_resolved(self) -> None:
        self.store.set_start(self.start_seg)
        super()._on_window_resolved()

    def _on_dvr_floor(self, floor: int) -> None:
        self.store.advance_to(floor)
        self._frontier = max(self._frontier, self.store.first_needed())

    def _before_evaluate(self) -> None:
        # The start is recalculated as the segment duration estimate is refined: until something is
        # written, don't wait for segments that are before it now (they aren't requested any more)
        self.store.set_start(self.start_seg)
        # Original direct-mode behaviour: once the next segment to write has exceeded its retries,
        # give up on it and advance so later segments can be written.
        next_seg = self.store.last_written + 1
        if self.segment_retries.get(next_seg, 0) > self.fragment_retries or next_seg in self._given_up_tail:
            if next_seg in self._given_up_tail:
                self.logger.info(f"({self.format}) Segment {next_seg} at the end of the ended stream was not found or had no content, skipping it")
            else:
                self.logger.warning(f"({self.format}) Segment {next_seg} has exceeded maximum segment retries, advancing count to save data...")
            self.store.skip_to(next_seg)
            self._exhausted.discard(next_seg)
        # Keep the queue frontier ahead of the written position
        self._frontier = max(self._frontier, self.store.first_needed())

    def _update_progress_stats(self) -> None:
        super()._update_progress_stats()
        self._stats()["downloaded_segments"] = self.store.last_written

    def _on_finish(self) -> None:
        self.store.write_remaining()
        super()._on_finish()
        self._stats()['status'] = "merged"
        self.logger.info(f"Completed direct download for {self.format}")

    def _loop_result(self):
        return self.paths.merged_file_name

    def _missing_segments(self, start: int, top: int) -> list[int]:
        skipped = {seg for seg in self.store.skipped if start <= seg <= top}
        return sorted(skipped | {seg for seg in range(max(start, self.store.last_written + 1), top + 1) if not self.store.has(seg)})

    def delete_state_file(self) -> None:
        self.store.delete_state_files()

    def remove_folder(self):
        """Remove folder and associated files"""
        if self.paths.folder:
            self.delete_state_file()
            self.delete_ts_file()
            with contextlib.suppress(Exception):
                os.rmdir(self.paths.folder)

    def finalize(self) -> FileInfo:
        if not self.options.get("keep_state", False):
            self.delete_state_file()
        return self._file_info(self.paths.merged_file_name)


class StreamRecovery(StreamDownloaderBase):
    """
    Downloads segments missing from the database after a stream ended or turned private, using
    every known URL of the format until they expire. Missing segments are retried with back-off.
    """
    mode_name = "Recovery"
    POLL_INTERVAL = 0.5
    # Recompute the retry priority order at most this often unless something changed
    REORDER_INTERVAL = 1.0
    # Minimum seconds between header probes of all URLs while 401/403 errors persist
    PROBE_INTERVAL = 10.0

    def __init__(self, info_dict, stream_url: YoutubeURL.YoutubeURL, options=None, stream_urls: Optional[list[YoutubeURL.YoutubeURL]] = None,
                 live_status="is_live", livestream_coordinator: LiveStreamDownloader = None, segment_range: Optional[tuple[int, float]] = None, **kwargs):
        self.expires: Optional[float] = None
        self.segments_retries: dict[int, dict] = {}
        self._segment_range = segment_range
        super().__init__(info_dict=info_dict, stream_url=stream_url, options=options, livestream_coordinator=livestream_coordinator,
                         stream_urls=stream_urls, live_status=live_status, **kwargs)
        self.live_status = info_dict.get('live_status', live_status)
        self.segment_retry_time: float = float(self.options.get('segment_retry_time', 30))
        self.recover = self.options.get('recovery', False)
        self.sequential: bool = False
        self.count_400s = 0
        self.sleep_time = 1
        self.count_403s: dict = {}
        self.user_agent_403s: dict = {}
        self.user_agent_full_403s: dict = {}
        self._url_index: int = 0
        self.logger.debug(f"Recovery - Resolution: {self.resolution}, Format: {self.format}")
        self.logger.debug(f"Number of stream URLs available: {len(self.stream_urls)}")
        # Ensure stats are set for the correct type
        if self.livestream_coordinator and self._retired_stats is None:
            self.livestream_coordinator.stats[self.type] = {}

    def _initial_stream_urls(self, stream_url, kwargs) -> list[YoutubeURL.YoutubeURL]:
        stream_urls = kwargs.get('stream_urls') or []
        if stream_urls:
            self.logger.debug(f"{len(stream_urls)} stream urls available")
            return list(stream_urls)
        stream_type = "video" if stream_url is not None and stream_url.vcodec else "audio"
        return YoutubeURL.Formats(logger=self.logger).getFormatURL(
            info_json=self.info_dict,
            resolution=self.resolution,
            sort=self.yt_dlp_sort,
            get_all=True,
            include_dash=False,
            include_m3u8=False,
            stream_type=stream_type,
        ) or []

    def _choose_initial_url(self) -> YoutubeURL.YoutubeURL:
        return random.choice(self.stream_urls)

    def _validate_urls(self) -> None:
        self.check_Expiry()
        if self.expires and time.time() > self.expires:
            self._raise_expired()

    def _raise_expired(self) -> None:
        self.logger.error(colour(f"({self.format}) Current time is beyond highest expire time, unable to recover", RED))
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        format_exp = datetime.fromtimestamp(int(self.expires)).strftime('%Y-%m-%d %H:%M:%S') if self.expires else "unknown"
        raise TimeoutError(f"Current time {now} exceeds latest URL expiry time of {format_exp}")

    def check_Expiry(self) -> None:
        """Remove expired URLs and update the latest expiry time of the remaining ones."""
        now = time.time()
        self.stream_urls = [url for url in self.stream_urls if self._url_is_valid(url, now)]
        expires = [int(self.get_expire_time(url)) for url in self.stream_urls if self.get_expire_time(url) is not None]
        if expires:
            self.expires = max(expires)

    def _new_retry_entry(self) -> dict:
        return {'retries': 0, 'last_retry': 0, 'ideal_retry_time': random.uniform(max(self.segment_retry_time, 900), max(self.segment_retry_time + 300, 1200))}

    def _on_head_advanced(self, old_head: int, new_head: int) -> None:
        if old_head > -1 and hasattr(self, "segment_retry_time"):
            for key in range(old_head, new_head):
                if key not in self.store.downloaded and self._in_window(key):
                    self.segments_retries.setdefault(key, self._new_retry_entry())
            self._order_dirty = True

    def update_latest_segment(self, url=None, client=None) -> None:
        # Overrides base method to handle multiple, expiring URLs
        self.check_kill()
        self._stop_if_all_urls_expired()
        if url is None:
            url = random.choice(self.stream_urls)
        headers = self.get_Headers(url, client)
        self._apply_head_headers(headers, set_type_from_content=True)
        self._stats()["latest_sequence"] = self.latest_sequence

    def _url_for_segment(self, seg: int) -> str:
        # Round-robin through available stream URLs
        url = self.stream_urls[self._url_index % len(self.stream_urls)]
        self._url_index += 1
        return url.segment(seg)

    def _download_args(self, seg: int) -> tuple:
        return (self._url_for_segment(seg), seg, self.client, True)

    def _on_start(self) -> None:
        super()._on_start()
        if self._segment_range is not None:
            self.start_seg, self.end_seg = self._segment_range
            self._window_resolved = True
        elif not self._window_resolved and not self._try_resolve_window():
            self.logger.warning("Unable to determine segment duration, ignoring requested start/end time for recovery")
            self._window_resolved = True
        self.sleep_time = max(self.estimated_segment_duration, 0.1)
        self._apply_dvr_window()
        # Track retries of all missing segments in database
        top = self.latest_sequence if self.end_seg == float('inf') else min(self.latest_sequence, int(self.end_seg))
        self.segments_retries = {key: self._new_retry_entry() for key in range(self.start_seg, top + 1) if key not in self.store.downloaded}
        self._order_dirty = True
        self._ordered: list[int] = []
        self._last_order_time = 0.0
        self._last_print = time.time()
        self._last_probe = 0.0
        if self.expires is not None:
            self.logger.debug(f"Recovery mode active, URL expected to expire at {datetime.fromtimestamp(int(self.expires)).strftime('%Y-%m-%d %H:%M:%S')}")
        else:
            self.logger.debug("Recovery mode active")

    def _pre_iteration(self) -> None:
        self._stop_if_all_urls_expired()

    def _stop_if_all_urls_expired(self) -> None:
        """Raise TimeoutError (after saving buffered segments) once no unexpired URL is left."""
        self.check_Expiry()
        if (not self.stream_urls) or (self.expires and time.time() > self.expires):
            self.logger.critical(colour("Current time is beyond highest expire time and no valid URLs remain, unable to recover", RED))
            # getattr: also safe if called before the store has been created
            if getattr(self, "store", None) is not None:
                self.store.flush(force=True)
            self._raise_expired()

    def _record_failure(self, seg: int) -> None:
        entry = self.segments_retries.setdefault(seg, self._new_retry_entry())
        entry['retries'] = entry.get('retries', 0) + 1
        entry['last_retry'] = time.time()
        if entry['retries'] >= self.fragment_retries:
            self.logger.debug(f"Segment {seg} of {self.latest_sequence} has exceeded maximum number of retries")

    def _on_segment_result(self, seg: Optional[int], result: Optional[SegmentResult], error: Optional[BaseException]) -> None:
        if seg is None:
            return
        self._order_dirty = True
        data = result.data if result is not None else None
        if data is not None:
            self.store.add(seg, data)
            self.segments_retries.pop(seg, None)
        else:
            self._record_failure(seg)

    def _update_progress_stats(self) -> None:
        stats = self._stats()
        stats["latest_sequence"] = self.latest_sequence
        stats["downloaded_segments"] = self.latest_sequence - len(self.segments_retries)
        stats["current_filesize"] = self.store.size_on_disk()

    def _evaluate(self) -> LoopAction:
        if len(self.segments_retries) <= 0:
            self.logger.info("All segment downloads complete, ending...")
            return LoopAction.BREAK
        if all(value['retries'] > self.fragment_retries for value in self.segments_retries.values()):
            if not self.future_to_seg:
                self.logger.error("All remaining segments have exceeded their retry count, ending...")
                return LoopAction.BREAK
        elif self.is_403 and self.expires is not None and time.time() > self.expires:
            self.logger.critical("URL(s) have expired and failures being detected, ending...")
            return LoopAction.BREAK
        elif self.is_401:
            self.logger.debug(f"401s detected for {self.format}, sleeping for a minute")
            self.smart_sleep(RECOVERY_401_SLEEP)
            self._probe_urls()
        elif self.is_403:
            self._probe_urls()

        self._log_remaining()
        return LoopAction.PROCEED

    def _probe_urls(self) -> None:
        # Probing every URL costs one request per URL, so it happens at most every PROBE_INTERVAL
        if time.monotonic() - self._last_probe < self.PROBE_INTERVAL:
            return
        self._last_probe = time.monotonic()
        for url in list(self.stream_urls):
            if self.live_status == 'post_live':
                self.update_latest_segment(url=self.stream_url.segment(self.latest_sequence + 1), client=self.client)
            else:
                self.update_latest_segment(url=url, client=self.client)

    def _log_remaining(self) -> None:
        if self.submitted_segments:
            return
        if len(self.segments_retries) < 11 and time.time() - self._last_print > self.segment_retry_time:
            self.logger.debug(f"{len(self.segments_retries)} remaining segments for {self.format}: {self.segments_retries}")
            self._last_print = time.time()
        elif time.time() - self._last_print > self.segment_retry_time + 5:
            self.logger.debug(f"{len(self.segments_retries)} segments remain for {self.format}")
            self._last_print = time.time()

    def _priority_order(self) -> list[int]:
        """
        Order of segments to try: segments that failed before and haven't been tried for their
        "ideal retry time" first, then the rest; each group by fewest retries.
        Recomputed only when something changed (or periodically, as priority depends on time).
        """
        now = time.time()
        if not self._order_dirty and now - self._last_order_time < self.REORDER_INTERVAL:
            return self._ordered
        if self.sequential:
            ordered = sorted(self.segments_retries.items(), key=lambda item: (item[1]['retries'], item[0]))
        else:
            priority, non_priority = [], []
            for key, value in self.segments_retries.items():
                if (now - value.get('last_retry', 0)) > value.get('ideal_retry_time', 0) and value.get('retries', 0) > 0:
                    priority.append((key, value))
                else:
                    non_priority.append((key, value))
            priority.sort(key=lambda item: item[1].get('retries', 0))
            non_priority.sort(key=lambda item: item[1].get('retries', 0))
            ordered = priority + non_priority
        self._ordered = [key for key, _ in ordered]
        self._order_dirty = False
        self._last_order_time = now
        return self._ordered

    def _next_segments(self, capacity: int) -> list[int]:
        now = time.time()
        segments: list[int] = []
        for seg in self._priority_order():
            if len(segments) >= capacity:
                break
            entry = self.segments_retries.get(seg)
            if entry is None or seg in self.submitted_segments or seg in self.store.pending:
                continue
            if self.store.has(seg):
                self.segments_retries.pop(seg, None)
                self._order_dirty = True
                continue
            # Retry a failed segment only after segment_retry_time has passed since its last attempt
            if entry.get('retries', 0) <= self.fragment_retries and now - entry.get('last_retry', 0) > self.segment_retry_time:
                segments.append(seg)
        return segments

    def _loop_result(self) -> int:
        return len(self.segments_retries)

    def save_stats(self) -> None:
        # Stats files
        for suffix, data in (("_seg_403s", self.count_403s), ("_usr_ag_403s", self.user_agent_403s), ("_usr_ag_full_403s", self.user_agent_full_403s)):
            with open(f"{self.paths.file_base_name}.{self.format}{suffix}.json", 'w', encoding='utf-8') as outfile:
                json.dump(data, outfile, indent=4)

    def finalize(self) -> FileInfo:
        """Merge to .ts if all segments (or enough, per options) were recovered, else raise."""
        remaining = len(self.segments_retries)
        force_merge = bool(_opt(self.options, 'force_recover_merge', 'force_recovery_merge', 'force_merge', default=False))
        tolerance = int(self.options.get('recovery_failure_tolerance') or 0)
        if (force_merge or remaining <= 0 or remaining <= tolerance) and not self.options.get('no_merge', False):
            if remaining > 0:
                self.logger.warning(f"({self.id}) Stream recovery of format {self.format} has {remaining} outstanding segments which were not able to complete. Exitting")
            file_name = self.combine_segments_to_file(self.paths.merged_file_name)
            return self._file_info(file_name)
        raise getUrls.VideoDownloadError(f"({self.id}) Stream recovery of format {self.format} has {remaining} outstanding segments which were not able to complete. Exitting")


# ==============================================================================================
# FFmpeg merger
# ==============================================================================================

@dataclass
class FFmpegMuxArgs:
    """The ffmpeg inputs and output arguments being built up to mux one manifest (see create_mp4)."""
    inputs: list[str]
    args: list[str] = field(default_factory=lambda: ['-c', 'copy'])
    # Output stream counters, used to address per-stream options such as -metadata:s:a:<n>
    audio_streams: int = 0
    video_streams: int = 0
    attachments: int = 0


def _make_merger(ydl, ffmpeg_command_file: FileInfo):
    """FFmpegMetadataPP subclass that writes the ffmpeg command and optionally runs it."""
    from yt_dlp.postprocessor import FFmpegMetadataPP, PostProcessor
    from yt_dlp.postprocessor.ffmpeg import FFmpegPostProcessorError
    from yt_dlp.utils import Popen, encodeArgument, shell_quote, variadic

    class LiveStreamDLMerger(FFmpegMetadataPP):
        def __init__(self, downloader, ffmpeg_command_file: FileInfo = None):
            self.ffmpeg_command_file = ffmpeg_command_file
            super().__init__(downloader=downloader)

        @classmethod
        def pp_key(cls):
            # So --postprocessor-args "Merger:..." applies, as for yt-dlp's own merge
            return 'Merger'

        @PostProcessor._restrict_to()
        def run(self, info):
            super().run(info)

        def real_run_ffmpeg(self, input_path_opts, output_path_opts, *, merge=True, expected_retcodes=(0,)):
            self.check_version()

            oldest_mtime = min(os.stat(path).st_mtime for path, _ in input_path_opts if path)

            cmd = [self.executable, encodeArgument('-y')]
            # avconv does not have repeat option
            if self.basename == 'ffmpeg':
                cmd += [encodeArgument('-loglevel'), encodeArgument('repeat+info')]

            def make_args(file, args, name, number):
                keys = [f'_{name}{number}', f'_{name}']
                if name == 'o':
                    args += ['-movflags', '+faststart']
                    if number == 1:
                        keys.append('')
                args += self._configuration_args(self.basename, keys)
                if name == 'i':
                    args.append('-i')
                return [encodeArgument(arg) for arg in args] + [self._ffmpeg_filename_argument(file)]

            for arg_type, path_opts in (('i', input_path_opts), ('o', output_path_opts)):
                cmd += itertools.chain.from_iterable(
                    make_args(path, list(opts), arg_type, i + 1)
                    for i, (path, opts) in enumerate(path_opts) if path)

            command_string = shell_quote(cmd)
            self.write_debug(f'ffmpeg command line: {command_string}')
            with open(self.ffmpeg_command_file, 'w', encoding="utf-8") as f:
                f.write(command_string + "\n")

            if not merge:
                return None
            _, stderr, returncode = Popen.run(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.PIPE)
            if returncode not in variadic(expected_retcodes):
                raise FFmpegPostProcessorError(stderr)
            for out_path, _ in output_path_opts:
                if out_path:
                    self.try_utime(out_path, oldest_mtime, oldest_mtime)
            return stderr

    return LiveStreamDLMerger(downloader=ydl, ffmpeg_command_file=ffmpeg_command_file)


class MuxTool:
    """
    Runs the final ffmpeg mux. yt-dlp's FFmpegMetadataPP is used first: it finds ffmpeg (honouring
    --ffmpeg-location), applies yt-dlp's metadata and --postprocessor-args options. Those parts use
    yt-dlp internals that may change in any release, so each is guarded: if one fails, a warning is
    logged and livestream_dl builds that part itself (an ffmpeg command with basic metadata), so a
    yt-dlp change costs metadata at worst, never the merged file.
    """
    # Raised by yt-dlp internals that changed (as opposed to ffmpeg itself failing)
    INTERNAL_ERRORS = (AttributeError, TypeError, ImportError, NameError, KeyError)

    def __init__(self, ydl, ffmpeg_command_file: FileInfo, logger: LoggerLike):
        self.logger = logger
        self.ffmpeg_command_file = ffmpeg_command_file
        # yt-dlp's --ffmpeg-location (a file or a folder), also honoured by the fallback
        params = getattr(ydl, "params", None)
        self.ffmpeg_location: Optional[str] = params.get('ffmpeg_location') if isinstance(params, dict) else None
        self.ytdlp = None
        try:
            self.ytdlp = _make_merger(ydl, ffmpeg_command_file)
        except self.INTERNAL_ERRORS as e:
            self._fallback_warning("set up yt-dlp's ffmpeg postprocessor", e)

    def _fallback_warning(self, what: str, error: BaseException) -> None:
        self.logger.warning(f"Unable to {what} ({type(error).__name__}: {error}), probably due to a yt-dlp change. "
                            f"Using livestream_dl's own ffmpeg command instead")

    @property
    def add_metadata(self) -> bool:
        try:
            return bool(self.ytdlp._add_metadata) if self.ytdlp is not None else True
        except self.INTERNAL_ERRORS:
            return True

    @property
    def add_infojson(self) -> bool:
        try:
            return bool(self.ytdlp._add_infojson) if self.ytdlp is not None else False
        except self.INTERNAL_ERRORS:
            return False

    def metadata_args(self, info_dict: dict) -> list[str]:
        if self.ytdlp is not None:
            try:
                return [item for pair in self.ytdlp._get_metadata_opts(info_dict) for item in pair]
            except self.INTERNAL_ERRORS as e:
                self._fallback_warning("get the metadata options from yt-dlp", e)
        return basic_metadata_args(info_dict)

    def audio_codec(self, path: str) -> Optional[str]:
        if self.ytdlp is not None:
            try:
                return self.ytdlp.get_audio_codec(path)
            except self.INTERNAL_ERRORS as e:
                self.logger.debug(f"yt-dlp's get_audio_codec failed: {e}")
        return probe_audio_codec(path, self.ffmpeg_location)

    def run(self, input_path_opts: list[tuple[str, list[str]]], output_path_opts: list[tuple[str, list[str]]], merge: bool = True):
        if self.ytdlp is not None:
            try:
                return self.ytdlp.real_run_ffmpeg(input_path_opts, output_path_opts, merge=merge)
            except self.INTERNAL_ERRORS as e:
                self._fallback_warning("run ffmpeg through yt-dlp", e)
        return self._run_own(input_path_opts, output_path_opts, merge)

    def _run_own(self, input_path_opts, output_path_opts, merge: bool):
        executable = ffmpeg_tool("ffmpeg", self.ffmpeg_location)
        if executable is None:
            where = f" (--ffmpeg-location {self.ffmpeg_location})" if self.ffmpeg_location else " on PATH"
            raise FileNotFoundError(f"ffmpeg not found{where}")
        cmd = [executable, '-y', '-loglevel', 'repeat+info']
        for path, opts in input_path_opts:
            cmd += [*opts, '-i', _ffmpeg_path_argument(path)]
        for path, opts in output_path_opts:
            cmd += [*opts, '-movflags', '+faststart', _ffmpeg_path_argument(path)]
        command_string = subprocess.list2cmdline(cmd) if os.name == 'nt' else " ".join(shlex.quote(arg) for arg in cmd)
        self.logger.debug(f"ffmpeg command line: {command_string}")
        with open(self.ffmpeg_command_file, 'w', encoding="utf-8") as f:
            f.write(command_string + "\n")
        if not merge:
            return None
        process = subprocess.run(cmd, text=True, encoding="utf-8", errors="replace", capture_output=True, stdin=subprocess.DEVNULL)
        if process.returncode != 0:
            raise subprocess.CalledProcessError(process.returncode, cmd, output=process.stdout, stderr=process.stderr)
        return process.stderr


def _ffmpeg_path_argument(path: str) -> str:
    """A path ffmpeg can't mistake for an option or protocol (as yt-dlp's _ffmpeg_filename_argument)."""
    path = str(path)
    return f"file:{path}" if path.startswith('-') or re.match(r'^[A-Za-z][A-Za-z0-9+.-]+:(?![\\/])', path) else path


def basic_metadata_args(info_dict: dict) -> list[str]:
    """Title, artist, date, description and URL metadata (used if yt-dlp's metadata options fail)."""
    upload_date = str(info_dict.get('upload_date') or info_dict.get('release_date') or '')
    date = f"{upload_date[:4]}-{upload_date[4:6]}-{upload_date[6:8]}" if len(upload_date) == 8 else None
    values = {
        # yt-dlp's metadata uses 'title' (for a live stream it includes the recording date)
        'title': info_dict.get('title') or info_dict.get('fulltitle'),
        'artist': info_dict.get('uploader') or info_dict.get('channel'),
        'date': date,
        'description': info_dict.get('description'),
        'synopsis': info_dict.get('description'),
        'purl': info_dict.get('webpage_url'),
        'comment': info_dict.get('webpage_url'),
    }
    args: list[str] = []
    for key, value in values.items():
        if value:
            args += ['-metadata', f"{key}={value}"]
    return args


def ffmpeg_tool(name: str, location: Optional[str] = None) -> Optional[str]:
    """
    Path of ffmpeg or ffprobe (`name`), honouring yt-dlp's --ffmpeg-location: a folder holding the
    tools, or the path of ffmpeg itself (ffprobe is then looked for next to it). Falls back to PATH.
    """
    if location:
        location = os.path.expanduser(str(location))
        if os.path.isdir(location):
            found = shutil.which(name, path=location)
            if found:
                return found
        elif os.path.isfile(location):
            if os.path.splitext(os.path.basename(location))[0].lower() == name:
                return location
            found = shutil.which(name, path=os.path.dirname(location) or ".")
            if found:
                return found
    return shutil.which(name)


def probe_audio_codec(path: str, ffmpeg_location: Optional[str] = None) -> Optional[str]:
    """Codec name of the first audio stream according to ffprobe, None if unknown."""
    ffprobe = ffmpeg_tool("ffprobe", ffmpeg_location)
    if ffprobe is None:
        return None
    try:
        result = subprocess.run([ffprobe, '-v', 'error', '-select_streams', 'a:0', '-show_entries', 'stream=codec_name',
                                 '-of', 'default=noprint_wrappers=1:nokey=1', str(path)],
                                capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
        return result.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


# ==============================================================================================
# Coordinator
# ==============================================================================================

class LiveStreamDownloader:
    """
    Downloads one video: start with download_segments(info_dict, resolution, options).

    Also holds the state its stream downloaders share: the kill / graceful-stop events, the
    progress stats (self.stats, printed by print_stats), one shared yt-dlp URL refresh for all
    formats (refresh_info_json) and the live edge reference for negative start/end times.
    Produced files are collected in self.file_names:

        {"streams": {<manifest>: {"video": FileInfo, "audio": FileInfo, "merged": ..., "ffmpeg_cmd": ...}},
         "databases": [FileInfo, ...], "info_json": FileInfo, "thumbnail": FileInfo, "live_chat": FileInfo, ...}
    """
    # Minimum seconds between yt-dlp URL refresh extractions (doubles after rate limiting)
    MIN_REFRESH_INTERVAL: float = 30.0

    def __init__(self, kill_all: Optional[threading.Event] = None, cleanup: Optional[threading.Event] = None,
                 logger: Optional[LoggerLike] = None, kill_this: Optional[threading.Event] = None):
        if logger:
            self.logger = logger
        else:
            self.logger = logging.getLogger(self.__class__.__name__)
        self.logger.propagate = False
        # Events are created per instance (a default argument would be shared by every instance)
        self.kill_this: threading.Event = kill_this or threading.Event()
        self.kill_all: threading.Event = kill_all or threading.Event()
        self.cleanup: threading.Event = cleanup or threading.Event()
        self.live_chat_result = None
        # When the stream started (ms), for the live chat offsets (see live_chat.OffsetRebaser)
        self._live_chat_stream_start: Optional[int] = None
        # File name dictionary
        self.file_names: dict = {
            'databases': [],
            "streams": {}
        }
        self.stats: dict = {}
        # Final stats of manifests replaced by a newer one, as {"video" or "audio": stats} (see retire_stats)
        self.previous_stats: list[dict] = []
        # How each stream download ended (see StreamDownloaderBase.outcome)
        self.outcomes: list[str] = []

        self.refresh_json: dict = {}
        self.live_status: str = ""
        self.lock: threading.Lock = threading.Lock()
        self.last_refresh_attempt: float = time.monotonic()
        self.minimum_refresh_time: float = self.MIN_REFRESH_INTERVAL
        # Stream downloaders refresh early when this is newer than their last check (see request_refresh)
        self.refresh_requested_at: float = 0.0

        self.graceful_stop = threading.Event()
        # Signals the live chat thread to stop (set on timeout)
        self.chat_stop = threading.Event()
        self._live_chat_lock = threading.Lock()
        self._live_chat_packaged = False
        # Bytes taken from each live chat source file when an abandoned chat was zipped
        self._live_chat_snapshot: dict[str, int] = {}
        self._live_chat_source: Optional[tuple[str, str]] = None
        # For downloading a live chat again that ended while the stream continues (see
        # _next_live_chat_info): when a segment was last downloaded (time.time()) and whether all
        # media downloads have finished
        self._last_segment_time: float = 0.0
        self._media_finished = threading.Event()

        self._time_reference: Optional[float] = None
        self._time_reference_lock = threading.Lock()
        # Length of each replaced manifest in stream seconds (see manifest_end_time)
        self._manifest_end_times: dict = {}
        # Oldest available segment per (video id, manifest), see StreamDownloaderBase._apply_dvr_window
        self._dvr_floors: dict = {}
        self._dvr_floor_lock = threading.Lock()
        self._filename_ydl = None

    # --- Signals ---

    @contextlib.contextmanager
    def graceful_signal_catcher(self, disable_graceful=False):
        # Signal handlers can only be installed from the main thread
        is_main = (threading.current_thread() is threading.main_thread())

        original_sigint = None
        original_sigterm = None

        if is_main and not disable_graceful:
            original_sigint = signal.getsignal(signal.SIGINT)
            original_sigterm = signal.getsignal(signal.SIGTERM)

            def handler(signum, frame):
                self.logger.warning(f"\n[Caught Signal {signum}] Stopping downloads gracefully...")
                self.graceful_stop.set()
                # Restore original handlers so a second Ctrl+C forces a hard exit
                signal.signal(signal.SIGINT, original_sigint)
                signal.signal(signal.SIGTERM, original_sigterm)

            try:
                signal.signal(signal.SIGINT, handler)
                signal.signal(signal.SIGTERM, handler)
            except ValueError:
                # Fallback in case of weird environment issues
                is_main = False

        try:
            yield
        finally:
            # Only attempt to restore if we actually changed them
            if is_main and not disable_graceful:
                signal.signal(signal.SIGINT, original_sigint)
                signal.signal(signal.SIGTERM, original_sigterm)

    # --- Shared state for stream downloaders ---

    def shared_dvr_floor(self, key, find: Callable[[], Optional[int]]) -> Optional[int]:
        """
        Find the DVR floor once per stream manifest; the formats share its sequence numbers. A
        None result (stream head not known yet) isn't kept, so the next format or attempt finds it.
        """
        with self._dvr_floor_lock:
            if key not in self._dvr_floors:
                floor = find()
                if floor is None:
                    return None
                self._dvr_floors[key] = floor
            return self._dvr_floors[key]

    def resolve_time_reference(self, head_time: float) -> float:
        """The live edge time (stream seconds) used for negative --start-time/--end-time values.
        The first format to ask sets it so all formats cut at the same point."""
        with self._time_reference_lock:
            if self._time_reference is None:
                self._time_reference = float(head_time)
                self.logger.debug(f"Live edge reference for relative start/end times: {self._time_reference:.0f}s")
            return self._time_reference

    def manifest_end_time(self, key, head_time: float) -> float:
        """
        Where (stream seconds) a replaced manifest ended, used to continue a time window in the new
        one. As above, the first format to ask sets it for all of them.
        """
        with self._time_reference_lock:
            return self._manifest_end_times.setdefault(key, float(head_time))

    def retire_stats(self, stream_type: str) -> dict:
        """Give a format's new manifest its own stats entry. Returns the old entry, for the previous manifest."""
        stats = self.stats.get(stream_type) or {}
        self.stats[stream_type] = {}
        self.previous_stats.append({stream_type: stats})
        return stats

    def outcome(self) -> str:
        """The outcome of the whole download: that of the least complete stream (see StreamDownloaderBase.outcome)."""
        if not self.outcomes or 'incomplete' in self.outcomes:
            return 'incomplete'
        return 'window' if 'window' in self.outcomes else 'ended'

    def note_segment_downloaded(self) -> None:
        """Called by the stream downloaders for every segment downloaded with data."""
        self._last_segment_time = time.time()

    def _interruptible_wait(self, seconds: float) -> bool:
        """Wait up to `seconds`. Returns False if a stop/kill was requested during the wait."""
        deadline = time.monotonic() + seconds
        while True:
            if self.kill_all.is_set() or self.kill_this.is_set():
                raise KeyboardInterrupt("Kill command executed")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            if self.graceful_stop.wait(min(remaining, 0.5)):
                return False

    def request_refresh(self) -> None:
        """Ask the stream downloaders to refresh their URLs (and so refresh_json) on their next loop."""
        self.refresh_requested_at = time.time()

    def refresh_info_json(self, update_threshold: float, id, cookies=None, additional_options=None, include_dash=False,
                          include_m3u8=False, ignore_no_formats=False, logger: Optional[LoggerLike] = None, proxy=None,
                          live_from_start_fallback: bool = True):
        """
        Shared URL refresh for all formats of this video. A cached extraction newer than
        `update_threshold` seconds is reused, so video and audio refreshing together cost one
        yt-dlp call. yt-dlp calls are spaced by minimum_refresh_time, which doubles after rate limiting.
        """
        if logger is None:
            logger = self.logger
        with self.lock:
            if time.time() - self.refresh_json.get("refresh_time", 0.0) <= update_threshold:
                return self.refresh_json, self.live_status

            # Wait for the rest of the minimum interval since the last extraction
            remaining = self.minimum_refresh_time - (time.monotonic() - self.last_refresh_attempt)
            if remaining > 0:
                self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, f"Waiting for {remaining:.1f}s before attempting to refresh URL")
                if not self._interruptible_wait(remaining) and self.refresh_json:
                    # Stopping gracefully: don't start a new extraction
                    return self.refresh_json, self.live_status

            try:
                # Set last attempt time before and after to ensure that a time is captured on an error
                self.last_refresh_attempt = time.monotonic()
                refresh_json, live_status = getUrls.get_Video_Info(id=id, wait=False, cookies=cookies, additional_options=additional_options,
                                                                   include_dash=include_dash, include_m3u8=include_m3u8, clean_info_dict=True,
                                                                   ignore_no_formats=ignore_no_formats, logger=logger, proxy=proxy,
                                                                   live_from_start_fallback=live_from_start_fallback)
                self.last_refresh_attempt = time.monotonic()
            except getUrls.RateLimitException:
                self.minimum_refresh_time = min(self.minimum_refresh_time * 2, MAX_MINIMUM_REFRESH_TIME)
                self.logger.error(f"Received rate limit error, increasing refresh attempt timeout to {self.minimum_refresh_time:.0f}s")
                raise

            # Remove unnecessary items for info.json used purely for url refresh
            self.remove_format_segment_playlist_from_info_dict(refresh_json)
            for key in ("thumbnails", "tags", "description"):
                refresh_json.pop(key, None)

            # Add refresh time for reference
            refresh_json["refresh_time"] = time.time()
            self.refresh_json, self.live_status = refresh_json, live_status
            self.minimum_refresh_time = max(self.MIN_REFRESH_INTERVAL, self.minimum_refresh_time / 2)
            return self.refresh_json, self.live_status

    # --- Stream runners ---

    def _register_stream_file(self, manifest, file: FileInfo, filetype: str) -> None:
        self.file_names.setdefault("streams", {}).setdefault(manifest, {}).update({str(filetype).lower(): file})

    def _run_stream(self, stream_cls: type, download_function: Callable, info_dict, stream_url, options=None, manifest=0, **kwargs):
        """Run one stream downloader through download + finalize and register its output file."""
        current_options = dict(options or {})
        # Used by manifest-follow threads to run the same kind of download
        current_options["download_function"] = download_function
        try:
            with stream_cls(info_dict, stream_url=stream_url, options=current_options, livestream_coordinator=self, **kwargs) as downloader:
                self.stats["status"] = "Recording"
                downloader.live_dl()
                file = downloader.finalize()
                filetype = downloader.type
                outcome = downloader.outcome()
                if isinstance(downloader.store, SQLiteSegmentStore):
                    self._dispose_database(downloader, current_options)
            self._register_stream_file(manifest, file, filetype)
            self.outcomes.append(outcome)
            return file, filetype
        except Exception:
            self.outcomes.append('incomplete')
            self.logger.exception("Unexpected error occurred while downloading stream")
            raise

    def _dispose_database(self, downloader: StreamDownloaderBase, options: dict) -> None:
        keep_database = options.get('keep_database', False) or options.get('keep_temp_files', False) or options.get('keep_database_file', False)
        if not keep_database:
            self.logger.info(f"Merging to ts complete, removing {downloader.paths.temp_db_file}")
            downloader.store.delete()
        elif downloader.paths.temp_db_file != ':memory:':
            downloader.store.close()
            self.file_names['databases'].append(FileInfo(downloader.paths.temp_db_file, file_type='database', format=downloader.format))

    def download_stream(self, info_dict, stream_url: YoutubeURL.YoutubeURL, options=None, manifest=0, **kwargs):
        return self._run_stream(DownloadStream, self.download_stream, info_dict, stream_url, options, manifest, **kwargs)

    def download_stream_direct(self, info_dict, stream_url: YoutubeURL.YoutubeURL, options=None, manifest=0, **kwargs):
        return self._run_stream(DownloadStreamDirect, self.download_stream_direct, info_dict, stream_url, options, manifest, **kwargs)

    def recover_stream(self, info_dict, stream_url: YoutubeURL.YoutubeURL, options=None, manifest=0, stream_urls: Optional[list] = None, **kwargs):
        return self._run_stream(StreamRecovery, self.recover_stream, info_dict, stream_url, options, manifest,
                                stream_urls=stream_urls or [], **kwargs)

    # --- Main entry point ---

    def _stream_urls_from_formats(self, formats_info: dict) -> list[YoutubeURL.YoutubeURL]:
        stream_urls = []
        with httpx.Client(timeout=30, follow_redirects=True) as m3u8_client:
            for format_info in formats_info.get('requested_formats') or [formats_info]:
                if not (format_info.get('url') or format_info.get('fragment_base_url')):
                    continue
                stream_urls.append(YoutubeURL.YoutubeURL.from_format(format_info, logger=self.logger, m3u8_client=m3u8_client))
        return stream_urls

    def download_segments(self, info_dict: dict, resolution='bv+ba/best', options: Optional[dict] = None, thread_event: Optional[threading.Event] = None):
        """
        Download a video: every selected format (video / audio), the auxiliary files (info.json,
        thumbnail, description) and optionally the live chat, then mux them with ffmpeg and move the
        results from the temp folder to the output location.
        """
        options = dict(options or {})
        if thread_event is not None:
            self.kill_all = thread_event

        self.stats['id'] = info_dict.get('id', None)
        self.stats["status"] = "Starting"
        self.logger.debug(json.dumps(options, indent=4, default=str))
        output_file = self._prepare_download_paths(info_dict, options)

        futures: set[concurrent.futures.Future] = set()
        with concurrent.futures.ThreadPoolExecutor(max_workers=COORDINATOR_WORKERS) as executor:
            try:
                formats_info = self._select_formats(info_dict, resolution, options)
                stream_urls = self._stream_urls_from_formats(formats_info)
                futures.add(executor.submit(self.download_auxiliary_files, info_dict=formats_info, options=options))
                if not stream_urls:
                    raise ValueError("Resolution is not valid or does not exist in stream")
                self._start_stream_downloads(executor, futures, info_dict, stream_urls, options)

                info_dict = formats_info
                live_chat_thread = self._start_live_chat(info_dict, options)
                with self.graceful_signal_catcher(disable_graceful=options.get("disable_graceful_shutdown", False)):
                    try:
                        self._wait_for_tasks(futures, info_dict, options)
                    finally:
                        self._media_finished.set()
                    self._compare_format_segments()
                    self._wait_for_live_chat(live_chat_thread, info_dict, options)
            except KeyboardInterrupt:
                self._cancel_tasks(executor, futures)
                raise

        self.stats["status"] = "Muxing"
        mux_error: Optional[Exception] = None
        try:
            self.create_mp4(file_names=self.file_names, info_dict=info_dict, options=options)
        except Exception as e:
            if not any(stream.get('merged') for stream in self.file_names["streams"].values()):
                raise
            # Other manifests of a restarted stream were merged: move those before reporting the error
            mux_error = e

        self.stats["status"] = "Moving"
        self._refresh_live_chat_snapshot()
        self.move_to_final(options=options, output_file=output_file, file_names=self.file_names)
        self._cleanup_live_chat_sources(f"{output_file}.live_chat.zip")
        if mux_error is not None:
            raise mux_error
        self.stats["status"] = "Finished"

    def _compare_format_segments(self) -> None:
        """Warn when video and audio ended up with clearly different numbers of segments (as ytarchive does)."""
        by_manifest: dict = {}
        for entry in [*self.previous_stats, self.stats]:
            for key in ('video', 'audio'):
                stats = entry.get(key) or {}
                if 'segments_written' in stats:
                    counts = by_manifest.setdefault(stats.get('manifest'), {})
                    # Two formats of the same type under one manifest: the more complete one
                    counts[key] = max(stats['segments_written'], counts.get(key, 0))
        for manifest, counts in by_manifest.items():
            if len(counts) == 2 and abs(counts['video'] - counts['audio']) > 1:
                where = f" (manifest {manifest})" if len(by_manifest) > 1 else ""
                self.logger.warning(f"Video has {counts['video']} segments and audio {counts['audio']}{where}: "
                                    f"the merged file may have audio and video out of sync where segments are missing")

    def _prepare_download_paths(self, info_dict: dict, options: dict) -> str:
        """
        Work out the final output path and the temp folder that files are downloaded to. The temp
        location is stored in options ('filename', 'download_folder' and 'temp_folder') for the
        stream downloaders. Returns the output path without extension.
        """
        output_file = self.output_filename(info_dict=info_dict, outtmpl=options.get('output'))
        output_folder, file_name = os.path.split(output_file)
        temp_folder = options.get('temp_folder')
        if temp_folder is not None and temp_folder != output_folder:
            # --temp-folder may contain output template fields too
            download_folder = self.output_filename(info_dict=info_dict, outtmpl=temp_folder)
            options['temp_folder'] = download_folder
        else:
            download_folder = output_folder
        options['filename'] = file_name
        options['download_folder'] = download_folder
        if download_folder:
            os.makedirs(download_folder, exist_ok=True)
        return output_file

    def _select_formats(self, info_dict: dict, resolution: str, options: dict) -> dict:
        """Run yt-dlp's format selection. Returns info_dict with 'requested_formats' filled in."""
        base_output = os.path.join(options['download_folder'], options['filename']) if options['download_folder'] else options['filename']
        ydl_options = {}
        if options.get("ext", None):
            ydl_options["merge_output_format"] = options.get("ext", "").strip(" .")
        return YoutubeURL.Formats(logger=self.logger).getFormats(
            info_json=info_dict, resolution=resolution, sort=options.get('custom_sort', None),
            # Stream recovery only uses https (non-DASH) URLs
            include_dash=(options.get("dash", False) and not options.get('recovery', False)),
            include_m3u8=options.get("m3u8", False), force_m3u8=options.get("force_m3u8", False),
            base_path=base_output, ydl_options=ydl_options)

    def _stream_runner(self, options: dict) -> Callable:
        """The coordinator method that downloads one format in the mode the options ask for."""
        if options.get('recovery', False):
            return self.recover_stream
        if options.get('direct_to_ts', False):
            return self.download_stream_direct
        return self.download_stream

    def _start_stream_downloads(self, executor: concurrent.futures.ThreadPoolExecutor, futures: set[concurrent.futures.Future],
                                info_dict: dict, stream_urls: list[YoutubeURL.YoutubeURL], options: dict) -> None:
        """Start one download task per selected format."""
        keep_temp = options.get("keep_temp_files", False) or options.get("keep_database_file", False)
        options["keep_database"] = keep_temp
        options["keep_state"] = keep_temp
        runner = self._stream_runner(options)
        for stream_url in stream_urls:
            futures.add(executor.submit(runner, info_dict=info_dict, stream_url=stream_url, options=options, manifest=stream_url.manifest))

    def _start_live_chat(self, info_dict: dict, options: dict) -> Optional[threading.Thread]:
        if options.get('live_chat', False) is not True:
            return None
        # A daemon thread rather than a pool task: the chat may have to be abandoned (see _wait_for_live_chat)
        live_chat_thread = threading.Thread(target=self.download_live_chat, args=(info_dict, options), daemon=True)
        live_chat_thread.start()
        return live_chat_thread

    def _wait_for_tasks(self, futures: set[concurrent.futures.Future], info_dict: dict, options: dict) -> None:
        """Wait until every download task has finished, collecting their files and printing progress."""
        while futures:
            if self.kill_all.is_set() or self.kill_this.is_set():
                raise KeyboardInterrupt("Thread kill event is set, ending...")
            done, _ = concurrent.futures.wait(futures, timeout=1, return_when=concurrent.futures.FIRST_COMPLETED)
            for future in done:
                futures.discard(future)
                self._collect_task_result(future, info_dict)
            if futures:
                self.print_stats(options=options)

    def _collect_task_result(self, future: concurrent.futures.Future, info_dict: dict) -> None:
        """
        Record the files a finished task produced. Tasks return (result, result_type). Stream
        downloads register their own files (_run_stream), so only the other types are handled here.
        """
        try:
            result, result_type = future.result()
            self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, colour(result, YELLOW))
            if result_type == 'auxiliary':
                self.file_names.update(result)
                # Remove parts that would not be needed by stream downloaders
                self.remove_format_segment_playlist_from_info_dict(info_dict=info_dict)
                info_dict.pop("thumbnails", None)
            elif str(result_type).lower() not in ('video', 'audio', 'live_chat'):
                self.file_names[str(result_type)] = result
        except Exception as e:
            self.logger.exception(e)

    def _cancel_tasks(self, executor: concurrent.futures.ThreadPoolExecutor, futures: set[concurrent.futures.Future]) -> None:
        """Stop all download tasks after a kill / Ctrl+C, giving them a few seconds to finish."""
        self.kill_this.set()
        self.logger.debug("Keyboard interrupt detected")
        pending = [future for future in futures if not future.done()]
        if pending:
            self.logger.debug("Cancelling remaining threads")
        for future in pending:
            future.cancel()
        concurrent.futures.wait(futures, timeout=5, return_when=concurrent.futures.ALL_COMPLETED)
        executor.shutdown(wait=False, cancel_futures=True)
        self.logger.debug("Shutdown all threads")
        self.stats["status"] = "Cancelled"

    def _render_filename(self, info_dict, outtmpl) -> str:
        # Reuse one YoutubeDL instance for filename templating (constructing one is relatively expensive)
        if self._filename_ydl is None:
            self._filename_ydl = yt_dlp.YoutubeDL({'quiet': True, 'no_warnings': True})
        # Replace normal percent sign with unicode version to prevent ffmpeg errors
        return str(self._filename_ydl.prepare_filename(info_dict, outtmpl=outtmpl)).replace("%", "％")

    def output_filename(self, info_dict, outtmpl) -> str:
        """
        Fill in the output template. A name that would exceed the file system's 255-byte limit
        (with livestream_dl's suffixes) is shortened by limiting the title fields in the template
        with yt-dlp's "%(title).<N>B" syntax, so the rest of the name (e.g. the video ID) is kept.
        """
        name = self._render_filename(info_dict, outtmpl)
        excess = filename_excess_bytes(name)
        if excess <= 0:
            return name
        original = name

        def field_bytes(field: str) -> int:
            # Each title field is measured itself: for a live stream 'title' (with the date) is
            # longer than 'fulltitle'
            return len(str(info_dict.get(field) or info_dict.get('title') or '').encode('utf-8'))

        fields = set(_TITLE_FIELD_RE.findall(outtmpl)) if isinstance(outtmpl, str) else set()
        if fields and any(field_bytes(field) for field in fields):
            cut = 0
            # A few rounds: sanitizing can make characters longer (e.g. ':' becomes a 3-byte '：')
            for _ in range(6):
                cut += excess
                shortened = _TITLE_FIELD_RE.sub(lambda m: f"%({m.group(1)}).{max(1, field_bytes(m.group(1)) - cut)}B", outtmpl)
                name = self._render_filename(info_dict, shortened)
                excess = filename_excess_bytes(name)
                if excess <= 0 or all(field_bytes(field) - cut <= 1 for field in fields):
                    break
        if excess > 0:
            name = truncate_filename_bytes(name)
        self.logger.warning(f"Output name shortened to fit the {FILENAME_MAX_BYTES}-byte file name limit: {os.path.basename(name)}")
        self.logger.debug(f"Full output name was: {original}")
        return name

    # --- Moving to final destination ---

    def move_to_final(self, options, output_file, file_names):
        def maybe_move(key, dest_func, file_names_dict: dict = file_names, option_flag=None):
            """
            key: key in file_names
            dest_func: FileInfo -> destination path
            option_flag: name of a boolean option (write_thumbnail etc). If set and the option is
                         false, the file is deleted instead of moved.
            """
            f: FileInfo = file_names_dict.get(key)
            if not f:
                return
            try:
                if option_flag is not None and not options.get(option_flag, False):
                    self.logger.info(f"Removing {f.absolute()}")
                    f.unlink(missing_ok=True)
                    file_names_dict.pop(key, None)
                    return

                dest = dest_func(f)
                if os.path.abspath(str(f).strip()) != os.path.abspath(str(dest).strip()):
                    self.logger.info(f"Moving {f.absolute()} -> {dest}")
                    shutil.move(f.absolute(), dest)
                else:
                    self.logger.debug(f"{f.absolute()} is already in final destination")
            except Exception as e:
                self.logger.exception(f"unable to move {key}: {e}")

        # ensure output dir exists
        out_dir = os.path.dirname(output_file)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)

        maybe_move('thumbnail', lambda f: f"{output_file}{f.suffix}", option_flag='write_thumbnail')
        maybe_move('info_json', lambda f: f"{output_file}.info.json")
        maybe_move('description', lambda f: f"{output_file}{f.suffix}")

        stream_manifests = list(self.file_names["streams"].items())
        for manifest, stream in stream_manifests:
            stream_output_file = output_file
            if len(stream_manifests) > 1:
                stream_output_file = f"{output_file}.{manifest}"
            maybe_move('video', lambda f: f"{stream_output_file}.{f._format}{f.suffix}", file_names_dict=stream)
            maybe_move('audio', lambda f: f"{stream_output_file}.{f._format}{f.suffix}", file_names_dict=stream)
            # Don't append the extension twice if the output template already ends with it
            maybe_move('merged', lambda f: self._with_ext(stream_output_file, f.suffix), file_names_dict=stream)
            maybe_move('ffmpeg_cmd', lambda f: f"{stream_output_file}.ffmpeg.txt", option_flag='write_ffmpeg_command', file_names_dict=stream)

        maybe_move('live_chat', lambda f: f"{output_file}.live_chat.zip")

        # special: databases = list
        for f in file_names.get('databases', []):
            try:
                # The temp name is kept: it has the output name, the format and, for a restarted
                # stream, the manifest, so the databases of several manifests don't replace each other
                dest = os.path.join(out_dir, os.path.basename(str(f)))
                if os.path.abspath(str(f).strip()) != os.path.abspath(dest.strip()):
                    self.logger.info(f"Moving {f.absolute()} -> {dest}")
                    shutil.move(f.absolute(), dest)
            except Exception as e:
                self.logger.exception(f"unable to move database file {f}: {e}")

        self.logger.info("Finished moving files from temporary directory to output destination")

    # --- Live chat ---

    def _wait_for_live_chat(self, live_chat_thread: Optional[threading.Thread], info_dict: dict, options: dict) -> None:
        """
        Wait for the live chat download after the media finished, for at most --stop-chat-when-done
        seconds. The timeout is enforced here (by setting chat_stop) because the chat download only
        checks for it between chat requests, and a request could hang.
        A graceful stop ends the wait too, but the chat is still stopped and zipped first so it is
        merged and moved with the rest. Only a cancellation (kill) returns straight away.
        """
        if not (live_chat_thread and live_chat_thread.is_alive()):
            return
        self.logger.info("Media downloads finished, waiting for live chat to end...")
        timeout = options.get('stop_chat_when_done', None)
        deadline = time.monotonic() + timeout if timeout else None
        while live_chat_thread.is_alive():
            if self.kill_all.is_set() or self.kill_this.is_set():
                return
            if self.graceful_stop.is_set():
                self.logger.info("Stop requested, stopping the live chat download and keeping the chat downloaded so far")
                self._stop_live_chat(live_chat_thread, info_dict, options)
                return
            live_chat_thread.join(3.0)
            if deadline is not None and time.monotonic() > deadline:
                self.logger.warning(f"Stopping chat download for {info_dict.get('id', 'N/A')}, timeout ({timeout}s) exceeded")
                self._stop_live_chat(live_chat_thread, info_dict, options)
                return

    def _stop_live_chat(self, live_chat_thread: threading.Thread, info_dict: dict, options: dict) -> None:
        """
        Tell the chat download to stop and give it LIVE_CHAT_STOP_GRACE seconds to finish and zip the
        chat; if it doesn't, zip what it has written so far (see _package_live_chat's snapshot).
        """
        self.chat_stop.set()
        deadline = time.monotonic() + LIVE_CHAT_STOP_GRACE
        while live_chat_thread.is_alive() and (remaining := deadline - time.monotonic()) > 0:
            if self.kill_all.is_set() or self.kill_this.is_set():
                # Cancelled: nothing is merged, so the chat isn't waited for
                return
            live_chat_thread.join(min(remaining, 0.5))
        if live_chat_thread.is_alive():
            self.logger.warning("Live chat downloader did not stop, keeping the chat downloaded so far")
            self._package_live_chat(base_output_path(options, info_dict), snapshot=True)

    def _package_live_chat(self, base_output: str, livechat_filename: Optional[str] = None, snapshot: bool = False,
                           refresh: bool = False) -> Optional[dict]:
        """
        Zip the live chat (its files from live_chat.chat_files, concatenated) and register it. Runs at
        most once, as it may be called both by an abandoned chat thread and by the coordinator after a
        timeout.

        snapshot: the chat thread may still be writing, so the source files are left in place and
                  the number of bytes taken from each is recorded (see _cleanup_live_chat_sources).
        refresh:  rebuild an existing snapshot so it includes chat written since the last one.
        """
        livechat_filename = livechat_filename or base_output + ".live_chat.json"
        sources = live_chat.chat_files(livechat_filename)
        with self._live_chat_lock:
            if self._live_chat_packaged and not (refresh and self._live_chat_snapshot):
                return None
            if not any(os.path.exists(source) for source in sources):
                self.logger.warning(f"No live chat file found at {livechat_filename}")
                return None
            zip_filename = base_output + ".live_chat.zip"
            # Build the zip under a temporary name so a failure never corrupts an existing snapshot
            tmp_zip = zip_filename + ".tmp"
            try:
                included: dict[str, int] = {}
                # Normally the chat was already merged with stream start offsets (live_chat.finalize);
                # an abandoned chat thread's files are adjusted here instead
                rebaser = live_chat.OffsetRebaser.for_files(sources, self._live_chat_stream_start)
                with zipfile.ZipFile(tmp_zip, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=9, allowZip64=True) as zipf:
                    with zipf.open(os.path.basename(livechat_filename), 'w', force_zip64=True) as dest:
                        for source in sources:
                            if os.path.exists(source):
                                included[source] = self._copy_counting(source, dest, rebaser)
                os.replace(tmp_zip, zip_filename)
            except Exception as e:
                self.logger.exception(colour(e, RED))
                _remove_file(tmp_zip, self.logger)
                return None

            if snapshot:
                self._live_chat_snapshot = included
                self._live_chat_source = (base_output, livechat_filename)
            else:
                # Sources that can't be removed yet (still open) are retried after the final move
                leftovers: dict[str, int] = {}
                for source, size in included.items():
                    try:
                        os.remove(source)
                    except FileNotFoundError:
                        pass
                    except OSError as e:
                        self.logger.debug(f"Unable to remove {source} yet ({e}), retrying after the final move")
                        leftovers[source] = size
                self._live_chat_snapshot = leftovers
                self._live_chat_source = None
            packaged = {'live_chat': FileInfo(zip_filename, file_type='live_chat')}
            self.file_names.update(packaged)
            self._live_chat_packaged = True
            return packaged

    @staticmethod
    def _copy_counting(source: str, dest: BinaryIO, rebaser: Optional["live_chat.OffsetRebaser"] = None) -> int:
        """
        Copy a file into dest and return the exact number of bytes read from it (it may be
        growing), changing each line's offset with rebaser if given.
        """
        copied = 0
        with open(source, 'rb') as src:
            if rebaser is not None:
                for raw in src:
                    dest.write(rebaser.line(raw))
                    copied += len(raw)
                return copied
            while chunk := src.read(WRITE_BUFFER_SIZE):
                dest.write(chunk)
                copied += len(chunk)
        return copied

    def _refresh_live_chat_snapshot(self) -> None:
        """Re-zip an abandoned live chat right before the final move, to include anything written since."""
        # Only for a snapshot taken by the coordinator (a finished chat thread clears _live_chat_source)
        if self._live_chat_snapshot and self._live_chat_source:
            base_output, livechat_filename = self._live_chat_source
            self._package_live_chat(base_output, livechat_filename=livechat_filename, snapshot=True, refresh=True)

    def _cleanup_live_chat_sources(self, final_zip: str) -> None:
        """
        Delete the source files of an abandoned live chat download, but only once the zip that
        contains them is in its final location, and only files that haven't grown since they were
        zipped (anything newer is not in the zip). yt-dlp's raw '.part-FragN' fragment files are
        never zipped, so they are left in the temp folder.
        """
        if not self._live_chat_snapshot:
            return
        if not os.path.exists(final_zip):
            self.logger.warning(f"Live chat zip not found at {final_zip}, keeping live chat source files")
            return
        for path, included_bytes in self._live_chat_snapshot.items():
            try:
                current_size = os.path.getsize(path)
            except FileNotFoundError:
                continue
            if current_size != included_bytes:
                self.logger.warning(f"{path} changed after it was zipped, keeping it in the temp folder")
                continue
            try:
                os.remove(path)
                self.logger.debug(f"Removed live chat source file {path} (included in {final_zip})")
            except OSError as e:
                # e.g. on Windows a file still held open by the abandoned chat thread can't be deleted
                self.logger.warning(f"Unable to remove live chat source file {path}: {e}")
        self._live_chat_snapshot = {}

    def download_live_chat(self, info_dict, options):
        """
        Download the live chat with yt-dlp, continuing an earlier download of it in the temp folder
        (see live_chat.py), then zip it.
        Runs in its own thread until the chat ends or it is told to stop (see _wait_for_live_chat).
        """
        if info_dict.get("live_status", info_dict.get("status", "")) == "post_live":
            self.logger.warning("Stream is post live, unlikely to retrieve live chat")
        base_output = base_output_path(options, info_dict)
        livechat_filename = base_output + ".live_chat.json"
        self.logger.info(f"Downloading live chat to: {livechat_filename}")
        self._live_chat_stream_start = live_chat.stream_start_ms(info_dict)
        proxy = getUrls.proxy_for_ytdlp(options.get('proxy'))

        # A failed live chat download must not fail the whole download
        try:
            self._restore_packaged_live_chat(base_output, livechat_filename)
            self._download_chat_with_ytdlp(info_dict, options, livechat_filename, proxy)
        except Exception as e:
            self.logger.exception(colour(e, RED))

        time.sleep(1)
        live_chat_file = self._package_live_chat(base_output, livechat_filename=livechat_filename)
        if live_chat_file:
            return live_chat_file, 'live_chat'
        return None

    def _chat_should_stop(self) -> bool:
        return self.kill_all.is_set() or self.kill_this.is_set() or self.graceful_stop.is_set() or self.chat_stop.is_set()

    def _restore_packaged_live_chat(self, base_output: str, livechat_filename: str) -> None:
        """
        If an earlier run already zipped this chat (and removed its sources), unzip it so the
        download continues it instead of a new zip replacing it.
        """
        zip_filename = base_output + ".live_chat.zip"
        if not os.path.exists(zip_filename):
            return
        try:
            live_chat.restore_from_zip(livechat_filename, zip_filename, os.path.basename(livechat_filename), self.logger)
        except (KeyError, zipfile.BadZipFile, OSError) as e:
            # Keep it from being replaced by the new zip
            live_chat.move_aside(zip_filename, self.logger, f"could not be read ({e})")

    def _download_chat_with_ytdlp(self, info_dict: dict, options: dict, livechat_filename: str, proxy) -> None:
        """
        Download the chat with yt-dlp's live chat downloader, resuming an existing chat file. A chat
        that ends while the stream is still live and being downloaded is downloaded again (continuing
        the same file) with the stream downloaders' next info.json refresh (see _next_live_chat_info).
        """
        ydl_opts = {
            # Only stops yt-dlp warning that the chat download blocks a video download
            'skip_download': True,
            'logger': YoutubeURL.PrefixedYTDLPLogger("live-chat", logger=self.logger),
            'cookiefile': options.get('cookies', None),
            'retries': 25,
        }
        ydl_opts.update(options.get('ytdlp_options') or {})
        if proxy:
            ydl_opts['proxy'] = proxy
        while True:
            download = self._download_chat_once(ydl_opts, info_dict, livechat_filename)
            if download.status == 'stopped':
                break
            info_dict = self._next_live_chat_info(info_dict.get('refresh_time') or 0.0, chat_ended=time.time())
            if info_dict is None:
                break
            self.logger.info("Live chat ended while the stream is still live and downloading, downloading the chat again with the newer info.json")
            if self._live_chat_stream_start is None:
                self._live_chat_stream_start = live_chat.stream_start_ms(info_dict)
        # One file with offsets from the stream start (the first one known, so every download of
        # the chat uses the same). Not once the coordinator has zipped an abandoned chat: its files
        # are then left as they are (and adjusted while zipping).
        if self._live_chat_stream_start is not None:
            download = replace(download, stream_start=self._live_chat_stream_start)
        with self._live_chat_lock:
            if not self._live_chat_packaged:
                live_chat.finalize(download, self.logger)

    def _download_chat_once(self, ydl_opts: dict, info_dict: dict, livechat_filename: str) -> "live_chat.ChatDownload":
        """One live chat download with yt-dlp, until the chat ends or the download is stopped."""
        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                # Runs until the chat ends; _chat_should_stop is checked before each chat request
                download = live_chat.download_live_chat(ydl, info_dict, livechat_filename,
                                                        should_stop=self._chat_should_stop, logger=self.logger)
        finally:
            # After a cancellation yt-dlp's open .part file is only reachable through a reference
            # cycle (exception traceback frames); collect it so the file is closed and can be removed
            gc.collect()
        counts = f"{download.lines} lines written" + (f", {download.skipped} already saved chat actions skipped" if download.skipped else "")
        if download.status == 'ended':
            self.logger.info(f"Live chat download finished ({counts})")
        elif download.status == 'stopped':
            self.logger.info(f"Live chat download stopped, keeping the chat downloaded so far ({counts})")
        else:
            self.logger.warning(f"Live chat download failed, keeping the chat downloaded so far ({counts})")
        return download

    def _next_live_chat_info(self, used_refresh_time: float, chat_ended: float) -> Optional[dict]:
        """
        After the chat download ended (or failed) at chat_ended (time.time()): return the newest
        info.json refresh made by the stream downloaders to download the chat again with, once there
        is one newer than the info.json the chat used (refresh_time used_refresh_time; the chat never
        refreshes it itself) and segments are still being downloaded. yt-dlp reads the chat from the
        watch page when it starts, so an older refresh still starts at the live point.
        Segments still being downloaded: one arrived LIVE_CHAT_RETRY_SEGMENT_DELAY after the chat
        ended (and after the refresh), as a stream that just ended still has its last few to download.
        Returns None, without waiting further, once the chat is told to stop, the media downloads
        have finished or the refresh says the stream is no longer live.
        """
        logged = False
        requested = 0.0
        while not (self._chat_should_stop() or self._media_finished.is_set() or self._live_chat_packaged):
            info = self.refresh_json
            refreshed = info.get('refresh_time') or 0.0
            if refreshed > used_refresh_time:
                if info.get('live_status') != 'is_live':
                    self.logger.info(f"Live chat: the refreshed info.json says the stream is {info.get('live_status')}, not downloading the chat again")
                    return None
                if self._last_segment_time > max(refreshed, chat_ended + LIVE_CHAT_RETRY_SEGMENT_DELAY):
                    return dict(info)
            now = time.time()
            if (self._last_segment_time > chat_ended + LIVE_CHAT_RETRY_SEGMENT_DELAY
                    and now - chat_ended >= LIVE_CHAT_REFRESH_REQUEST_DELAY
                    and now - requested >= LIVE_CHAT_REFRESH_REQUEST_INTERVAL
                    and refreshed <= used_refresh_time):
                # The stream continues, but the stream downloaders may not refresh for hours
                self.logger.info("Live chat: the stream is still being downloaded, asking for an early info.json refresh to download the chat again")
                requested = now
                self.request_refresh()
            if not logged:
                self.logger.info("Live chat ended while the media is still downloading, waiting for a newer info.json and segments to see if the stream is still live")
                logged = True
            self.chat_stop.wait(LIVE_CHAT_RETRY_POLL)
        if logged:
            self.logger.debug("Not downloading the live chat again: the chat was stopped or the media downloads finished")
        return None

    # --- info.json helpers ---

    def replace_ip_in_json(self, file_name):
        pattern = re.compile(r'((?:[0-9]{1,3}\.){3}[0-9]{1,3})|((?:[a-f0-9]{1,4}:){7}[a-f0-9]{1,4})')
        with open(file_name, 'r', encoding="utf-8") as file:
            content = file.read()
        modified_content = re.sub(pattern, '0.0.0.0', content)
        with open(file_name, 'w', encoding="utf-8") as file:
            file.write(modified_content)

    def remove_urls_from_json(self, file_name):
        with open(file_name, 'r', encoding="utf-8") as file:
            data = json.load(file)

        watch_url = f"https://www.youtube.com/watch?v={data.get('id', '')}"
        for format in data.get('formats') or []:
            if format.get('url') is not None:
                format['url'] = watch_url
            if format.get('manifest_url') is not None:
                format['manifest_url'] = watch_url
            format.pop('fragment_base_url', None)
            format.pop('fragments', None)

        for thumbnail in data.get('thumbnails') or []:
            if thumbnail.get('url', None) is not None:
                parsed_url = urlparse(thumbnail.get('url', ""))
                thumbnail['url'] = f"{parsed_url.scheme}://{parsed_url.netloc}{parsed_url.path}"

        if data.get('url', None) is not None:
            data['url'] = watch_url
        if data.get('manifest_url', None) is not None:
            data['manifest_url'] = watch_url

        data['removed_urls'] = True
        with open(file_name, "w", encoding='utf-8') as file:
            json.dump(data, file)

    def download_auxiliary_files(self, info_dict, options):
        """Write the info.json, description and thumbnail with yt-dlp (no media is downloaded)."""
        base_output = base_output_path(options, info_dict)
        created_files = {}

        ydl_opts = {
            'skip_download': True,
            'quiet': True,
            'writeinfojson': options.get('write_info_json', False),
            'writedescription': options.get('write_description', False),
            # The thumbnail is also needed to embed it
            'writethumbnail': (options.get('write_thumbnail', False) or options.get("embed_thumbnail", False)),
            'outtmpl': base_output,
            'retries': 10,
            'logger': YoutubeURL.PrefixedYTDLPLogger("auxiliary", logger=self.logger),
            'format': options.get("resolution", "bv+ba/best")
        }
        proxy = getUrls.proxy_for_ytdlp(options.get('proxy'))
        if proxy:
            ydl_opts['proxy'] = proxy

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # Processes a copy: this runs alongside the stream downloads, which use info_dict, and
            # the live stream's date must not be added to its title again (see process_keeping_title)
            info = YoutubeURL.process_keeping_title(ydl, info_dict, update_original=False)
            self._collect_info_json(info, options, created_files, expected=ydl_opts["writeinfojson"])
            if ydl_opts["writedescription"]:
                self._write_description(ydl, info, info_dict, created_files)
            self._collect_thumbnail(info, created_files, expected=ydl_opts["writethumbnail"])

        return created_files, 'auxiliary'

    def _collect_info_json(self, info: dict, options: dict, created_files: dict, expected: bool) -> None:
        """Register the info.json yt-dlp wrote and scrub it if requested (--remove-ip-from-json, --clean-urls)."""
        info_json_path = next((item["infojson_filename"] for item in info.get("requested_downloads", [])
                               if item.get("infojson_filename", None) and os.path.exists(item["infojson_filename"])), None)
        if not info_json_path:
            if expected:
                self.logger.error("Unable to write info.json")
            return
        created_files['info_json'] = FileInfo(info_json_path, file_type='info_json')
        try:
            if options.get('remove_ip_from_json'):
                self.replace_ip_in_json(created_files['info_json'].absolute())
            if options.get('clean_urls'):
                self.remove_urls_from_json(created_files['info_json'].absolute())
        except Exception:
            self.logger.exception("Unable to find info.json file")

    def _write_description(self, ydl, info: dict, info_dict: dict, created_files: dict) -> None:
        if not info_dict.get("description"):
            self.logger.info("No description in info.json")
            return
        try:
            description_file = ydl.prepare_filename(info, 'description')
            with open(description_file, "w", encoding="utf-8") as desc_file:
                desc_file.write(info_dict["description"])
            created_files['description'] = FileInfo(description_file, file_type='description')
        except Exception:
            self.logger.exception("Unable to write description file")

    def _collect_thumbnail(self, info: dict, created_files: dict, expected: bool) -> None:
        """Register the thumbnail yt-dlp downloaded (the last thumbnail entry with a 'filepath')."""
        try:
            thumbnail_data = next((t for t in reversed(info.get('thumbnails', [])) if t.get('filepath')), None)
            thumbnail_filename = thumbnail_data.get('filepath') if thumbnail_data else None
            if thumbnail_filename and os.path.exists(thumbnail_filename):
                created_files['thumbnail'] = FileInfo(thumbnail_filename, file_type='thumbnail')
            elif expected:
                self.logger.error("Unable to download thumbnail")
        except Exception:
            self.logger.exception("Unable to download thumbnail")

    # --- Muxing ---

    def _ensure_png_or_jpeg_thumbnail(self, file_names: dict, ffmpeg_location: Optional[str] = None) -> Optional[str]:
        """
        Make the thumbnail a JPEG or PNG file whose extension matches its contents, which are read
        from the file (see _sniff_image_type): anything else (e.g. WebP) is converted to JPEG with
        ffmpeg. Returns the thumbnail's MIME type, or None if it couldn't be made embeddable.
        JPEG rather than PNG: a cover.jpg attachment is what players and taggers look for first in
        .mkv files, and YouTube's thumbnails are lossy already (a PNG is ~3x the size, no better).
        """
        thumbnail: FileInfo = file_names['thumbnail']
        mime_type = _sniff_image_type(thumbnail)
        if mime_type in EMBEDDABLE_IMAGE_TYPES:
            extensions = EMBEDDABLE_IMAGE_TYPES[mime_type]
            if thumbnail.suffix.lower() not in extensions:
                # e.g. PNG data in a .jpg file: the extension names the cover in .mkv files
                fixed = thumbnail.with_suffix(extensions[0])
                self.logger.info(f"{thumbnail.name} is a {mime_type} file, renaming it to {fixed.name}")
                try:
                    os.replace(thumbnail, fixed)
                    file_names['thumbnail'] = FileInfo(fixed, file_type='thumbnail')
                except OSError as e:
                    self.logger.warning(f"Unable to rename {thumbnail.name}: {e}")
            return mime_type

        self.logger.info(f"{thumbnail.name} is not a JPG or PNG file ({mime_type or 'unknown type'}), converting to jpg")
        jpg_thumbnail = thumbnail.with_suffix(".jpg")
        # The input may itself be named .jpg (WebP data from a .jpg URL): convert to a separate
        # file, then put it in place
        converted = jpg_thumbnail.with_name(f"{jpg_thumbnail.stem}.converted.jpg")
        # Best quality the mjpeg encoder has: -q:v 1 needs -qmin 1 (it is clamped to 2 otherwise).
        # Optimal Huffman tables and trellis quantization make the file smaller at that quality.
        thumbnail_conversion = [ffmpeg_tool('ffmpeg', ffmpeg_location) or 'ffmpeg', '-y', '-hide_banner', '-nostdin', '-loglevel', 'error',
                                "-i", str(thumbnail.absolute()), "-frames:v", "1", "-c:v", "mjpeg",
                                "-qmin", "1", "-q:v", "1", "-huffman", "optimal", "-trellis", "1",
                                "-f", "mjpeg", str(converted.absolute())]
        try:
            subprocess.run(thumbnail_conversion, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8',
                           check=True, stdin=subprocess.DEVNULL)
            if _sniff_image_type(converted) != 'image/jpeg':
                raise OSError("ffmpeg didn't write a JPEG file")
            self.logger.debug("Replacing thumbnail with .jpg version")
            thumbnail.unlink(missing_ok=True)
            os.replace(converted, jpg_thumbnail)
            file_names['thumbnail'] = FileInfo(jpg_thumbnail, file_type='thumbnail')
            return 'image/jpeg'
        except (subprocess.CalledProcessError, OSError) as e:
            self.logger.error(f"Unable to convert the thumbnail {thumbnail.name} to jpg: {getattr(e, 'stderr', None) or e}")
            converted.unlink(missing_ok=True)
            return None

    @staticmethod
    def _with_ext(path: str, ext: str) -> str:
        return path if path.endswith(ext) else path + ext

    def create_mp4(self, file_names: dict, info_dict: dict, options: dict):
        """
        Mux the downloaded .ts files of each manifest with ffmpeg (with --no-merge only the ffmpeg
        command is written). The merged file is written in the temp folder; move_to_final moves it
        to the output location once all files are finished.
        A manifest that can't be muxed doesn't stop the others; its error is raised at the end.
        """
        self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, f"Files: {json.dumps(self.file_names, default=lambda o: o.to_dict())}\n")

        stream_manifests = list(self.file_names["streams"].items())
        ext = "." + str(options.get("ext") or info_dict.get('ext') or 'mp4').strip(" .")
        first_error: Optional[Exception] = None
        for manifest, stream in stream_manifests:
            output_path = base_output_path(options, info_dict)
            if len(stream_manifests) > 1:
                # A stream that restarted has one set of files per manifest
                output_path = f"{output_path}.{manifest}"
            output_path = self._with_ext(output_path, ext)
            try:
                self._mux_manifest(manifest, stream, output_path, ext, file_names, info_dict, options)
            except Exception as e:
                self.logger.error(f"Unable to merge the files of manifest {manifest}: {type(e).__name__}: {e}")
                first_error = first_error or e
        if first_error is not None:
            raise first_error
        return file_names

    @staticmethod
    def _ffmpeg_options(options: dict) -> dict:
        """The user's yt-dlp options that apply to running ffmpeg (--ffmpeg-location, --postprocessor-args)."""
        ytdlp_options = _opt(options, 'ytdlp_options', 'yt_dlp_options')
        if not isinstance(ytdlp_options, dict):
            return {}
        return {key: ytdlp_options[key] for key in ('ffmpeg_location', 'postprocessor_args') if ytdlp_options.get(key)}

    def _drop_empty_files(self, manifest, stream: dict) -> None:
        """Remove .ts files without any data (e.g. of a restart that never got a segment): ffmpeg fails on them."""
        for key in ("video", "audio"):
            file: Optional[FileInfo] = stream.get(key)
            if file and not (file.exists() and file.stat().st_size > 0):
                self.logger.warning(f"No {key} was downloaded for manifest {manifest}, leaving it out of the merged file")
                _remove_file(str(file.absolute()), self.logger)
                stream.pop(key)

    def _mux_manifest(self, manifest, stream: dict, output_path: str, ext: str, file_names: dict, info_dict: dict,
                      options: dict) -> None:
        """Mux the video and audio .ts files of one manifest (plus thumbnail / metadata) into output_path."""
        from yt_dlp.postprocessor.ffmpeg import FFmpegPostProcessorError

        ydl_opts = {
            'skip_download': True,
            'quiet': True,
            'outtmpl': output_path,
            'logger': YoutubeURL.PrefixedYTDLPLogger("ffmpeg", logger=self.logger),
            **self._ffmpeg_options(options),
        }
        self._drop_empty_files(manifest, stream)
        # yt-dlp's metadata helpers read the formats from info_dict["requested_formats"]
        info_dict["requested_formats"] = self._requested_formats(stream)
        if not info_dict["requested_formats"]:
            self.logger.error(f"No downloaded streams to merge for manifest {manifest}")
            return

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ffmpeg_command_file = FileInfo(f"{output_path}.ffmpeg.txt", file_type='ffmpeg_command')
            file_names["streams"][manifest]['ffmpeg_cmd'] = ffmpeg_command_file
            merger = MuxTool(ydl, ffmpeg_command_file, logger=self.logger)

            mux = FFmpegMuxArgs(inputs=[fmt["filepath"] for fmt in info_dict["requested_formats"]])
            self._add_stream_maps(mux, info_dict["requested_formats"], merger)
            if file_names.get('thumbnail', None) and options.get('embed_thumbnail', True):
                self._add_thumbnail(mux, file_names, ext, merger.ffmpeg_location)
            if merger.add_metadata:
                mux.args.extend(merger.metadata_args(info_dict))
            if merger.add_infojson:
                self._add_info_json(mux, file_names, ext)

            do_merge = options.get("merge", True)
            merged_file = FileInfo(output_path, file_type='merged')
            if do_merge:
                self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, f"Merging streams into {merged_file}")
            else:
                self.logger.log(setup_logger.VERBOSE_LEVEL_NUM, "Writing ffmpeg command instead of merging")
            input_args = ["-seekable", "0"]
            try:
                merger.run([(path, input_args) for path in mux.inputs],
                           [(str(merged_file.absolute()), mux.args)], merge=do_merge)
            except (subprocess.CalledProcessError, FFmpegPostProcessorError) as e:
                if isinstance(e, subprocess.CalledProcessError):
                    self.logger.error(e.stderr)
                    self.logger.critical(e)
                else:
                    self.logger.exception(e)
                raise

            if do_merge:
                file_names["streams"][manifest]['merged'] = merged_file
                self.logger.info(f"Successfully merged files into: {merged_file.absolute()}")
                if not (options.get('keep_ts_files') or options.get('keep_temp_files')):
                    self._remove_muxed_ts_files(file_names["streams"][manifest])

    @staticmethod
    def _requested_formats(stream: dict) -> list[dict]:
        """Describe the downloaded video and audio files of one manifest the way yt-dlp's postprocessors expect."""
        formats = []
        for key in ("video", "audio"):
            file_info: FileInfo = stream.get(key)
            if not file_info:
                continue
            formats.append({
                "filepath": str(file_info.absolute()),
                "format": file_info._format,
                "acodec": file_info._acodec or 'none',
                "vcodec": file_info._vcodec or 'none',
                "language": file_info._language,
                "protocol": file_info._protocol,
            })
        return formats

    def _add_stream_maps(self, mux: FFmpegMuxArgs, requested_formats: list[dict], merger) -> None:
        """Map the first audio / video stream of each input and label it with its format (from yt-dlp's FFmpegMergerPP)."""
        for i, fmt in enumerate(requested_formats):
            if fmt.get('acodec') != 'none':
                mux.args.extend(['-map', f'{i}:a:0'])
                try:
                    # AAC audio from HLS (m3u8) is in ADTS framing, which MP4-style containers can't hold
                    if str(fmt.get('protocol') or '').startswith('m3u8') and merger.audio_codec(fmt['filepath']) == 'aac':
                        mux.args.extend([f'-bsf:a:{mux.audio_streams}', 'aac_adtstoasc'])
                except Exception as e:
                    self.logger.warning(f"Unable to fix aac: {type(e).__name__}: {e}")
                if fmt.get("format"):
                    mux.args.extend([f'-metadata:s:a:{mux.audio_streams}', f'comment={fmt.get("format")}'])
                mux.audio_streams += 1

            if fmt.get('vcodec') != 'none':
                mux.args.extend(['-map', f'{i}:v:0'])
                if fmt.get("format"):
                    mux.args.extend([f'-metadata:s:v:{mux.video_streams}', f'comment={fmt.get("format")}'])
                mux.video_streams += 1

    def _add_thumbnail(self, mux: FFmpegMuxArgs, file_names: dict, ext: str, ffmpeg_location: Optional[str] = None) -> None:
        """Embed the thumbnail: as an attachment for .mkv, otherwise as an attached picture video stream."""
        if ext.lower() == ".webm":
            # WebM allows neither attachments nor JPEG / PNG streams: ffmpeg would fail the whole merge
            self.logger.warning("WebM files can't hold a thumbnail, continuing without embedding it (use --ext .mkv to embed it)")
            return
        if not file_names['thumbnail'].exists():
            self.logger.error(f"Thumbnail file: {file_names['thumbnail'].absolute()} is missing, continuing without embedding")
            return
        # May replace file_names['thumbnail'] with a renamed or converted file
        mime_type = self._ensure_png_or_jpeg_thumbnail(file_names, ffmpeg_location)
        if mime_type is None:
            # Embedding an image the container can't hold would fail the whole merge (.mp4) or
            # give a cover players can't show (.mkv)
            self.logger.error("The thumbnail isn't a JPG or PNG image, continuing without embedding it")
            return
        thumbnail: FileInfo = file_names['thumbnail']
        if ext.lower() == ".mkv":
            mux.args.extend(['-attach', str(thumbnail.absolute()),
                             f"-metadata:s:t:{mux.attachments}", f"filename=cover{thumbnail.suffix.lower()}",
                             f"-metadata:s:t:{mux.attachments}", f"mimetype={mime_type}"])
            mux.attachments += 1
        else:
            input_index = len(mux.inputs)
            mux.inputs.append(str(thumbnail.absolute()))
            mux.args.extend(['-map', f'{input_index}:v:0', f'-disposition:v:{mux.video_streams}', 'attached_pic'])
            mux.video_streams += 1

    def _add_info_json(self, mux: FFmpegMuxArgs, file_names: dict, ext: str) -> None:
        """Attach the info.json (only Matroska containers support attachments)."""
        info_json: Optional[FileInfo] = file_names.get("info_json")
        if ext.lower() not in ('.mkv', '.mka') or not info_json:
            return
        if not info_json.exists():
            self.logger.error(f"Unable to find info.json file {info_json}")
            return
        mux.args.extend([
            '-attach', str(info_json.absolute()),
            f'-metadata:s:t:{mux.attachments}', 'mimetype=application/json',
            f'-metadata:s:t:{mux.attachments}', 'filename=info.json',
        ])
        mux.attachments += 1

    def _remove_muxed_ts_files(self, stream: dict) -> None:
        """Delete the video / audio .ts files of a manifest once they are in the merged file."""
        for key in ("video", "audio"):
            stream_file = stream.get(key)
            if stream_file:
                try:
                    self.logger.info(f"Removing {stream_file.absolute()}")
                    stream_file.unlink(missing_ok=True)
                except Exception:
                    self.logger.exception(f"Unable to remove {key} .ts file")
                stream.pop(key, None)

    # --- Stats ---

    def convert_bytes(self, bytes):
        units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB', 'EB']
        unit_index = 0
        while bytes >= 1024 and unit_index < len(units) - 1:
            bytes /= 1024
            unit_index += 1
        return f"{bytes:.2f} {units[unit_index]}"

    def print_stats(self, options):
        if options.get('stats_as_json', False):
            # \033[K clears the line after printing the JSON
            print(f"\r{json.dumps(self.stats)}\033[K", end="", flush=True)
            return

        if self.logger.getEffectiveLevel() > logging.INFO:
            return

        if not (self.stats.get('video') or self.stats.get('audio')):
            return

        parts = [f"{self.stats.get('id')}:"]
        for key, label in (('video', 'Video'), ('audio', 'Audio')):
            if self.stats.get(key):
                s = self.stats.get(key, {})
                text = f"{label}: {s.get('downloaded_segments', 0)}/{s.get('latest_sequence', 0)}"
                if s.get('status'):
                    text += f" ({s.get('status').capitalize()})"
                parts.append(text)

        if self.stats.get('video', {}).get('current_filesize') or self.stats.get('audio', {}).get('current_filesize'):
            size = self.stats.get('video', {}).get('current_filesize', 0) + self.stats.get('audio', {}).get('current_filesize', 0)
            parts.append(f"~{self.convert_bytes(size)} downloaded")

        full_line = " ".join(parts)
        if options.get("new_line", False):
            print(full_line)
        else:
            # \r moves to start, \033[K clears anything left over from the previous longer line
            print(f"\r{full_line}\033[K", end="", flush=True)

    def remove_format_segment_playlist_from_info_dict(self, info_dict: dict):
        for stream_format in info_dict.get('formats', []) or []:
            if isinstance(stream_format, dict):
                stream_format.pop('fragments', None)
