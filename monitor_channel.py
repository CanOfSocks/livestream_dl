"""
Channel monitoring: find upcoming / live streams on a channel's uploads (or members) playlist.

Every yt-dlp extraction here costs requests to YouTube, and the monitor polls repeatedly, so
results of full per-video extractions are cached between polls (see VideoStatusCache) to keep
the request volume, and therefore the risk of rate limiting, low.
"""
import json
import logging
import threading
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional

from yt_dlp import YoutubeDL

try:
    from YoutubeURL import YTDLPLogger, VERBOSE_LEVEL_NUM
    from getUrls import proxy_for_ytdlp
except ModuleNotFoundError:
    from .YoutubeURL import YTDLPLogger, VERBOSE_LEVEL_NUM
    from .getUrls import proxy_for_ytdlp

# Live statuses that can never become downloadable again, so they never need re-checking
_TERMINAL_STATUSES = {"was_live", "not_live"}
# Even if an upcoming stream is outside the lookahead window, re-check it at least this often in
# case the scheduled time is moved earlier.
_UPCOMING_RECHECK_SECONDS = 3600.0
# How often an ended stream that was already downloaded is checked again while YouTube processes it
_DOWNLOADED_RECHECK_SECONDS = 600.0


def withinFuture(releaseTime=None, lookahead=24) -> bool:
    # Assume true if value missing
    if not releaseTime or not lookahead:
        return True
    release = datetime.fromtimestamp(releaseTime, timezone.utc)
    limit = datetime.now(timezone.utc) + timedelta(hours=lookahead)
    return release <= limit


def _lookahead_hours(options: dict) -> Optional[float]:
    # --upcoming-lookahead (dest "upcoming_lookahead"); "monitor_lookahead" is an older key still accepted
    if options.get("upcoming_lookahead") is not None:
        return options.get("upcoming_lookahead")
    return options.get("monitor_lookahead", 24)


class VideoStatusCache:
    """
    Bounded cache of full-extraction results keyed by video ID, used to avoid re-extracting the
    same videos on every monitor poll. Thread-safe as the monitor may be used from several threads.
    """
    def __init__(self, max_entries: int = 1000):
        self.max_entries = max_entries
        self._entries: "OrderedDict[str, dict]" = OrderedDict()
        self._lock = threading.Lock()

    def should_skip(self, video_id: str, now: Optional[float] = None) -> bool:
        now = time.time() if now is None else now
        with self._lock:
            entry = self._entries.get(video_id)
            if entry is None:
                return False
            return entry["recheck_after"] > now

    def postpone(self, video_id: str, seconds: float, now: Optional[float] = None) -> None:
        """Don't extract a recorded video again for `seconds`."""
        now = time.time() if now is None else now
        with self._lock:
            if video_id in self._entries:
                self._entries[video_id]["recheck_after"] = max(now + seconds, self._entries[video_id]["recheck_after"])

    def record(self, video_id: str, live_status: Optional[str], release_timestamp: Optional[float],
               lookahead_hours: Optional[float], now: Optional[float] = None) -> None:
        now = time.time() if now is None else now
        if live_status in _TERMINAL_STATUSES:
            recheck_after = float("inf")
        elif live_status == "is_upcoming" and release_timestamp and lookahead_hours:
            # Re-check when the stream enters the lookahead window, but at least hourly
            enters_window = float(release_timestamp) - float(lookahead_hours) * 3600.0
            recheck_after = min(max(enters_window, now), now + _UPCOMING_RECHECK_SECONDS)
        else:
            # Live / post_live / unknown: always re-check
            recheck_after = 0.0
        with self._lock:
            self._entries[video_id] = {"recheck_after": recheck_after, "live_status": live_status}
            self._entries.move_to_end(video_id)
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)


# Shared cache for the life of the process
status_cache = VideoStatusCache()


def _playlist_url(channel_id: str, tab: Optional[str], options: dict) -> str:
    if tab == "membership":
        if channel_id.startswith("UUMO"):
            return f"https://www.youtube.com/playlist?list={channel_id}"
        elif (channel_id.startswith("UC") or channel_id.startswith("UU")) and not options.get("use_stream_tab", False):
            return f"https://www.youtube.com/playlist?list={'UUMO' + channel_id[2:]}"
        return f"https://www.youtube.com/channel/{channel_id}/{tab}"

    if tab == "streams":
        # Note: a "UUMO" (members) playlist ID also starts with "UU", so it is used as-is here.
        # This preserves existing behaviour: passing a members playlist ID monitors that playlist
        # even without --members-only.
        if channel_id.startswith("UU"):
            return f"https://www.youtube.com/playlist?list={channel_id}"
        elif channel_id.startswith("UC") and not options.get("use_stream_tab", False):
            return f"https://www.youtube.com/playlist?list={'UU' + channel_id[2:]}"
        return f"https://www.youtube.com/channel/{channel_id}/{tab}"

    return f"https://www.youtube.com/channel/{channel_id}/{tab}"


def get_upcoming_or_live_videos(channel_id, tab=None, options: Optional[dict] = None, logger: logging.Logger = None,
                                skip_ids: Optional[Iterable[str]] = None, cache: Optional[VideoStatusCache] = None,
                                downloaded_ids: Optional[Iterable[str]] = None) -> list[str]:
    """
    Return IDs of videos on the channel that are live, post_live or upcoming within the lookahead.
    `skip_ids` are IDs already being downloaded; they are not extracted again.
    `downloaded_ids` are IDs of streams downloaded until they ended: they stay post_live until
    YouTube has processed them, so they are only returned if they are live again.
    """
    options = options or {}
    logger = logger or logging.getLogger()
    cache = cache if cache is not None else status_cache
    skip = set(skip_ids or ())
    downloaded = set(downloaded_ids or ())
    lookahead = _lookahead_hours(options)

    ydl_opts = {
        'quiet': True,
        'extract_flat': True,
        'sleep_interval': 1,
        'sleep_interval_requests': 1,
        'no_warnings': True,
        'cookiefile': options.get("cookies", None),
        'playlist_items': f"1-{options.get('playlist_items', 10)}",
        # A stream past its scheduled start ("This live event will begin in a few moments") has no
        # formats yet. Return its info (live_status / release_timestamp) instead of raising.
        'ignore_no_formats_error': True,
        "logger": YTDLPLogger(logger=logger),
    }
    ytdlp_proxy = proxy_for_ytdlp(options.get("proxy"))
    if ytdlp_proxy:
        ydl_opts['proxy'] = ytdlp_proxy

    try:
        with YoutubeDL(ydl_opts) as ydl, YoutubeDL(_video_ydl_opts(ydl_opts)) as video_ydl:
            url = _playlist_url(channel_id, tab, options)
            # extract_flat: only the playlist page is fetched, entries are not extracted individually
            info = ydl.extract_info(url, download=False) or {}
            upcoming_or_live_videos = []
            for video in info.get('entries') or []:
                if not video:
                    # Unavailable playlist entries can be returned as None
                    continue
                if video.get('id') in skip:
                    continue
                video = _with_live_status(video_ydl, video, cache, lookahead, logger)
                if video is not None and video.get('id') in downloaded and video.get('live_status') == 'post_live':
                    logger.debug(f"({video.get('id')}) Already downloaded, skipping while it is processed")
                    cache.postpone(video.get('id'), _DOWNLOADED_RECHECK_SECONDS)
                    continue
                if video is not None and _should_download(video, lookahead):
                    logger.debug(f"({video.get('id')}) live_status = {video.get('live_status')}")
                    logger.debug(json.dumps(video, default=str))
                    upcoming_or_live_videos.append(video.get('id'))

            return list(dict.fromkeys(upcoming_or_live_videos))
    except Exception:
        logger.exception("An unexpected error occurred when trying to fetch videos")
        raise


def _video_ydl_opts(playlist_opts: dict) -> dict:
    """
    Options for extracting a single video found in the playlist. Not flat, and with
    ignore_no_formats_error so an upcoming stream (including one that is late, "This live event
    will begin in a few moments") returns its info (live_status / release_timestamp) instead of
    raising because it has no formats yet.
    """
    opts = {k: v for k, v in playlist_opts.items() if k not in ('extract_flat', 'playlist_items')}
    opts['ignore_no_formats_error'] = True
    return opts


def _with_live_status(ydl: YoutubeDL, video: dict, cache: VideoStatusCache, lookahead: float, logger) -> Optional[dict]:
    """
    Flat playlist entries don't always include the live status. Then the video is extracted on its
    own (one yt-dlp request), unless the cache says its status can't have changed.
    Returns None if the video should be skipped.
    """
    if video.get('live_status', None) is not None or video.get('duration') is not None:
        return video
    video_id = video.get('id')
    if video_id and cache.should_skip(video_id):
        logger.debug(f"({video_id}) Skipping re-extraction, status cached")
        return None
    try:
        # process=False skips format selection: only the status and start time are needed, and an
        # upcoming stream has no formats ("Requested format is not available")
        full_video = ydl.extract_info(video.get('url'), download=False, process=False) or {}
    except Exception as e:
        logger.error(f"Unable to find availability information for video {video.get('url')}: {e!s}")
        return None
    if video_id:
        cache.record(video_id, full_video.get('live_status'), full_video.get('release_timestamp'), lookahead)
    return full_video


def _should_download(video: dict, lookahead: float) -> bool:
    """Live and post-live videos, and upcoming ones scheduled within the lookahead (hours)."""
    live_status = video.get('live_status')
    if live_status in ('is_live', 'post_live'):
        return True
    return live_status == 'is_upcoming' and withinFuture(video.get('release_timestamp', None), lookahead=lookahead)


def resolve_channel(url: str, logger: logging.Logger = None):
    logger = logger or logging.getLogger()
    try:
        channel_id = get_channel(channel_url=url, logger=logger)
        if channel_id and str(channel_id).startswith("UC"):
            return channel_id
        else:
            raise ValueError("Unable to find channel ID")
    except Exception as e:
        if "not currently live" in str(e):
            logger.log(VERBOSE_LEVEL_NUM, f"Channel found, but not live: {e}. Waiting until a live stream is found to resolve channel ID")
            return None
        logger.warning(f"Unable to find channel ID with URL search using '{url}'. Attempting to use youtube search.")
        channel_id = get_by_name(channel_name=url, logger=logger)
        if channel_id and str(channel_id).startswith("UC"):
            return channel_id
        else:
            logger.error(f"Unable to find channel using search: {url}")
    return None


def get_channel(channel_url: str, logger: logging.Logger = None):
    logger = logger or logging.getLogger()
    ydl_opts = {
        'quiet': True,
        'extract_flat': True,
        'playlist_items': '1',
        "logger": YTDLPLogger(logger=logger),
    }

    with YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(channel_url, download=False)

        # Fallback if there is info extracted, but no channel ID (e.g. the live tab)
        if info.get('channel_id', None) is None and info.get('url'):
            try:
                info = ydl.extract_info(info.get('url'), download=False)
            except Exception as e:
                logger.error(f"Unable to find availability information for video {info.get('url')}: {e!s}")

        return ydl.sanitize_info(info).get("channel_id", None)


def get_by_name(channel_name: str, logger: logging.Logger = None):
    logger = logger or logging.getLogger()
    # Search for the channel specifically ('sp' filter restricts results to channels)
    search_query = f"https://www.youtube.com/results?search_query={channel_name}&sp=EgIQAg%253D%253D"

    ydl_opts = {
        'quiet': True,
        'extract_flat': True,
        'playlist_items': '1',
        "logger": YTDLPLogger(logger=logger),
    }

    with YoutubeDL(ydl_opts) as ydl:
        results = ydl.extract_info(search_query, download=False)
        results = ydl.sanitize_info(results)
        if results.get('entries'):
            first_result = results['entries'][0]
            logger.info(f"Found Channel: {first_result.get('uploader')}")
            return first_result.get('channel_id')

    logger.error(f"No channel found with query: {channel_name}")
    return None
