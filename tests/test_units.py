"""Unit tests for pure helpers, stores and parsing. Run: python -m unittest discover -s tests -t ."""
import argparse
import json
import logging
import math
import os
import shutil
import struct
import tempfile
import unittest
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from tests.support import atom, fake_segment

import download_Live
import getUrls
import monitor_channel
import runner
import YoutubeURL
import yt_dlp

LOGGER = logging.getLogger("tests")
LOGGER.addHandler(logging.NullHandler())
LOGGER.propagate = False


# --- Reference copy of the previous atom cleaning implementation (for byte-for-byte comparison) ---
def _old_get_atoms(data):
    atoms = {}
    ofs = 0
    view = memoryview(data)
    while ofs + 8 <= len(data):
        alen = struct.unpack_from('>I', view, ofs)[0]
        if alen < 8 or ofs + alen > len(data):
            break
        aname = view[ofs + 4:ofs + 8].tobytes().decode(errors='ignore')
        atoms[aname] = {"ofs": ofs, "len": alen}
        ofs += alen
    return atoms


def _old_clean_segments(data, first=True):
    bad_atoms = ["sidx"]
    if not first:
        bad_atoms.extend(["ftyp", "moov"])
    atoms = _old_get_atoms(data)
    buf = bytearray(data)
    to_remove = sorted([atoms[n] for n in bad_atoms if n in atoms], key=lambda x: x["ofs"], reverse=True)
    for a in to_remove:
        del buf[a["ofs"]:a["ofs"] + a["len"]]
    return bytes(buf)


class ErrorClassificationTests(unittest.TestCase):
    def classify(self, message: str) -> Exception:
        return getUrls._classify_download_error(Exception(f"ERROR: [youtube] Xyz123: {message}"), "Xyz123")

    def test_bot_check_is_rate_limiting(self):
        for apostrophe in ("'", "’"):
            with self.subTest(apostrophe=apostrophe):
                error = self.classify(f"Sign in to confirm you{apostrophe}re not a bot. Use --cookies-from-browser")
                self.assertIsInstance(error, getUrls.RateLimitException)
        self.assertIsInstance(self.classify("HTTP Error 429: Too Many Requests"), getUrls.RateLimitException)

    def test_sign_in_messages(self):
        self.assertIn("age-restricted", str(self.classify("Sign in to confirm your age. This video may be inappropriate")))
        private = self.classify("Private video. Sign in if you've been granted access to this video")
        self.assertIsInstance(private, getUrls.VideoInaccessibleError)
        self.assertIn("private", str(private))
        self.assertIn("membership", str(self.classify("Join this channel to get access to members-only content")))

    def test_extraction_logger_raises_bot_check_as_error(self):
        extraction_logger = getUrls.ExtractionLogger(LOGGER, wait=False)
        with self.assertLogs(LOGGER, level="ERROR"), self.assertRaises(yt_dlp.utils.DownloadError):
            extraction_logger.warning("[youtube] Xyz123: Sign in to confirm you’re not a bot")


class TimeParsingTests(unittest.TestCase):
    def test_positive_formats(self):
        self.assertEqual(runner.parse_time_to_seconds("01:02:03"), 3723)
        self.assertEqual(runner.parse_time_to_seconds("02:03"), 123)
        self.assertEqual(runner.parse_time_to_seconds("45"), 45)
        self.assertIsNone(runner.parse_time_to_seconds(""))

    def test_negative_formats(self):
        self.assertEqual(runner.parse_time_to_seconds("-10:00"), -600)
        self.assertEqual(runner.parse_time_to_seconds("-01:00:00"), -3600)
        zero = runner.parse_time_to_seconds("-00:00")
        self.assertEqual(zero, 0)
        self.assertTrue(download_Live.is_relative_time(zero), "-00:00 must stay relative (sign bit)")
        self.assertFalse(download_Live.is_relative_time(runner.parse_time_to_seconds("00:00")))

    def test_invalid(self):
        for bad in ("aa", "1:2:3:4", "--1", "1::2", "-"):
            with self.assertRaises(argparse.ArgumentTypeError, msg=bad):
                runner.parse_time_to_seconds(bad)

    def test_join_negative_values(self):
        argv = ["--start-time", "-10:00", "--end-time", "-09:00", "--threads", "4", "ID"]
        self.assertEqual(runner.join_negative_option_values(argv),
                         ["--start-time=-10:00", "--end-time=-09:00", "--threads", "4", "ID"])
        # Normal values and following options are untouched
        self.assertEqual(runner.join_negative_option_values(["--start-time", "10:00", "--live-chat"]),
                         ["--start-time", "10:00", "--live-chat"])

    def test_validate_window(self):
        runner.validate_time_window(10, 20)
        runner.validate_time_window(-600.0, -540.0)
        runner.validate_time_window(-600.0, 30)  # mixed: only checkable at runtime
        with self.assertRaises(argparse.ArgumentTypeError):
            runner.validate_time_window(20, 10)
        with self.assertRaises(argparse.ArgumentTypeError):
            runner.validate_time_window(-540.0, -600.0)

    def test_capture_duration_validation(self):
        runner.validate_time_window(None, None, 3600)
        runner.validate_time_window(-0.0, None, 60)
        for start, end, capture in ((None, 100, 60), (None, None, -0.0), (None, None, 0)):
            with self.subTest(start=start, end=end, capture=capture), self.assertRaises(argparse.ArgumentTypeError):
                runner.validate_time_window(start, end, capture)
        self.assertEqual(runner.parse_options(["abcdefghijk", "--capture-duration", "2:00:00"])["capture_duration"], 7200)

    def test_resolve_window_seconds(self):
        self.assertEqual(download_Live.resolve_window_seconds(None, None, None), (0.0, None))
        self.assertEqual(download_Live.resolve_window_seconds(60, 120, None), (60.0, 120.0))
        self.assertEqual(download_Live.resolve_window_seconds(-600.0, -540.0, 3600.0), (3000.0, 3060.0))
        self.assertEqual(download_Live.resolve_window_seconds(-600.0, -0.0, 3600.0), (3000.0, 3600.0))
        # Negative start before the stream started clamps to 0
        self.assertEqual(download_Live.resolve_window_seconds(-600.0, None, 30.0), (0.0, None))
        with self.assertRaises(ValueError):
            download_Live.resolve_window_seconds(-60.0, 10, 3600.0)
        with self.assertRaises(ValueError):
            download_Live.resolve_window_seconds(-60.0, None, None)

    def test_segment_window(self):
        self.assertEqual(download_Live.seconds_to_segment_window(10.0, 20.0, 2.0), (5, 10))
        self.assertEqual(download_Live.seconds_to_segment_window(11.0, 21.0, 2.0), (5, 11))
        start, end = download_Live.seconds_to_segment_window(0.0, None, 2.0)
        self.assertEqual(start, 0)
        self.assertTrue(math.isinf(end))


class UrlTests(unittest.TestCase):
    def test_extract_video_id(self):
        vid = "dQw4w9WgXcQ"
        for url in (vid, f"https://www.youtube.com/watch?v={vid}", f"https://youtube.com/watch?v={vid}&t=120s",
                    f"https://www.youtube.com/live/{vid}?si=abc", f"https://youtu.be/{vid}?t=5",
                    f"https://m.youtube.com/watch?feature=share&v={vid}", f"https://music.youtube.com/watch?v={vid}",
                    f"https://www.youtube.com/shorts/{vid}", f"https://www.youtube.com/embed/{vid}",
                    f"youtube.com/live/{vid}", f" {vid} "):
            self.assertEqual(getUrls.extract_video_id(url), vid, url)
            self.assertEqual(getUrls.normalize_video_url(url), f"https://www.youtube.com/watch?v={vid}")
        for other in ("https://www.youtube.com/@channel/streams", "https://www.youtube.com/playlist?list=UU123",
                      "https://example.com/watch?v=dQw4w9WgXcQ", "UCxsZ6NCzjU_t4YSxQLBcM5A"):
            self.assertIsNone(getUrls.extract_video_id(other), other)
            self.assertEqual(getUrls.normalize_video_url(other), other)

    def test_proxy_helpers(self):
        self.assertIsNone(getUrls.proxy_for_ytdlp(None))
        self.assertEqual(getUrls.proxy_for_ytdlp("socks5://h:1"), "socks5://h:1")
        self.assertEqual(getUrls.proxy_for_ytdlp({"all://": "http://p:1", "https://": "http://q:2"}), "http://p:1")
        proxy, mounts = download_Live.proxy_for_httpx("http://p:1")
        self.assertEqual((proxy, mounts), ("http://p:1", None))
        proxy, mounts = download_Live.proxy_for_httpx({"https": "http://p:1", "all://": None})
        self.assertIsNone(proxy)
        self.assertEqual(set(mounts), {"https://", "all://"})
        self.assertIsNone(mounts["all://"])

    def test_wait_tuple(self):
        # A single value tuple must still be passed to yt-dlp as a (min, max) tuple
        captured = {}

        class FakeYDL:
            def __init__(self, opts):
                captured.update(opts)

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def extract_info(self, url, download=False):
                captured["url"] = url
                return {"live_status": "is_live", "formats": []}

            def sanitize_info(self, info_dict, remove_private_keys=False):
                return info_dict

        original = getUrls.yt_dlp.YoutubeDL
        getUrls.yt_dlp.YoutubeDL = FakeYDL
        try:
            user_opts = {"extractor_args": {"youtube": {"player_client": ["web"]}}}
            getUrls.get_Video_Info("https://youtu.be/dQw4w9WgXcQ", wait=(30,), additional_options=user_opts)
            self.assertEqual(captured["wait_for_video"], (30, None))
            self.assertEqual(captured["url"], "https://www.youtube.com/watch?v=dQw4w9WgXcQ")
            getUrls.get_Video_Info("dQw4w9WgXcQ", wait=False, additional_options=user_opts)
            # The caller's options must not be mutated by repeated calls
            self.assertEqual(user_opts, {"extractor_args": {"youtube": {"player_client": ["web"]}}})
            self.assertEqual(captured["extractor_args"]["youtube"]["skip"], ["dash", "hls"])
        finally:
            getUrls.yt_dlp.YoutubeDL = original


class YoutubeURLTests(unittest.TestCase):
    URL = ("https://rr1---sn-x.googlevideo.com/videoplayback?expire=1700000000&ei=abc&id=Xyz123.2~4567"
           "&itag=299&source=yt_live_broadcast&sq=50&mime=video%2Fmp4")

    def test_parse(self):
        u = YoutubeURL.YoutubeURL(self.URL, protocol="https", vcodec="avc1", acodec="none", ext="mp4", language="none")
        self.assertEqual((u.id, u.manifest, u.itag, u.expire), ("Xyz123", "2", 299, 1700000000))
        self.assertEqual(u.ext, "mp4")
        self.assertIsNone(u.language)
        self.assertIsNone(u.acodec)
        self.assertEqual(u.format_id, "299")
        self.assertEqual(u.fomat_note, u.format_note)

    def test_segment_matches_previous_implementation(self):
        u = YoutubeURL.YoutubeURL(self.URL, protocol="https")
        for n in (0, 1, 12345):
            # Previous implementation: add_url_param("sq", n, base)
            parsed = urlparse(u.base)
            query = parse_qs(parsed.query)
            query["sq"] = [n]
            old = urlunparse(parsed._replace(query=urlencode(query, doseq=True)))
            self.assertEqual(u.segment(n), old)
            self.assertNotIn("sq=50", u.segment(n))

    def test_restful_url_and_missing_expire(self):
        url = "https://host/videoplayback/id/Abc.1/itag/140/source/yt/sq/9"
        u = YoutubeURL.YoutubeURL(url, protocol="https")
        self.assertEqual((u.id, u.manifest, u.itag, u.expire), ("Abc", "1", 140, None))
        self.assertTrue(u.segment(3).endswith("sq=3"))

    def test_id_without_manifest(self):
        u = YoutubeURL.YoutubeURL("https://h/videoplayback?id=Abc&itag=140", protocol="https")
        self.assertEqual((u.id, u.manifest), ("Abc", 0))

    def test_get_all_format_urls(self):
        info = {"formats": [
            {"format_id": "140", "protocol": "https", "url": "https://a/videoplayback?id=A.1&itag=140&expire=5", "acodec": "mp4a", "vcodec": "none"},
            {"format_id": "140-1", "protocol": "https", "url": "https://b/videoplayback?id=A.1&itag=140&expire=6", "acodec": "mp4a", "vcodec": "none"},
            {"format_id": "299", "protocol": "https", "url": "https://a/videoplayback?id=A.1&itag=299&expire=5", "acodec": "none", "vcodec": "avc1"},
            {"format_id": "140d", "protocol": "http_dash_segments", "fragment_base_url": "https://a/videoplayback/id/A.1/itag/140/", "acodec": "mp4a", "vcodec": "none"},
        ]}
        target = YoutubeURL.YoutubeURL(info["formats"][0]["url"], protocol="https")
        urls = YoutubeURL.Formats().getAllFormatURL(info, target)
        self.assertEqual([u.expire for u in urls], [5, 6])
        dash_target = YoutubeURL.YoutubeURL(info["formats"][3]["fragment_base_url"], protocol="http_dash_segments")
        dash_urls = YoutubeURL.Formats().getAllFormatURL(info, dash_target)
        self.assertEqual(len(dash_urls), 1)
        self.assertIsInstance(dash_urls[0], YoutubeURL.YoutubeURL)

    def test_missing_or_unusable_url_raises_value_error(self):
        # urlparse(None) returns bytes, which used to surface as a confusing TypeError
        for url in (None, "", "https://h/api/manifest/dash/expire/1/sparams/x"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                YoutubeURL.YoutubeURL(url, protocol="https")
        with self.assertRaises(ValueError):
            YoutubeURL.YoutubeURL("https://h/videoplayback?id=Abc&itag=abc", protocol="https")

    def test_post_live_dash_format_without_fragment_base_url(self):
        # After a stream ends yt-dlp may list DASH formats with a fragment list but no fragment_base_url
        fmt = {"format_id": "399", "protocol": "http_dash_segments", "url": "https://h/api/manifest/dash/id/x",
               "vcodec": "av01", "acodec": "none"}
        with self.assertRaisesRegex(ValueError, "fragment_base_url"):
            YoutubeURL.YoutubeURL.from_format(fmt)


class UrlKindTests(unittest.TestCase):
    LIVE = ("https://rr1---sn-x.googlevideo.com/videoplayback?expire=1700000000&id=Xyz123.2~4567&itag=299"
            "&source=yt_live_broadcast&live=1&noclen=1&mime=video%2Fmp4")

    def setUp(self):
        # The live_from_start fallback outcome is remembered per video id across extractions
        getUrls._fallback_outcomes.clear()
        self.addCleanup(getUrls._fallback_outcomes.clear)

    def fmt(self, **kwargs):
        base = {"format_id": "299", "url": self.LIVE, "vcodec": "avc1", "acodec": "none", "ext": "mp4"}
        base.update(kwargs)
        return base

    def test_kinds(self):
        kind = YoutubeURL.stream_url_kind
        self.assertEqual(kind(self.fmt(protocol="https")), "adaptive")
        # Post-live: yt-dlp relabels the same live adaptive format
        self.assertEqual(kind(self.fmt(protocol="http_dash_segments", target_duration=2.0)), "adaptive")
        self.assertEqual(kind(self.fmt(protocol="http_dash_segments_generator")), "adaptive")
        # A future relabelling is still recognised by the URL
        self.assertEqual(kind(self.fmt(protocol="youtube_live_adaptive")), "adaptive")
        self.assertEqual(kind(self.fmt(protocol="http_dash_segments", fragment_base_url="https://h/videoplayback/id/A.1/itag/299/")), "dash")
        # Post-live DASH manifest format (fragment list only) and processed formats can't be used
        self.assertIsNone(kind(self.fmt(protocol="http_dash_segments", url="https://h/api/manifest/dash/id/x",
                                        manifest_url="https://h/api/manifest/dash/id/x")))
        self.assertIsNone(kind(self.fmt(protocol="http_dash_segments", url="https://h/videoplayback?id=A&itag=299&clen=5")))
        self.assertIsNone(kind(self.fmt(protocol="m3u8", manifest_url="https://h/x.m3u8")))
        self.assertEqual(kind(self.fmt(protocol="m3u8_native", url="https://h/x.m3u8", manifest_url="https://h/x.m3u8")), "m3u8")
        self.assertIsNone(kind(self.fmt(protocol="http_dash_segments", url=None)))

    def test_post_live_format_keeps_protocol(self):
        url = YoutubeURL.YoutubeURL.from_format(self.fmt(protocol="http_dash_segments", target_duration=2.0))
        self.assertEqual(url.protocol, "http_dash_segments")
        self.assertEqual(url.url_kind, "adaptive")
        self.assertEqual((url.id, url.manifest, url.itag), ("Xyz123", "2", 299))
        self.assertTrue(url.segment(7).endswith("sq=7"))

    def test_target_duration_passed_through(self):
        url = YoutubeURL.YoutubeURL.from_format(self.fmt(protocol="http_dash_segments", target_duration=2))
        self.assertEqual(url.target_duration, 2.0)
        self.assertIsNone(YoutubeURL.YoutubeURL.from_format(self.fmt(protocol="https")).target_duration)

    def test_selection_and_all_urls_ignore_protocol_label(self):
        info = {"id": "Xyz123", "title": "t", "extractor": "youtube", "extractor_key": "Youtube",
                "webpage_url": "https://www.youtube.com/watch?v=Xyz123", "formats": [
                    self.fmt(protocol="http_dash_segments", target_duration=2.0, height=1080, tbr=6000),
                    self.fmt(format_id="299-1", protocol="https", url=self.LIVE.replace("rr1", "rr2"), height=1080, tbr=6000),
                    self.fmt(format_id="299-dash", protocol="http_dash_segments", url="https://h/api/manifest/dash/id/x",
                             manifest_url="https://h/api/manifest/dash/id/x", height=1080, tbr=9000),
                ]}
        selected = YoutubeURL.Formats().getFormatURL(info, "bv", include_dash=True, stream_type="video")
        self.assertEqual(selected.url_kind, "adaptive")
        # The protocol returned by yt-dlp is unchanged in the info dict
        self.assertEqual([f["protocol"] for f in info["formats"]], ["http_dash_segments", "https", "http_dash_segments"])
        urls = YoutubeURL.Formats().getAllFormatURL(info, selected)
        self.assertEqual(sorted(u.protocol for u in urls), ["http_dash_segments", "https"])

    def _extract(self, raw, from_start=None, through_get_video_info=False, **kwargs):
        import copy
        import yt_dlp
        calls = self.extract_calls = getattr(self, "extract_calls", None) if through_get_video_info else []
        if calls is None:
            calls = self.extract_calls = []

        class FakeYoutubeDL(yt_dlp.YoutubeDL):
            def __init__(self, params=None, *args, **kwargs):
                self.live_from_start = bool((params or {}).get("live_from_start"))
                super().__init__({"quiet": True}, *args, **kwargs)

            def extract_info(self, url, download=True, **kwargs):
                calls.append(self.live_from_start)
                return copy.deepcopy(from_start if self.live_from_start and from_start is not None else raw)

        original = getUrls.yt_dlp.YoutubeDL
        getUrls.yt_dlp.YoutubeDL = FakeYoutubeDL
        try:
            if through_get_video_info:
                return getUrls.get_Video_Info("Xyz123", wait=False, logger=LOGGER, **kwargs)
            return getUrls._extract_live_info({"logger": getUrls.ExtractionLogger(LOGGER)}, "u", "Xyz123", False)
        finally:
            getUrls.yt_dlp.YoutubeDL = original

    def _broken_and_from_start(self):
        import functools
        broken = {"id": "Xyz123", "live_status": "is_live", "formats": []}
        from_start = {"id": "Xyz123", "title": "t", "extractor": "youtube", "extractor_key": "Youtube",
                      "webpage_url": "https://www.youtube.com/watch?v=Xyz123", "live_status": "is_live", "is_live": True,
                      "formats": [self.fmt(protocol="http_dash_segments_generator", target_duration=2, is_from_start=True,
                                           height=1080, fragments=functools.partial(lambda ctx: iter(())))]}
        return broken, from_start

    def test_fallback_can_be_disabled(self):
        broken, from_start = self._broken_and_from_start()
        self._extract(broken, from_start, through_get_video_info=True, live_from_start_fallback=False)
        self.assertEqual(self.extract_calls, [False])

    def test_working_fallback_is_used_directly_next_time(self):
        broken, from_start = self._broken_and_from_start()
        self._extract(broken, from_start, through_get_video_info=True)
        self.assertEqual(self.extract_calls, [False, True])
        info, status = self._extract(broken, from_start, through_get_video_info=True)
        # One extraction, with live_from_start
        self.assertEqual(self.extract_calls, [False, True, True])
        self.assertEqual(status, "is_live")

    def test_fallback_finding_nothing_is_not_repeated_at_once(self):
        broken, _ = self._broken_and_from_start()
        self._extract(broken, broken, through_get_video_info=True)
        self._extract(broken, broken, through_get_video_info=True)
        self.assertEqual(self.extract_calls, [False, True, False])
        # Tried again once the retry interval has passed
        when, worked = getUrls._fallback_outcomes["Xyz123"]
        getUrls._fallback_outcomes["Xyz123"] = (when - getUrls.LIVE_FROM_START_FALLBACK_RETRY_SECONDS - 1, worked)
        self._extract(broken, broken, through_get_video_info=True)
        self.assertEqual(self.extract_calls, [False, True, False, False, True])

    def test_runner_option(self):
        self.assertTrue(runner.parse_options(["abcdefghijk"])["live_from_start_fallback"])
        self.assertFalse(runner.parse_options(["abcdefghijk", "--no-live-from-start-fallback"])["live_from_start_fallback"])

    def test_was_live_with_live_urls_is_post_live(self):
        info, status = self._extract({"id": "Xyz123", "live_status": "was_live",
                                      "formats": [self.fmt(protocol="http_dash_segments", target_duration=2)]})
        self.assertEqual(status, "post_live")
        self.assertEqual(info["live_status"], "was_live", "yt-dlp's value is kept in the info dict")

    def test_live_from_start_fallback(self):
        import functools
        # formats=incomplete stopped listing the live URLs: only a processed-looking format is left
        broken = {"id": "Xyz123", "live_status": "is_live",
                  "formats": [self.fmt(protocol="https", url="https://h/videoplayback?id=Xyz123.2&itag=299&clen=1", manifest_url="m")]}
        from_start = {"id": "Xyz123", "title": "t", "extractor": "youtube", "extractor_key": "Youtube",
                      "webpage_url": "https://www.youtube.com/watch?v=Xyz123", "live_status": "is_live", "is_live": True,
                      "formats": [self.fmt(protocol="http_dash_segments_generator", target_duration=2, is_from_start=True,
                                           height=1080, fragments=functools.partial(lambda ctx: iter(())))]}
        info, status = self._extract(broken, from_start)
        self.assertEqual(self.extract_calls, [False, True])
        self.assertEqual(status, "is_live")
        self.assertEqual(info["formats"][0]["protocol"], "http_dash_segments_generator")
        self.assertNotIn("fragments", info["formats"][0])
        self.assertEqual(YoutubeURL.Formats().getFormatURL(info, "bv", stream_type="video").url_kind, "adaptive")

    def test_no_fallback_when_live_urls_found(self):
        self._extract({"id": "Xyz123", "live_status": "is_live", "formats": [self.fmt(protocol="https")]})
        self.assertEqual(self.extract_calls, [False])

    def test_fallback_finding_nothing_keeps_original(self):
        broken = {"id": "Xyz123", "live_status": "is_live", "formats": []}
        info, status = self._extract(broken, broken)
        self.assertEqual(self.extract_calls, [False, True])
        self.assertEqual((info["formats"], status), ([], "is_live"))

    def test_processed_video_still_rejected(self):
        processed = self.fmt(protocol="https", url="https://h/videoplayback?id=Xyz123.2&itag=299&clen=12345")
        with self.assertRaises(getUrls.VideoProcessedError):
            self._extract({"id": "Xyz123", "live_status": "was_live", "formats": [processed]})

    def test_extraction_drops_fragments_before_sanitize(self):
        expanded = []

        def fragments():
            expanded.append(True)
            yield {"url": "x"}

        from yt_dlp.utils import LazyList
        fmt = self.fmt(protocol="http_dash_segments", fragments=LazyList(fragments()))
        info = {"formats": [fmt], "requested_formats": [fmt], "fragments": LazyList(fragments()),
                "requested_downloads": [{"fragments": [1], "requested_formats": [{"fragments": [2]}]}]}
        getUrls._drop_fragments(info)
        self.assertFalse(expanded)
        self.assertNotIn("fragments", info)
        self.assertNotIn("fragments", fmt)
        self.assertNotIn("fragments", info["requested_downloads"][0])
        self.assertNotIn("fragments", info["requested_downloads"][0]["requested_formats"][0])


class LiveTitleTests(unittest.TestCase):
    """yt-dlp adds the date to a live stream's title each time an info dict is processed."""
    LIVE = UrlKindTests.LIVE
    TITLE = "Test stream 2026-11-26 20:45"   # As the extraction returned it

    def info(self):
        audio = UrlKindTests.LIVE.replace("itag=299", "itag=140").replace("video%2Fmp4", "audio%2Fmp4")
        return {"id": "Xyz123", "title": self.TITLE, "fulltitle": "Test stream", "extractor": "youtube",
                "extractor_key": "Youtube", "webpage_url": "https://www.youtube.com/watch?v=Xyz123",
                "live_status": "is_live", "is_live": True, "formats": [
                    {"format_id": "299", "url": self.LIVE, "protocol": "https", "vcodec": "avc1", "acodec": "none",
                     "ext": "mp4", "height": 1080, "tbr": 6000},
                    {"format_id": "140", "url": audio, "protocol": "https", "vcodec": "none", "acodec": "mp4a.40.2",
                     "ext": "m4a", "tbr": 128}]}

    def test_repeated_selection_keeps_the_title(self):
        info = self.info()
        selected = YoutubeURL.Formats().getFormats(info, "bv+ba")
        YoutubeURL.Formats().getFormatURL(info, "bv+ba", stream_type="video")
        YoutubeURL.Formats().getFormatURL(info, "bv+ba", stream_type="audio")
        again = YoutubeURL.Formats().getFormats(selected, "bv+ba")
        for result in (info, selected, again):
            self.assertEqual((result["title"], result["fulltitle"]), (self.TITLE, "Test stream"))
        # The selection is still stored in the info dict passed in, as before
        self.assertEqual([f["format_id"] for f in info["requested_formats"]], ["299", "140"])

    def test_processing_without_updating_the_original(self):
        import yt_dlp
        info = self.info()
        seen = []

        class Recording(yt_dlp.YoutubeDL):
            def process_ie_result(self, ie_result, *args, **kwargs):
                seen.append(ie_result["title"])
                return super().process_ie_result(ie_result, *args, **kwargs)

        with Recording({"quiet": True, "skip_download": True, "format": "bv+ba"}) as ydl:
            result = YoutubeURL.process_keeping_title(ydl, info, update_original=False)
        # yt-dlp starts from the extracted title, so it adds the date only once
        self.assertEqual(seen, ["Test stream"])
        self.assertEqual(result["title"], self.TITLE)
        self.assertNotIn("requested_formats", info)

    def test_unprocessed_info_dict_is_processed_as_before(self):
        import yt_dlp
        info = self.info()
        info["title"] = "Test stream"
        del info["fulltitle"]
        with yt_dlp.YoutubeDL({"quiet": True, "skip_download": True, "format": "bv+ba"}) as ydl:
            result = YoutubeURL.process_keeping_title(ydl, info)
        self.assertEqual(result["fulltitle"], "Test stream")
        self.assertTrue(result["title"].startswith("Test stream 2"))


class AtomCleaningTests(unittest.TestCase):
    def test_matches_previous_implementation(self):
        for sq in range(3):
            seg = fake_segment(299, sq)
            for first in (True, False):
                self.assertEqual(download_Live.clean_segment(seg, first=first), _old_clean_segments(seg, first=first))

    def test_non_mp4_and_truncated_data(self):
        for data in (b"", b"\x00\x00", b"not an mp4 at all" * 10, atom(b"mdat", b"x" * 10)[:-3],
                     struct.pack(">I", 1) + b"mdat" + b"\x00" * 20):
            for first in (True, False):
                self.assertEqual(download_Live.clean_segment(data, first=first), _old_clean_segments(data, first=first))

    def test_write_segment_zero_copy(self):
        import io
        seg = fake_segment(140, 7)
        buf = io.BytesIO()
        written = download_Live.write_segment(buf, seg, clean=True, first=False)
        self.assertEqual(buf.getvalue(), _old_clean_segments(seg, first=False))
        self.assertEqual(written, len(buf.getvalue()))
        buf = io.BytesIO()
        download_Live.write_segment(buf, seg, clean=False, first=False)
        self.assertEqual(buf.getvalue(), seg)

    def test_should_clean(self):
        self.assertTrue(download_Live.should_clean("mp4"))
        self.assertTrue(download_Live.should_clean(".m4a"))
        self.assertTrue(download_Live.should_clean(None))
        self.assertFalse(download_Live.should_clean("webm"))


class RefreshScheduleTests(unittest.TestCase):
    def test_expiry_based(self):
        now = 1000.0
        for _ in range(50):
            t = download_Live.next_refresh_time(now, expire=now + 21600, interval_override=None, jitter=300)
            self.assertGreaterEqual(t, now + 21600 - 1800 - 300)
            self.assertLessEqual(t, now + 21600 - 1800)

    def test_expiry_soon_is_rate_limited(self):
        now = 1000.0
        self.assertEqual(download_Live.next_refresh_time(now, expire=now + 10, interval_override=None, jitter=0),
                         now + download_Live.URL_REFRESH_MIN_INTERVAL)

    def test_override_and_fallback(self):
        now = 0.0
        self.assertEqual(download_Live.next_refresh_time(now, expire=99999, interval_override=600, jitter=0), 600)
        t = download_Live.next_refresh_time(now, expire=99999, interval_override=600, jitter=100)
        self.assertTrue(500 <= t <= 600)
        self.assertEqual(download_Live.next_refresh_time(now, expire=None, interval_override=None, jitter=0),
                         download_Live.URL_REFRESH_FALLBACK_INTERVAL)

    def test_estimate_segment_duration(self):
        self.assertIsNone(download_Live.estimate_segment_duration(100, 0))
        self.assertIsNone(download_Live.estimate_segment_duration(0, 10))
        self.assertIsNone(download_Live.estimate_segment_duration(None, 10))
        self.assertEqual(download_Live.estimate_segment_duration(100, 50), 2.0)

    def test_content_type(self):
        self.assertEqual(download_Live.parse_content_type("video/mp4; codecs=avc1"), ("video", "mp4"))
        self.assertEqual(download_Live.parse_content_type("garbage"), (None, None))
        self.assertEqual(download_Live.parse_content_type(None), (None, None))


class SQLiteStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "test.temp")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _store(self, **kwargs):
        return download_Live.SQLiteSegmentStore(self.path, logger=LOGGER, batch_size=kwargs.pop("batch_size", 2), **kwargs)

    def test_page_size_applied_before_wal(self):
        store = self._store(page_size=65536)
        try:
            self.assertEqual(store.conn.execute("PRAGMA page_size").fetchone()[0], 65536)
            self.assertEqual(store.conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(store.conn.execute("PRAGMA mmap_size").fetchone()[0], 0)
        finally:
            store.delete()
        store = self._store(page_size=16384, journal_mode="truncate")
        try:
            self.assertEqual(store.conn.execute("PRAGMA page_size").fetchone()[0], 16384)
            self.assertEqual(store.conn.execute("PRAGMA journal_mode").fetchone()[0], "truncate")
        finally:
            store.delete()
        self.assertFalse(os.path.exists(self.path))

    def test_batched_verified_commit(self):
        store = self._store(batch_size=3)
        store.add(1, b"a" * 10)
        store.add(0, b"b" * 10)
        store.flush()
        self.assertEqual(store.downloaded, set(), "below batch size nothing is committed")
        self.assertTrue(store.has(1))
        store.add(2, b"c")
        store.flush()
        self.assertEqual(store.downloaded, {0, 1, 2})
        self.assertEqual(store.pending, {})
        store.close()
        # Reopening loads the committed IDs (resume)
        store = self._store()
        self.assertEqual(store.downloaded, {0, 1, 2})
        store.close()

    def test_failed_insert_keeps_segments(self):
        store = self._store(batch_size=1)
        store.conn.execute("DROP TABLE segments")
        store.conn.execute("CREATE TABLE segments (id INTEGER PRIMARY KEY, segment_data BLOB CHECK (length(segment_data) < 5))")
        store.add(4, b"too long")
        store.flush()
        self.assertIn(4, store.pending)
        self.assertNotIn(4, store.downloaded)
        # Once the problem is resolved the segment is written on the next flush
        store.conn.execute("DROP TABLE segments")
        store.conn.execute("CREATE TABLE segments (id INTEGER PRIMARY KEY, segment_data BLOB)")
        store.flush()
        self.assertEqual(store.downloaded, {4})
        store.delete()

    def test_unverified_segment_is_rewritten(self):
        store = self._store(batch_size=1)
        # A trigger removes the row right after insertion, simulating a lost write
        store.conn.execute("CREATE TRIGGER lose AFTER INSERT ON segments WHEN NEW.id = 7 BEGIN DELETE FROM segments WHERE id = 7; END")
        store.add(7, b"data")
        store.add(8, b"data")
        store.flush(force=True)
        self.assertEqual(store.downloaded, {8})
        self.assertIn(7, store.pending)
        store.conn.execute("DROP TRIGGER lose")
        store.flush(force=True)
        self.assertEqual(store.downloaded, {7, 8})
        store.delete()

    def test_upsert_keeps_longer_copy_and_verifies(self):
        store = self._store(batch_size=1)
        store.add(1, b"long data")
        store.flush()
        store.add(1, b"short")
        store.flush()
        self.assertEqual(store.downloaded, {1})
        self.assertEqual(store.conn.execute("SELECT segment_data FROM segments WHERE id=1").fetchone()[0], b"long data")
        store.delete()

    def test_merge_includes_uncommitted(self):
        store = self._store(batch_size=1)
        segs = {i: fake_segment(299, i) for i in range(4)}
        for i in (0, 2):
            store.add(i, segs[i])
            store.flush()
        # Make further commits fail; segments 1 and 3 stay in memory
        store.conn.execute("CREATE TRIGGER block BEFORE INSERT ON segments BEGIN SELECT RAISE(ABORT, 'disk full'); END")
        store.add(1, segs[1])
        store.add(3, segs[3])
        out = os.path.join(self.tmp, "out.ts")
        store.merge_to_file(out, clean=True)
        with open(out, "rb") as f:
            merged = f.read()
        expected = b"".join(download_Live.clean_segment(segs[i], first=(i == 0)) for i in range(4))
        self.assertEqual(merged, expected)
        store.delete()

    def test_backlog(self):
        store = self._store(batch_size=1)
        for i in range(60):
            store.pending[i] = b"x"
        self.assertTrue(store.is_backlogged())
        store.delete()


class DirectStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.ts = os.path.join(self.tmp, "x.ts")
        self.state = os.path.join(self.tmp, "x.state")
        self.backup = os.path.join(self.tmp, "x.state.bkup")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _store(self):
        return download_Live.DirectTSStore(self.ts, self.state, self.backup, logger=LOGGER, clean=True)

    def test_in_order_writes_and_resume(self):
        segs = [fake_segment(140, i) for i in range(5)]
        store = self._store()
        store.add(1, segs[1])
        store.flush()
        self.assertFalse(os.path.exists(self.ts), "segment 1 must wait for segment 0")
        store.add(0, segs[0])
        store.flush()
        self.assertEqual(store.last_written, 1)
        with open(self.state) as f:
            self.assertEqual(json.load(f)["last_written"], 1)
        # Simulate data written after the last state save (crash): resume truncates it
        with open(self.ts, "ab") as f:
            f.write(b"garbage")
        store = self._store()
        self.assertEqual(store.last_written, 1)
        for i in (2, 3, 4):
            store.add(i, segs[i])
        store.flush()
        with open(self.ts, "rb") as f:
            self.assertEqual(f.read(), b"".join(download_Live.clean_segment(s, first=(i == 0)) for i, s in enumerate(segs)))

    def test_skip_and_write_remaining(self):
        segs = [fake_segment(140, i) for i in range(6)]
        store = self._store()
        store.add(0, segs[0])
        store.flush()
        store.add(2, segs[2])
        store.add(5, segs[5])
        store.skip_to(1)  # segment 1 exceeded its retries
        self.assertEqual(store.last_written, 2)
        store.write_remaining()  # segments 3 and 4 are missing at the end of the download
        self.assertEqual(store.last_written, 5)
        with open(self.ts, "rb") as f:
            self.assertEqual(f.read(), b"".join(download_Live.clean_segment(segs[i], first=(i == 0)) for i in (0, 2, 5)))

    def test_set_start_only_when_fresh(self):
        store = self._store()
        store.set_start(100)
        self.assertEqual(store.first_needed(), 100)
        store.add(100, b"x")
        store.flush()
        store.set_start(5)
        self.assertEqual(store.first_needed(), 101)

    def test_corrupt_state_falls_back_to_backup(self):
        store = self._store()
        store.add(0, b"a" * 10)
        store.flush()
        store.add(1, b"b" * 10)
        store.flush()
        # Newest state claims more data than the file holds (e.g. OS crash): backup is used
        with open(self.state, "w") as f:
            json.dump({"last_written": 9, "file_size": 10 ** 6}, f)
        self.assertEqual(self._store().last_written, 0)

    def test_not_backlogged_by_buffer_size(self):
        # The reorder window bounds direct-mode RAM; a full buffer must not stop the gap from being fetched
        store = self._store()
        for i in range(1, 200):
            store.add(i, b"x")
        self.assertFalse(store.is_backlogged())

    def test_write_error_is_rolled_back_and_retried(self):
        segs = [fake_segment(140, i) for i in range(4)]
        store = self._store()
        store.add(0, segs[0])
        store.flush()
        store.add(1, segs[1])
        store.add(2, segs[2])
        real_write = download_Live.write_segment
        calls = {"n": 0}

        def failing_write(f, data, clean, first):
            calls["n"] += 1
            if calls["n"] == 2:  # segment 1 is written, then segment 2 fails part-way
                f.write(b"partial")
                raise OSError(28, "No space left on device")
            return real_write(f, data, clean, first)

        download_Live.write_segment = failing_write
        try:
            self.assertFalse(store.flush())
        finally:
            download_Live.write_segment = real_write
        # Nothing is lost: both segments are still buffered and the state is unchanged
        self.assertEqual(store.last_written, 0)
        self.assertIn(1, store.pending)
        self.assertIn(2, store.pending)
        self.assertTrue(store.is_backlogged())
        with open(self.state) as f:
            self.assertEqual(json.load(f)["last_written"], 0)
        # The retry truncates the partial write
        store.add(3, segs[3])
        self.assertTrue(store.flush())
        self.assertFalse(store.is_backlogged())
        self.assertEqual(store.last_written, 3)
        with open(self.ts, "rb") as f:
            self.assertEqual(f.read(), b"".join(download_Live.clean_segment(s, first=(i == 0)) for i, s in enumerate(segs)))

    def test_persistent_write_error_gives_up(self):
        store = self._store()
        store.add(0, b"a" * 10)
        real_write = download_Live.write_segment
        saved = (download_Live.DIRECT_WRITE_MAX_FAILURES, download_Live.DIRECT_WRITE_GIVE_UP_SECONDS)
        download_Live.DIRECT_WRITE_MAX_FAILURES, download_Live.DIRECT_WRITE_GIVE_UP_SECONDS = 3, 0.0

        def failing_write(*args):
            raise OSError(5, "I/O error")

        download_Live.write_segment = failing_write
        try:
            self.assertFalse(store.flush())
            self.assertFalse(store.flush())
            with self.assertRaises(OSError):
                store.flush()
        finally:
            download_Live.write_segment = real_write
            download_Live.DIRECT_WRITE_MAX_FAILURES, download_Live.DIRECT_WRITE_GIVE_UP_SECONDS = saved


class FilenameLengthTests(unittest.TestCase):
    # 100 characters of 3-byte UTF-8 text plus a ':' that yt-dlp sanitizes into a 3-byte '：'
    TITLE = "【歌枠】" + "あ" * 90 + ": テスト配信"

    def setUp(self):
        self.coordinator = download_Live.LiveStreamDownloader(logger=LOGGER)
        self.info = {"id": "abcdefghijk", "title": self.TITLE, "fulltitle": self.TITLE, "ext": "mp4",
                     "uploader": "U" * 300, "extractor": "youtube", "webpage_url": "https://www.youtube.com/watch?v=abcdefghijk"}

    def limit(self):
        return download_Live.FILENAME_MAX_BYTES - download_Live.FILENAME_SUFFIX_RESERVE

    def test_short_name_unchanged(self):
        self.info["fulltitle"] = "Short title"
        self.assertEqual(self.coordinator.output_filename(self.info, "%(fulltitle)s (%(id)s)"), "Short title (abcdefghijk)")

    def test_long_title_is_shortened_keeping_the_id(self):
        name = self.coordinator.output_filename(self.info, "%(fulltitle)s (%(id)s)")
        self.assertLessEqual(len(name.encode("utf-8")), self.limit())
        self.assertGreater(len(name.encode("utf-8")), self.limit() - 10, "only as much as needed is cut")
        self.assertTrue(name.endswith(" (abcdefghijk)"))
        self.assertTrue(name.startswith("【歌枠】あああ"))
        name.encode("utf-8").decode("utf-8")  # no split character

    def test_folder_components_are_limited_too(self):
        name = self.coordinator.output_filename(self.info, os.path.join("out", "%(title)s", "%(fulltitle)s (%(id)s)"))
        parts = name.replace("\\", "/").split("/")
        self.assertEqual(parts[0], "out")
        self.assertLessEqual(len(parts[1].encode("utf-8")), download_Live.FILENAME_MAX_BYTES)
        self.assertLessEqual(len(parts[-1].encode("utf-8")), self.limit())

    def test_title_field_measured_itself(self):
        # For a live stream 'title' has the date added, so it is longer than 'fulltitle'
        self.info["title"] = self.TITLE + " 2026-11-26 01:00"
        name = self.coordinator.output_filename(self.info, "%(title)s (%(id)s)")
        self.assertLessEqual(len(name.encode("utf-8")), self.limit())
        self.assertGreater(len(name.encode("utf-8")), self.limit() - 10, "only as much as needed is cut")
        self.assertTrue(name.endswith(" (abcdefghijk)"))

    def test_template_without_title_is_truncated(self):
        name = self.coordinator.output_filename(self.info, "%(uploader)s")
        self.assertEqual(name, "U" * self.limit())


class DownloadReportTests(unittest.TestCase):
    def test_describe_ranges(self):
        self.assertEqual(download_Live.describe_ranges([12, 3, 7, 8, 9]), "3, 7-9, 12")
        self.assertEqual(download_Live.describe_ranges([]), "")
        self.assertEqual(download_Live.describe_ranges(range(0, 10, 2), limit=2), "0, 2, ... (3 more ranges)")

    def test_video_audio_mismatch_warning(self):
        coordinator = download_Live.LiveStreamDownloader(logger=LOGGER)
        coordinator.stats = {"video": {"segments_written": 100}, "audio": {"segments_written": 101}}
        with self.assertNoLogs(LOGGER, level="WARNING"):
            coordinator._compare_format_segments()
        coordinator.stats["audio"]["segments_written"] = 90
        with self.assertLogs(LOGGER, level="WARNING"):
            coordinator._compare_format_segments()


    def test_mismatch_is_checked_per_manifest(self):
        coordinator = download_Live.LiveStreamDownloader(logger=LOGGER)
        # The video found the new manifest, the audio had already ended
        coordinator.previous_stats = [{"video": {"segments_written": 100, "manifest": "1"}}]
        coordinator.stats = {"video": {"segments_written": 5, "manifest": "2"}, "audio": {"segments_written": 100, "manifest": "1"}}
        with self.assertNoLogs(LOGGER, level="WARNING"):
            coordinator._compare_format_segments()
        coordinator.previous_stats[0]["video"]["segments_written"] = 90
        with self.assertLogs(LOGGER, level="WARNING"):
            coordinator._compare_format_segments()


class MonitorDownloadedTests(unittest.TestCase):
    """The channel monitor doesn't download a stream again that it already has."""

    def poll(self, outcomes: dict, live_status: str, calls: list, cache=None) -> list:
        from unittest import mock
        import threading
        import runner
        started = []

        class FakeYDL:
            def __init__(self, params=None):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def extract_info(self, url, download=False, process=True):
                if "playlist" in url:
                    return {"entries": [{"id": "vid", "url": "vid"}]}
                calls.append(url)
                return {"id": "vid", "live_status": live_status}

        threads: dict = {}
        with mock.patch.object(monitor_channel, "YoutubeDL", FakeYDL), \
                mock.patch.object(monitor_channel, "status_cache", cache or monitor_channel.VideoStatusCache()), \
                mock.patch.object(runner, "main", side_effect=lambda video_id, **kwargs: started.append(video_id)):
            runner._start_downloads_for_new_streams(monitor_channel, "UCx", "streams", {}, LOGGER, threads, outcomes)
            for thread in threads.values():
                self.assertIsInstance(thread, threading.Thread)
                thread.join()
        return started

    def test_ended_stream_is_not_downloaded_again(self):
        calls, cache = [], monitor_channel.VideoStatusCache()
        self.assertEqual(self.poll({}, "post_live", calls), ["vid"])
        self.assertEqual(self.poll({"vid": "ended"}, "post_live", calls, cache), [])
        # Nor extracted on every check
        calls.clear()
        self.assertEqual(self.poll({"vid": "ended"}, "post_live", calls, cache), [])
        self.assertEqual(calls, [])

    def test_incomplete_or_continued_stream_is_downloaded_again(self):
        self.assertEqual(self.poll({"vid": "incomplete"}, "post_live", []), ["vid"])
        self.assertEqual(self.poll({"vid": "ended"}, "is_live", []), ["vid"])

    def test_finished_time_window_is_not_downloaded_again(self):
        self.assertEqual(self.poll({"vid": "window"}, "is_live", []), [])

    def test_main_reports_the_outcome_even_if_merging_failed(self):
        from unittest import mock
        import runner
        outcomes: dict = {}
        with mock.patch.object(download_Live.LiveStreamDownloader, "download_segments", autospec=True) as download:
            def fail(self, **kwargs):
                self.outcomes.append("ended")
                raise RuntimeError("ffmpeg failed")
            download.side_effect = fail
            with self.assertRaises(RuntimeError):
                runner.main("vid", options={"log_level": "CRITICAL"}, info_dict={"id": "vid"}, outcomes=outcomes)
        self.assertEqual(outcomes, {"vid": "ended"})


class BaseOutputPathTests(unittest.TestCase):
    def test_uses_temp_then_download_folder(self):
        info = {"id": "abcdefghijk"}
        self.assertEqual(download_Live.base_output_path({"filename": "x", "temp_folder": "t", "download_folder": "d"}, info),
                         os.path.join("t", "x"))
        # Without --temp-folder, files go to the download folder rather than the current directory
        self.assertEqual(download_Live.base_output_path({"filename": "x", "download_folder": "d"}, info), os.path.join("d", "x"))
        self.assertEqual(download_Live.base_output_path({}, info), "abcdefghijk")


class MonitorCacheTests(unittest.TestCase):
    def test_cache(self):
        cache = monitor_channel.VideoStatusCache(max_entries=2)
        now = 1_000_000.0
        cache.record("a", "was_live", None, 24, now=now)
        self.assertTrue(cache.should_skip("a", now=now + 10 ** 6))
        cache.record("b", "is_upcoming", now + 48 * 3600, 24, now=now)
        self.assertTrue(cache.should_skip("b", now=now + 10))
        self.assertFalse(cache.should_skip("b", now=now + 3601), "upcoming streams are re-checked at least hourly")
        cache.record("c", "is_live", None, 24, now=now)
        self.assertFalse(cache.should_skip("c", now=now))
        self.assertFalse(cache.should_skip("a", now=now), "oldest entry evicted when full")

    def test_video_extraction_options(self):
        playlist_opts = {'extract_flat': True, 'playlist_items': '1-10', 'quiet': True, 'cookiefile': 'c.txt'}
        opts = monitor_channel._video_ydl_opts(playlist_opts)
        self.assertNotIn('extract_flat', opts)
        self.assertNotIn('playlist_items', opts)
        self.assertTrue(opts['ignore_no_formats_error'], "upcoming/late streams must not raise for missing formats")
        self.assertEqual(opts['cookiefile'], 'c.txt')
        self.assertTrue(playlist_opts['extract_flat'], "playlist options are not modified")

    def test_late_upcoming_stream_is_downloaded(self):
        # A stream past its scheduled start ("will begin in a few moments") is still is_upcoming
        late = {'live_status': 'is_upcoming', 'release_timestamp': 1_000_000}
        self.assertTrue(monitor_channel._should_download(late, 24))

    def test_lookahead_option(self):
        self.assertEqual(monitor_channel._lookahead_hours({"upcoming_lookahead": 5}), 5)
        self.assertEqual(monitor_channel._lookahead_hours({}), 24)

    def test_late_upcoming_stream_is_found(self):
        """A stream past its scheduled start has no formats yet; it must not be dropped as an error."""
        from unittest import mock
        from yt_dlp import YoutubeDL
        from yt_dlp.extractor.common import InfoExtractor

        class FakeVideoIE(InfoExtractor):
            _VALID_URL = r'fakevideo:(?P<id>.+)'

            def _real_extract(self, url):
                video_id = self._match_id(url)
                self.raise_no_formats("This live event will begin in a few moments.", expected=True)
                return {'id': video_id, 'title': 'late', 'formats': [],
                        'live_status': 'is_upcoming', 'release_timestamp': 1}

        class FakePlaylistIE(InfoExtractor):
            _VALID_URL = r'https://www\.youtube\.com/playlist\?list=.+'

            def _real_extract(self, url):
                # Flat listing without a live status, so the video is extracted on its own
                return self.playlist_result([self.url_result('fakevideo:late1', FakeVideoIE)], 'UUx')

        class FakeYDL(YoutubeDL):
            def __init__(self, params=None, *args, **kwargs):
                super().__init__(params, auto_init=False)
                self.add_info_extractor(FakePlaylistIE())
                self.add_info_extractor(FakeVideoIE())

        with mock.patch.object(monitor_channel, "YoutubeDL", FakeYDL), \
                self.assertNoLogs(level=logging.ERROR):
            videos = monitor_channel.get_upcoming_or_live_videos(
                "UCx", tab="streams", options={}, cache=monitor_channel.VideoStatusCache())
        self.assertEqual(videos, ["late1"])


if __name__ == "__main__":
    unittest.main()
