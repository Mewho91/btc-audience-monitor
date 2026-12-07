#!/usr/bin/env python3
"""YouTube subscribers, channel views and per-video historical daily snapshots."""
from __future__ import annotations

import argparse
import csv
import html
import json
import math
import os
import re
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
DB_PATH = DATA_DIR / "monitor.sqlite"
CONFIG_PATH = ROOT / "config.json"
TZ = ZoneInfo("Europe/Warsaw")
BASE_URL = "https://www.googleapis.com/youtube/v3"


def get_api_key() -> str:
    key = os.getenv("YOUTUBE_API_KEY", "").strip()
    if key:
        return key
    env_path = ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if line.startswith("YOUTUBE_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise RuntimeError("Brak klucza API. Utwórz plik .env z YOUTUBE_API_KEY=... lub ustaw zmienną środowiskową.")


def config() -> dict:
    if not CONFIG_PATH.exists():
        raise RuntimeError("Brak pliku config.json.")
    data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    if not data.get("channel") or data["channel"].startswith("WPISZ_"):
        raise RuntimeError("Ustaw 'channel' w pliku config.json (np. @GoogleDevelopers lub pełny URL kanału).")
    return data


def parse_channel(value: str) -> dict[str, str]:
    """Support channel IDs, handles, /channel/, /@, and legacy /user/ URLs."""
    value = value.strip().rstrip("/")
    if value.startswith("UC") and re.fullmatch(r"UC[A-Za-z0-9_-]{22}", value):
        return {"id": value}
    if value.startswith("@"):
        return {"forHandle": value}
    if "youtube.com" in value or "youtu.be" in value:
        parsed = urlparse(value if "://" in value else "https://" + value)
        chunks = [x for x in parsed.path.split("/") if x]
        if len(chunks) >= 2 and chunks[0] == "channel":
            return {"id": chunks[1]}
        if chunks and chunks[0].startswith("@"):
            return {"forHandle": chunks[0]}
        if len(chunks) >= 2 and chunks[0] == "user":
            return {"forUsername": chunks[1]}
        raise ValueError("Podaj adres /@nazwa lub /channel/UC... albo identyfikator kanału UC...")
    return {"forHandle": "@" + value.lstrip("@")}


def api_get(resource: str, params: dict, api_key: str) -> dict:
    args = {**params, "key": api_key}
    req = Request(BASE_URL + "/" + resource + "?" + urlencode(args),
                  headers={"User-Agent": "YT-Subscriber-Monitor/1.0"})
    try:
        with urlopen(req, timeout=30) as response:
            return json.load(response)
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(detail)
            message = payload.get("error", {}).get("message", detail)
        except ValueError:
            message = detail[:500]
        raise RuntimeError(f"YouTube API ({error.code}): {message}") from error
    except URLError as error:
        raise RuntimeError(f"Błąd połączenia z YouTube: {error.reason}") from error


def database(path: Path = DB_PATH) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys=ON")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS channels (
            channel_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            channel_url TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS snapshots (
            channel_id TEXT NOT NULL,
            local_date TEXT NOT NULL,
            checked_at_utc TEXT NOT NULL,
            subscriber_count INTEGER NOT NULL,
            view_count INTEGER,
            video_count INTEGER,
            PRIMARY KEY (channel_id, local_date),
            FOREIGN KEY(channel_id) REFERENCES channels(channel_id)
        );
        CREATE TABLE IF NOT EXISTS videos (
            video_id TEXT PRIMARY KEY,
            channel_id TEXT NOT NULL,
            title TEXT NOT NULL,
            published_at_utc TEXT NOT NULL,
            FOREIGN KEY(channel_id) REFERENCES channels(channel_id)
        );
        CREATE INDEX IF NOT EXISTS idx_video_channel_date
        ON videos(channel_id, published_at_utc);
        CREATE TABLE IF NOT EXISTS video_snapshots (
            channel_id TEXT NOT NULL,
            video_id TEXT NOT NULL,
            local_date TEXT NOT NULL,
            checked_at_utc TEXT NOT NULL,
            view_count INTEGER NOT NULL,
            PRIMARY KEY (video_id, local_date),
            FOREIGN KEY(channel_id) REFERENCES channels(channel_id),
            FOREIGN KEY(video_id) REFERENCES videos(video_id)
        );
        CREATE INDEX IF NOT EXISTS idx_video_snapshots_channel_date
        ON video_snapshots(channel_id, local_date);
    """)
    return conn


def save_channel(conn: sqlite3.Connection, channel: dict) -> None:
    conn.execute("""INSERT INTO channels(channel_id, title, channel_url) VALUES(?,?,?)
        ON CONFLICT(channel_id) DO UPDATE SET title=excluded.title, channel_url=excluded.channel_url""",
                 (channel["id"], channel["snippet"]["title"], "https://www.youtube.com/channel/" + channel["id"]))


def save_snapshot(conn: sqlite3.Connection, channel: dict, now: datetime) -> None:
    stats = channel.get("statistics", {})
    if stats.get("hiddenSubscriberCount", False) or "subscriberCount" not in stats:
        raise RuntimeError("Kanał nie udostępnia publicznej liczby subskrybentów.")
    conn.execute("""INSERT INTO snapshots(channel_id, local_date, checked_at_utc, subscriber_count, view_count, video_count)
        VALUES(?,?,?,?,?,?) ON CONFLICT(channel_id, local_date) DO UPDATE SET
        checked_at_utc=excluded.checked_at_utc, subscriber_count=excluded.subscriber_count,
        view_count=excluded.view_count, video_count=excluded.video_count""",
        (channel["id"], now.astimezone(TZ).date().isoformat(), now.astimezone(timezone.utc).isoformat(),
         int(stats["subscriberCount"]), int(stats["viewCount"]) if "viewCount" in stats else None,
         int(stats["videoCount"]) if "videoCount" in stats else None))


def ingest_videos(conn: sqlite3.Connection, channel_id: str, playlist_id: str,
                  api_key: str, lookback_days: int, now: datetime, max_pages: int = 10) -> int:
    cutoff = now.astimezone(timezone.utc) - timedelta(days=lookback_days)
    token = None
    count = 0
    for _ in range(max_pages):
        params = {"part": "snippet,contentDetails", "playlistId": playlist_id, "maxResults": 50}
        if token:
            params["pageToken"] = token
        result = api_get("playlistItems", params, api_key)
        older = False
        for item in result.get("items", []):
            detail = item.get("contentDetails", {})
            video_id = detail.get("videoId") or item.get("snippet", {}).get("resourceId", {}).get("videoId")
            published = detail.get("videoPublishedAt")
            if not video_id or not published:
                continue
            publish_dt = datetime.fromisoformat(published.replace("Z", "+00:00"))
            if publish_dt < cutoff:
                older = True
                continue
            title = item.get("snippet", {}).get("title") or "Film bez tytułu"
            conn.execute("""INSERT INTO videos(video_id, channel_id, title, published_at_utc)
                VALUES(?,?,?,?) ON CONFLICT(video_id) DO UPDATE SET
                title=excluded.title, published_at_utc=excluded.published_at_utc""",
                (video_id, channel_id, title, publish_dt.astimezone(timezone.utc).isoformat()))
            count += 1
        token = result.get("nextPageToken")
        if not token or older:
            break
    else:
        print("Uwaga: osiągnięto limit 10 stron publikacji; bardzo aktywny kanał może wymagać większego limitu.")
    return count



def ingest_video_statistics(conn: sqlite3.Connection, channel_id: str, playlist_id: str,
                            api_key: str, now: datetime, max_pages: int = 500) -> tuple[int, int]:
    """Read the public uploads playlist, record each video's cumulative views once per local day.

    One playlistItems.list and one videos.list per 50 videos. This includes older videos,
    unlike the legacy 35-day publication lookback. Private/unavailable videos are skipped.
    """
    page_token = None
    videos_saved = 0
    snapshots_saved = 0
    today = now.astimezone(TZ).date().isoformat()
    checked_at = now.astimezone(timezone.utc).isoformat()
    for page in range(max_pages):
        params = {"part": "snippet,contentDetails", "playlistId": playlist_id, "maxResults": 50}
        if page_token:
            params["pageToken"] = page_token
        payload = api_get("playlistItems", params, api_key)
        page_info = {}
        for item in payload.get("items", []):
            details = item.get("contentDetails", {})
            snippet = item.get("snippet", {})
            vid = details.get("videoId") or snippet.get("resourceId", {}).get("videoId")
            published = details.get("videoPublishedAt") or snippet.get("publishedAt")
            if not vid or not published or not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                continue
            try:
                published_iso = datetime.fromisoformat(published.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
            except ValueError:
                continue
            page_info[vid] = {"title": snippet.get("title") or "Film bez tytułu", "published": published_iso}
        if page_info:
            stats_response = api_get("videos", {"part": "statistics", "id": ",".join(page_info)}, api_key)
            # A video can disappear between the uploads lookup and the stats query.
            for video in stats_response.get("items", []):
                vid = video.get("id")
                stats = video.get("statistics", {})
                if vid not in page_info or stats.get("viewCount") is None:
                    continue
                try:
                    view_count = int(stats["viewCount"])
                except (ValueError, TypeError):
                    continue
                meta = page_info[vid]
                conn.execute("""INSERT INTO videos(video_id,channel_id,title,published_at_utc)
                    VALUES (?,?,?,?) ON CONFLICT(video_id) DO UPDATE SET
                    title=excluded.title, published_at_utc=excluded.published_at_utc""",
                    (vid, channel_id, meta["title"], meta["published"]))
                conn.execute("""INSERT INTO video_snapshots(channel_id,video_id,local_date,checked_at_utc,view_count)
                    VALUES (?,?,?,?,?) ON CONFLICT(video_id,local_date) DO UPDATE SET
                    checked_at_utc=excluded.checked_at_utc, view_count=excluded.view_count""",
                    (channel_id, vid, today, checked_at, view_count))
                videos_saved += 1
                snapshots_saved += 1
        page_token = payload.get("nextPageToken")
        if not page_token:
            break
    else:
        if page_token:
            print(f"UWAGA: limit {max_pages} stron playlisty. Część starszych filmów nie została zebrana.")
    return videos_saved, snapshots_saved


def collect(db_path: Path = DB_PATH) -> str:
    c = config()
    key = get_api_key()
    filter_args = parse_channel(c["channel"])
    result = api_get("channels", {"part": "snippet,statistics,contentDetails", **filter_args}, key)
    channels = result.get("items", [])
    if not channels:
        raise RuntimeError("Nie znaleziono kanału. Sprawdź nazwę lub URL w config.json.")
    channel = channels[0]
    playlist_id = channel.get("contentDetails", {}).get("relatedPlaylists", {}).get("uploads")
    now = datetime.now(timezone.utc)
    with closing(database(db_path)) as conn, conn:
        save_channel(conn, channel)
        save_snapshot(conn, channel, now)
        video_count, snapshots_saved = ingest_video_statistics(
            conn, channel["id"], playlist_id, key, now,
            max(1, int(c.get("video_max_pages", 500)))) if playlist_id else (0, 0)
    print(f"Zapisano {now.astimezone(TZ):%Y-%m-%d %H:%M} | {channel['snippet']['title']} | "
          f"{channel['statistics']['subscriberCount']} subskrybentów (wartość zaokrąglona), "
          f"{video_count} filmów, {snapshots_saved} odczytów wyświetleń filmów")
    return channel["id"]


def get_data(conn: sqlite3.Connection, channel_id: str | None):
    if not channel_id:
        match = conn.execute("SELECT channel_id FROM channels ORDER BY rowid DESC LIMIT 1").fetchone()
        if not match:
            return None
        channel_id = match[0]
    conn.row_factory = sqlite3.Row
    chan = conn.execute("SELECT * FROM channels WHERE channel_id=?", (channel_id,)).fetchone()
    if not chan:
        return None
    snaps = conn.execute("SELECT * FROM snapshots WHERE channel_id=? ORDER BY local_date", (channel_id,)).fetchall()
    videos = conn.execute("SELECT * FROM videos WHERE channel_id=? ORDER BY published_at_utc", (channel_id,)).fetchall()
    return dict(chan), [dict(x) for x in snaps], [dict(v) for v in videos]


def video_statistics_data(conn: sqlite3.Connection, channel_id: str) -> tuple[dict, list[dict]]:
    conn.row_factory = sqlite3.Row
    rows = conn.execute("""SELECT v.video_id, v.title, v.published_at_utc,
                      vs.local_date, vs.checked_at_utc, vs.view_count
                  FROM video_snapshots vs JOIN videos v ON vs.video_id=v.video_id
                  WHERE vs.channel_id=? ORDER BY v.video_id, vs.local_date""",
                  (channel_id,)).fetchall()
    history = defaultdict(list)
    export = []
    last_count = {}
    for row in rows:
        r = dict(row)
        previous = last_count.get(r["video_id"])
        r["change"] = None if previous is None else r["view_count"] - previous
        history[r["video_id"]].append(r)
        export.append(r)
        last_count[r["video_id"]] = r["view_count"]
    return dict(history), export


def exported_rows(snaps: list[dict]):
    previous = None
    for row in snaps:
        current = row["subscriber_count"]
        yield [row["local_date"], row["checked_at_utc"], current,
               "" if previous is None else current - previous,
               row.get("view_count") if row.get("view_count") is not None else "",
               row.get("video_count") if row.get("video_count") is not None else ""]
        previous = current



# -------- VERSION 4: MULTI-CHANNEL RETAIL ATTENTION DASHBOARD --------
from statistics import median

EXTRA_CONFIG = ROOT / "channels_extra.json"


def targets() -> list[dict]:
    settings = config()  # existing config.json remains unchanged
    result = [{"channel": settings["channel"], "group": "Polska"}]
    if EXTRA_CONFIG.is_file():
        extra = json.loads(EXTRA_CONFIG.read_text(encoding="utf-8-sig"))
        if isinstance(extra, dict):
            extra = extra.get("channels", [])
        for entry in extra:
            if isinstance(entry, str):
                result.append({"channel": entry, "group": "Świat"})
            elif isinstance(entry, dict) and entry.get("channel"):
                result.append({"channel": entry["channel"], "group": entry.get("group", "Świat")})
    unique = {}
    for item in result:
        unique[item["channel"].lower().rstrip("/")] = item
    return list(unique.values())


def collect_all(db_path: Path = DB_PATH) -> int:
    settings = config()
    api_key = get_api_key()
    pages = max(1, min(6, int(settings.get("video_max_pages", 6))))
    now = datetime.now(timezone.utc)
    success = 0
    errors = []
    with closing(database(db_path)) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS channel_regions (
            channel_id TEXT PRIMARY KEY, region TEXT NOT NULL,
            FOREIGN KEY(channel_id) REFERENCES channels(channel_id))""")
        conn.commit()
        for target in targets():
            try:
                result = api_get("channels", {"part": "snippet,statistics,contentDetails", **parse_channel(target["channel"])}, api_key)
                candidates = result.get("items", [])
                if not candidates:
                    raise RuntimeError("Nie znaleziono kanału dla adresu " + target["channel"])
                chan = candidates[0]
                upload_id = chan.get("contentDetails", {}).get("relatedPlaylists", {}).get("uploads")
                with conn:
                    save_channel(conn, chan)
                    conn.execute("INSERT INTO channel_regions(channel_id,region) VALUES(?,?) ON CONFLICT(channel_id) DO UPDATE SET region=excluded.region",
                                 (chan["id"], target["group"]))
                    save_snapshot(conn, chan, now)
                    no_videos, _ = ingest_video_statistics(conn, chan["id"], upload_id, api_key, now, max_pages=pages) if upload_id else (0, 0)
                success += 1
                print(f"[OK] {target['group']} | {chan['snippet']['title']} | "
                      f"{chan['statistics'].get('subscriberCount', '?')} subskrybentów | {no_videos} filmów")
            except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
                errors.append(f"{target['channel']}: {exc}")
                print(f"[UWAGA] {errors[-1]}", file=sys.stderr)
                conn.rollback()
    if errors:
        print(f"Uwaga: nie udało się zebrać {len(errors)} kanałów. Pozostałe odczyty są zachowane.", file=sys.stderr)
    if not success:
        raise RuntimeError("Nie pobrano żadnego kanału. Sprawdź klucz API i adresy kanałów.")
    return success


def daily_differences(samples: list[dict], key: str) -> dict:
    """Only compare consecutive calendar days. Never turn multi-day gaps into fake daily readings."""
    result = {}
    prev = None
    for row in samples:
        if prev is not None and row.get(key) is not None and prev.get(key) is not None:
            date1 = datetime.fromisoformat(prev["local_date"]).date()
            date2 = datetime.fromisoformat(row["local_date"]).date()
            if (date2 - date1).days == 1:
                result[row["local_date"]] = row[key] - prev[key]
        prev = row
    return result


def portfolio(db_path: Path = DB_PATH) -> list[dict]:
    with closing(database(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        try:
            data = [dict(x) for x in conn.execute("""SELECT c.channel_id, c.title, c.channel_url,
                 COALESCE(r.region,'Polska') AS region FROM channels c
                 LEFT JOIN channel_regions r ON c.channel_id=r.channel_id ORDER BY c.title""")]
        except sqlite3.OperationalError:
            data = [dict(x) | {"region":"Polska"} for x in conn.execute("SELECT * FROM channels ORDER BY title")]
        output = []
        for channel in data:
            id_ = channel["channel_id"]
            samples = [dict(x) for x in conn.execute("SELECT * FROM snapshots WHERE channel_id=? ORDER BY local_date", (id_,))]
            videos = [dict(x) for x in conn.execute("SELECT * FROM videos WHERE channel_id=? ORDER BY published_at_utc DESC", (id_,))]
            vs = [dict(x) for x in conn.execute("""SELECT v.video_id, v.title, v.published_at_utc,
                     s.local_date, s.checked_at_utc, s.view_count FROM video_snapshots s
                     JOIN videos v ON s.video_id=v.video_id
                     WHERE s.channel_id=? ORDER BY v.video_id,s.local_date""", (id_,))]
            if not samples:
                continue
            subscriber_delta = daily_differences(samples, "subscriber_count")
            views_delta = daily_differences(samples, "view_count")
            history = defaultdict(list)
            for row in vs:
                history[row["video_id"]].append(row)
            old_views = defaultdict(int)
            old_matched = defaultdict(int)
            for vid, hist in history.items():
                prev = None
                for row in hist:
                    if prev is not None:
                        d1 = datetime.fromisoformat(prev["local_date"]).date()
                        d2 = datetime.fromisoformat(row["local_date"]).date()
                        published = datetime.fromisoformat(row["published_at_utc"]).astimezone(TZ).date()
                        if (d2-d1).days == 1 and (d1-published).days >= 7:
                            old_views[row["local_date"]] += max(0, row["view_count"] - prev["view_count"])
                            old_matched[row["local_date"]] += 1
                    prev = row
            old_views = {d:v for d,v in old_views.items() if old_matched[d] > 0}
            # Current score is only available after 7 valid historical daily changes.
            dates = [s["local_date"] for s in samples]
            change_dates = sorted(set(views_delta) | set(subscriber_delta))
            attention = {}
            for d in change_dates:
                old_d = [p for p in change_dates if p < d][-30:]
                prior_views = [views_delta[p] for p in old_d if p in views_delta and views_delta[p] >= 0]
                prior_old = [old_views[p] for p in old_d if p in old_views]
                prior_subs = [max(0,subscriber_delta[p]) for p in old_d if p in subscriber_delta]
                score_pieces = []
                if d in views_delta and len(prior_views) >= 7 and median(prior_views) > 0:
                    score_pieces.append((0.55, max(0, views_delta[d]) / median(prior_views)))
                if d in old_views and len(prior_old) >= 7 and median(prior_old) > 0:
                    score_pieces.append((0.30, old_views[d] / median(prior_old)))
                if d in subscriber_delta and len(prior_subs) >= 7 and median(prior_subs) > 0:
                    score_pieces.append((0.15, max(0, subscriber_delta[d]) / median(prior_subs)))
                if score_pieces:
                    attention[d] = round(sum(weight*min(val,8) for weight,val in score_pieces) / sum(w for w,_ in score_pieces), 3)
            interest_v42, interest_views_v42, interest_subs_v42, interest_quality_v42 = interest_signals(samples, views_delta)
            latest = samples[-1]
            video_data = []
            for v in videos[:150]:
                hist = history.get(v["video_id"], [])
                video_data.append({
                    "id":v["video_id"], "title":v["title"], "published":v["published_at_utc"],
                    "views": hist[-1]["view_count"] if hist else None,
                    "samples": [[r["local_date"],r["view_count"]] for r in hist[-120:]]
                })
            output.append({
                "id": id_, "title":channel["title"], "url":channel["channel_url"], "group":channel["region"],
                "subscribers":latest["subscriber_count"], "total_views": latest.get("view_count"),
                "updated":latest["checked_at_utc"], "sample_count":len(samples),
                "snapshots":[[s["local_date"],s["subscriber_count"],s.get("view_count")] for s in samples[-180:]],
                "daily_subscribers":subscriber_delta, "daily_views":views_delta,
                "old_video_views":old_views, "attention":attention,
                "interest_v42":interest_v42, "interest_views_v42":interest_views_v42,
                "interest_subs_v42":interest_subs_v42, "interest_quality_v42":interest_quality_v42,
                "publications":[{"day":datetime.fromisoformat(v["published_at_utc"]).astimezone(TZ).date().isoformat(),
                                 "title":v["title"],"id":v["video_id"]} for v in videos[:150]],
                "videos":video_data,
            })
    return output


# -------- VERSION 4.2: GROUP INTEREST INDEX / RELIABLE DAILY SIGNALS --------
def interest_signals(samples: list[dict], view_changes: dict) -> tuple[dict, dict, dict, dict]:
    """Normalize each channel to its own earlier activity.

    We do not synthesize missing daily measurements, compare nonconsecutive views,
    or interpret rounded subscriber counts as precise user acquisition.
    Index 100 = channel's own earlier median daily view increase.
    If a reliable 7-day subscribers baseline is available, weights are 80% views,
    20% subs; otherwise views-only (indicated explicitly in quality labels).
    """
    from datetime import date

    subs = {r["local_date"]: int(r["subscriber_count"]) for r in samples}
    dates = sorted(subs)
    week_sub = {}
    for d in dates:
        old = (date.fromisoformat(d) - timedelta(days=7)).isoformat()
        if old in subs:
            week_sub[d] = subs[d] - subs[old]

    result, view_ratio, sub_ratio, quality = {}, {}, {}, {}
    for d in sorted(view_changes):
        today = date.fromisoformat(d)
        current = view_changes[d]
        if current is None or current < 0:  # Youtube corrections are not loss of interest
            continue
        earlier = [v for k, v in view_changes.items()
                   if 0 < (today - date.fromisoformat(k)).days <= 28 and v is not None and v >= 0]
        if len(earlier) < 7 or median(earlier) <= 0:
            continue
        vratio = min(6.0, current / median(earlier))
        sratio = None
        if d in week_sub and week_sub[d] >= 0:
            earlier_s = [v for k, v in week_sub.items()
                         if 0 < (today - date.fromisoformat(k)).days <= 28 and v >= 0]
            if len(earlier_s) >= 7 and median(earlier_s) > 0:
                sratio = min(6.0, week_sub[d] / median(earlier_s))
        ratio = (0.8 * vratio + 0.2 * sratio) if sratio is not None else vratio
        result[d] = round(100.0 * ratio, 1)
        view_ratio[d] = round(100.0 * vratio, 1)
        if sratio is not None:
            sub_ratio[d] = round(100.0 * sratio, 1)
        quality[d] = ("pełniejszy" if len(earlier) >= 21 else "wstępny") + (" / wyświetlenia + subskrypcje" if sratio is not None else " / tylko wyświetlenia")
    return result, view_ratio, sub_ratio, quality


def market_index(channels: list[dict]) -> list[dict]:
    """Unweighted median across active channels per group, min. two channels.
    Date is left empty if coverage is insufficient; avoids false trend lines.
    """
    groups = {"Polska": [c for c in channels if c["group"] == "Polska"],
              "Świat": [c for c in channels if c["group"] == "Świat"]}
    dates = sorted({d for c in channels for d in (s[0] for s in c["snapshots"])})
    rows = []
    for date in dates:
        row = {"date": date}
        for label, key in [("Polska", "pl"), ("Świat", "world")]:
            present = [c["interest_v42"][date] for c in groups[label]
                       if date in c["interest_v42"]]
            row[key] = round(median(present), 1) if len(present) >= 2 else None
            row[key + "_n"] = len(present)
            row[key + "_total"] = len(groups[label])
            row[key + "_rising"] = sum(v >= 150 for v in present)
        rows.append(row)
    return rows


def all_export(db_path: Path = DB_PATH) -> None:
    with closing(database(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        snaps = [dict(x) for x in conn.execute("""SELECT c.title, c.channel_id,s.* FROM snapshots s
            JOIN channels c ON c.channel_id=s.channel_id ORDER BY c.title,s.local_date""")]
        vrows = [dict(x) for x in conn.execute("""SELECT c.title AS channel_title,s.channel_id,s.video_id,v.title AS video_title,
            v.published_at_utc,s.local_date,s.view_count,s.checked_at_utc
            FROM video_snapshots s JOIN videos v ON v.video_id=s.video_id
            JOIN channels c ON c.channel_id=s.channel_id ORDER BY c.title,s.video_id,s.local_date""")]
    with (ROOT / "export.csv").open("w",encoding="utf-8-sig",newline="") as f:
        w=csv.writer(f,delimiter=";")
        w.writerow(["Kanał","Channel ID","Data odczytu PL","Timestamp UTC","Subskrybenci","Zmiana dzień do dnia","Wyświetlenia całego kanału","Przyrost wyświetleń dzień do dnia","Liczba filmów"])
        last={}
        for row in snaps:
            prev=last.get(row["channel_id"])
            consecutive=prev is not None and (datetime.fromisoformat(row["local_date"]).date()-datetime.fromisoformat(prev["local_date"]).date()).days==1
            w.writerow([row["title"],row["channel_id"],row["local_date"],row["checked_at_utc"],row["subscriber_count"],
                        row["subscriber_count"]-prev["subscriber_count"] if consecutive else "",
                        row["view_count"],row["view_count"]-prev["view_count"] if consecutive and row["view_count"] is not None and prev["view_count"] is not None else "",row["video_count"]])
            last[row["channel_id"]]=row
    with (ROOT/"video_views.csv").open("w",encoding="utf-8-sig",newline="") as f:
        w=csv.writer(f,delimiter=";")
        w.writerow(["Kanał","Channel ID","Video ID","Tytuł filmu","Data publikacji UTC","Data pomiaru PL","Wyświetlenia filmu","Przyrost dzień do dnia","Timestamp UTC"])
        last={}
        for row in vrows:
            prev=last.get(row["video_id"])
            consecutive=prev is not None and (datetime.fromisoformat(row["local_date"]).date()-datetime.fromisoformat(prev["local_date"]).date()).days==1
            w.writerow([row["channel_title"],row["channel_id"],row["video_id"],row["video_title"],row["published_at_utc"],row["local_date"],row["view_count"],
                        row["view_count"]-prev["view_count"] if consecutive else "",row["checked_at_utc"]])
            last[row["video_id"]]=row




# -------- VERSION 4.1: READ-ONLY HISTORICAL IMPORT VISUALIZATION --------
def normalize_channel_title(value: str) -> str:
    import unicodedata
    normalized = unicodedata.normalize("NFKD", value.casefold())
    return "".join(c for c in normalized if c.isascii() and c.isalnum())


def archive_handle_for_channel(channel: dict) -> str | None:
    """Explicit 7-channel mapping; avoids mistakenly assigning archive to other channels."""
    title = normalize_channel_title(channel["title"])
    names = {
        "philkonieczny": "philkonieczny",
        "coinbureau": "coinbureau",
        "altcoindaily": "altcoindaily",
        "cryptobanter": "cryptobantergroup",
        "piotrostapowicz": "piotrostapowicz1",
        "kryptowalutydlapoczatkujacych": "kryptowalutydlapoczatkujacych",
        "gotowynakrypto": "gotowynakrypto",
    }
    for key, handle in names.items():
        if title == key or title.startswith(key) or key in title:
            return handle
    return None


def historical_by_handle(db_path: Path) -> dict[str, list[dict]]:
    """Read imported provenance records without touching snapshots or imported table."""
    with closing(sqlite3.connect(db_path)) as conn:
        table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='historical_external_metrics'").fetchone()
        if not table:
            return {}
        conn.row_factory = sqlite3.Row
        rows = conn.execute("""SELECT channel_handle, period_type, period_start, period_end,
                subscribers_end_display,subscribers_gained_display,
                views_end_display,views_gained_display,
                subscribers_end_approx,subscribers_gained_approx,
                views_end_approx,views_gained_approx,source_url
            FROM historical_external_metrics
            ORDER BY channel_handle, period_start, source_url""").fetchall()
    result = defaultdict(list)
    for row in rows:
        result[row["channel_handle"].lower()].append({
            "kind": row["period_type"], "from":row["period_start"],"until":row["period_end"],
            "sub":row["subscribers_end_approx"],"sub_display":row["subscribers_end_display"],
            "sub_gain":row["subscribers_gained_approx"],"sub_gain_display":row["subscribers_gained_display"],
            "views":row["views_end_approx"],"views_display":row["views_end_display"],
            "view_gain":row["views_gained_approx"],"view_gain_display":row["views_gained_display"],
            "source":row["source_url"],
        })
    return dict(result)


def monthly_market_index(channels: list[dict]) -> list[dict]:
    """Separate retrospective MONTHLY comparison from the imported external data.

    It is intentionally not merged into the more precise daily index.
    Uses the entire available monthly source series as channel baseline.
    """
    monthly_by_group = {"Polska": defaultdict(list), "Świat": defaultdict(list)}
    for c in channels:
        group = c.get("group")
        if group not in monthly_by_group:
            continue
        records = [r for r in c.get("archive", [])
                   if r.get("kind") == "month" and isinstance(r.get("view_gain"), (int, float)) and r["view_gain"] >= 0]
        if len(records) < 6:
            continue
        base = median(r["view_gain"] for r in records)
        if base <= 0:
            continue
        for record in records:
            monthly_by_group[group][record["from"][:7]].append(round(min(600.0, record["view_gain"] * 100.0/base),1))
    months = sorted(set(monthly_by_group["Polska"]) | set(monthly_by_group["Świat"]))
    out = []
    for month in months:
        row = {"month": month+"-01"}
        for group,key in [("Polska", "pl"), ("Świat", "world")]:
            v=monthly_by_group[group].get(month, [])
            row[key] = round(median(v),1) if len(v)>=2 else None
            row[key+"_n"] = len(v)
        out.append(row)
    return out


def render_portal(db_path: Path = DB_PATH, output: Path | None = None) -> None:
    from plotly.offline import get_plotlyjs
    items=portfolio(db_path)
    if not items:
        raise RuntimeError("Brak danych. Uruchom program z --collect.")
    history = historical_by_handle(db_path)
    for channel in items:
        channel["archive"] = history.get(archive_handle_for_channel(channel) or "", [])
    monthly_rows = monthly_market_index(items)
    monthly_payload = json.dumps(monthly_rows,ensure_ascii=False,separators=(",",":"))
    monthly_payload = monthly_payload.replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    market_rows = market_index(items)
    market_payload = json.dumps(market_rows, ensure_ascii=False, separators=(",", ":"))
    market_payload = market_payload.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    payload = json.dumps(items,ensure_ascii=False,separators=(",",":"))
    payload = payload.replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    template = r'''<!DOCTYPE html><html lang="pl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>BTC Audience Monitor 4.2 — Retail Attention</title>
<style>
:root{color-scheme:dark;--bg:#08111e;--panel:#111f30;--muted:#91a7c3;--border:#294158;--fg:#e8f2ff;--blue:#55a5ff;--teal:#37e0c3;--gold:#ffbf62;--red:#ff7587}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 30% 0%,#172b42 0%,#08111e 55%);color:var(--fg);font-family:Inter,Segoe UI,Arial,sans-serif}
a{color:#86c2ff;text-decoration:none}a:hover{text-decoration:underline}.shell{max-width:1530px;margin:auto;padding:28px 25px 70px}
.top{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;border-bottom:1px solid var(--border);padding-bottom:20px}
.brand{display:flex;gap:13px;align-items:center}.coin{width:53px;height:53px;background:linear-gradient(135deg,#ffcf70,#ad6c21);border-radius:16px;display:grid;place-items:center;color:#21202a;font-size:34px;font-weight:800}.eyebrow{font-size:10px;color:#d4a961;text-transform:uppercase;letter-spacing:2px;font-weight:800}.brandname{font-size:21px;font-weight:850;margin-top:3px}.tag{border:1px solid #335270;border-radius:20px;padding:8px 13px;color:#a6c1df;font-size:12px}
h1{font-size:clamp(23px,3vw,34px);letter-spacing:-.7px;margin:27px 0 8px}p.lead{color:#a7bed9;line-height:1.55;font-size:14px;max-width:980px;margin-bottom:26px}
.filter{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:15px 0}.btn{cursor:pointer;background:#172a43;border:1px solid #31516d;border-radius:9px;color:#dcecff;padding:10px 15px;font-size:13px}.btn.active{background:#285891;border-color:#509df2}.btn:focus-visible,select:focus-visible{outline:2px solid #70b3ff;outline-offset:2px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:13px}.card{cursor:pointer;background:linear-gradient(140deg,#142740,#101c2e);border:1px solid var(--border);border-radius:15px;padding:18px;text-align:left;color:inherit;min-width:0}.card.selected{border-color:#6db9ff;box-shadow:0 0 0 1px #6db9ff inset}.card:hover{background:#192f4c}.ctitle{font-weight:770;font-size:15px;margin-bottom:7px}.tiny{font-size:11px;color:var(--muted)}.cstats{margin-top:13px;display:grid;grid-template-columns:1fr 1fr;gap:10px}.n{font-weight:820;font-size:22px;font-variant-numeric:tabular-nums;white-space:nowrap}.blue{color:var(--blue)}.mint{color:var(--teal)}.gold{color:var(--gold)}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:14px 0}.metric{background:#13253b;border:1px solid var(--border);border-radius:13px;padding:17px}.metric .n{font-size:24px}.metric .sub{font-size:11px;color:#9eb4d2;line-height:1.5;margin-top:8px}
.panel{background:linear-gradient(135deg,#112138,#0e1b2b);border:1px solid var(--border);border-radius:16px;padding:23px;margin-top:19px;min-width:0}.panel h2{font-size:18px;margin:0 0 7px}.help{font-size:12px;color:#9bb2d0;line-height:1.6;margin:4px 0 9px}.plot{min-height:320px;width:100%}.double{display:grid;grid-template-columns:1fr 1fr;gap:16px}.actions{display:flex;align-items:center;gap:14px;justify-content:space-between;flex-wrap:wrap}.picker{width:100%;max-width:760px;background:#1a304a;border:1px solid #3c5976;border-radius:9px;padding:11px;color:#e8f2ff;font-size:13px}
.scroll{overflow:auto;max-height:430px}table{border-collapse:collapse;width:100%;font-size:12px;min-width:620px}th,td{padding:10px;border-bottom:1px solid #253a52;text-align:left}th{position:sticky;top:0;background:#192a40;color:#a8bed7;font-size:10px;letter-spacing:.7px;text-transform:uppercase}td.number{text-align:right;font-variant-numeric:tabular-nums}.foot{margin-top:24px;color:#87a2be;font-size:11px;line-height:1.7}.status{background:#18314d;border:1px solid #335779;border-radius:10px;padding:10px 14px;margin:16px 0;color:#a7ccea;font-size:12px}
@media(max-width:850px){.shell{padding:18px 11px 40px}.grid,.double{grid-template-columns:1fr 1fr}.panel{padding:16px 10px}}@media(max-width:530px){.grid,.double{grid-template-columns:1fr}.n{font-size:20px}}
.plot-title{font-size:15px;margin:26px 0 6px;color:#dcecff}.market-stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px;margin:18px 0}.market-stat{border:1px solid #33516b;border-radius:12px;background:#142b44;padding:16px}.market-stat .value{font-size:28px;font-weight:800;font-variant-numeric:tabular-nums;margin:5px 0}.market-stat .hint{font-size:12px;color:#acc3d8}@media(max-width:600px){.market-stats{grid-template-columns:1fr}}
</style><script>__PLOTLY_JS__</script></head><body><main class="shell">
<header class="top"><div class="brand"><div class="coin">₿</div><div><div class="eyebrow">YouTube / Crypto sentiment research</div><div class="brandname">BTC Audience Monitor <span class="gold">4.2</span></div></div></div><div class="tag">Dane rzeczywiste · codzienne odczyty · PL/Global</div></header>
<h1>Wykrywaj napływ zainteresowania kryptowalutami</h1><p class="lead">Porównuj przyrosty subskrybentów, wyświetlenia filmów i zachowanie widzów na polskich i światowych kanałach. Duże, narastające liczniki zastąpiliśmy analizą <b>zmiany tempa oglądalności</b>.</p>
<div class="filter"><span class="tiny">Grupa:</span><button class="btn active" data-group="Wszystkie">Wszystkie</button><button class="btn" data-group="Polska">Polska</button><button class="btn" data-group="Świat">Świat</button></div>
<div class="cards" id="cards"></div>
<section class="panel"><div class="actions"><div><h2>Indeks popularności rynku krypto — Polska i świat</h2><p class="help">Punkt odniesienia <b>100</b> = własne typowe tempo oglądalności kanału z poprzednich 28 dni. Osobno normalizujemy każdy kanał, a indeks regionu to mediana dostępnych wyników; potrzeba min. 2 kanałów na region. Gdy dostępna jest wiarygodna 7-dniowa dynamika subskrypcji, uwzględniamy ją w 20%, inaczej wynik opiera się wyłącznie na wyświetleniach. Do wyliczeń wymagamy min. 7 wcześniejszych pomiarów. Pierwsze wyniki są wstępne.</p></div><span class="tag">100 = typowe tempo</span></div><div class="market-stats" id="marketStats"></div><div id="marketPlot" class="plot" style="min-height:450px"></div><p class="help">Puste fragmenty oznaczają za mało danych. Wskaźnik pokazuje zainteresowanie treściami, a nie rzeczywistą liczbę inwestorów czy sygnał transakcyjny.</p></section>
<section class="panel"><h2>Indeks historyczny — Polska i świat, miesiąc po miesiącu</h2><p class="help">Dane miesięczne z zaimportowanego archiwum vidIQ / Social Blade. <b>100 pkt = mediana miesięcznego przyrostu wyświetleń danego kanału</b> w dostępnych miesiącach. Każdy kanał ma jednakową wagę, a grupa potrzebuje min. 2 kanałów. Dane orientacyjne i zaokrąglone; <b>nie łączymy ich z dokładniejszym indeksem dziennym</b>. Gotowy na Krypto nie ma pełnej 12-miesięcznej serii miesięcznej i nie jest uwzględniony w tym wykresie.</p><div id="monthlyMarketPlot" class="plot" style="min-height:380px"></div></section>
<section class="panel"><h2>Porównanie 7 kanałów — indeks popularności</h2><p class="help">Każdy kanał ma osobny indeks, w którym 100 oznacza typowy poziom. Duże kanały nie dominują tylko z powodu rozmiaru. Potrzeba minimum 7 wcześniejszych pomiarów dziennych.</p><div id="comparePlot" class="plot" style="min-height:370px"></div></section>
<section class="panel"><h2>Archiwum 12 miesięcy — względna popularność kanałów</h2><p class="help">Miesięczne przyrosty wyświetleń, znormalizowane osobno dla każdego kanału (1,0× = mediana jego dostępnych miesięcy). <b>Dane zewnętrzne, orientacyjne</b> — nie są to pomiary dzienne ani archiwum pojedynczych filmów. Gotowy na Krypto ma na razie tylko krótką serię dzienną, dlatego nie występuje w tym porównaniu.</p><div id="archiveComparePlot" class="plot" style="min-height:365px"></div></section>
<section class="panel"><div class="actions"><div><h2>Analiza kanału — <span id="currentName"></span></h2><p class="help">Wybierz kanał z kart powyżej albo z listy poniżej. Każdy ma osobny przebieg wyświetleń i subskrybentów na osi czasu.</p></div><a id="channelLink" target="_blank" rel="noopener noreferrer">Otwórz kanał ↗</a></div>
<div class="filter"><label for="channelPicker" class="tiny">Kanał:</label><select id="channelPicker" class="picker" aria-label="Wybierz monitorowany kanał"></select></div>
<div class="grid" id="metrics"></div>
<h3 class="plot-title">Nowe wyświetlenia kanału — dziennie</h3><p class="help">Turkusowe słupki to przyrost wyświetleń między kolejnymi dniami, nie suma od założenia kanału. Niebieska linia to 7-dniowa średnia (tylko przy kompletnych danych). Złote kreski oznaczają publikacje filmów.</p><div id="dailyPlot" class="plot" style="min-height:440px"></div>
<h3 class="plot-title">Subskrybenci — liczba na osi czasu</h3><p class="help">Niebieska linia przedstawia rzeczywiste odczyty publicznego licznika. YouTube zaokrągla duże liczby subskrybentów, dlatego niewielkie przyrosty mogą być niewidoczne.</p><div id="subsPlot" class="plot" style="min-height:380px"></div>
<h3 class="plot-title">Wyświetlenia kanału — licznik narastający</h3><p class="help">Dodatkowy widok licznika łącznych wyświetleń, przydatny do porównania z dzienną dynamiką.</p><div id="totalViewsPlot" class="plot" style="min-height:340px"></div></section>
<div class="double"><section class="panel"><h2>Wyświetlenia starszych filmów</h2><p class="help">Suma przyrostów wyświetleń tych monitorowanych filmów, które miały co najmniej 7 dni w obydwu pomiarach. Pokazuje zainteresowanie katalogiem, niezależne od najnowszych premier. Dotyczy tylko śledzonych filmów.</p><div id="oldPlot" class="plot"></div></section>
<section class="panel"><h2>Indeks pojedynczego kanału</h2><p class="help">100 oznacza typowe tempo. Dzienna aktywność porównywana jest z medianą poprzednich 28 dni, po minimum 7 wcześniejszych dniach. Wstępny wskaźnik bazuje na oglądalności; przy dostępnej 7-dniowej historii subskrypcji uwzględnia też jej dynamikę. Nie jest to sygnał transakcyjny.</p><div id="indexPlot" class="plot"></div></section></div>
<section class="panel"><h2>Archiwum — <span id="archiveName"></span></h2><p class="help">Dane zaimportowane z vidIQ / Social Blade. <b>Słupki turkusowe</b> pokazują przyrost wyświetleń w pełnym miesiącu (lub pojedynczym dniu dla Gotowy na Krypto); <b>linia niebieska</b> oznacza przyrost subskrybentów, jeśli jest dostępny. Miesięcy nie przeliczamy na sztuczne dni. Dane mogą być zaokrąglone i korygowane przez źródło.</p><div id="archivePlot" class="plot" style="min-height:355px"></div><div class="scroll"><table><thead><tr><th>Okres</th><th>Dokładność</th><th>Wyświetlenia (+)</th><th>Subskrybenci (+)</th><th>Źródło</th></tr></thead><tbody id="archiveRows"></tbody></table></div></section>
<section class="panel"><h2>Historia oglądalności konkretnego filmu</h2><p class="help">Każdy punkt to odczyt wyświetleń. Możesz wyszukać film i sprawdzić, czy tempo oglądalności wyraźnie przyspieszyło.</p><select id="videoPicker" class="picker" aria-label="Wybierz film"></select><div id="videoPlot" class="plot"></div></section>
<section class="panel"><h2>Dzienna historia wybranego kanału</h2><p class="help">Brak pomiaru oznaczamy pustą wartością — nie tworzymy sztucznych danych za brakujące dni.</p><div class="scroll"><table><thead><tr><th>Data</th><th class="number">Subskrybenci</th><th class="number">Przyrost sub.</th><th class="number">Nowe wyświetlenia</th><th class="number">Starsze filmy</th><th class="number">Indeks</th></tr></thead><tbody id="rows"></tbody></table></div></section>
<div class="status">Interpretacja: gwałtowny wzrost aktywności kilku kanałów jednocześnie może wskazywać rosnące zainteresowanie detaliczne. Nie dowodzi jednak zakupu kryptowalut. W kolejnej wersji porównamy wyniki z BTC dominance, ETH/BTC i rynkiem altcoinów.</div>
<footer class="foot">Indeks 4.2 jest wskaźnikiem eksperymentalnym, a nie miarą rzeczywistego napływu inwestorów. Składa się z tempa dziennych wyświetleń (80%) i — gdy dane na to pozwalają — siedmiodniowej dynamiki subskrypcji (20%). Brak wystarczającej historii subskrypcji oznacza indeks wyłącznie z oglądalności. Porównanie grup wymaga co najmniej dwóch kanałów z wynikiem z danego dnia. Szacunki historyczne miesięczne nie są używane do wyliczenia dziennego indeksu. Źródła: bieżące odczyty YouTube Data API v3; dane archiwalne zewnętrzne (vidIQ / Social Blade), okresowe i zaokrąglone, w odrębnej tabeli. Publiczna liczba subskrybentów jest zaokrąglona (trzy cyfry znaczące). Wyświetlenia kanału obejmują różne formaty i mogą podlegać korektom YouTube. Brak danych historycznych przed pierwszym odczytem nowego kanału. Filmy: maksymalnie 300 najnowszych publicznych publikacji/kanał na pomiar, zależnie od ustawienia video_max_pages (domyślnie 6). Metryka starszych filmów oparta jest na podzbiorze monitorowanych filmów. Sam wzrost wyświetleń nie przesądza o napływie inwestorów.</footer>
</main><script id="payload" type="application/json">__DATA_JSON__</script><script id="market-data" type="application/json">__MARKET_JSON__</script><script id="monthly-data" type="application/json">__MONTHLY_JSON__</script><script>
(()=>{'use strict';const channels=JSON.parse(document.getElementById('payload').textContent);let group='Wszystkie';let selected=(channels.find(x=>x.title.toLowerCase().includes('phil'))||channels[0]).id;const $=id=>document.getElementById(id);const fmt=n=>n===null||n===undefined||Number.isNaN(n)?'—':new Intl.NumberFormat('pl-PL',{maximumFractionDigits:2}).format(n);const short=n=>n===null||n===undefined?'—':new Intl.NumberFormat('pl-PL',{notation:'compact',maximumFractionDigits:1}).format(n);const cd=n=>!Number.isFinite(n)?'—':(n>=0?'+':'')+fmt(n);const theme={paper_bgcolor:'#112138',plot_bgcolor:'#112138',font:{color:'#c6daf2',family:'Segoe UI,Arial'},margin:{l:65,r:65,t:28,b:52},hovermode:'x unified',legend:{orientation:'h',y:1.2},xaxis:{gridcolor:'#223a53',type:'date'},yaxis:{gridcolor:'#263951'}};const conf={responsive:true,displaylogo:false,modeBarButtonsToRemove:['lasso2d','select2d']};const days=a=>a.map(x=>x[0]);const dataMap=(obj,dates)=>dates.map(d=>obj[d]??null);function selectedChannel(){return channels.find(c=>c.id===selected)||channels[0]};function spark(c){const dates=Object.keys(c.daily_views).sort();return dates.length?c.daily_views[dates[dates.length-1]]:null};
function archiveRows(c,kind){return (c.archive||[]).filter(r=>r.kind===kind).sort((a,b)=>a.from.localeCompare(b.from))}
function medianValues(vals){vals=vals.filter(n=>Number.isFinite(n)).sort((a,b)=>a-b);if(!vals.length)return null;const m=Math.floor(vals.length/2);return vals.length%2?vals[m]:(vals[m-1]+vals[m])/2}
function drawArchiveCompare(){const visible=channels.filter(c=>group==='Wszystkie'||c.group===group);const palette=['#58aaff','#3fddbe','#ffbd5e','#f279ae','#b98aff','#c8dd76','#e38d67'];const traces=visible.map(c=>{const a=archiveRows(c,'month');const values=a.map(r=>r.view_gain);const baseline=medianValues(values);return {x:a.map(r=>r.from),y:a.map(r=>baseline>0 && Number.isFinite(r.view_gain)?r.view_gain/baseline:null),type:'scatter',mode:'lines+markers',name:c.title,marker:{size:6},line:{width:2.5,color:palette[channels.indexOf(c)%palette.length]},customdata:a.map(r=>[r.view_gain_display,r.source]),hovertemplate:'%{x}<br>%{y:.2f}× typowej oglądalności<br>Nowe wyświetlenia: %{customdata[0]}<extra>%{fullData.name}</extra>'}}).filter(t=>t.x.length);const all=traces.some(t=>t.y.some(y=>y!==null));Plotly.react('archiveComparePlot',traces,{...theme,height:380,xaxis:{...theme.xaxis,type:'date'},yaxis:{...theme.yaxis,title:'Wielokrotność mediany miesięcznej'},shapes:[{type:'line',x0:0,x1:1,xref:'paper',y0:1,y1:1,yref:'y',line:{color:'#7188a6',width:1,dash:'dash'}}],annotations:!all?[{text:'Brak importowanych danych miesięcznych dla wybranej grupy',xref:'paper',yref:'paper',x:0.5,y:0.5,showarrow:false,font:{color:'#bbcee0'}}]:[]},conf)}
function drawArchive(c){$('archiveName').textContent=c.title;const monthly=archiveRows(c,'month');const daily=archiveRows(c,'day');const a=monthly.length?monthly:daily;const type=monthly.length?'miesiąc':'dzień';const traces=[{x:a.map(r=>r.from),y:a.map(r=>r.view_gain),type:'bar',marker:{color:'#36d8ba'},name:'Nowe wyświetlenia / '+type,customdata:a.map(r=>r.view_gain_display),hovertemplate:'%{x}<br>Wyświetlenia: %{customdata}<extra></extra>'}];if(a.some(r=>r.sub_gain!==null))traces.push({x:a.map(r=>r.from),y:a.map(r=>r.sub_gain),type:'scatter',mode:'lines+markers',yaxis:'y2',line:{color:'#6db8ff',width:2.5},name:'Przyrost subskrybentów',customdata:a.map(r=>r.sub_gain_display),hovertemplate:'%{x}<br>Subskrypcje: %{customdata}<extra></extra>'});Plotly.react('archivePlot',traces,{...theme,height:380,yaxis:{...theme.yaxis,title:'Wyświetlenia / '+type},yaxis2:{title:'Przyrost sub.',side:'right',overlaying:'y',showgrid:false,color:'#8ec4ff'},annotations:a.length?[]:[{text:'Brak danych archiwalnych dla tego kanału',xref:'paper',yref:'paper',x:0.5,y:0.5,showarrow:false,font:{color:'#bbcee0'}}]},conf);const el=$('archiveRows');el.innerHTML='';for(const r of [...(c.archive||[])].sort((a,b)=>b.from.localeCompare(a.from))){const tr=document.createElement('tr');for(const val of [r.kind==='month'?r.from.slice(0,7):r.from,r.kind==='month'?'Miesięczne':'Dzienne',r.view_gain_display||'—',r.sub_gain_display||'—']){const td=document.createElement('td');td.textContent=val;tr.appendChild(td)}const td=document.createElement('td');const link=document.createElement('a');link.textContent=r.source.includes('vidiq')?'vidIQ':'Social Blade';link.href=r.source;link.target='_blank';link.rel='noopener noreferrer';td.appendChild(link);tr.appendChild(td);el.appendChild(tr)}}
function drawCards(){const el=$('cards');el.innerHTML='';channels.filter(c=>group==='Wszystkie'||c.group===group).forEach(c=>{const el2=document.createElement('button');el2.type='button';el2.className='card'+(c.id===selected?' selected':'');const head=document.createElement('div');head.className='ctitle';head.textContent=c.title;const sub=document.createElement('div');sub.className='tiny';sub.textContent=c.group+' · '+c.sample_count+' dni pomiarowych';const stats=document.createElement('div');stats.className='cstats';const a=document.createElement('div');a.innerHTML='<div class="tiny">Subskrybenci</div>';const n=document.createElement('div');n.className='n blue';n.textContent=short(c.subscribers);a.appendChild(n);const b=document.createElement('div');b.innerHTML='<div class="tiny">Wyśw./dzień</div>';const v=document.createElement('div');v.className='n mint';v.textContent=short(spark(c));b.appendChild(v);stats.append(a,b);el2.append(head,sub,stats);el2.addEventListener('click',()=>{selected=c.id;drawCards();draw()});el.appendChild(el2)})}
function addMetrics(c){const el=$('metrics');el.innerHTML='';const lastDate=c.snapshots.at(-1)?.[0];let metrics=[['Subskrybenci',fmt(c.subscribers),'publiczny licznik'],['Nowe wyświetlenia',fmt(c.daily_views[lastDate]),'od poprzedniego dnia'],['Przyrost subskrybentów',cd(c.daily_subscribers[lastDate]),'zaokrąglenie API'],['Indeks zainteresowania',c.attention[lastDate]===undefined?'Zbieramy':fmt(c.attention[lastDate])+'×','vs. wcześniejsze 30 dni']];for(let [label,num,note] of metrics){const k=document.createElement('div');k.className='metric';const lab=document.createElement('div');lab.className='tiny';lab.textContent=label;const val=document.createElement('div');val.className='n';val.textContent=num;const foot=document.createElement('div');foot.className='sub';foot.textContent=note;k.append(lab,val,foot);el.appendChild(k)}}
function drawCompare(){const visible=channels.filter(c=>group==='Wszystkie'||c.group===group);const palette=['#58aaff','#3fddbe','#ffbd5e','#f279ae','#b98aff','#c8dd76','#e38d67'];const traces=visible.map((c,i)=>{const x=Object.keys(c.interest_v42).sort();return {x,y:x.map(d=>c.interest_v42[d]),type:'scatter',mode:'lines+markers',name:c.title,line:{color:palette[channels.indexOf(c)%palette.length],width:2.7},marker:{size:4}}});Plotly.react('comparePlot',traces,{...theme,height:380,yaxis:{...theme.yaxis,title:'Indeks (100 = typowe zainteresowanie)'},annotations:traces.every(t=>!t.x.length)?[{text:'Nowe kanały zbierają dane — do pierwszego porównania potrzeba 7+ dziennych zmian',xref:'paper',yref:'paper',x:0.5,y:0.5,showarrow:false,font:{color:'#bbcee0',size:13}}]:[]},conf)}
function draw(){const c=selectedChannel();drawArchive(c);$('currentName').textContent=c.title;$('channelLink').href=c.url;addMetrics(c);const x=c.snapshots.map(r=>r[0]);const latest=new Date(x.at(-1)+'T12:00:00');const xstart=new Date(latest);xstart.setDate(latest.getDate()-34);const start=xstart.toISOString().slice(0,10);const td=Object.keys(c.daily_views).sort();const sd=Object.keys(c.daily_subscribers).sort();const safe=t=>String(t).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');const subs=c.snapshots.map(r=>r[1]);const traces=[{x:td,y:td.map(d=>c.daily_views[d]),type:'bar',name:'Nowe wyświetlenia',marker:{color:'#36d8ba'},opacity:0.87,hovertemplate:'%{x}: %{y:,.0f} wyświetleń<extra></extra>'},{x:sd,y:sd.map(d=>c.daily_subscribers[d]),type:'scatter',mode:'lines+markers',name:'Przyrost subskrybentów',yaxis:'y2',line:{color:'#69b3ff',width:3},hovertemplate:'%{x}: %{y:+,.0f} subskrybentów<extra></extra>'}];const pub=c.publications.filter(p=>p.day>=start);const shapes=pub.map(p=>({type:'line',xref:'x',yref:'paper',x0:p.day,x1:p.day,y0:0,y1:1,line:{color:'#ffbb62',width:1,dash:'dash'}}));const pubdate=[...new Set(pub.map(p=>p.day))];traces.push({x:pubdate,y:pubdate.map(()=>0),mode:'markers',name:'Premiery filmów',type:'scatter',marker:{color:'#ffbf62',size:9,symbol:'triangle-up'},hovertext:pubdate.map(d=>pub.filter(p=>p.day===d).map(p=>safe(p.title)).join('<br>').slice(0,600)),hovertemplate:'%{x}<br>%{hovertext}<extra></extra>'});Plotly.react('dailyPlot',traces,{...theme,height:455,shapes,xaxis:{...theme.xaxis,range:[start,x.at(-1)]},yaxis:{...theme.yaxis,title:'Nowe wyświetlenia / dzień',rangemode:'tozero'},yaxis2:{title:'Przyrost sub.',overlaying:'y',side:'right',showgrid:false,color:'#8ec4ff'}},conf);
const od=Object.keys(c.old_video_views).sort();Plotly.react('oldPlot',[{x:od,y:od.map(d=>c.old_video_views[d]),type:'bar',marker:{color:'#58bdf0'},name:'Wyświetlenia starszych'}],{...theme,height:325,xaxis:{...theme.xaxis,range:[start,x.at(-1)]},yaxis:{...theme.yaxis,title:'Przyrost wyświetleń',rangemode:'tozero'},showlegend:false},conf);
const ids=Object.keys(c.attention).sort();Plotly.react('indexPlot',[{x:ids,y:ids.map(d=>c.attention[d]),type:'scatter',mode:'lines+markers',line:{color:'#f9ba62',width:3},name:'Indeks'}, {x:[start,x.at(-1)],y:[1,1],type:'scatter',mode:'lines',line:{color:'#7a90aa',width:1,dash:'dash'},name:'Poziom typowy'}],{...theme,height:325,xaxis:{...theme.xaxis,range:[start,x.at(-1)]},yaxis:{...theme.yaxis,title:'Wielokrotność poziomu',rangemode:'tozero'}},conf);
const body=$('rows');body.innerHTML='';for(const r of [...c.snapshots].reverse().slice(0,120)){const day=r[0];const tr=document.createElement('tr');for(const val of [day,fmt(r[1]),cd(c.daily_subscribers[day]),fmt(c.daily_views[day]),fmt(c.old_video_views[day]),fmt(c.attention[day])]){const cell=document.createElement('td');cell.textContent=val;tr.appendChild(cell)}body.append(tr)};
const pick=$('videoPicker');pick.innerHTML='';for(const v of c.videos){const opt=document.createElement('option');opt.value=v.id;opt.textContent=v.title.slice(0,115)+' ('+fmt(v.views)+' wyśw.)';pick.appendChild(opt)};function plotVideo(){const vid=c.videos.find(v=>v.id===pick.value);const rows=vid?.samples||[];Plotly.react('videoPlot',[{x:days(rows),y:rows.map(r=>r[1]),type:'scatter',mode:'lines+markers',line:{color:'#55a5ff',width:3},name:'Wyświetlenia narastająco'}],{...theme,height:345,showlegend:false,yaxis:{...theme.yaxis,title:'Wyświetlenia filmu'},annotations:rows.length?[]:[{text:'Brak historii odczytów dla tego filmu',xref:'paper',yref:'paper',x:0.5,y:0.5,showarrow:false,font:{color:'#9bb2d0'}}]},conf)}pick.onchange=plotVideo;plotVideo();}
for(const btn of document.querySelectorAll('[data-group]')){btn.onclick=()=>{group=btn.dataset.group;for(const b of document.querySelectorAll('[data-group]'))b.classList.toggle('active',b===btn);if(!channels.some(c=>c.id===selected&&(group==='Wszystkie'||c.group===group)))selected=(channels.find(c=>c.group===group)||channels[0]).id;drawCards();draw();drawCompare();drawArchiveCompare()}}
// Version 4.2: country-level index and distinct channel plots
const marketRows=JSON.parse(document.getElementById('market-data').textContent);
function formatIndex(v){return v===null||v===undefined?'Zbieramy dane':fmt(v)+' pkt';}
function drawMonthlyMarket(){
 const archive=JSON.parse(document.getElementById('monthly-data').textContent);
 const defs=[{key:'pl',label:'Polska · dane archiwalne',color:'#69b3ff'},{key:'world',label:'Świat · dane archiwalne',color:'#38dbc2'}];
 const traces=defs.map(d=>({x:archive.map(r=>r.month),y:archive.map(r=>r[d.key]),type:'scatter',mode:'lines+markers',name:d.label,connectgaps:false,
   customdata:archive.map(r=>r[d.key+'_n']),line:{color:d.color,width:2.7},marker:{size:6},
   hovertemplate:'%{x}<br>%{y:.1f} pkt<br>Kanałów: %{customdata}<extra>%{fullData.name}</extra>'}));
 traces.push({x:archive.map(r=>r.month),y:archive.map(()=>100),type:'scatter',mode:'lines',name:'Typowy miesiąc (100)',line:{color:'#7188a6',width:1,dash:'dash'},hoverinfo:'skip'});
 Plotly.react('monthlyMarketPlot',traces,{...theme,height:385,xaxis:{...theme.xaxis,type:'date'},yaxis:{...theme.yaxis,title:'Indeks miesięczny (100 = typowo)',rangemode:'tozero'},
   annotations:archive.some(r=>r.pl!==null||r.world!==null)?[]:[{text:'Brak importowanych danych miesięcznych dla co najmniej dwóch kanałów w grupie',xref:'paper',yref:'paper',x:.5,y:.5,showarrow:false,font:{color:'#b8cde4',size:13}}]},conf);
}
function drawMarket(){
  const settings=[{key:'pl',label:'Polska',color:'#69b3ff',total:4},{key:'world',label:'Świat',color:'#38dbc2',total:3}];
  const traces=settings.map(x=>({x:marketRows.map(r=>r.date),y:marketRows.map(r=>r[x.key]),
    customdata:marketRows.map(r=>[r[x.key+'_n'],r[x.key+'_total'],r[x.key+'_rising']]),
    type:'scatter',mode:'lines+markers',connectgaps:false,name:x.label,
    line:{color:x.color,width:3},marker:{size:5},
    hovertemplate:'%{x}<br>%{y:.1f} pkt<br>Kanały z indeksem: %{customdata[0]}/%{customdata[1]}<br>Kanały ≥150 pkt: %{customdata[2]}<extra>%{fullData.name}</extra>'}));
  traces.push({x:marketRows.map(r=>r.date),y:marketRows.map(()=>100),type:'scatter',mode:'lines',name:'Typowy poziom (100)',line:{color:'#7188a6',width:1,dash:'dash'},hoverinfo:'skip'});
  const valid=marketRows.some(r=>r.pl!==null||r.world!==null);
  Plotly.react('marketPlot',traces,{...theme,height:455,xaxis:{...theme.xaxis,type:'date'},
    yaxis:{...theme.yaxis,title:'Indeks (100 = typowe zainteresowanie)',rangemode:'tozero'},
    annotations:valid?[]:[{text:'Zbieramy dane: dla każdego regionu potrzeba min. 2 kanałów i 7 wcześniejszych dziennych przyrostów.',xref:'paper',yref:'paper',x:.5,y:.53,showarrow:false,font:{color:'#b8cde4',size:13}}]},conf);
  const el=$('marketStats');el.innerHTML='';for(const setting of settings){
    const last=[...marketRows].reverse().find(r=>r[setting.key]!==null);
    const current=marketRows.at(-1);
    const card=document.createElement('div');card.className='market-stat';
    const title=document.createElement('div');title.className='tiny';title.textContent='INDEKS · '+setting.label.toUpperCase();
    const value=document.createElement('div');value.className='value';value.style.color=setting.color;
    value.textContent=last?formatIndex(last[setting.key]):'Zbieramy dane';
    const hint=document.createElement('div');hint.className='hint';
    hint.textContent=last?('Pomiar '+last.date+' · '+last[setting.key+'_n']+'/'+last[setting.key+'_total']+' kanałów · ≥150 pkt: '+last[setting.key+'_rising']):
      ('Wymagane ≥2 kanały z historią; dostępnych aktualnie '+(current?.[setting.key+'_n']??0));
    card.append(title,value,hint);el.appendChild(card);
  }
}
function rollingMean7(diffs){
  const dates=Object.keys(diffs).sort();const result=[];
  for(const d of dates){
    const current=new Date(d+'T12:00:00Z');let sum=0;let valid=true;
    for(let i=0;i<7;i++){
      const x=new Date(current.getTime()-i*86400000).toISOString().slice(0,10);
      if(!Number.isFinite(diffs[x])||diffs[x]<0){valid=false;break;}
      sum+=diffs[x];
    }
    result.push(valid?sum/7:null);
  }
  return result;
}
function draw(){
  const c=selectedChannel();drawArchive(c);
  $('currentName').textContent=c.title;$('channelLink').href=c.url;
  const picker=$('channelPicker');
  picker.innerHTML='';channels.forEach(item=>{const op=document.createElement('option');op.value=item.id;op.textContent=item.group+' · '+item.title;picker.appendChild(op)});
  picker.value=c.id;
  picker.onchange=()=>{selected=picker.value;drawCards();draw();};
  const m=$('metrics');m.innerHTML='';
  const latest=c.snapshots.at(-1);const lastDate=latest?.[0];
  const vals=[['Subskrybenci',fmt(c.subscribers),'aktualny licznik'],
              ['Nowe wyświetlenia',fmt(c.daily_views[lastDate]),'ostatni dostępny dzień'],
              ['Przyrost sub. (7 dni)',sevenDaySubs(c,lastDate)===null?'—':cd(c.subscribers-sevenDaySubs(c,lastDate)),'przybliżony · 7 dni'],
              ['Indeks kanału',formatIndex(c.interest_v42[lastDate]),c.interest_quality_v42[lastDate]||'brak wystarczającej historii']];
  for(const [label,value,info] of vals){const k=document.createElement('div');k.className='metric';
     const l=document.createElement('div');l.className='tiny';l.textContent=label;
     const v=document.createElement('div');v.className='n';v.textContent=value;
     const foot=document.createElement('div');foot.className='sub';foot.textContent=info;
     k.append(l,v,foot);m.appendChild(k);}
  const observedDates=c.snapshots.map(s=>s[0]);
  const first=observedDates[0],last=observedDates.at(-1);
  const sampleMap=new Map(c.snapshots.map(s=>[s[0],s]));
  const dateRange=[];for(let t=new Date(first+'T12:00:00Z');t<=new Date(last+'T12:00:00Z');t.setUTCDate(t.getUTCDate()+1))dateRange.push(t.toISOString().slice(0,10));
  const vdates=Object.keys(c.daily_views).sort();const avg=rollingMean7(c.daily_views);
  const pub=c.publications.filter(p=>p.day>=first&&p.day<=last);
  const shapes=[...new Set(pub.map(p=>p.day))].map(d=>({type:'line',xref:'x',yref:'paper',x0:d,x1:d,y0:0,y1:1,line:{color:'#ffbd65',width:1,dash:'dot'}}));
  Plotly.react('dailyPlot',[
    {x:vdates,y:vdates.map(d=>c.daily_views[d]),type:'bar',name:'Nowe wyświetlenia / dzień',marker:{color:'#38dbc2'},opacity:.82,
      hovertemplate:'%{x}<br>%{y:,.0f} wyświetleń<extra></extra>'},
    {x:vdates,y:avg,type:'scatter',mode:'lines',name:'Średnia 7 dni',line:{color:'#69b3ff',width:3},connectgaps:false,
      hovertemplate:'%{x}<br>%{y:,.0f} wyświetleń / dzień<extra></extra>'}
  ],{...theme,height:450,xaxis:{...theme.xaxis,range:[first,last]},yaxis:{...theme.yaxis,title:'Przyrost wyświetleń / dzień',rangemode:'tozero'},shapes,
    annotations:vdates.length?[]:[{text:'Pierwszy przyrost będzie widoczny po dwóch kolejnych dniach pomiarów',xref:'paper',yref:'paper',x:.5,y:.5,showarrow:false,font:{color:'#bbcee0'}}]},conf);
  Plotly.react('subsPlot',[{x:dateRange,y:dateRange.map(d=>sampleMap.get(d)?.[1]??null),type:'scatter',mode:'lines+markers',connectgaps:false,
    name:'Subskrybenci',line:{color:'#69b3ff',width:3},marker:{size:5},
    hovertemplate:'%{x}<br>%{y:,.0f} subskrybentów<extra></extra>'}],
    {...theme,height:375,showlegend:false,xaxis:{...theme.xaxis,range:[first,last]},yaxis:{...theme.yaxis,title:'Liczba subskrybentów'}},conf);
  Plotly.react('totalViewsPlot',[{x:dateRange,y:dateRange.map(d=>sampleMap.get(d)?.[2]??null),type:'scatter',mode:'lines+markers',connectgaps:false,
    name:'Wyświetlenia kanału łącznie',line:{color:'#38dbc2',width:2.6},marker:{size:4},
    hovertemplate:'%{x}<br>%{y:,.0f} wyświetleń<extra></extra>'}],
    {...theme,height:340,showlegend:false,xaxis:{...theme.xaxis,range:[first,last]},yaxis:{...theme.yaxis,title:'Wyświetlenia narastająco'}},conf);
  const od=Object.keys(c.old_video_views).sort();
  Plotly.react('oldPlot',[{x:od,y:od.map(d=>c.old_video_views[d]),type:'bar',marker:{color:'#58bdf0'},name:'Wyświetlenia starszych'}],
    {...theme,height:325,xaxis:{...theme.xaxis,range:[first,last]},yaxis:{...theme.yaxis,title:'Przyrost wyświetleń',rangemode:'tozero'},showlegend:false},conf);
  const ids=Object.keys(c.interest_v42).sort();
  Plotly.react('indexPlot',[{x:ids,y:ids.map(d=>c.interest_v42[d]),type:'scatter',mode:'lines+markers',line:{color:'#f9ba62',width:3},name:'Indeks kanału'},
    {x:[first,last],y:[100,100],type:'scatter',mode:'lines',line:{color:'#7a90aa',width:1,dash:'dash'},name:'Poziom typowy'}],
    {...theme,height:325,xaxis:{...theme.xaxis,range:[first,last]},yaxis:{...theme.yaxis,title:'Względne zainteresowanie (100 = typowo)',rangemode:'tozero'}},conf);
  const body=$('rows');body.innerHTML='';for(const r of [...c.snapshots].reverse().slice(0,120)){
    const day=r[0];const tr=document.createElement('tr');
    for(const val of [day,fmt(r[1]),cd(c.daily_subscribers[day]),fmt(c.daily_views[day]),fmt(c.old_video_views[day]),formatIndex(c.interest_v42[day])]){
      const cell=document.createElement('td');cell.textContent=val;tr.appendChild(cell)}body.append(tr)};
  const pick=$('videoPicker');pick.innerHTML='';for(const v of c.videos){const opt=document.createElement('option');opt.value=v.id;opt.textContent=v.title.slice(0,115)+' ('+fmt(v.views)+' wyśw.)';pick.appendChild(opt)}
  const plotVideo=()=>{const vid=c.videos.find(v=>v.id===pick.value);const rows=vid?.samples||[];
    Plotly.react('videoPlot',[{x:days(rows),y:rows.map(r=>r[1]),type:'scatter',mode:'lines+markers',line:{color:'#55a5ff',width:3},name:'Wyświetlenia narastająco'}],
    {...theme,height:345,showlegend:false,yaxis:{...theme.yaxis,title:'Wyświetlenia filmu'},annotations:rows.length?[]:[{text:'Brak historii odczytów dla tego filmu',xref:'paper',yref:'paper',x:.5,y:.5,showarrow:false,font:{color:'#9bb2d0'}}]},conf)};
  pick.onchange=plotVideo;plotVideo();
}
function sevenDaySubs(c,d){
  if(!d)return null;const a=c.snapshots.find(r=>r[0]===d);
  const old=new Date(d+'T12:00:00Z');old.setUTCDate(old.getUTCDate()-7);
  const b=c.snapshots.find(r=>r[0]===old.toISOString().slice(0,10));
  return a&&b?b[1]:null;
}
// end 4.2 view logic

 drawCards();draw();drawCompare();drawArchiveCompare();drawMarket();drawMonthlyMarket();})();</script></body></html>'''
    page=template.replace("__PLOTLY_JS__",get_plotlyjs()).replace("__DATA_JSON__",payload).replace("__MARKET_JSON__",market_payload).replace("__MONTHLY_JSON__",monthly_payload)
    output=output or ROOT/"index.html"
    output.write_text(page,encoding="utf-8")
    all_export(db_path)
    print(f"[OK] Wygenerowano dashboard dla {len(items)} kanałów: {output}")


def main() -> None:
    parser=argparse.ArgumentParser(description="BTC Audience Monitor 4.2 — indeks Polska/Świat i analizy kanałów")
    parser.add_argument("--render",action="store_true",help="Tylko wygeneruj dashboard na podstawie bazy")
    parser.add_argument("--collect",action="store_true",help="Odczytaj dane YouTube i wygeneruj dashboard")
    args=parser.parse_args()
    try:
        if not args.render:
            collect_all()
        render_portal()
    except (OSError,RuntimeError,ValueError,sqlite3.Error) as exc:
        print("BŁĄD:",exc,file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
