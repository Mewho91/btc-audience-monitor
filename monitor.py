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
from cycle_module import collect_cycle, cycle_data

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
            output.append({
                "id": id_, "title":channel["title"], "url":channel["channel_url"], "group":channel["region"],
                "subscribers":latest["subscriber_count"], "total_views": latest.get("view_count"),
                "updated":latest["checked_at_utc"], "sample_count":len(samples),
                "snapshots":[[s["local_date"],s["subscriber_count"],s.get("view_count")] for s in samples],
                "daily_subscribers":subscriber_delta, "daily_views":views_delta,
                "old_video_views":old_views, "attention":attention,
                "interest_v42":interest_v42, "interest_views_v42":interest_views_v42,
                "interest_subs_v42":interest_subs_v42, "interest_quality_v42":interest_quality_v42,
                "publications":[{"day":datetime.fromisoformat(v["published_at_utc"]).astimezone(TZ).date().isoformat(),
                                 "title":v["title"],"id":v["video_id"]} for v in videos],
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



# Public Pages must never contain a copy of the owner's unencrypted indicator logic.
# Full dashboard HTML is generated in memory and encrypted BEFORE index.html is written.
def encrypt_owner_html(private_html: str, password: str) -> dict:
    """AES-256-GCM with a new random nonce/salt each render; derive key with PBKDF2-SHA256.

    Node.js is already present on GitHub-hosted Actions runners. This avoids introducing
    a new Python dependency into the existing data-collection workflow.
    """
    import subprocess
    if len(password) < 16:
        raise ValueError('DASHBOARD_PASSWORD musi mieć co najmniej 16 znaków. Wybierz mocne unikatowe hasło.')
    node_program = r"""
const crypto=require('node:crypto');
const password=process.env.DASHBOARD_PASSWORD;
const salt=crypto.randomBytes(16), iv=crypto.randomBytes(12);
const key=crypto.pbkdf2Sync(Buffer.from(password,'utf8'),salt,600000,32,'sha256');
const cipher=crypto.createCipheriv('aes-256-gcm',key,iv);
const chunks=[];
process.stdin.on('data',x=>chunks.push(x));
process.stdin.on('end',()=>{
  const input=Buffer.concat(chunks);
  const encrypted=Buffer.concat([cipher.update(input),cipher.final(),cipher.getAuthTag()]);
  process.stdout.write(JSON.stringify({version:1,iterations:600000,
    salt:salt.toString('base64'),iv:iv.toString('base64'),
    ciphertext:encrypted.toString('base64')}));
});
"""
    env=dict(os.environ)
    env['DASHBOARD_PASSWORD']=password
    try:
        result=subprocess.run(['node','-e',node_program],input=private_html.encode('utf-8'),
                              capture_output=True,env=env,check=True,timeout=120)
    except (OSError,subprocess.CalledProcessError,subprocess.TimeoutExpired) as exc:
        # Fail closed. Never fall back to writing plaintext private dashboard to Pages.
        raise RuntimeError('Nie udało się zaszyfrować prywatnego panelu; publikacja została przerwana.') from exc
    return json.loads(result.stdout)


def render_public_site(cycle: dict,items: list, market: list, vault: dict | None) -> str:
    """Public dashboard with aggregate index and history ONLY, never per-indicator scores, weights or thresholds."""
    spot=cycle.get('spot') or {}
    latest=cycle.get('latest') or {}
    if not isinstance(spot,dict): spot={}
    if not isinstance(latest,dict): latest={}
    btc_history=cycle.get('history') or []
    prices=[]
    for r in btc_history[-730:]:
        if isinstance(r,dict) and isinstance(r.get('price'),(int,float)) and r.get('date'):
            prices.append({'date':r['date'],'value':round(r['price'],2)})
    # Publish ONLY aggregate cycle points deliberately approved for public view.
    # Never publish the nested scores/weights, individual indicators, target bands or parameters.
    composite_history=[]
    for r in btc_history[-1500:]:
        if not isinstance(r,dict) or not r.get('date'):
            continue
        full=r.get('composite')
        partial=r.get('composite_partial')
        price=r.get('price')
        if not any(isinstance(v,(int,float)) and not isinstance(v,bool) for v in (full,partial)):
            continue
        composite_history.append({'date':r['date'],
            'full':round(full,3) if isinstance(full,(int,float)) and not isinstance(full,bool) else None,
            'partial':round(partial,3) if isinstance(partial,(int,float)) and not isinstance(partial,bool) else None,
            'price':round(price,2) if isinstance(price,(int,float)) and not isinstance(price,bool) else None})
    index_value=latest.get('composite_display')
    index_full=latest.get('composite') is not None
    public_index={
        'value':round(index_value,1) if isinstance(index_value,(int,float)) and not isinstance(index_value,bool) else None,
        'date':latest.get('date'),
        'full':index_full,
        'coverage':latest.get('coverage') if isinstance(latest.get('coverage'),int) else None,
    }
    fear=cycle.get('fear') or {}
    etf=cycle.get('etf') or {}
    if not isinstance(fear,dict): fear={}
    if not isinstance(etf,dict): etf={}
    halving=cycle.get('halving') or {}
    if not isinstance(halving,dict): halving={}
    public={
        'spot':{'value':spot.get('value') if spot else latest.get('price'),'date':spot.get('date')},
        'halving':{'value':halving.get('value'),'date':halving.get('date')},
        'fear':{'value':fear.get('value'),'date':fear.get('date')},
        'prices':prices,
        'bear_index':public_index,
        'bear_history':composite_history,
        'market':[{'date':m.get('date'),'pl':m.get('pl'),'world':m.get('world')} for m in market[-365:]],
        'channels':[{'title':str(o.get('title','')),'group':str(o.get('group',''))} for o in items],
        'etf':{'flow7_usd':etf.get('flow7_usd'),'flow21_usd':etf.get('flow21_usd'),'last_date':etf.get('last_date')},
    }
    def safe(x):
        return json.dumps(x,ensure_ascii=False,separators=(',',':')).replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
    public_json=safe(public)
    vault_json=safe(vault)
    # No portion of the private HTML, including labels and explanatory text,
    # is placed in the public template outside the authenticated ciphertext.
    template=r"""<!doctype html>
<html lang="pl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crypto Cycle Monitor · widok publiczny</title>
<meta name="robots" content="noindex,nofollow">
<style>
:root{color-scheme:dark;--base:#07111d;--pane:#101e31;--stroke:#294159;--white:#edf5ff;--muted:#91a9c5;--gold:#ffbf65;--blue:#6aaaff}
*{box-sizing:border-box}body{margin:0;background:#07111d;color:var(--white);font:14px Inter,Segoe UI,Arial,sans-serif}
a{color:#8ac2ff}button,input{font:inherit}button{cursor:pointer}button:focus-visible,input:focus-visible{outline:2px solid #6aaaff;outline-offset:3px}
.wrap{max-width:1230px;padding:24px 23px 65px;margin:auto}.header{display:flex;align-items:center;gap:14px;flex-wrap:wrap;border-bottom:1px solid #294159;padding-bottom:19px}
.brand{display:flex;align-items:center;gap:11px;flex:1}.coin{display:grid;place-items:center;width:47px;height:47px;background:linear-gradient(135deg,#ffd079,#f09b31);color:#322417;border-radius:12px;font-size:30px;font-weight:800}
h1{font-size:23px;margin:0}h2{font-size:19px;margin:0 0 10px}.muted{color:var(--muted);font-size:12px;line-height:1.55}.gold{color:var(--gold)}
.btn{background:#234e77;border:1px solid #4d86ad;color:white;padding:11px 15px;border-radius:9px;font-weight:700}.btn:hover{background:#32608d}.smalltitle{font-size:11px;letter-spacing:1px;text-transform:uppercase;color:#7e9cbb;margin:25px 0 12px;font-weight:800}
.cards{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:13px}.card{background:linear-gradient(145deg,#132b44,#0e2033);border:1px solid #294159;border-radius:13px;padding:17px;min-width:0}
.card strong{display:block;font-size:25px;margin:10px 0 4px;overflow-wrap:anywhere}.fearring{display:grid;place-items:center;position:relative;width:102px;height:102px;border-radius:50%;margin:12px auto 8px;background:conic-gradient(from -90deg,#2c4b5e 0% 100%)}.fearring:before{content:"";position:absolute;inset:12px;background:#102338;border-radius:50%}.fearring strong{position:relative;z-index:1;font-size:22px;margin:0}.card h3{margin:0;font-size:11px;text-transform:uppercase;letter-spacing:.5px;color:#90b0ca}
.three{grid-template-columns:repeat(3,minmax(0,1fr))}.panel{background:linear-gradient(145deg,#12273d,#0c1c2e);border:1px solid #294159;border-radius:14px;padding:21px;margin-top:17px}
.chart{display:block;width:100%;height:auto;max-height:300px;aspect-ratio:3/1;min-height:180px;background:#0b1c2b;border-radius:9px}
.legend{display:flex;gap:16px;flex-wrap:wrap;font-size:12px;color:#b1ccdf;margin-top:10px}.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:5px}
.indexring{display:grid;place-items:center;position:relative;width:126px;height:126px;border-radius:50%;margin:12px auto 10px;background:conic-gradient(from -90deg,#22ce91 0% 0%,#284b40 0% 100%)}.indexring:before{content:"";position:absolute;inset:15px;background:#08241f;border-radius:50%;border:1px solid #32664d}.indexring strong{position:relative;z-index:1;font-size:30px;color:#7ce6b6;margin:0}.indexring small{position:absolute;z-index:1;top:82px;font-size:11px;color:#b1dbc8}
.index-card{text-align:center;border-color:#326956;background:radial-gradient(ellipse at 50% 15%,#174939,#102c2b 68%,#101e31)}.index-caption{font-size:11px;color:#bde2ce;line-height:1.55}.index-card h3{color:#d5ffe8}.index-card .hint{color:#b4d7c6}
.bear-chart{min-height:235px;max-height:360px;aspect-ratio:3/1}.tip-bear{background:#080c12!important;border:1px solid #546a7a!important;box-shadow:0 10px 24px rgba(0,0,0,.7)!important;color:#fff!important;padding:12px 15px!important;min-width:212px;font-size:14px!important;line-height:1.65!important;border-radius:8px!important}.tip-date{color:#cad9e8;font-size:12px;font-weight:650}.tip-index{color:#ffffff;font-weight:750}.tip-price{color:#ffca68;font-weight:750}.tip-kind{color:#a7bac9;font-size:11px}.range-choice{display:flex;align-items:center;gap:7px;flex-wrap:wrap;margin-top:10px}.range-choice button{background:#102a40;color:#bbd1e5;border:1px solid #31516b;border-radius:7px;padding:5px 9px;font-size:12px}.range-choice button.active{border-color:#d6a858;background:#29445a;color:#fff}
.pill{display:inline-block;border:1px solid #35617d;background:#132941;border-radius:8px;padding:6px 9px;color:#9ebbd6;font-size:11px}
.private-panel{border-color:#3a7768;background:radial-gradient(ellipse at 70% 0%,#174939,#101e31 80%)}.private-panel p{max-width:720px;color:#bcd8d0;line-height:1.7}
.input{max-width:420px;width:100%;padding:12px 13px;border-radius:9px;border:1px solid #497363;background:#061b1b;color:white;margin-right:8px}
form{display:flex;gap:9px;flex-wrap:wrap;align-items:center}.warn{color:#f7d199;font-size:12px;line-height:1.5}.footer{margin-top:24px;color:#89a7bc;font-size:11px;line-height:1.6;border-top:1px solid #294159;padding-top:16px}
#ownerShell{position:fixed;inset:0;background:#07111d;z-index:10;display:none}#ownerReport{border:0;width:100%;height:100%;display:block}
#exitOwner{position:fixed;top:8px;right:10px;z-index:12;background:#152f36;color:#d4f7e9;border:1px solid #42785e;border-radius:8px;font-size:11px;padding:8px 11px}
#tooltip{position:fixed;pointer-events:none;display:none;background:#102d43;border:1px solid #416783;padding:8px 11px;border-radius:7px;z-index:5;font-size:12px;color:#e3f7ff}
@media(max-width:900px){.cards{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:600px){.wrap{padding:16px 10px 40px}.cards,.three{grid-template-columns:1fr}.header{align-items:flex-start}h1{font-size:19px}.chart{min-height:145px}}
</style></head>
<body><div id="publicShell" class="wrap">
<header class="header"><div class="brand"><div class="coin">₿</div><div><h1>CRYPTO CYCLE MONITOR</h1><div class="muted">Widok publiczny · 4.5.7</div></div></div><a class="btn" href="#owner">🔒 Prywatna analiza</a></header>
<div class="smalltitle">Bitcoin · dane rynkowe</div>
<div class="cards">
<div class="card"><h3>Cena BTC / USD</h3><strong class="gold" id="price">—</strong><span class="muted" id="priceDate">Odczyt rynkowy</span></div>
<div class="card"><h3>Do halvingu</h3><strong id="halving">—</strong><span class="muted">Prognoza na podstawie bloków</span></div>
<div class="card"><h3>Fear &amp; Greed</h3><div class="fearring" id="fearRing"><strong id="fear">—</strong></div><span class="muted" id="fearDate">Nastroje rynkowe</span></div>
<div class="card"><h3>Trend kapitału ETF</h3><strong id="etf7">—</strong><span class="muted" id="etfDate">Przepływ netto · 7 sesji</span></div>
</div>
<div class="smalltitle">Historia</div>
<section class="panel"><h2>Cena Bitcoin</h2><p class="muted">Historyczne dzienne ceny BTC (USD). Najedź na linię, aby zobaczyć wartość.</p><svg class="chart" id="pricePlot" role="img" aria-label="Historyczna cena BTC" viewBox="0 0 960 300" preserveAspectRatio="none"></svg></section>
<section class="panel" id="publicBearHistory"><h2>Historia łącznego indeksu bessy</h2><p class="muted">Publiczny wynik zbiorczy (0–100), bez ujawniania progów i wag. Najedź na linię, aby porównać indeks z historyczną ceną BTC z tego samego dnia.</p><svg class="chart bear-chart" id="bearIndexPlot" role="img" aria-label="Historia łącznego indeksu bessy i kurs BTC w podpowiedzi" viewBox="0 0 960 300" preserveAspectRatio="none"></svg><div class="legend"><span><i class="dot" style="background:#ef7783"></i>Indeks pełny (9/9)</span><span><i class="dot" style="background:#c78d9b"></i>Wynik wstępny (zmienne pokrycie)</span></div><div class="range-choice" id="bearHistoryRange" aria-label="Wybierz zakres historii"><span class="muted">Zakres:</span><button type="button" data-days="30">30 dni</button><button type="button" data-days="90">90 dni</button><button type="button" data-days="365">Rok</button><button type="button" data-days="all" class="active">Cały okres</button></div><p class="muted">Indeks nie oznacza prawdopodobieństwa dołka. Wyniki wstępne nie są bezpośrednio porównywalne z pełnymi. Szczegółowa metodologia pozostaje prywatna.</p></section>
<section class="panel"><h2>Zainteresowanie rynkiem · Polska / Świat</h2><p class="muted">Indeksy zainteresowania kanałów YouTube. Poziom 100 oznacza typową aktywność.</p><svg class="chart" id="marketPlot" role="img" aria-label="Indeksy zainteresowania YouTube" viewBox="0 0 960 300" preserveAspectRatio="none"></svg><div class="legend"><span><i class="dot" style="background:#6aaaff"></i>Polska</span><span><i class="dot" style="background:#44d7b6"></i>Świat</span></div></section>
<div class="smalltitle">Moduły platformy</div>
<div class="cards three">
<div class="card"><h3>Hossa</h3><strong style="color:#45ce91">W przygotowaniu</strong><div class="muted">Analiza wskaźników szczytu cyklu</div></div>
<div class="card index-card"><h3>Bessa · indeks dołka BTC</h3><div class="indexring" id="publicIndexRing"><strong id="publicIndexValue">—</strong><small>/ 100 punktów</small></div><div class="index-caption" id="publicIndexStatus">Oczekiwanie na wynik indeksu</div><div class="muted" id="publicIndexDate">Szczegółowy ranking dostępny po odblokowaniu</div></div>
<div class="card"><h3>Zainteresowanie rynkiem</h3><strong style="font-size:20px;color:#6aaaff" id="channelCount">—</strong><div class="muted">Monitorowane kanały YouTube</div></div>
</div>
<section class="panel private-panel" id="owner"><h2>🔒 Panel właściciela</h2><p>Szczegółowy ranking wskaźników, ich poziomy, progi, wagi i metodyka są chronione hasłem. Zbiorczy indeks bessy i jego historia są widoczne publicznie.</p>
<form id="unlockForm"><input class="input" type="password" id="password" placeholder="Hasło właściciela" autocomplete="off" required aria-label="Hasło do prywatnej analizy"><button class="btn" type="submit">Otwórz prywatny panel</button></form>
<div class="warn" role="status" id="unlockStatus" style="margin-top:12px"></div>
</section>
<div class="footer">Crypto Cycle Monitor · informacje publiczne mają charakter analityczny, nie stanowią rekomendacji transakcyjnych. Prywatna analiza jest szyfrowana i odblokowywana lokalnie w przeglądarce.</div>
</div>
<div id="ownerShell"><button id="exitOwner" type="button">🔒 Zamknij panel prywatny</button><iframe id="ownerReport" title="Crypto Cycle Monitor — panel prywatny"></iframe></div>
<div id="tooltip"></div>
<script type="application/json" id="publicData">__PUBLIC_DATA__</script>
<script type="application/json" id="vaultData">__VAULT_DATA__</script>
<script>
(()=>{'use strict';
const data=JSON.parse(document.getElementById('publicData').textContent);
const vault=JSON.parse(document.getElementById('vaultData').textContent);
const fmt=v=>Number.isFinite(v)?new Intl.NumberFormat('pl-PL',{maximumFractionDigits:0}).format(v):'—';
const spot=data.spot||{},fear=data.fear||{},etf=data.etf||{};
document.getElementById('price').textContent=Number.isFinite(spot.value)?fmt(spot.value)+' $':'—';
document.getElementById('priceDate').textContent=spot.date||'Brak odczytu';
document.getElementById('halving').textContent=Number.isFinite(data.halving?.value)?fmt(data.halving.value)+' dni':'—';
document.getElementById('fear').textContent=Number.isFinite(fear.value)?fmt(fear.value)+' / 100':'—';
document.getElementById('fearDate').textContent=fear.date||'Brak odczytu';if(Number.isFinite(fear.value)){const q=Math.min(100,Math.max(0,fear.value)),c=q<25?'#dc5c64':q<45?'#e7a34e':q<55?'#dccd76':q<75?'#78c18a':'#28c994';document.getElementById('fearRing').style.background=`conic-gradient(from -90deg,${c} 0% ${q}%,#2c4b5e ${q}% 100%)`;}
document.getElementById('etf7').textContent=Number.isFinite(etf.flow7_usd)?fmt(etf.flow7_usd/1000000)+' mln USD':'—';
document.getElementById('etfDate').textContent=etf.last_date||'Oczekiwanie na dane';
document.getElementById('channelCount').textContent=(data.channels||[]).length+' kanałów';
const publicIndex=data.bear_index||{};
if(Number.isFinite(publicIndex.value)){
 const n=Math.max(0,Math.min(100,publicIndex.value));
 document.getElementById('publicIndexRing').style.background=`conic-gradient(from -90deg,#37d69c 0% ${n}%,#284b40 ${n}% 100%)`;
 document.getElementById('publicIndexValue').textContent=fmt(n);
 document.getElementById('publicIndexStatus').textContent=publicIndex.full?'Wynik pełny 9/9':`Wynik WSTĘPNY · pokrycie ${publicIndex.coverage??'—'}/9`;
 document.getElementById('publicIndexDate').textContent='Odczyt '+(publicIndex.date||'—')+' · szczegóły metodologii prywatne';
}
const tooltip=document.getElementById('tooltip');
function drawSvg(svgId,series){
 const svg=document.getElementById(svgId),w=960,h=300,p=32;
 const all=series.flatMap(s=>s.values.filter(x=>x&&Number.isFinite(x.value)&&x.date));
 if(!all.length){svg.innerHTML='<text x="45" y="150" fill="#91a9c5" font-size="22">Oczekiwanie na dane</text>';return;}
 const dates=[...new Set(all.map(x=>x.date))].sort(), xs=new Map(dates.map((date,i)=>[date,p+i*(w-2*p)/Math.max(1,dates.length-1)]));
 const values=all.map(x=>x.value),lo=Math.min(...values),hi=Math.max(...values),delta=Math.max(1e-8,hi-lo);
 const Y=v=>p+(h-2*p)*(1-(v-lo)/delta);
 let str=''; for(let i=0;i<5;i++){const y=p+i*(h-2*p)/4;str+=`<line x1="${p}" y1="${y}" x2="${w-p}" y2="${y}" stroke="#24415a" stroke-width="1"/><text x="5" y="${y+4}" font-size="12" fill="#86a5bd">${fmt(hi-i*delta/4)}</text>`;}
 for(const serie of series){const coords=serie.values.filter(x=>x&&Number.isFinite(x.value)&&x.date).map(x=>`${xs.get(x.date).toFixed(1)},${Y(x.value).toFixed(1)}`).join(' ');if(coords)str+=`<polyline fill="none" stroke="${serie.color}" stroke-width="2.7" points="${coords}"/>`;}
 str+=`<text x="${p}" y="${h-5}" font-size="12" fill="#86a5bd">${dates[0]}</text><text x="${w-p}" y="${h-5}" font-size="12" text-anchor="end" fill="#86a5bd">${dates[dates.length-1]}</text>`;
 svg.innerHTML=str;
 svg.addEventListener('pointermove',ev=>{const rect=svg.getBoundingClientRect();const at=Math.round((Math.min(1,Math.max(0,(ev.clientX-rect.left)/rect.width))*(w)-p)/(w-2*p)*(dates.length-1));const dt=dates[Math.min(dates.length-1,Math.max(0,at))];let body=dt;for(const s of series){const val=s.values.find(v=>v.date===dt);if(val&&Number.isFinite(val.value))body+=' · '+s.label+': '+fmt(val.value);}
 tooltip.textContent=body;tooltip.style.display='block';tooltip.style.left=Math.min(window.innerWidth-220,ev.clientX+10)+'px';tooltip.style.top=(ev.clientY+12)+'px';});
 svg.addEventListener('pointerleave',()=>tooltip.style.display='none');
}
drawSvg('pricePlot',[{label:'BTC',color:'#ffbf65',values:data.prices||[]}]);
drawSvg('marketPlot',[{label:'PL',color:'#6aaaff',values:(data.market||[]).map(r=>({date:r.date,value:r.pl}))},{label:'Świat',color:'#44d7b6',values:(data.market||[]).map(r=>({date:r.date,value:r.world}))}]);

// Readable public overview: only the aggregate historical score and matching BTC close.
// This chart contains NO constituent scores, proprietary bands, weights or formulas.
let bearHistoryRange='all';
const allBearPoints=(data.bear_history||[]).filter(r=>r&&/^\d{4}-\d{2}-\d{2}$/.test(r.date)&&
  (Number.isFinite(r.full)||Number.isFinite(r.partial))).sort((a,b)=>a.date.localeCompare(b.date));
function drawPublicBearHistory(){
 const svg=document.getElementById('bearIndexPlot');
 const w=960,h=300,left=52,right=22,top=20,bottom=37;
 let points=allBearPoints;
 if(bearHistoryRange!=='all'&&points.length){
  const end=Date.parse(points[points.length-1].date+'T00:00:00Z');
  const start=end-(Number(bearHistoryRange)-1)*86400000;
  points=points.filter(r=>Date.parse(r.date+'T00:00:00Z')>=start);
 }
 if(!points.length){svg.innerHTML='<text x="45" y="150" fill="#91a9c5" font-size="20">Oczekiwanie na historię indeksu bessy</text>';return;}
 const start=Date.parse(points[0].date+'T00:00:00Z'),end=Date.parse(points[points.length-1].date+'T00:00:00Z');
 const X=r=>left+((Date.parse(r.date+'T00:00:00Z')-start)/Math.max(1,end-start))*(w-left-right);
 const Y=v=>top+(100-Math.max(0,Math.min(100,v)))/100*(h-top-bottom);
 let drawing='';
 for(let t=0;t<=100;t+=25){const y=Y(t);drawing+=`<line x1="${left}" x2="${w-right}" y1="${y}" y2="${y}" stroke="#273c53" stroke-width="1"/><text x="${left-9}" y="${y+4}" text-anchor="end" font-size="12" fill="#9ab4c9">${t}</text>`;}
 const drawSeries=(key,color,width,dash)=>{
  const avail=points.filter(r=>Number.isFinite(r[key]));
  if(avail.length===1){const a=avail[0];return `<circle cx="${X(a).toFixed(2)}" cy="${Y(a[key]).toFixed(2)}" r="3" fill="${color}"/>`;}
  if(!avail.length)return '';
  const path=avail.map((r,i)=>`${i?'L':'M'}${X(r).toFixed(2)},${Y(r[key]).toFixed(2)}`).join(' ');
  return `<path d="${path}" fill="none" stroke="${color}" stroke-width="${width}" ${dash?'stroke-dasharray="6 5"':''} stroke-linejoin="round" stroke-linecap="round"/>`;
 };
 drawing+=drawSeries('partial','#bd8796',1.8,true);
 drawing+=drawSeries('full','#ef7783',3,false);
 drawing+=`<text x="${left}" y="${h-10}" font-size="12" fill="#9ab4c9">${points[0].date}</text><text x="${w-right}" y="${h-10}" text-anchor="end" font-size="12" fill="#9ab4c9">${points[points.length-1].date}</text>`;
 drawing+=`<line id="bearHoverLine" x1="0" x2="0" y1="${top}" y2="${h-bottom}" stroke="#d7dee5" stroke-width="1" stroke-dasharray="3 4" style="display:none"/>`;
 svg.innerHTML=drawing;
 const hoverline=document.getElementById('bearHoverLine');
 const tip=document.getElementById('tooltip');
 svg.onpointermove=event=>{
  const box=svg.getBoundingClientRect();
  const cx=left+(event.clientX-box.left)/Math.max(1,box.width)*(w);
  // Binary search for nearest available observation by its date position.
  let lo=0,hi=points.length;
  while(lo<hi){const mid=(lo+hi)>>1;if(X(points[mid])<cx)lo=mid+1;else hi=mid;}
  const index=Math.max(0,Math.min(points.length-1,lo));
  const prev=Math.max(0,index-1),chosen=(Math.abs(X(points[prev])-cx)<Math.abs(X(points[index])-cx)?points[prev]:points[index]);
  const val=Number.isFinite(chosen.full)?chosen.full:chosen.partial;
  const kind=Number.isFinite(chosen.full)?'Indeks pełny (9/9)':'Indeks wstępny';
  const price=Number.isFinite(chosen.price)?new Intl.NumberFormat('pl-PL',{minimumFractionDigits:2,maximumFractionDigits:2}).format(chosen.price)+' USD':'brak danych';
  tip.replaceChildren();tip.classList.add('tip-bear');
  const make=(classname,value)=>{const div=document.createElement('div');div.className=classname;div.textContent=value;tip.appendChild(div);};
  make('tip-date',chosen.date);
  make('tip-kind',kind);
  make('tip-index','Indeks dołka: '+new Intl.NumberFormat('pl-PL',{minimumFractionDigits:1,maximumFractionDigits:1}).format(val)+' / 100');
  make('tip-price','Cena BTC: '+price);
  tip.style.display='block';
  tip.style.left=Math.max(8,Math.min(window.innerWidth-255,event.clientX+14))+'px';
  tip.style.top=Math.max(8,Math.min(window.innerHeight-118,event.clientY+14))+'px';
  hoverline.setAttribute('x1',X(chosen).toFixed(2));hoverline.setAttribute('x2',X(chosen).toFixed(2));hoverline.style.display='';
 };
 svg.onpointerleave=()=>{tip.style.display='none';tip.classList.remove('tip-bear');hoverline.style.display='none';};
}
for(const btn of document.querySelectorAll('#bearHistoryRange button')){
 btn.addEventListener('click',()=>{bearHistoryRange=btn.dataset.days;
  for(const other of document.querySelectorAll('#bearHistoryRange button'))other.classList.toggle('active',other===btn);
  const tip=document.getElementById('tooltip');tip.style.display='none';tip.classList.remove('tip-bear');
  drawPublicBearHistory();});
}
drawPublicBearHistory();
function fromB64(s){const str=atob(s),arr=new Uint8Array(str.length);for(let i=0;i<str.length;i++)arr[i]=str.charCodeAt(i);return arr;}
document.getElementById('unlockForm').addEventListener('submit',async e=>{
 e.preventDefault(); const input=document.getElementById('password'),password=input.value,status=document.getElementById('unlockStatus');input.value='';
 if(!vault){status.textContent='Prywatny panel nie jest jeszcze skonfigurowany. Właściciel musi ustawić sekret w GitHub Actions.';return;}
 status.textContent='Odszyfrowywanie…';
 try{
   const pwBytes=new TextEncoder().encode(password);
   const imported=await crypto.subtle.importKey('raw',pwBytes,{name:'PBKDF2'},false,['deriveKey']);
   const key=await crypto.subtle.deriveKey({name:'PBKDF2',salt:fromB64(vault.salt),iterations:vault.iterations,hash:'SHA-256'},imported,{name:'AES-GCM',length:256},false,['decrypt']);
   const plain=await crypto.subtle.decrypt({name:'AES-GCM',iv:fromB64(vault.iv)},key,fromB64(vault.ciphertext));
   const html=new TextDecoder('utf-8',{fatal:true}).decode(plain);
   document.getElementById('ownerReport').srcdoc=html;
   document.getElementById('ownerShell').style.display='block';
   document.getElementById('publicShell').style.display='none';
   status.textContent='';
 }catch(error){status.textContent='Nieprawidłowe hasło lub uszkodzone dane prywatnego panelu.';}
});
document.getElementById('exitOwner').addEventListener('click',()=>location.reload());
})();
</script></body></html>"""
    return template.replace('__PUBLIC_DATA__',public_json).replace('__VAULT_DATA__',vault_json)

def render_portal(db_path: Path = DB_PATH, output: Path | None = None) -> None:
    """Produce self-contained, offline-first dashboard; no database mutation."""
    from plotly.offline import get_plotlyjs
    items = portfolio(db_path)
    if not items:
        raise RuntimeError("Brak danych. Uruchom program z --collect.")
    histories = historical_by_handle(db_path)
    for channel in items:
        channel["archive"] = histories.get(archive_handle_for_channel(channel) or "", [])
    market_rows = market_index(items)
    monthly_rows = monthly_market_index(items)
    btc_cycle = cycle_data(db_path)
    def escape_payload(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    template = r'''<!doctype html>
<html lang="pl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crypto Cycle Monitor · Altcoin Season / YouTube</title>
<style>
:root {color-scheme:dark;--base:#07111d;--surface:#101e31;--surface2:#14253b;--stroke:#294159;--white:#edf5ff;--muted:#91a9c5;--blue:#6aaaff;--mint:#44d7b6;--gold:#ffbf65;--purple:#b7a2fa;--red:#f47787}
*{box-sizing:border-box} body{margin:0;background:var(--base);color:var(--white);font-family:Inter,Segoe UI,Arial,sans-serif;font-size:14px}button,select{font:inherit}
a{color:#8ac2ff;text-decoration:none}a:hover{text-decoration:underline}button:focus-visible,select:focus-visible{outline:2px solid #7ac5ff;outline-offset:3px}
.app{display:grid;grid-template-columns:235px minmax(0,1fr);min-height:100vh}.sidebar{background:#0b1828;border-right:1px solid #213952;padding:27px 15px;position:sticky;top:0;height:100vh;overflow-y:auto}.brand{display:flex;align-items:center;gap:12px;padding:3px 7px 25px;border-bottom:1px solid #263d54}.coin{display:grid;place-items:center;width:42px;height:42px;border-radius:12px;background:linear-gradient(145deg,#ffd079,#f09b31);color:#322417;font-size:28px;font-weight:800}.brandname{font-size:14px;letter-spacing:.2px;font-weight:800}.brandsub{color:#9bb4d3;font-size:11px;margin-top:3px}.smalltitle{font-size:10px;font-weight:800;letter-spacing:1.4px;text-transform:uppercase;color:#6789ab;margin:25px 10px 11px}.nav{border:0;width:100%;display:flex;align-items:center;gap:10px;padding:12px;border-radius:9px;color:#a8bed9;background:transparent;text-align:left;cursor:pointer;margin:3px 0}.nav:hover{background:#152a42}.nav.active{color:#f3f8ff;background:#204267;border:1px solid #3c678d}.nav .symbol{font-size:17px;width:22px;text-align:center}.nav.future{opacity:.42;cursor:not-allowed}.nav.future:hover{background:transparent}.nav-note{font-size:11px;color:#728eaa;line-height:1.6;border-top:1px solid #263d54;padding:19px 10px;margin-top:25px}
.main{min-width:0;max-width:1510px;width:100%;padding:29px 35px 70px;margin:auto}.crumb{font-size:12px;color:#8da7c3;margin-bottom:12px}.head{display:flex;gap:20px;align-items:flex-start;justify-content:space-between;margin-bottom:20px}.h1{font-size:clamp(23px,3vw,34px);font-weight:800;letter-spacing:-.7px;margin:0 0 8px}.lede{color:#a7bfdb;line-height:1.6;margin:0;max-width:800px}.status{border:1px solid #31516b;border-radius:9px;background:#102840;padding:10px 13px;color:#a9c9e6;font-size:12px;white-space:nowrap;line-height:1.6}.status.warn{border-color:#a66b36;background:#372617;color:#ffe1b5}
.view{display:none}.view.active{display:block}.summary.four{grid-template-columns:repeat(4,minmax(0,1fr))}.section-h{margin:28px 0 0;font-size:17px}.kpi-accent{border-color:#376759;background:#122d2d}.kpi-red{border-color:#713b49;background:#2c1a28}.kpi-blue{border-color:#345d8b}.kpi-gold{border-color:#735a34}.kpi-button{cursor:pointer;text-align:left;width:100%;color:inherit;font:inherit}.kpi-button:hover{filter:brightness(1.13)}.bearbar{background:#26334a;height:9px;border-radius:20px;overflow:hidden;margin-top:8px}.bearbar span{display:block;height:100%;background:#df6875;border-radius:20px}.signal-tag{color:#5cdea7;font-size:11px;font-weight:600;margin-left:10px}.rankrow{padding:16px 3px;border-bottom:1px solid #2b3c54}.rankhead{display:flex;justify-content:space-between;align-items:center;gap:12px}.rankhead b{font-size:14px}.ranknote{font-size:12px;color:#93acc8;margin-top:6px;line-height:1.55}.toggle{font-size:12px;color:#c6d9e8;cursor:pointer;white-space:nowrap}.toolbar{display:flex;gap:9px;justify-content:space-between;align-items:center;flex-wrap:wrap;margin:15px 0 7px}.pills{display:flex;gap:6px;flex-wrap:wrap}.pill{border:1px solid #35516f;color:#b8d0ea;padding:8px 13px;border-radius:8px;background:#172b44;cursor:pointer}.pill.active{background:#315c89;color:#fff;border-color:#70a5d5}.select{background:#162c45;color:#edf5ff;border:1px solid #35516f;border-radius:9px;padding:10px 12px;max-width:100%;min-width:220px}.hint{font-size:12px;color:var(--muted);line-height:1.65;margin:8px 0}.panel{background:linear-gradient(140deg,#112339,#0e1e30);border:1px solid var(--stroke);border-radius:15px;padding:21px 23px;margin-top:18px;min-width:0}.panel-title{margin:0 0 7px;font-size:18px;font-weight:750}.panel-head{display:flex;justify-content:space-between;gap:16px;flex-wrap:wrap;align-items:center}.plot{width:100%;min-height:360px}.summary{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:13px;margin:22px 0 4px}.kpi{border:1px solid #2e4a63;background:#132a43;border-radius:12px;padding:17px}.kpi .label{font-size:11px;color:#90b0ca;text-transform:uppercase;letter-spacing:.6px}.kpi .value{font-weight:800;font-size:26px;margin:7px 0 3px;font-variant-numeric:tabular-nums}.kpi .desc{font-size:11px;color:#93abc5;line-height:1.5}.two{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}.badge{display:inline-block;color:#dceeff;background:#1a3b59;border:1px solid #396587;border-radius:6px;padding:5px 8px;font-size:11px;white-space:nowrap}.channels{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin:18px 0}.channel-button{background:#122740;border:1px solid #294861;border-radius:10px;color:#dff0ff;padding:13px;text-align:left;cursor:pointer}.channel-button:hover,.channel-button.active{border-color:#6eabec;background:#1a3655}.channel-name{font-weight:700;font-size:14px}.channel-meta{font-size:11px;color:#9bb3cd;margin-top:7px}.tablewrap{overflow:auto;max-height:610px}table{width:100%;border-collapse:collapse;min-width:680px}th,td{text-align:left;padding:12px;border-bottom:1px solid #263f56;white-space:nowrap}th{position:sticky;top:0;background:#1b304a;color:#a9c5e1;font-size:11px;text-transform:uppercase;letter-spacing:.5px}td{font-variant-numeric:tabular-nums}td.num{text-align:right}th.num{text-align:right}.subtle{font-size:12px;color:#91aac5}.footer{font-size:11px;color:#859db8;line-height:1.7;margin-top:30px;border-top:1px solid #263e55;padding-top:16px}.empty{color:#9cb7d3;padding:22px}.mini-row{display:flex;gap:10px;align-items:center;flex-wrap:wrap}.date-tag{font-size:12px;color:#a9c7e4}
.time-counters{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin-top:16px}.time-counter{border:1px solid #34516a;background:#132a43;border-radius:12px;padding:13px 15px;display:flex;flex-direction:column;justify-content:center;min-height:130px}.time-label{font-size:11px;color:#90b0ca;font-weight:600;line-height:1.55}.time-value{font-size:30px;font-weight:800;font-variant-numeric:tabular-nums;color:#edf5ff;margin:8px 0 4px}.time-note{font-size:11px;color:#93abc5;line-height:1.45}
@media(max-width:650px){.time-counters{grid-template-columns:1fr}}
.fear-gauge-card{display:flex;flex-direction:column;justify-content:flex-start;align-items:center;text-align:center;background:linear-gradient(150deg,#142740,#0d2136);border-color:#345d8b;min-height:196px;gap:0}
.fear-gauge-head{align-self:flex-start;text-align:left;width:100%;font-size:11px;color:#90b0ca;text-transform:uppercase;letter-spacing:.6px}
.fear-gauge-svg{width:100%;max-width:205px;height:103px;display:block;margin:4px auto 0}
.fear-gauge-result{font-size:25px;font-weight:800;font-variant-numeric:tabular-nums;line-height:1.04}
.fear-gauge-level{font-size:12px;font-weight:700;line-height:1.45;margin-top:3px}
.fear-gauge-date{font-size:11px;color:#93abc5;margin-top:4px}
/* Bottom-signal strength dial: green describes favorable bottom conditions,
   while the Bessa navigation category remains red. */
.bear-score-layout{display:grid;grid-template-columns:minmax(0,1.3fr) minmax(250px,.7fr);gap:17px;margin:17px 0 16px;align-items:stretch}
.bear-gauge-card{display:flex;flex-direction:column;align-items:center;text-align:center;gap:4px;padding:19px 18px 17px;border-radius:14px;border:1px solid #326956;background:radial-gradient(ellipse at 50% 30%,#174939 0%,#102d2b 48%,#101e31 93%);min-width:0}
.bear-gauge-title{font-size:15px;line-height:1.4;font-weight:800;letter-spacing:.1px;color:#ddffec}
.bear-gauge-sub{font-size:11px;color:#a6d9c4;line-height:1.45}
.bear-gauge-svg{display:block;width:min(254px,100%);height:auto;margin:1px auto 0;overflow:visible}
.bear-gauge-description{font-size:12px;line-height:1.6;color:#c0e0d0;max-width:530px;min-height:36px;margin:0 auto 6px}
.bear-gauge-full{font-size:11px;color:#92cba9;margin:1px 0 3px}
.bear-gauge-prelim{color:#ffd69b;font-weight:750}
.bear-gauge-legend{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:7px;align-self:stretch;margin-top:8px}
.bear-gauge-legend-item{padding:9px 5px;border:1px solid #294f47;border-radius:8px;background:#132b2c;display:flex;align-items:center;justify-content:center;flex-direction:column;gap:5px;line-height:1.3;min-width:0}
.bear-gauge-legend-item.active{border-color:#5de1a6;background:#1a4939;box-shadow:0 0 0 1px #38956b inset}
.bear-gauge-dot{width:13px;height:7px;border-radius:9px;display:inline-block}
.bear-gauge-range{font-size:12px;font-weight:800;color:#e6fff0;font-variant-numeric:tabular-nums}
.bear-gauge-name{font-size:10px;color:#bbd7cb}
.bear-gauge-mini{padding:14px 14px 12px;gap:2px;justify-content:flex-start;min-height:0;cursor:pointer;transition:filter .15s ease,transform .15s ease}
.bear-gauge-mini:hover{filter:brightness(1.05);transform:translateY(-1px)}
.bear-gauge-mini .bear-gauge-title{font-size:13px}
.bear-gauge-mini .bear-gauge-sub{font-size:10px;line-height:1.35}
.bear-gauge-mini-svg{display:block;width:min(156px,100%);height:auto;margin:2px auto 0;overflow:visible}
.bear-gauge-mini-score{font-size:22px;font-weight:800;line-height:1.05;font-variant-numeric:tabular-nums}
.bear-gauge-mini-band{font-size:11px;font-weight:700;line-height:1.35;margin-top:1px}
.bear-gauge-mini-meta{font-size:10px;color:#a6d9c4;line-height:1.45;margin-top:3px}
.bear-gauge-mini-foot{font-size:10px;color:#92cba9;line-height:1.45;margin-top:4px}
.bear-side-kpis{display:grid;grid-template-rows:repeat(2,minmax(0,1fr));gap:12px;min-width:0}
.bear-side-kpis .kpi{display:flex;flex-direction:column;justify-content:center}
@media(max-width:940px){.bear-score-layout{grid-template-columns:1fr}.bear-side-kpis{grid-template-columns:repeat(2,minmax(0,1fr));grid-template-rows:auto}}
@media(max-width:520px){.bear-side-kpis{grid-template-columns:1fr}.bear-gauge-legend{grid-template-columns:repeat(3,minmax(0,1fr))}.bear-gauge-card{padding:16px 10px}}

@media (prefers-reduced-motion:no-preference){.fear-needle{transition:transform .35s ease}}
@media(max-width:1000px){.summary.four{grid-template-columns:repeat(2,minmax(0,1fr))}.app{grid-template-columns:1fr}.sidebar{position:static;height:auto;padding:10px 16px}.brand{padding-bottom:10px}.smalltitle,.nav-note{display:none}.nav-holder{display:flex;flex-wrap:wrap;gap:5px}.nav{width:auto;padding:8px}.nav.future{display:none}.main{padding:20px 14px 40px}}@media(max-width:650px){.summary.four{grid-template-columns:repeat(2,minmax(0,1fr))}.head{flex-direction:column}.summary,.two,.channels{grid-template-columns:1fr}.panel{padding:14px 9px}.main{padding:17px 9px}.h1{font-size:24px}.status{white-space:normal}}
</style><script>__PLOTLY_JS__</script></head>
<body><div class="app">
<aside class="sidebar">
  <div class="brand"><div class="coin">₿</div><div><div class="brandname">CRYPTO CYCLE</div><div class="brandsub">MONITOR <span style="color:var(--gold)">· 4.5.7</span></div></div></div>
  <div class="smalltitle">Centrum cyklu</div>
  <div class="nav-holder"><button class="nav active" data-view="home"><span class="symbol">◫</span> Pulpit główny</button><button class="nav" data-view="bear"><span class="symbol">↘</span> Bessa · ranking dołka</button><button class="nav" data-view="etf"><span class="symbol">▥</span> ETF · trend kapitału</button></div>
  <div class="smalltitle">Altcoin Season</div>
  <div class="nav-holder"><button class="nav" data-view="dashboard"><span class="symbol">◉</span> Zainteresowanie rynkiem</button><button class="nav" data-view="channels"><span class="symbol">◉</span> Kanały YouTube</button><button class="nav" data-view="history"><span class="symbol">▥</span> Historia 12 miesięcy</button><button class="nav" data-view="ranking"><span class="symbol">▤</span> Ranking kanałów</button></div>
  <div class="smalltitle">Przyszłe moduły</div><button class="nav future" disabled><span class="symbol">↗</span> Wskaźniki hossowe</button>
  <div class="nav-note">Źródło bieżące: YouTube Data API.<br>Odczyt zaplanowany codziennie przez GitHub Actions. Indeks jest eksperymentalny.</div>
</aside>
<main class="main">
  <div class="crumb">Crypto Cycle Monitor / <span id="crumbPage">Pulpit cyklu</span></div>
  <div class="head"><div><h1 class="h1" id="pageTitle">Przegląd cyklu Bitcoin</h1><p class="lede" id="pageDesc">Sytuacja rynkowa, poszukiwanie dołka bessy i zainteresowanie kryptowalutami.</p></div><div class="status" id="freshness">Sprawdzam datę ostatnich pomiarów…</div></div>
  <section id="home" class="view active">
    <div class="summary four" id="homeFacts"></div>
    <h2 class="section-h">Trzy obszary rynku</h2>
    <div class="summary" id="homeAreas"></div>
    <section class="panel"><div class="panel-head"><h2 class="panel-title">Historia ceny BTC</h2><span class="badge">BTC / USD</span></div>
      <p class="hint">Przesuwaj uchwyty pod wykresem, aby wybrać zakres dat. Dane BTC: dzienna cena zamknięcia Explore21 (UTC). Wskaźnik Fear &amp; Greed jest pokazywany osobno na pulpicie jako kolorowy miernik, bez zasłaniania wykresu ceny.</p><div id="btcPricePlot" class="plot"></div>
      <p class="hint">Dane: <a href="https://charts.explore21.com" target="_blank" rel="noopener">Explore21 (CC BY 4.0)</a>, <a href="https://alternative.me/crypto/fear-and-greed-index/" target="_blank" rel="noopener">Alternative.me</a>. Ostatni pomiar z harmonogramu GitHub Actions.</p>
    </section>
  </section>
  <section id="bear" class="view">
    <div class="panel bear-overview">
      <div class="panel-head"><div><h2 class="panel-title">BESSA · poszukiwanie dołka BTC</h2><p class="hint">Im wyższy wynik, tym silniejsze historyczne przesłanki dołka. To nie jest prognoza ceny ani sygnał transakcyjny.</p></div><span class="badge">9 wskaźników · model eksperymentalny</span></div>
      <div class="bear-score-layout"><div id="bearGauge"></div><div class="bear-side-kpis" id="bearOverview"></div></div>
      <p class="hint">Czasowość i Procentowość są liczone od absolutnego ATH (All-Time High), a nie od lokalnych szczytów. NUPL jest liczony wyłącznie ze zwykłego MVRV Ratio. Punktacja pozostaje robocza do kalibracji na historycznych cyklach.</p>
    </div>
    <section class="panel"><div class="panel-head"><h2 class="panel-title">Ranking wskaźników dołka</h2><span class="badge">0–100 pkt za wskaźnik</span></div><div id="bearRank"></div></section>
    <section class="panel"><h2 class="panel-title">Historia łącznego indeksu bessy</h2><div id="bearCompositePlot" class="plot"></div><p class="hint">Najedź na linię indeksu, aby zobaczyć jego wartość oraz cenę BTC w tym samym dniu (zamknięcie UTC). Cena nie jest osobną linią, dzięki czemu wykres pozostaje czytelny. Pełny indeks powstaje przy 9/9 wskaźnikach. Przy mniejszym pokryciu pokazujemy osobno wynik WSTĘPNY z dostępnych wag — nie jest bezpośrednio porównywalny z pełnym indeksem. ETF nie wpływają na ten wynik. Punkty nie są prawdopodobieństwem dołka.</p></section>
    <div class="two">
      <section class="panel"><h2 class="panel-title">1. Czasowość — licznik</h2><p class="hint">Bez wykresu: tylko liczba dni. Licznik od dołka jest informacyjny, natomiast punktacja bessy pozostaje liczona od absolutnego ATH (historyczny zakres 300–400 dni).</p>
        <div class="time-counters"><div class="time-counter"><span class="time-label">Dni od wybranego dołka BTC</span><strong class="time-value" id="bearBottomDays">—</strong><span class="time-note" id="bearBottomNote">Brak daty odniesienia</span></div><div class="time-counter"><span class="time-label">Dni od ATH · wskaźnik rankingu</span><strong class="time-value" id="bearAthDays">—</strong><span class="time-note" id="bearAthNote">Przedział historyczny 300–400 dni</span></div></div>
      </section>
      <section class="panel"><h2 class="panel-title">2. Procentowość</h2><p class="hint">Obsunięcie BTC względem absolutnego ATH; pozytywny sygnał od −50%.</p><div id="bearDrawPlot" class="plot"></div></section>
      <section class="panel"><h2 class="panel-title">3. MVRV Z-Score</h2><p class="hint">Zielony obszar sygnału: poniżej zera. Dane Explore21; interpretacja według Bitbo.</p><div id="bearZPlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/pl/mvrv-z-score/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">4. NUPL</h2><p class="hint">NUPL = 1 − 1 / MVRV Ratio. Roboczy próg startu: 0,125; najmocniejszy sygnał poniżej zera.</p><div id="bearNuplPlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/pl/net-unrealized-profit-loss/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
    </div>
    <div class="two">
      <section class="panel"><h2 class="panel-title">5. RSI miesięczne · pomocniczy</h2><p class="hint">Wilder RSI(12), tylko zakończone miesiące UTC. Próg sygnału: poniżej 40. Wynik może różnić się od Bitbo.</p><div id="bearRSIPlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/monthly-rsi/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">6. VDD Multiple · niska waga</h2><p class="hint">Wyciszenie VDD; obszar niskich odczytów, robocze progi. W rankingu tylko 2%.</p><div id="bearVDDPlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/vdd-multiple/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">7. LTH Realized Price</h2><p class="hint">Zestawienie aktualnej ceny zamknięcia BTC ze średnim kosztem LTH (>155 dni).</p><div id="bearLTHPricePlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/lth-realized-price/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">8. LTH SOPR</h2><p class="hint">Wartość poniżej 1 wskazuje przeciętne straty na wydawanych starszych monetach.</p><div id="bearSOPRPlot" class="plot"></div><p class="hint"><a href="https://charts.bitbo.io/pl/lth-sopr/" target="_blank" rel="noopener">Porównaj z Bitbo ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">9. CBBI</h2><p class="hint">Wartość 16 lub mniej = sygnał dołka w naszej metodologii. CBBI obejmuje m.in. MVRV i NUPL — ma obniżoną wagę.</p><div id="bearCBBIPlot" class="plot"></div><p class="hint"><a href="https://colintalkscrypto.com/cbbi/" target="_blank" rel="noopener">CBBI — oryginalny wykres ↗</a></p></section>
      <section class="panel"><h2 class="panel-title">ETF — kontekst zewnętrzny</h2><p class="hint">Przepływy ETF nie mają żadnej wagi w indeksie dołka. Porównujemy je z wynikiem cyklu osobno.</p><button class="pill" data-view="etf">Otwórz trend ETF →</button></section>
    </div>
    <p class="hint">Uzupełniające dane: <a href="https://bitcoin-data.com/bguser/free-features.html" target="_blank" rel="noopener">BGeometrics</a> (LTH, VDD), <a href="https://www.coinboss.com/api-docs/reference/indicators-cbbi" target="_blank" rel="noopener">CoinBoss</a> (CBBI). Brak nowego odczytu oznacza brak punktacji, nie zero.</p>
    <p class="hint">Źródła: <a href="https://charts.explore21.com/data" target="_blank" rel="noopener">Explore21 · CC BY 4.0</a> (MVRV, Z-Score, dzienne ceny) oraz <a href="https://www.coingecko.com/en/api" target="_blank" rel="noopener">CoinGecko</a> (rekord ATH). Dane on-chain mogą różnić się od Bitbo metodologią i momentem aktualizacji.</p>
  </section>
  <section id="etf" class="view">
    <div class="panel">
      <div class="panel-head"><h2 class="panel-title">ETF — niezależny trend kapitału</h2><span class="badge">Bez udziału w indeksie dołka</span></div>
      <p class="hint">Przepływy netto amerykańskich spot ETF na BTC. Nie są danymi on-chain i nie stanowią prognozy ceny. Balance BTC oznacza zasoby raportowane przez wybrane fundusze w danych zewnętrznych. Aktualizacje przychodzą po zamknięciu sesji USA.</p>
      <div id="etfOverview" class="summary four"></div>
      <p class="hint" id="etfStatus"></p>
    </div>
    <section class="panel"><h2 class="panel-title">Netflows — historia sesji (USD)</h2><div id="etfFlowPlot" class="plot"></div><p class="hint">Suma 7 sesji i 21 sesji (około miesiąca). Dane źródłowe: <a href="https://www.tftc.io/bitcoin-etf-flows" target="_blank" rel="noopener">The Commoner Bitcoin ETF Tracker / TFTC</a>, SoSoValue, CC BY 4.0.</p></section>
    <section class="panel"><h2 class="panel-title">ETF Balance (BTC) — posiadane zasoby</h2><div id="etfBalancePlot" class="plot"></div><p class="hint">Dane BGeometrics · wykres pomocniczy. Zakres raportowanych funduszy może różnić się od sumy Netflows w TFTC.</p></section>
    <section class="panel"><h2 class="panel-title">Trend ETF a indeks dołka</h2><div id="etfComparePlot" class="plot"></div><p class="hint">Porównanie siły sygnałów cyklu oraz przepływów ETF. Zbieżność lub rozbieżność jest kontekstem, nie sygnałem transakcyjnym.</p></section>
  </section>
  <section id="dashboard" class="view">
    <div class="toolbar"><span class="date-tag">Dzienne pomiary · 100 pkt = typowa aktywność</span><div class="pills" id="periods"><button class="pill" data-period="7">7 dni</button><button class="pill active" data-period="30">30 dni</button><button class="pill" data-period="90">90 dni</button><button class="pill" data-period="all">Cały okres</button></div></div>
    <div class="summary" id="marketKpis"></div>
    <section class="panel"><div class="panel-head"><h2 class="panel-title">Indeks popularności rynku — Polska / Świat</h2><span class="badge">PL vs GLOBAL</span></div><p class="hint">Mediana wyników kanałów w grupie, minimum 2 kanały. Wzrost indeksu oznacza przyspieszenie aktywności względem własnej historii każdego kanału.</p><div id="marketPlot" class="plot"></div></section>
    <section class="panel"><div class="panel-head"><h2 class="panel-title">Indeks popularności — 7 kanałów</h2><span class="badge">PORÓWNANIE</span></div><p class="hint">Każda linia pokazuje zmianę zainteresowania na jednym kanale, niezależnie od jego wielkości. Kliknij nazwę w legendzie, aby ukryć lub pokazać linię. Kliknij punkt, żeby przejść do szczegółów kanału.</p><div id="comparePlot" class="plot"></div></section>
  </section>
  <section id="channels" class="view"><div class="toolbar"><label for="channelSelect">Monitorowany kanał:</label><select class="select" id="channelSelect" aria-label="Wybierz kanał"></select></div><div class="summary" id="channelKpis"></div>
    <div class="toolbar"><span class="date-tag">Zakres dziennych pomiarów:</span><div class="pills" id="channelPeriods"><button class="pill" data-channel-period="7">7 dni</button><button class="pill active" data-channel-period="30">30 dni</button><button class="pill" data-channel-period="90">90 dni</button><button class="pill" data-channel-period="all">Cały okres</button></div></div>
    <section class="panel"><div class="panel-head"><h2 class="panel-title">Dzienne przyrosty wyświetleń</h2><a id="channelUrl" target="_blank" rel="noopener noreferrer">Otwórz kanał YouTube ↗</a></div><p class="hint">Słupki: nowe wyświetlenia całego kanału pomiędzy kolejnymi dniami. Niebieska linia: średnia krocząca 7 dni. Złote oznaczenia: filmy opublikowane w zakresie posiadanych pomiarów. Najedź na złoty punkt, aby zobaczyć tytuł. Domyślny zakres to ostatnie 30 dni. Luki w pomiarach pozostają puste.</p><div id="dailyPlot" class="plot"></div></section>
    <section class="panel"><h2 class="panel-title">Liczba subskrybentów — oś czasu</h2><p class="hint">Publiczny licznik YouTube jest zaokrąglany. Krótkie okresy mogą wyglądać płasko mimo rzeczywistych nowych subskrypcji.</p><div id="subsPlot" class="plot"></div></section>
    <div class="two"><section class="panel"><h2 class="panel-title">Indeks zainteresowania kanału</h2><div id="singleIndexPlot" class="plot"></div></section><section class="panel"><h2 class="panel-title">Łączne wyświetlenia kanału</h2><p class="hint">Licznik narastający — pomocniczo, nie jako sygnał napływu nowych odbiorców.</p><div id="totalPlot" class="plot"></div></section></div>
    <section class="panel"><h2 class="panel-title">Ostatnie odczyty</h2><div class="tablewrap"><table><thead><tr><th>Data</th><th class="num">Subskrybenci</th><th class="num">Zmiana sub.</th><th class="num">Nowe wyświetlenia</th><th class="num">Indeks</th></tr></thead><tbody id="recentRows"></tbody></table></div></section>
  </section>
  <section id="history" class="view"><div class="panel"><h2 class="panel-title">Historyczny indeks — Polska i świat</h2><p class="hint">Miesięczne dane archiwalne, niezależne od indeksu dziennego. Wartość 100 oznacza medianę miesięcznych przyrostów wyświetleń danego kanału w dostępnej historii.</p><div id="monthlyPlot" class="plot"></div></div><div class="panel"><div class="panel-head"><h2 class="panel-title">Historia wybranego kanału</h2><select class="select" id="historySelect" aria-label="Wybierz kanał historyczny"></select></div><p class="hint">Wartości zewnętrzne (vidIQ / Social Blade), okresowe i często zaokrąglone. Nie są przeliczane na fikcyjne pomiary dzienne.</p><div id="historyPlot" class="plot"></div><div class="tablewrap"><table><thead><tr><th>Okres</th><th>Rodzaj</th><th class="num">Przyrost wyświetleń</th><th class="num">Przyrost sub.</th><th>Źródło</th></tr></thead><tbody id="historyRows"></tbody></table></div></div></section>
  <section id="ranking" class="view"><div class="panel"><h2 class="panel-title">Ranking wielkości kanałów</h2><p class="hint">Sortowanie według bieżącej liczby subskrybentów. Wielkość kanału nie oznacza szybszego napływu nowych widzów.</p><div class="tablewrap"><table><thead><tr><th>#</th><th>Kanał</th><th>Grupa</th><th class="num">Subskrybenci</th><th class="num">Wyświetlenia w ostatnim pomiarze dziennym</th></tr></thead><tbody id="rankSize"></tbody></table></div></div><div class="panel"><h2 class="panel-title">Ranking przyspieszenia zainteresowania</h2><p class="hint">Według najnowszego dostępnego indeksu względnego. Pokazuje zmianę tempa oglądalności, a nie wielkość kanału. Kanały z niewystarczającą historią mają status „zbieramy dane”.</p><div class="tablewrap"><table><thead><tr><th>#</th><th>Kanał</th><th>Grupa</th><th class="num">Indeks</th><th>Data pomiaru</th></tr></thead><tbody id="rankGrowth"></tbody></table></div></div></section>
  <footer class="footer">Crypto Cycle Monitor · Moduł Altcoin Season → YouTube. Zainteresowanie filmami nie jest równoznaczne z liczbą nowych inwestorów ani sygnałem kupna/sprzedaży. Indeks dzienny opiera się przede wszystkim na zmianach wyświetleń; subskrypcje są uwzględniane tylko wtedy, gdy historia na to pozwala. Historyczne dane miesięczne są prezentowane oddzielnie. Statystyki publiczne podlegają zaokrągleniom i korektom YouTube. Dane filmów nadal zbieramy do bazy, mimo że nie wyświetlamy osobnego wykresu każdego filmu.</footer>
</main></div>
<script type="application/json" id="cycle-json">__CYCLE_JSON__</script>
<script type="application/json" id="channels-json">__DATA_JSON__</script><script type="application/json" id="market-json">__MARKET_JSON__</script><script type="application/json" id="monthly-json">__MONTHLY_JSON__</script>
<script>
(()=>{'use strict';
const cycle=JSON.parse(document.getElementById('cycle-json').textContent);
const channels=JSON.parse(document.getElementById('channels-json').textContent);
const market=JSON.parse(document.getElementById('market-json').textContent);
const monthly=JSON.parse(document.getElementById('monthly-json').textContent);
const $=id=>document.getElementById(id);
const fmt=v=>v===null||v===undefined||!Number.isFinite(Number(v))?'—':new Intl.NumberFormat('pl-PL',{maximumFractionDigits:0}).format(v);
const indexFmt=v=>v===null||v===undefined?'Zbieramy dane':new Intl.NumberFormat('pl-PL',{maximumFractionDigits:1}).format(v)+' pkt';
const opts={responsive:true,displaylogo:false,scrollZoom:false,modeBarButtonsToRemove:['lasso2d','select2d']};
const colors=['#68b3ff','#45dac0','#ffbe65','#bc9efa','#f185aa','#b7d677','#ed8d65'];
const theme={paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:'rgba(0,0,0,0)',font:{color:'#b9cde6',family:'Inter,Segoe UI,Arial,sans-serif',size:12},margin:{l:65,r:22,t:20,b:55},hovermode:'x unified',legend:{orientation:'h',y:1.12,x:0},xaxis:{gridcolor:'#223a51',linecolor:'#304b63',zeroline:false,type:'date'},yaxis:{gridcolor:'#243f57',zeroline:false,tickfont:{color:'#a9c3dd'}},separators:', '};
let selected=channels[0]?.id||'';let period=30;let channelPeriod=30;let view='home';
function pairs(obj){return Object.keys(obj||{}).sort().map(d=>[d,obj[d]]);}
function limit(date){if(period==='all')return true; const last=(market.at(-1)?.date||channels.flatMap(c=>c.snapshots.map(s=>s[0])).sort().at(-1));if(!last)return false;const t=Date.parse(last+'T12:00:00Z');return Date.parse(date+'T12:00:00Z')>=t-(period-1)*86400000;}
// Plotly mini-range selector under every dated chart. It changes only the VISIBLE window;
// it never cuts source records, writes to SQLite, or changes any cycle scores.
function plot(id,traces,ext={}){
 const hasDates=(traces||[]).some(t=>(t.x||[]).some(v=>typeof v==='string'&&/^\d{4}-\d{2}-\d{2}/.test(v)));
 const originalXAxis=ext.xaxis||{};
 const sliderXAxis=hasDates?{rangeslider:{visible:true,thickness:0.14,bgcolor:'#102840',bordercolor:'#355773',borderwidth:1}}:{};
 const xaxis={...theme.xaxis,...sliderXAxis,...originalXAxis};
 if(hasDates&&originalXAxis.rangeslider){xaxis.rangeslider={...sliderXAxis.rangeslider,...originalXAxis.rangeslider};}
 const height=hasDates&&Number.isFinite(ext.height)?ext.height+45:ext.height;
 const margin=hasDates?{...theme.margin,...(ext.margin||{}),b:Math.max((ext.margin||{}).b||55,67)}:{...theme.margin,...(ext.margin||{})};
 return Plotly.react(id,traces,{...theme,...ext,...(height?{height}:{}),margin,xaxis,yaxis:{...theme.yaxis,...(ext.yaxis||{})}},opts);
}
function placeholder(rows,message){return rows.length?[]:[{text:message,xref:'paper',yref:'paper',x:.5,y:.5,showarrow:false,font:{color:'#acc4de',size:13}}]}
function latestIndex(c){const dates=Object.keys(c.interest_v42||{}).sort();return dates.length?{date:dates.at(-1),value:c.interest_v42[dates.at(-1)]}:{date:null,value:null}}
function deltaViews(c){return c.daily_views?.[c.snapshots.at(-1)?.[0]]??null;}
function kpi(label,value,desc,color){const n=document.createElement('div');n.className='kpi';const a=document.createElement('div');a.className='label';a.textContent=label;const b=document.createElement('div');b.className='value';b.textContent=value;if(color)b.style.color=color;const d=document.createElement('div');d.className='desc';d.textContent=desc;n.append(a,b,d);return n;}
function updateFreshness(){const max=channels.flatMap(c=>c.snapshots.map(x=>x[0])).sort().at(-1);const el=$('freshness');if(!max){el.textContent='Brak pomiarów';el.classList.add('warn');return;}const today=new Date();const diff=Math.floor((Date.UTC(today.getFullYear(),today.getMonth(),today.getDate())-Date.parse(max+'T00:00:00Z'))/86400000);const n=channels.filter(c=>c.snapshots.at(-1)?.[0]===max).length;el.textContent='Ostatni zapis: '+max+' · '+n+'/'+channels.length+' kanałów'+(diff>1?' · UWAGA: odczyt nieaktualny':'');el.classList.toggle('warn',diff>1||n<channels.length);}
function drawDashboard(){const valid=market.filter(x=>limit(x.date));const defs=[{key:'pl',label:'Polska',color:'#68b3ff'},{key:'world',label:'Świat',color:'#45dac0'}];const traces=defs.map(d=>({x:valid.map(r=>r.date),y:valid.map(r=>r[d.key]),type:'scatter',mode:'lines+markers',name:d.label,connectgaps:false,line:{color:d.color,width:3},marker:{size:4},customdata:valid.map(r=>[r[d.key+'_n'],r[d.key+'_total'],r[d.key+'_rising']]),hovertemplate:'%{x}<br>%{y:.1f} pkt<br>Pokrycie: %{customdata[0]}/%{customdata[1]}<br>Kanały ≥150: %{customdata[2]}<extra>%{fullData.name}</extra>'}));traces.push({x:valid.map(r=>r.date),y:valid.map(()=>100),type:'scatter',mode:'lines',name:'100 = typowo',line:{color:'#728da6',width:1,dash:'dash'},hoverinfo:'skip'});plot('marketPlot',traces,{height:435,yaxis:{title:'Indeks popularności',rangemode:'tozero'},annotations:placeholder(valid.filter(r=>r.pl!==null||r.world!==null),'Indeks wymaga min. 7 wcześniejszych pomiarów i 2 kanałów na region')});
 const stats=$('marketKpis');stats.replaceChildren();for(const d of defs){const recent=[...market].reverse().find(x=>x[d.key]!==null);stats.appendChild(kpi('Indeks · '+d.label,indexFmt(recent?.[d.key]),recent?`${recent.date} · ${recent[d.key+'_n']}/${recent[d.key+'_total']} kanałów`:'Potrzebna dłuższa historia',d.color));}const latest=market.at(-1);let counts=0,total=0;for(const c of channels){const v=c.interest_v42?.[latest?.date];if(Number.isFinite(v)){total++;if(v>=150)counts++;}}stats.appendChild(kpi('Kanały powyżej 150 pkt',total?counts+' / '+total:'—','Aktywne sygnały · ostatni pomiar','#ffbf65'));
 const visible=channels.map((c,i)=>{const pp=pairs(c.interest_v42).filter(p=>limit(p[0]));return {x:pp.map(p=>p[0]),y:pp.map(p=>p[1]),type:'scatter',mode:'lines+markers',name:c.title,customdata:Array(pp.length).fill(c.id),line:{color:colors[i%colors.length],width:2.4},marker:{size:4},hovertemplate:'%{x}<br>%{y:.1f} pkt<extra>%{fullData.name}</extra>'}});plot('comparePlot',visible,{height:445,yaxis:{title:'Indeks kanału',rangemode:'tozero'},annotations:placeholder(visible.flatMap(t=>t.x),'Dane zbierane — brak jeszcze pełnych 7 dni historii')});const plotEl=$('comparePlot');if(!plotEl.dataset.listener){plotEl.on('plotly_click',data=>{const idx=data.points?.[0]?.curveNumber;const c=channels[idx];if(c){selected=c.id;show('channels');}});plotEl.dataset.listener='1';}}
function rolling7(changes,day){let sum=0;for(let i=0;i<7;i++){const t=Date.parse(day+'T00:00:00Z')-i*86400000;const d=new Date(t).toISOString().slice(0,10);const v=changes[d];if(!Number.isFinite(v)||v<0)return null;sum+=v;}return sum/7;}
function fillSelects(){for(const id of ['channelSelect','historySelect']){const el=$(id);el.replaceChildren();for(const c of channels){const op=document.createElement('option');op.value=c.id;op.textContent=c.group+' · '+c.title;el.appendChild(op);}el.value=selected;el.onchange=()=>{selected=el.value;drawChannels();drawHistory();};}}
function detailChannel(){return channels.find(c=>c.id===selected)||channels[0];}
// Channel charts always use the dates of real YouTube measurements, never old film publication dates.
// A half-day margin keeps bars for the first/last date visible at the edges.
function measuredRange(c){
 const dates=(c.snapshots||[]).map(s=>s[0]).filter(Boolean).sort();
 if(!dates.length)return null;
 const first=dates[0],last=dates.at(-1),endMs=Date.parse(last+'T00:00:00Z');
 const periodStart=channelPeriod==='all'?first:new Date(endMs-(channelPeriod-1)*86400000).toISOString().slice(0,10);
 const start=periodStart>first?periodStart:first;
 const pad=12*3600*1000;
 return {start,end:last,plotRange:[new Date(Date.parse(start+'T00:00:00Z')-pad).toISOString(),new Date(endMs+pad).toISOString()]};
}
function escapeHover(s){return String(s).replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));}

function drawChannels(){const c=detailChannel();if(!c)return;$('channelSelect').value=c.id;$('channelUrl').href=c.url;const last=c.snapshots.at(-1);const idx=latestIndex(c);const k=$('channelKpis');k.replaceChildren(kpi('Subskrybenci',fmt(c.subscribers),'Publiczny, zaokrąglony licznik','#68b3ff'),kpi('Nowe wyświetlenia',fmt(deltaViews(c)),last?'Dzień '+last[0]:'Brak pomiarów','#45dac0'),kpi('Indeks kanału',indexFmt(idx.value),idx.date?'Ostatni sygnał: '+idx.date:'Zbieramy dane','#ffbf65'));
 const window=measuredRange(c);if(!window)return;
 const inWindow=d=>d>=window.start&&d<=window.end;
 const samples=c.snapshots.filter(s=>inWindow(s[0]));
 const days=samples.map(s=>s[0]),subs=samples.map(s=>s[1]),totals=samples.map(s=>s[2]);
 const changes=pairs(c.daily_views||{}).filter(p=>inWindow(p[0]));
 // Group publications on the same day. Never extend the chart back to a video published before monitoring began.
 const titles=new Map();for(const p of c.publications||[]){if(!inWindow(p.day))continue;if(!titles.has(p.day))titles.set(p.day,[]);titles.get(p.day).push(p.title);}
 const pubDays=[...titles.keys()].sort();
 const markers=pubDays.map(d=>({type:'line',xref:'x',yref:'paper',x0:d,x1:d,y0:0,y1:1,line:{color:'#ffbb62',width:1,dash:'dot'}}));
 const pubDescriptions=pubDays.map(d=>{const t=titles.get(d);const titlesHtml=t.slice(0,5).map(escapeHover).join('<br>');return titlesHtml+(t.length>5?'<br>… i '+(t.length-5)+' kolejnych':'');});
 const dailyValues=changes.map(p=>p[1]).filter(x=>Number.isFinite(x)&&x>=0);
 const markerHeight=Math.max(1,...dailyValues)*0.02;
 const dayTraces=[
   {x:changes.map(p=>p[0]),y:changes.map(p=>p[1]),type:'bar',name:'Nowe wyświetlenia',marker:{color:'#44d7b6'},opacity:.85,hovertemplate:'%{x}<br>%{y:,.0f} wyświetleń<extra></extra>'},
   {x:changes.map(p=>p[0]),y:changes.map(p=>rolling7(c.daily_views,p[0])),type:'scatter',mode:'lines',name:'Średnia 7 dni',line:{color:'#68b3ff',width:3},connectgaps:false,hovertemplate:'%{x}<br>%{y:,.0f} / dzień<extra></extra>'}
 ];
 if(pubDays.length)dayTraces.push({x:pubDays,y:pubDays.map(()=>markerHeight),type:'scatter',mode:'markers',name:'Publikacje filmów',marker:{color:'#ffbb62',size:9,symbol:'diamond'},customdata:pubDescriptions,hovertemplate:'<b>%{x}</b><br>%{customdata}<extra>Publikacja</extra>'});
 const timeline={range:window.plotRange,autorange:false};
 plot('dailyPlot',dayTraces,{height:390,shapes:markers,xaxis:timeline,yaxis:{title:'Nowe wyświetlenia',rangemode:'tozero'},annotations:placeholder(changes,'Drugi kolejny dzień pomiarów pozwoli wyliczyć pierwszy przyrost')});
 plot('subsPlot',[{x:days,y:subs,type:'scatter',mode:'lines+markers',connectgaps:false,name:'Subskrybenci',line:{color:'#68b3ff',width:3},marker:{size:4},hovertemplate:'%{x}<br>%{y:,.0f} subskrybentów<extra></extra>'}],{height:345,xaxis:timeline,showlegend:false,yaxis:{title:'Liczba subskrybentów'}});
 const points=pairs(c.interest_v42||{}).filter(p=>inWindow(p[0]));
 plot('singleIndexPlot',[{x:points.map(p=>p[0]),y:points.map(p=>p[1]),type:'scatter',mode:'lines+markers',name:'Indeks',line:{color:'#ffbf65',width:3}},{x:points.map(p=>p[0]),y:points.map(()=>100),type:'scatter',mode:'lines',name:'100 = typowo',line:{color:'#718aa6',dash:'dash',width:1}}],{height:315,xaxis:timeline,yaxis:{title:'Indeks',rangemode:'tozero'},annotations:placeholder(points,'Zbieramy dane do indeksu')});
 plot('totalPlot',[{x:days,y:totals,type:'scatter',mode:'lines+markers',name:'Wyświetlenia łącznie',line:{color:'#45dac0',width:3}}],{height:315,xaxis:timeline,showlegend:false,yaxis:{title:'Wyświetlenia narastająco'}});
 const tbody=$('recentRows');tbody.replaceChildren();for(const row of [...c.snapshots].reverse().slice(0,40)){const tr=document.createElement('tr');for(const v of [row[0],fmt(row[1]),fmt(c.daily_subscribers[row[0]]),fmt(c.daily_views[row[0]]),indexFmt(c.interest_v42[row[0]])]){const td=document.createElement('td');td.textContent=v;tr.appendChild(td)}tbody.appendChild(tr);}}
function drawHistory(){const ts=monthly;const defs=[{key:'pl',label:'Polska',color:'#68b3ff'},{key:'world',label:'Świat',color:'#45dac0'}];const traces=defs.map(d=>({x:ts.map(r=>r.month),y:ts.map(r=>r[d.key]),type:'scatter',mode:'lines+markers',name:d.label,line:{color:d.color,width:3},connectgaps:false}));traces.push({x:ts.map(r=>r.month),y:ts.map(()=>100),type:'scatter',mode:'lines',name:'100 = mediana',line:{color:'#718aa6',dash:'dash',width:1}});plot('monthlyPlot',traces,{height:375,yaxis:{title:'Indeks miesięczny',rangemode:'tozero'},annotations:placeholder(ts.filter(r=>r.pl!==null||r.world!==null),'Brak miesięcznej historii dla minimum dwóch kanałów w grupie')});const c=detailChannel();if(!c)return;$('historySelect').value=c.id;const recs=(c.archive||[]).filter(r=>r.kind==='month').sort((a,b)=>a.from.localeCompare(b.from));const fallback=recs.length?recs:(c.archive||[]).filter(r=>r.kind==='day').sort((a,b)=>a.from.localeCompare(b.from));const unit=recs.length?'miesiąc':'dzień';const traces2=[{x:fallback.map(r=>r.from),y:fallback.map(r=>r.view_gain),type:'bar',name:'Nowe wyświetlenia / '+unit,marker:{color:'#45dac0'},customdata:fallback.map(r=>r.view_gain_display),hovertemplate:'%{x}<br>%{customdata}<extra></extra>'}];if(fallback.some(r=>r.sub_gain!==null))traces2.push({x:fallback.map(r=>r.from),y:fallback.map(r=>r.sub_gain),type:'scatter',mode:'lines+markers',yaxis:'y2',name:'Nowi subskrybenci',line:{color:'#68b3ff',width:3}});plot('historyPlot',traces2,{height:345,yaxis:{title:'Przyrost wyświetleń / '+unit},yaxis2:{title:'Przyrost sub.',side:'right',overlaying:'y',showgrid:false},annotations:placeholder(fallback,'Dla tego kanału nie ma jeszcze danych z archiwum')});const body=$('historyRows');body.replaceChildren();for(const r of [...(c.archive||[])].sort((a,b)=>b.from.localeCompare(a.from))){const tr=document.createElement('tr');for(const v of [r.from,r.kind==='month'?'Miesięczne':'Dzienne',r.view_gain_display||'—',r.sub_gain_display||'—']){const td=document.createElement('td');td.textContent=v;tr.appendChild(td)}const td=document.createElement('td');if(r.source&&/^https:\/\//.test(r.source)){const a=document.createElement('a');a.textContent=r.source.includes('vidiq')?'vidIQ':'Social Blade';a.href=r.source;a.rel='noopener noreferrer';a.target='_blank';td.appendChild(a)}else td.textContent='—';tr.appendChild(td);body.appendChild(tr);}}
function rowLink(c){const a=document.createElement('button');a.type='button';a.className='channel-button';a.style.padding='6px 9px';a.style.width='auto';a.textContent=c.title;a.onclick=()=>{selected=c.id;show('channels')};return a;}
function drawRanking(){const size=[...channels].sort((a,b)=>b.subscribers-a.subscribers);const scored=channels.map(c=>({c,...latestIndex(c)})).sort((a,b)=>(b.value??-1)-(a.value??-1));const body=$('rankSize');body.replaceChildren();size.forEach((c,i)=>{const tr=document.createElement('tr');const cells=[String(i+1),null,c.group,fmt(c.subscribers),fmt(deltaViews(c))];cells.forEach((v,j)=>{const td=document.createElement('td');if(j===1)td.appendChild(rowLink(c));else td.textContent=v;if(j>=3)td.className='num';tr.appendChild(td)});body.appendChild(tr)});const g=$('rankGrowth');g.replaceChildren();scored.forEach((obj,i)=>{const tr=document.createElement('tr');const cells=[String(i+1),null,obj.c.group,indexFmt(obj.value),obj.date||'Brak danych'];cells.forEach((v,j)=>{const td=document.createElement('td');if(j===1)td.appendChild(rowLink(obj.c));else td.textContent=v;if(j===3)td.className='num';tr.appendChild(td)});g.appendChild(tr)});}

function boxKpi(label,value,desc,color,viewId,klass){const e=kpi(label,value,desc,color);if(klass)e.classList.add(klass);if(viewId){e.classList.add('kpi-button');e.setAttribute('role','button');e.tabIndex=0;e.onclick=()=>show(viewId);e.onkeydown=x=>{if(x.key==='Enter'||x.key===' '){x.preventDefault();show(viewId);}};}return e;}
const numberFixed=(v,n=1)=>Number.isFinite(v)?new Intl.NumberFormat('pl-PL',{minimumFractionDigits:n,maximumFractionDigits:n}).format(v):'—';
// Dedicated semicircular Fear & Greed dial. Always separate from the BTC/USD price plot.
function fearGaugeCard(observation){
 const value=Number(observation?.value),valid=observation&&Number.isFinite(value)&&value>=0&&value<=100;
 const n=valid?Math.max(0,Math.min(100,value)):50;
 const zones=[
  {low:0,high:25,color:'#e35d70',name:'Ekstremalny strach'},
  {low:25,high:45,color:'#ee9156',name:'Strach'},
  {low:45,high:55,color:'#f0c967',name:'Neutralnie'},
  {low:55,high:75,color:'#78c996',name:'Chciwość'},
  {low:75,high:100,color:'#36b48b',name:'Ekstremalna chciwość'}
 ];
 const zone=zones.find(z=>n<z.high)||zones[zones.length-1];
 const at=p=>{const theta=Math.PI*(1-p/100);return [120+90*Math.cos(theta),119-90*Math.sin(theta)];};
 const arc=(a,b)=>{const [x1,y1]=at(a),[x2,y2]=at(b);return `M ${x1.toFixed(2)} ${y1.toFixed(2)} A 90 90 0 0 1 ${x2.toFixed(2)} ${y2.toFixed(2)}`};
 const segments=zones.map(z=>`<path d="${arc(z.low+0.9,z.high-0.9)}" fill="none" stroke="${z.color}" stroke-width="15" stroke-linecap="butt"/>`).join('');
 const [needleX,needleY]=at(n);
 const result=document.createElement('div');result.className='kpi fear-gauge-card';
 result.innerHTML=`<div class="fear-gauge-head">Fear &amp; Greed · 0–100</div>
  <svg class="fear-gauge-svg" viewBox="0 0 240 144" role="img" aria-label="Fear and Greed: ${valid?Math.round(n)+' na 100, '+zone.name:'brak danych'}" xmlns="http://www.w3.org/2000/svg">
   <path d="${arc(0,100)}" fill="none" stroke="#233951" stroke-width="17"/>
   ${segments}
   ${valid?`<line class="fear-needle" x1="120" y1="119" x2="${(120+(needleX-120)*0.75).toFixed(2)}" y2="${(119+(needleY-119)*0.75).toFixed(2)}" stroke="#f2f7ff" stroke-width="3.4" stroke-linecap="round"/><circle cx="120" cy="119" r="6" fill="#f2f7ff" stroke="#152a42" stroke-width="2"/>`:''}
   <text x="24" y="137" fill="#92a9c5" text-anchor="middle" font-size="12">0</text>
   <text x="216" y="137" fill="#92a9c5" text-anchor="middle" font-size="12">100</text>
  </svg>
  <div class="fear-gauge-result" style="color:${valid?zone.color:'#edf5ff'}">${valid?Math.round(n)+'/100':'—'}</div>
  <div class="fear-gauge-level" style="color:${valid?zone.color:'#93abc5'}">${valid?zone.name:'Brak danych'}</div>
  <div class="fear-gauge-date">${valid?'Odczyt '+String(observation.date||'—'):'Oczekiwanie na odczyt'}</div>`;
 return result;
}
function drawHome(){
 const l=cycle.latest,ath=cycle.ath,spot=cycle.spot,b=cycle.bottom;const full=l?.composite!==null&&l?.composite!==undefined;
 const facts=$('homeFacts');facts.replaceChildren();
 const price=(spot&&Number.isFinite(spot.value))?spot.value:l?.price;
 facts.appendChild(boxKpi('Cena BTC / USD',Number.isFinite(price)?new Intl.NumberFormat('pl-PL',{maximumFractionDigits:0}).format(price)+' $':'—',spot?'Spot · '+spot.date:(l?'Zamknięcie UTC · '+l.date:'Brak danych'), '#ffbf65',null,'kpi-gold'));
 const bottomDays=b?.date?Math.floor((Date.parse(new Date().toISOString().slice(0,10)+'T00:00:00Z')-Date.parse(b.date+'T00:00:00Z'))/86400000):null;
 facts.appendChild(boxKpi('Dni od wybranego dołka',Number.isFinite(bottomDays)&&bottomDays>=0?bottomDays+' dni':'—',b?.date?b.date+' · '+b.status:'Czekamy na wybór daty','#9db8d8',null,null));
 facts.appendChild(boxKpi('Dni do halvingu',cycle.halving?Math.round(cycle.halving.value)+' dni':'—',cycle.halving?'Szacunek z bloków · '+cycle.halving.date:'Brak aktualnego odczytu','#acc9dd',null,null));
 facts.appendChild(fearGaugeCard(cycle.fear));
 const area=$('homeAreas');area.replaceChildren();
 area.appendChild(boxKpi('Hossa · indeks szczytu','Wkrótce','Kolejny moduł platformy','#45ce91',null,'kpi-accent'));
 area.appendChild(bottomStrengthMiniCard(l?.composite_display,l,full));
 const last=market.at(-1),v1=last?.pl,v2=last?.world;
 area.appendChild(boxKpi('Zainteresowanie','PL '+numberFixed(v1,0)+' / Świat '+numberFixed(v2,0),last?'Odczyt '+last.date+' · moduł YouTube':'Oczekiwanie na dane','#6aaaff','dashboard','kpi-blue'));
 const data=(cycle.history||[]).slice(-1095);
 const trace={x:data.map(r=>r.date),y:data.map(r=>r.price),type:'scatter',mode:'lines',name:'BTC/USD',line:{color:'#ffbf65',width:2.5},hovertemplate:'%{x}<br>%{y:,.0f} USD<extra>BTC</extra>'};
 plot('btcPricePlot',[trace],{height:365,yaxis:{title:'BTC / USD',rangemode:'tozero'},annotations:placeholder(data,'Oczekiwanie na dane ceny BTC')});
}
// Score 0–100 is the strength of the signals, NOT the probability of a market bottom.
// This is a presentation-only component; the existing index calculation remains unchanged.
function bottomStrengthBand(value){
 if(value>=85)return {label:'Wyjątkowo silny',color:'#16df93',description:'Wyjątkowo silna zbieżność z przyjętymi historycznymi warunkami dołków BTC.'};
 if(value>=70)return {label:'Bardzo silny',color:'#26c98c',description:'Warunki rynkowe w wysokim stopniu przypominają historyczne okolice dołków BTC.'};
 if(value>=50)return {label:'Podwyższony',color:'#70d9aa',description:'Coraz więcej wskaźników osiąga poziomy charakterystyczne dla późnych etapów bessy.'};
 if(value>=30)return {label:'Umiarkowany',color:'#a9bf83',description:'Pojawiają się przesłanki dołka, ale wiele wskaźników nie daje jeszcze potwierdzenia.'};
 return {label:'Słaby sygnał',color:'#809ca0',description:'Niewiele wskaźników osiąga warunki charakterystyczne dla historycznych dołków BTC.'};
}
function bottomStrengthGauge(rawScore,record,isFull){
 const value=Number(rawScore),valid=rawScore!==null&&rawScore!==undefined&&Number.isFinite(value)&&value>=0&&value<=100;
 const n=valid?Math.max(0,Math.min(100,value)):0;
 const band=valid?bottomStrengthBand(n):{label:'Brak danych',color:'#7793a3',description:'Oczekiwanie na dane wskaźników bessowych.'};
 const legend=[
  {low:0,high:29,caption:'Słaby',color:'#809ca0'},
  {low:30,high:49,caption:'Umiarkowany',color:'#a9bf83'},
  {low:50,high:69,caption:'Podwyższony',color:'#70d9aa'},
  {low:70,high:84,caption:'Bardzo silny',color:'#26c98c'},
  {low:85,high:100,caption:'Wyjątkowo silny',color:'#16df93'}
 ];
 const circ=2*Math.PI*91;
 const progress=valid?(circ*n/100).toFixed(2):'0';
 const gauge=document.createElement('div');gauge.className='bear-gauge-card';
 const approx=record&&!isFull;
 const coverage=Number.isFinite(record?.coverage)?record.coverage:0;
 gauge.innerHTML=`
  <div class="bear-gauge-title">Indeks sygnałów dołka BTC</div>
  <div class="bear-gauge-sub">Zgodność z historycznymi warunkami dołka</div>
  <svg class="bear-gauge-svg" viewBox="0 0 240 240" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Indeks sygnałów dołka BTC: ${valid?numberFixed(n)+' na 100, '+band.label:'brak danych'}${approx?', wynik wstępny':''}">
   <defs><linearGradient id="bearDialGreen" x1="0%" y1="100%" x2="100%" y2="0%"><stop offset="0%" stop-color="#4c8d70"/><stop offset="44%" stop-color="#49be8b"/><stop offset="100%" stop-color="#20e49a"/></linearGradient></defs>
   <circle cx="120" cy="120" r="91" fill="none" stroke="#26453d" stroke-width="19"/>
   ${valid&&n>0?`<circle cx="120" cy="120" r="91" fill="none" stroke="url(#bearDialGreen)" stroke-width="19" stroke-linecap="round" stroke-dasharray="${progress} ${circ.toFixed(2)}" transform="rotate(-90 120 120)"/>`:''}
   <circle cx="120" cy="120" r="72" fill="#092b26" fill-opacity="0.85" stroke="#356652" stroke-width="1"/>
   <text x="120" y="116" text-anchor="middle" font-size="51" font-weight="800" fill="${valid?band.color:'#edf5ff'}" font-family="Inter,Segoe UI,Arial,sans-serif">${valid?numberFixed(n,0):'—'}</text>
   <text x="120" y="139" text-anchor="middle" font-size="14" fill="#afdbc9" font-family="Inter,Segoe UI,Arial,sans-serif">/ 100 punktów</text>
   <text x="120" y="161" text-anchor="middle" font-size="13" font-weight="700" fill="${band.color}" font-family="Inter,Segoe UI,Arial,sans-serif">${band.label}</text>
  </svg>
  <div class="bear-gauge-description">${band.description}</div>
  <div class="bear-gauge-full ${approx?'bear-gauge-prelim':''}">${approx?'WYNIK WSTĘPNY · ':isFull?'Wynik pełny · ':''}pokrycie ${coverage}/9 wskaźników · ${record?.date||'brak daty'}</div>
  <div class="bear-gauge-legend" role="group" aria-label="Legenda punktacji indeksu">
   ${legend.map((z,i)=>`<div class="bear-gauge-legend-item ${valid&&n>=z.low&&n<=z.high+(i===legend.length-1?0:0.999)?'active':''}">
    <span class="bear-gauge-dot" style="background:${z.color}"></span>
    <span class="bear-gauge-range">${z.low}–${z.high}</span>
    <span class="bear-gauge-name">${z.caption}</span>
   </div>`).join('')}
  </div>
  <div class="bear-gauge-sub">Wynik nie oznacza prawdopodobieństwa ani gwarancji osiągnięcia dołka BTC.</div>`;
 return gauge;
}

function bottomStrengthMiniCard(rawScore,record,isFull){
 const value=Number(rawScore),valid=rawScore!==null&&rawScore!==undefined&&Number.isFinite(value)&&value>=0&&value<=100;
 const n=valid?Math.max(0,Math.min(100,value)):0;
 const band=valid?bottomStrengthBand(n):{label:'Brak danych',color:'#7793a3',description:'Oczekiwanie na dane wskaźników bessowych.'};
 const coverage=Number.isFinite(record?.coverage)?record.coverage:0;
 const approx=record&&!isFull;
 const circ=2*Math.PI*58;
 const progress=valid?(circ*n/100).toFixed(2):'0';
 const card=document.createElement('div');
 card.className='bear-gauge-card bear-gauge-mini';
 card.setAttribute('role','button');
 card.tabIndex=0;
 card.onclick=()=>show('bear');
 card.onkeydown=x=>{if(x.key==='Enter'||x.key===' '){x.preventDefault();show('bear');}};
 card.innerHTML=`
  <div class="bear-gauge-title">Bessa · indeks dołka</div>
  <div class="bear-gauge-sub">Mini podgląd wskaźnika · kliknij, aby otworzyć ranking</div>
  <svg class="bear-gauge-mini-svg" viewBox="0 0 160 160" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Indeks sygnałów dołka BTC: ${valid?numberFixed(n)+' na 100, '+band.label:'brak danych'}${approx?', wynik wstępny':''}">
   <defs><linearGradient id="bearDialMiniGreen" x1="0%" y1="100%" x2="100%" y2="0%"><stop offset="0%" stop-color="#4c8d70"/><stop offset="44%" stop-color="#49be8b"/><stop offset="100%" stop-color="#20e49a"/></linearGradient></defs>
   <circle cx="80" cy="80" r="58" fill="none" stroke="#26453d" stroke-width="13"/>
   ${valid&&n>0?`<circle cx="80" cy="80" r="58" fill="none" stroke="url(#bearDialMiniGreen)" stroke-width="13" stroke-linecap="round" stroke-dasharray="${progress} ${circ.toFixed(2)}" transform="rotate(-90 80 80)"/>`:''}
   <circle cx="80" cy="80" r="46" fill="#092b26" fill-opacity="0.86" stroke="#356652" stroke-width="1"/>
   <text x="80" y="78" text-anchor="middle" font-size="28" font-weight="800" fill="${valid?band.color:'#edf5ff'}" font-family="Inter,Segoe UI,Arial,sans-serif">${valid?numberFixed(n,0):'—'}</text>
   <text x="80" y="96" text-anchor="middle" font-size="10.5" fill="#afdbc9" font-family="Inter,Segoe UI,Arial,sans-serif">/ 100</text>
   <text x="80" y="111" text-anchor="middle" font-size="10.5" font-weight="700" fill="${band.color}" font-family="Inter,Segoe UI,Arial,sans-serif">${band.label}</text>
  </svg>
  <div class="bear-gauge-mini-score" style="color:${valid?band.color:'#edf5ff'}">${valid?numberFixed(n,1)+'/100':'—'}</div>
  <div class="bear-gauge-mini-band" style="color:${band.color}">${band.label}</div>
  <div class="bear-gauge-mini-meta">${approx?'WYNIK WSTĘPNY · ':isFull?'Wynik pełny · ':''}pokrycie ${coverage}/9 wskaźników</div>
  <div class="bear-gauge-mini-foot">${record?.date||'Brak daty aktualizacji'}</div>`;
 return card;
}

function drawBear(){
 const l=cycle.latest,ath=cycle.ath,h=cycle.history||[];const overview=$('bearOverview');overview.replaceChildren();
 const index=l?.composite_display,full=l?.composite!==null&&l?.composite!==undefined;
 const dial=$('bearGauge');dial.replaceChildren();dial.appendChild(bottomStrengthGauge(index,l,full));
 overview.appendChild(kpi('Historyczne ATH',ath?new Intl.NumberFormat('pl-PL',{maximumFractionDigits:0}).format(ath.price)+' USD':'—',ath?'Rekord '+ath.date+' · CoinGecko':'Pobieranie ATH', '#ffbf65'));
 overview.appendChild(kpi('BTC względem ATH',l?.drawdown_pct!==null&&l?.drawdown_pct!==undefined?numberFixed(l.drawdown_pct)+'%':'—',l?'Zamknięcie '+l.date:'Brak danych','#f47787'));
 const specs=[
 {key:'time',name:'1. Czasowość',raw:l?.days_since_ath,unit:'dni od ATH',info:'300–400 dni od rekordowego ATH.'},
 {key:'drawdown',name:'2. Procentowość',raw:l?.drawdown_pct,unit:'% od ATH',info:'Sygnał od −50%, silniejszy przy spadku 50–70% i głębszym.'},
 {key:'mvrv_z',name:'3. MVRV Z-Score',raw:l?.mvrv_z,unit:'Z',info:'Niska wartość, korzystnie poniżej zera.'},
 {key:'nupl',name:'4. NUPL',raw:l?.nupl,unit:'',info:'Obszar kapitulacji; zwykły MVRV Ratio, nie Z-Score.'},
 {key:'rsi_monthly',name:'5. RSI miesięczne',raw:l?.rsi_monthly,unit:'RSI',info:'Wilder RSI(12), zamknięte miesiące; poniżej 40, wskaźnik pomocniczy.'},
 {key:'vdd',name:'6. VDD Multiple',raw:l?.vdd,unit:'VDD',info:'Niska wartość; waga tylko 2%.'},
 {key:'lth_price',name:'7. LTH Realized Price',raw:l?.lth_price,unit:'USD',info:'Cena BTC przy lub poniżej średniej ceny nabycia LTH.'},
 {key:'lth_sopr',name:'8. LTH SOPR',raw:l?.lth_sopr,unit:'SOPR',info:'Poniżej 1 — LTH realizują przeciętnie straty.'},
 {key:'cbbi',name:'9. CBBI',raw:l?.cbbi,unit:'pkt',info:'16 lub mniej; wskaźnik zbiorczy, waga ograniczona.'}];
 const weights=cycle.weights||{};
 const ranked=specs.map(o=>({...o,score:l?.scores?.[o.key]??null,weight:weights[o.key]??0})).sort((a,b)=>(b.score??-1)-(a.score??-1));
 const rank=$('bearRank');rank.replaceChildren();for(const o of ranked){const e=document.createElement('div');e.className='rankrow';const head=document.createElement('div');head.className='rankhead';const name=document.createElement('b');name.textContent=o.name+' · waga '+o.weight+'%';
 const active=o.score!==null&&o.score>=65;
 if(active){const flag=document.createElement('span');flag.className='signal-tag';flag.textContent='● Strefa sygnału';name.appendChild(flag);}
 const value=document.createElement('strong');value.textContent=o.score!==null?numberFixed(o.score)+'/100':'Brak danych';value.style.color='#f47787';head.append(name,value);const bar=document.createElement('div');bar.className='bearbar';const fill=document.createElement('span');fill.style.width=(o.score??0)+'%';bar.appendChild(fill);const note=document.createElement('div');note.className='ranknote';const observed=l?.observed_at?.[o.key];note.textContent=(o.raw===null||o.raw===undefined?'Odczyt: —':'Odczyt: '+numberFixed(o.raw,o.key==='time'?0:2)+' '+o.unit)+(observed?' · źródło: '+observed:'')+' · '+o.info;e.append(head,bar,note);rank.appendChild(e);}
 const complete=h.filter(r=>r.composite!==null),partial=h.filter(r=>r.composite_partial!==null);
 // The daily close is already stored beside each index observation in cycle.history.
 // Custom data is aligned by record, so the hover always shows BTC from the EXACT SAME DAY.
 // Keep the BTC price out of chart traces: this graph is about the bottom index.
 const priceAtDate=r=>Number.isFinite(r.price)?new Intl.NumberFormat('pl-PL',{minimumFractionDigits:2,maximumFractionDigits:2}).format(r.price)+' USD':'brak danych';
 const indexHover=(kind)=>'<b>%{x}</b><br><span style="color:#ffffff">'+kind+': <b>%{y:.1f} / 100</b></span><br><span style="color:#ffbf65">Cena BTC: <b>%{customdata}</b></span><extra></extra>';
 const t=[];
 if(partial.length)t.push({x:partial.map(r=>r.date),y:partial.map(r=>r.composite_partial),customdata:partial.map(priceAtDate),type:'scatter',mode:'lines',name:'Indeks wstępny (zmienne pokrycie)',line:{color:'#bb8190',width:1.6,dash:'dot'},hovertemplate:indexHover('Indeks wstępny')});
 if(complete.length)t.push({x:complete.map(r=>r.date),y:complete.map(r=>r.composite),customdata:complete.map(priceAtDate),type:'scatter',mode:'lines',name:'Indeks pełny 9/9',line:{color:'#ef7783',width:3},hovertemplate:indexHover('Indeks pełny')});
 plot('bearCompositePlot',t,{height:345,hoverlabel:{bgcolor:'#090e16',bordercolor:'#546d81',font:{color:'#ffffff',size:14}},yaxis:{title:'Siła sygnałów (0–100)',range:[0,105]},annotations:placeholder(partial,'Czekamy na dane indeksu')});
 function indicatorPlot(el,key,label,threshold,color){const a=h.slice(-1095).filter(r=>r[key]!==null&&r[key]!==undefined);const traces=[{x:a.map(r=>r.date),y:a.map(r=>r[key]),type:'scatter',mode:'lines',name:label,line:{color:color,width:2.4}}];if(threshold!==null)traces.push({x:a.map(r=>r.date),y:a.map(()=>threshold),type:'scatter',mode:'lines',name:'Próg '+threshold,line:{color:'#7a8ea4',dash:'dash',width:1}});plot(el,traces,{height:315,margin:{l:65,r:18,t:30,b:50},showlegend:true,annotations:placeholder(a,'Oczekiwanie na dane')});}
 const b=cycle.bottom;
 const utcToday=new Date().toISOString().slice(0,10);
 const daysFromBottom=b?.date?Math.floor((Date.parse(utcToday+'T00:00:00Z')-Date.parse(b.date+'T00:00:00Z'))/86400000):null;
 $('bearBottomDays').textContent=Number.isFinite(daysFromBottom)&&daysFromBottom>=0?daysFromBottom+' dni':'—';
 $('bearBottomNote').textContent=b?.date?'Od '+b.date+' · '+(b.status||'data referencyjna'):'Wskaż datę dołka w konfiguracji';
 $('bearAthDays').textContent=Number.isFinite(l?.days_since_ath)?l.days_since_ath+' dni':'—';
 $('bearAthNote').textContent=ath?.date?'Od ATH '+ath.date+' · strefa 300–400 dni':'Strefa 300–400 dni od rekordowego ATH';
 indicatorPlot('bearDrawPlot','drawdown_pct','Obsunięcie %',-50,'#f47787');
 indicatorPlot('bearZPlot','mvrv_z','MVRV Z-Score',0,'#82c28c');
 indicatorPlot('bearNuplPlot','nupl','NUPL',0,'#6bc6ab');
 indicatorPlot('bearRSIPlot','rsi_monthly','RSI miesięczne',40,'#b7a2fa');
 indicatorPlot('bearVDDPlot','vdd','VDD Multiple',0.75,'#72b0df');
 indicatorPlot('bearSOPRPlot','lth_sopr','LTH SOPR',1,'#ffb56a');
 indicatorPlot('bearCBBIPlot','cbbi','CBBI',16,'#a2db8a');
 const a=h.slice(-1095).filter(r=>r.lth_price!==null&&r.lth_price!==undefined);
 plot('bearLTHPricePlot',[{x:a.map(r=>r.date),y:a.map(r=>r.price),type:'scatter',mode:'lines',name:'Cena BTC',line:{color:'#ffbf65',width:2.5}},{x:a.map(r=>r.date),y:a.map(r=>r.lth_price),type:'scatter',mode:'lines',name:'LTH Realized Price',line:{color:'#8ed5c2',width:2.5}}],{height:315,margin:{l:65,r:18,t:30,b:50},yaxis:{title:'USD'},annotations:placeholder(a,'Brak danych LTH Realized Price')});
}
function drawETF(){
 const e=cycle.etf||{},p=$('etfOverview');p.replaceChildren();
 const million=v=>Number.isFinite(v)?numberFixed(v/1e6,1)+' mln USD':'—';
 p.appendChild(kpi('Trend ETF',e.status||'Brak danych',e.last_date?'Ostatnia sesja: '+e.last_date:'Brak odczytów','#6aaaff'));
 p.appendChild(kpi('Netflows 7 sesji',million(e.flow7_usd),e.last_date||'Oczekiwanie na dane','#69b5ff'));
 p.appendChild(kpi('Netflows 21 sesji',million(e.flow21_usd),'Około 30 dni kalendarzowych','#69b5ff'));
 p.appendChild(kpi('Zmiana Balance BTC / 7 sesji',Number.isFinite(e.balance_change_7_btc)?numberFixed(e.balance_change_7_btc,0)+' BTC':'—',e.balance_day?'Stan z '+e.balance_day:'Brak zasobów','#89c7bc'));
 $('etfStatus').textContent=(e.last_date?'Dane ETF do '+e.last_date+'. ':'Brak kompletnych danych ETF. ')+(e.source||'TFTC i BGeometrics')+'. Akumulacja i dystrybucja opisują wyłącznie kierunek raportowanych danych, nie prognozę.';
 const f=e.flows||[],b=e.balances||[];
 plot('etfFlowPlot',[{x:f.map(r=>r.date),y:f.map(r=>r.value/1e6),type:'bar',name:'Netflows (mln USD)',marker:{color:f.map(r=>r.value>=0?'#36bb91':'#df6678')}}],{height:370,yaxis:{title:'mln USD'},annotations:placeholder(f,'Brak historii ETF Netflows')});
 plot('etfBalancePlot',[{x:b.map(r=>r.date),y:b.map(r=>r.value),type:'scatter',mode:'lines',name:'Balance BTC',line:{color:'#6aaaff',width:2.6}}],{height:350,yaxis:{title:'BTC'},annotations:placeholder(b,'Brak danych ETF Balance')});
 const h=(cycle.history||[]).filter(r=>r.composite_display!==null&&r.composite_display!==undefined).slice(-550);
 const yy=h.map(r=>r.composite_display),ff=f.slice(-400);
 plot('etfComparePlot',[{x:h.map(r=>r.date),y:yy,type:'scatter',mode:'lines',name:'Indeks dołka (wstępny / pełny)',line:{color:'#f47787',width:2.8}},{x:ff.map(r=>r.date),y:ff.map(r=>r.value/1e6),type:'bar',yaxis:'y2',name:'ETF przepływy · mln USD',opacity:.36,marker:{color:ff.map(r=>r.value>=0?'#36bb91':'#df6678')}}],{height:375,yaxis:{title:'Indeks dołka',range:[0,100]},yaxis2:{title:'ETF · mln USD',overlaying:'y',side:'right',showgrid:false},annotations:placeholder(ff,'Brak historii ETF')});
}

const descriptions={home:['Przegląd cyklu Bitcoin','Cena BTC, halving, Fear & Greed oraz trzy obszary analizy rynku.'],bear:['Bessa — poszukiwanie dołka BTC','Ranking dziewięciu wskaźników cyklu i analiza ich zmian.'],etf:['ETF — trend kapitału','Osobna analiza przepływów instytucjonalnych, bez udziału w indeksie dołka.'],dashboard:['Zainteresowanie rynkiem krypto','Dwa najważniejsze wykresy — Polska/świat oraz porównanie monitorowanych kanałów.'],channels:['Analiza kanałów YouTube','Szczegółowe odczyty subskrybentów i wyświetleń dla wybranego kanału.'],history:['Historia popularności','Archiwalne dane miesięczne, odseparowane od codziennych pomiarów YouTube API.'],ranking:['Ranking kanałów','Największe kanały oraz te, w których zainteresowanie rośnie najszybciej.']};
function show(id){view=id;for(const item of document.querySelectorAll('.view'))item.classList.toggle('active',item.id===id);for(const b of document.querySelectorAll('[data-view]'))b.classList.toggle('active',b.dataset.view===id);$('crumbPage').textContent=({home:'Pulpit cyklu',bear:'Bessa',etf:'ETF',dashboard:'Zainteresowanie',channels:'Kanały',history:'Historia',ranking:'Ranking'})[id];$('pageTitle').textContent=descriptions[id][0];$('pageDesc').textContent=descriptions[id][1];window.scrollTo?.(0,0);requestAnimationFrame(()=>{if(id==='home')drawHome();if(id==='bear')drawBear();if(id==='etf')drawETF();if(id==='dashboard')drawDashboard();if(id==='channels')drawChannels();if(id==='history')drawHistory();if(id==='ranking')drawRanking();});}
for(const btn of document.querySelectorAll('[data-view]'))btn.addEventListener('click',()=>show(btn.dataset.view));for(const btn of document.querySelectorAll('[data-period]'))btn.addEventListener('click',()=>{period=btn.dataset.period==='all'?'all':Number(btn.dataset.period);document.querySelectorAll('[data-period]').forEach(x=>x.classList.toggle('active',x===btn));drawDashboard();});
for(const btn of document.querySelectorAll('[data-channel-period]'))btn.addEventListener('click',()=>{channelPeriod=btn.dataset.channelPeriod==='all'?'all':Number(btn.dataset.channelPeriod);document.querySelectorAll('[data-channel-period]').forEach(x=>x.classList.toggle('active',x===btn));drawChannels();});
fillSelects();updateFreshness();drawHome();
})();
</script></body></html>
'''
    page = (template.replace("__PLOTLY_JS__", get_plotlyjs())
             .replace("__DATA_JSON__", escape_payload(items))
             .replace("__MARKET_JSON__", escape_payload(market_rows))
             .replace("__MONTHLY_JSON__", escape_payload(monthly_rows))
             .replace("__CYCLE_JSON__", escape_payload(btc_cycle)))
    password=os.getenv('DASHBOARD_PASSWORD','')
    vault=encrypt_owner_html(page,password) if password else None
    if not password:
        print('[UWAGA] DASHBOARD_PASSWORD nieustawiony: publikuję WYŁĄCZNIE widok publiczny. Dane prywatne NIE trafią na GitHub Pages.')
    public_page=render_public_site(btc_cycle,items,market_rows,vault)
    output=output or ROOT/'index.html'
    output.write_text(public_page,encoding='utf-8')
    all_export(db_path)
    print(f"[OK] Crypto Cycle Monitor 4.5.7 — publiczny podgląd dla {len(items)} kanałów: {output}")


def main() -> None:
    parser=argparse.ArgumentParser(description="Crypto Cycle Monitor 4.5.7 — Bessa + Altcoin Season")
    parser.add_argument("--render",action="store_true",help="Tylko wygeneruj dashboard na podstawie bazy")
    parser.add_argument("--collect",action="store_true",help="Odczytaj dane YouTube i wygeneruj dashboard")
    args=parser.parse_args()
    try:
        if not args.render:
            collect_all()
            collect_cycle(DB_PATH)  # Nie przerywa pomiarów YouTube, nawet gdy zewnętrzne źródło nie odpowiada.
        render_portal()
    except (OSError,RuntimeError,ValueError,sqlite3.Error) as exc:
        print("BŁĄD:",exc,file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
