#!/usr/bin/env python3
"""
FIBA LiveStats Game Poller Worker

This background worker polls games from game_schedule and triggers JSON parsing
when a game is detected as final.

How to run locally:
    python -m app.worker

Environment variables required:
    SUPABASE_URL - Your Supabase project URL
    SUPABASE_KEY - Supabase service role key (for production) or anon key (for dev)

Render worker start command:
    python -m app.worker

Polling cadence:
    - scheduled: every 2 minutes (or 15 minutes if matchtime is far away)
    - live: every 15 seconds
    - error: every 5 minutes
    - final: re-checked every 30 minutes for 6 hours, then every 6 hours, until
      72 hours after full time (scorers correct stats after the whistle); the
      game is only re-parsed when the feed has changed. After that, next_poll_at = NULL

Logging:
    LOG_LEVEL env var controls verbosity (default: WARNING)
    Set LOG_LEVEL=DEBUG for full poll metrics and diagnostics
    Set LOG_LEVEL=INFO for key events only
"""

import os
import sys
import json
import time
import signal
import logging
import requests
from datetime import datetime, timedelta, timezone
from time import perf_counter

from supabase import create_client
from supabase.lib.client_options import ClientOptions

from app.utils.json_parser import parse_and_store_game, backfill_orphaned_schedule_rows, feed_teams
from app.utils.compute_advanced_stats import compute_advanced_stats
from app.utils.reconcile import RECONCILE_WINDOW, feed_fingerprint, reconcile_next_poll
from app.utils.legacy_feed import normalize_legacy_feed

LOG_LEVEL = os.environ.get("LOG_LEVEL", "WARNING").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.WARNING),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    stream=sys.stdout,
)
log = logging.getLogger("worker")
log.warning("Swish Worker is live.")

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

PROBE_URL = os.environ.get("PROBE_LIVESTATS_URL")

if PROBE_URL:
    log.info("PROBE MODE — will fetch once and exit, no DB required")
elif not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_KEY environment variables")

DB_SCHEMA = os.environ.get("DB_SCHEMA", "public")

game_db = None
if not PROBE_URL:
    game_db = create_client(SUPABASE_URL, SUPABASE_KEY, options=ClientOptions(schema=DB_SCHEMA))

ENABLE_LIVE_SYNC = os.environ.get("ENABLE_LIVE_SYNC", "true").lower() == "true"
LIVE_SYNC_SECONDS = int(os.environ.get("LIVE_SYNC_SECONDS", "10"))

log.info("DB_SCHEMA=%s  ENABLE_LIVE_SYNC=%s  LIVE_SYNC_SECONDS=%s", DB_SCHEMA, ENABLE_LIVE_SYNC, LIVE_SYNC_SECONDS)

POLL_INTERVAL = 10
LIVESTATS_BASE = "https://fibalivestats.dcd.shared.geniussports.com/data"

_shutdown_requested = False

def _handle_sigterm(signum, frame):
    global _shutdown_requested
    log.warning("SIGTERM received — finishing current poll then shutting down")
    _shutdown_requested = True

signal.signal(signal.SIGTERM, _handle_sigterm)
signal.signal(signal.SIGINT, _handle_sigterm)

REQUEST_HEADERS = {
    "User-Agent": "SwishAssistant/1.0 (LiveStats Poller)",
    "Accept": "application/json",
    "Accept-Encoding": "gzip, deflate, br",
}

_etag_cache: dict[str, str] = {}
_last_modified_cache: dict[str, str] = {}


def get_due_games():
    """
    Fetch games that are due for polling.
    Uses multiple queries and merges by game_key.
    """
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    window_start = (now - timedelta(hours=12)).isoformat()
    window_end = (now + timedelta(hours=36)).isoformat()
    
    select_cols = 'game_key, competitionname, matchtime, hometeam, awayteam, "LiveStats URL", league_id, organisation, status, poll_fail_count, parsed_at, last_polled_at, poll_count, total_poll_bytes, final_detected_at, last_fingerprint'
    
    games_by_key = {}
    
    try:
        result_a1 = (
            game_db.table("game_schedule")
            .select(select_cols)
            .in_("status", ["scheduled", "live", "error"])
            .gte("matchtime", window_start)
            .lte("matchtime", window_end)
            .lte("next_poll_at", now_iso)
            .not_.is_("LiveStats URL", "null")
            .execute()
        )
        for g in result_a1.data or []:
            games_by_key[g["game_key"]] = g
    except Exception as e:
        log.warning("Query A1 failed: %s", e)
    
    try:
        result_a2 = (
            game_db.table("game_schedule")
            .select(select_cols)
            .in_("status", ["scheduled", "live", "error"])
            .gte("matchtime", window_start)
            .lte("matchtime", window_end)
            .is_("next_poll_at", "null")
            .not_.is_("LiveStats URL", "null")
            .execute()
        )
        for g in result_a2.data or []:
            games_by_key[g["game_key"]] = g
    except Exception as e:
        log.warning("Query A2 failed: %s", e)
    
    try:
        result_b1 = (
            game_db.table("game_schedule")
            .select(select_cols)
            .eq("status", "final")
            .is_("parsed_at", "null")
            .lte("next_poll_at", now_iso)
            .not_.is_("LiveStats URL", "null")
            .execute()
        )
        for g in result_b1.data or []:
            games_by_key[g["game_key"]] = g
    except Exception as e:
        log.warning("Query B1 failed: %s", e)
    
    try:
        result_b2 = (
            game_db.table("game_schedule")
            .select(select_cols)
            .eq("status", "final")
            .is_("parsed_at", "null")
            .is_("next_poll_at", "null")
            .not_.is_("LiveStats URL", "null")
            .execute()
        )
        for g in result_b2.data or []:
            games_by_key[g["game_key"]] = g
    except Exception as e:
        log.warning("Query B2 failed: %s", e)
    
    # Finished and parsed, but still inside the post-game window: scorers keep
    # correcting stats after full time, so look again and re-parse on change.
    reconcile_cutoff = (now - RECONCILE_WINDOW).isoformat()
    for next_poll_filter in ("due", "unset"):
        try:
            query = (
                game_db.table("game_schedule")
                .select(select_cols)
                .eq("status", "final")
                .not_.is_("parsed_at", "null")
                .gte("final_detected_at", reconcile_cutoff)
                .not_.is_("LiveStats URL", "null")
            )
            query = (
                query.lte("next_poll_at", now_iso)
                if next_poll_filter == "due"
                else query.is_("next_poll_at", "null")
            )
            for g in query.execute().data or []:
                games_by_key[g["game_key"]] = g
        except Exception as e:
            log.warning("Reconcile query (%s) failed: %s", next_poll_filter, e)

    return list(games_by_key.values())


def extract_numeric_id(livestats_url: str | None) -> str | None:
    if not livestats_url:
        return None
    return livestats_url.rstrip("/").split("/")[-1]


def _scores_differ(data: dict) -> bool:
    teams = feed_teams(data)
    try:
        scores = {int(t.get("tot_sPoints")) for t in teams.values() if t.get("tot_sPoints") not in (None, "")}
    except (TypeError, ValueError):
        return False
    return len(teams) >= 2 and len(scores) >= 2


def detect_game_status(data: dict, current_status: str) -> str:
    """
    Detect game status from JSON data.
    Returns: 'final', 'live', or 'scheduled'
    """
    if data.get("matchStatus") in ("FINISHED", "FINAL", "COMPLETED"):
        return "final"
    
    if data.get("gameEnded") is True:
        return "final"
    
    clock = data.get("clock", {})
    if isinstance(clock, dict):
        if clock.get("gameEnded") is True or clock.get("periodType") == "FINISHED":
            return "final"
        
        clock_time = clock.get("time", "")
        clock_running = clock.get("running", True)
        period = data.get("period", 0)
        max_periods = data.get("periodsMax", 4)
        if not clock_running and period >= max_periods:
            if clock_time in ("00:00:00", "0:00:00", "00:00", "0:00", "PT0S"):
                return "final"
    
    period_info = data.get("period")
    if period_info and isinstance(period_info, int):
        max_periods = data.get("periodsMax", 4)
        if period_info >= max_periods:
            period_type = data.get("periodType", "")
            if period_type in ("FINISHED", "FINAL"):
                return "final"
    
    pbp = data.get("pbp", [])
    if pbp:
        sorted_pbp = sorted(
            [e for e in pbp if e.get("actionNumber") is not None],
            key=lambda e: e.get("actionNumber", 0),
            reverse=True
        )
        for event in sorted_pbp[:10]:
            action_type = event.get("actionType", "")
            if action_type in ("game", "endgame"):
                sub_type = event.get("subType", "")
                if sub_type in ("end", "final", "finished"):
                    return "final"

        # Scorers sometimes never press "end game": the feed just stops on the last
        # period ending. With the last scheduled period over and the scores not
        # level, nothing further can be played, so the game is final.
        #
        # Judge the period that actually ended (the event's own period), not the
        # feed's top-level "period": during a break the feed already points at the
        # next period, so the end of Q3 looked like the end of Q4 and live games
        # were marked final at the end of the third quarter.
        latest = sorted_pbp[0] if sorted_pbp else None
        ended_period = latest.get("period") if latest else None
        if (
            latest
            and latest.get("actionType") == "period"
            and latest.get("subType") == "end"
            and isinstance(ended_period, int)
            and isinstance(period_info, int)
            and ended_period >= data.get("periodsMax", 4)
            and period_info <= ended_period
            and _scores_differ(data)
        ):
            return "final"

    if pbp:
        return "live"
    
    return current_status if current_status in ("scheduled", "error") else "scheduled"


def compute_next_poll(status: str, matchtime_str: str | None, final_detected_at: str | None = None) -> str | None:
    """
    Compute next_poll_at based on status and cadence.
    Returns ISO timestamp string or None (to stop polling).
    """
    now = datetime.now(timezone.utc)
    
    if status == "final":
        return reconcile_next_poll(final_detected_at, now)
    
    if status == "live":
        return (now + timedelta(seconds=15)).isoformat()
    
    if status == "error":
        return (now + timedelta(minutes=5)).isoformat()
    
    if matchtime_str:
        try:
            if matchtime_str.endswith("Z"):
                matchtime = datetime.fromisoformat(matchtime_str.replace("Z", "+00:00"))
            else:
                matchtime = datetime.fromisoformat(matchtime_str)
            
            if matchtime.tzinfo is None:
                matchtime = matchtime.replace(tzinfo=timezone.utc)
            
            time_until_game = (matchtime - now).total_seconds()
            
            if time_until_game > 3600:
                return (now + timedelta(minutes=15)).isoformat()
            elif time_until_game > 600:
                return (now + timedelta(minutes=2)).isoformat()
        except Exception:
            pass
    
    return (now + timedelta(seconds=120)).isoformat()


def is_live_sync_due(last_polled_at: str | None) -> bool:
    if not ENABLE_LIVE_SYNC:
        return False
    if last_polled_at is None:
        return True
    try:
        if last_polled_at.endswith("Z"):
            last_sync = datetime.fromisoformat(last_polled_at.replace("Z", "+00:00"))
        else:
            last_sync = datetime.fromisoformat(last_polled_at)
        if last_sync.tzinfo is None:
            last_sync = last_sync.replace(tzinfo=timezone.utc)
        elapsed = (datetime.now(timezone.utc) - last_sync).total_seconds()
        return elapsed >= LIVE_SYNC_SECONDS
    except Exception:
        return True


def fetch_livestats_json(data_url: str, game_key: str = "probe"):
    """
    Fetch LiveStats JSON with instrumentation.
    Returns (response, data, metrics) or raises on failure.
    """
    headers = dict(REQUEST_HEADERS)

    cached_etag = _etag_cache.get(game_key)
    cached_lm = _last_modified_cache.get(game_key)
    if cached_etag:
        headers["If-None-Match"] = cached_etag
    if cached_lm:
        headers["If-Modified-Since"] = cached_lm

    t0 = perf_counter()
    response = requests.get(data_url, timeout=15, headers=headers)
    download_ms = round((perf_counter() - t0) * 1000, 1)

    content_encoding = response.headers.get("Content-Encoding", "none")
    content_length = response.headers.get("Content-Length", "n/a")
    etag = response.headers.get("ETag")
    last_modified = response.headers.get("Last-Modified")

    if etag:
        _etag_cache[game_key] = etag
    if last_modified:
        _last_modified_cache[game_key] = last_modified

    metrics = {
        "status_code": response.status_code,
        "bytes_in": len(response.content),
        "download_ms": download_ms,
        "content_encoding": content_encoding,
        "content_length": content_length,
        "etag": etag or "none",
        "last_modified": last_modified or "none",
        "cache_hit": response.status_code == 304,
    }

    if response.status_code == 304:
        return response, None, metrics

    data = normalize_legacy_feed(response.json()) if response.status_code == 200 else None
    if data:
        metrics["pbp_total"] = len(data.get("pbp", []))
    return response, data, metrics


def log_poll_metrics(game_key: str, game_status: str, poll_number: int, metrics: dict):
    """Log a structured line with all poll metrics at DEBUG level."""
    log.debug(
        "POLL game_key=%s status=%s poll=%d http=%d bytes_in=%d dl_ms=%.1f encoding=%s etag=%s cache_hit=%s",
        game_key, game_status, poll_number,
        metrics["status_code"], metrics["bytes_in"], metrics["download_ms"],
        metrics["content_encoding"], metrics["etag"], metrics["cache_hit"],
    )


def reconcile_finished_game(game: dict, data: dict, metrics: dict, now_iso: str, poll_count: int, total_bytes: int):
    """
    Post-game re-check of a finished, already-parsed game. Scorers correct stats
    after full time, so fetch the feed again and re-parse only if it differs from
    what was stored last time. The status is left as 'final' either way.
    """
    game_key = game["game_key"]
    final_detected_at = game.get("final_detected_at")
    fingerprint = feed_fingerprint(data)

    update_data = {
        "last_polled_at": now_iso,
        "poll_fail_count": 0,
        "poll_count": poll_count,
        "poll_bytes_recent": metrics["bytes_in"],
        "total_poll_bytes": total_bytes,
        "next_poll_at": compute_next_poll("final", game.get("matchtime"), final_detected_at),
    }

    if fingerprint == game.get("last_fingerprint"):
        log.debug("%s: post-game re-check, feed unchanged", game_key)
        game_db.table("game_schedule").update(update_data).eq("game_key", game_key).execute()
        return

    log.info("%s: feed changed after full time, re-parsing", game_key)
    try:
        parsed_league_id = parse_and_store_game(
            numeric_id=extract_numeric_id(game.get("LiveStats URL")),
            league_name=game.get("competitionname", "Unknown League"),
            game_date=game.get("matchtime"),
            home_team_name=game.get("hometeam"),
            away_team_name=game.get("awayteam"),
            game_key=game_key,
            livestats_url=game.get("LiveStats URL"),
            league_id=game.get("league_id"),
            organisation=game.get("organisation"),
        )
        update_data["last_fingerprint"] = fingerprint
        update_data["parsed_at"] = now_iso
        game_db.table("game_schedule").update(update_data).eq("game_key", game_key).execute()
        if parsed_league_id:
            try:
                compute_advanced_stats(parsed_league_id, [game_key])
            except Exception as e:
                log.error("%s: advanced stats computation failed: %s", game_key, e)
    except Exception as e:
        # Leave last_fingerprint alone so the next re-check tries again; the
        # game stays final and the stored stats stay as they were.
        log.error("%s: post-game re-parse failed: %s", game_key, e)
        game_db.table("game_schedule").update({
            "last_polled_at": now_iso,
            "next_poll_at": compute_next_poll("final", game.get("matchtime"), final_detected_at),
        }).eq("game_key", game_key).execute()


def poll_game(game: dict):
    """
    Poll a single game: fetch JSON, detect status, update DB, parse if needed.
    """
    game_key = game["game_key"]
    livestats_url = game.get("LiveStats URL")
    current_status = game.get("status", "scheduled")
    poll_fail_count = game.get("poll_fail_count") or 0
    matchtime = game.get("matchtime")
    last_polled_at = game.get("last_polled_at")
    prev_poll_count = game.get("poll_count") or 0
    prev_total_bytes = game.get("total_poll_bytes") or 0
    final_detected_at = game.get("final_detected_at")
    last_fingerprint = game.get("last_fingerprint")
    # A finished, already-parsed game is only here for the post-game re-check.
    reconciling = current_status == "final" and game.get("parsed_at") is not None
    
    log.debug("Polling: %s (status: %s)", game_key, current_status)
    
    if not livestats_url:
        log.info("Skipping game %s: no LiveStats URL", game_key)
        return

    numeric_id = extract_numeric_id(livestats_url)
    if not numeric_id:
        log.info("Skipping game %s: no numeric ID found in URL: %s", game_key, livestats_url)
        return
    
    data_url = f"{LIVESTATS_BASE}/{numeric_id}/data.json"
    now_iso = datetime.now(timezone.utc).isoformat()
    
    try:
        response, data, metrics = fetch_livestats_json(data_url, game_key)
        response_bytes = metrics["bytes_in"]
        new_poll_count = prev_poll_count + 1

        if metrics["cache_hit"]:
            log_poll_metrics(game_key, current_status, new_poll_count, metrics)
            log.debug("%s: 304 Not Modified — skipping parse", game_key)
            game_db.table("game_schedule").update({
                "last_polled_at": now_iso,
                "poll_count": new_poll_count,
                "poll_bytes_recent": 0,
                "next_poll_at": compute_next_poll(current_status, matchtime, final_detected_at),
            }).eq("game_key", game_key).execute()
            return
        
        if response.status_code != 200:
            if response.status_code in (403, 404):
                log.debug("%s: HTTP %d — game not ready yet", game_key, response.status_code)
                update_data = {
                    "last_polled_at": now_iso,
                    "next_poll_at": compute_next_poll("scheduled", matchtime),
                }
            else:
                log.warning("%s: HTTP %d — unexpected error", game_key, response.status_code)
                update_data = {
                    "last_polled_at": now_iso,
                    "poll_fail_count": poll_fail_count + 1,
                    "next_poll_at": compute_next_poll(current_status, matchtime, final_detected_at),
                }
            game_db.table("game_schedule").update(update_data).eq("game_key", game_key).execute()
            return
        
    except Exception as e:
        log.error("%s: Request failed: %s", game_key, e)
        update_data = {
            "last_polled_at": now_iso,
            "poll_fail_count": poll_fail_count + 1,
            "status": "error" if poll_fail_count >= 2 and not reconciling else current_status,
            "next_poll_at": compute_next_poll("error" if poll_fail_count >= 2 and not reconciling else current_status, matchtime, final_detected_at),
        }
        game_db.table("game_schedule").update(update_data).eq("game_key", game_key).execute()
        return
    
    if reconciling:
        reconcile_finished_game(game, data, metrics, now_iso, prev_poll_count + 1, prev_total_bytes + response_bytes)
        return

    new_status = detect_game_status(data, current_status)
    new_total_bytes = prev_total_bytes + response_bytes

    log_poll_metrics(game_key, new_status, new_poll_count, metrics)
    
    if new_status != current_status:
        log.info("%s: status changed %s -> %s", game_key, current_status, new_status)
    
    update_data = {
        "status": new_status,
        "last_polled_at": now_iso,
        "poll_fail_count": 0,
        "next_poll_at": compute_next_poll(new_status, matchtime, final_detected_at or now_iso),
        "poll_count": new_poll_count,
        "poll_bytes_recent": response_bytes,
        "total_poll_bytes": new_total_bytes,
    }
    
    if new_status == "final" and (current_status != "final" or not final_detected_at):
        update_data["final_detected_at"] = now_iso
    
    game_db.table("game_schedule").update(update_data).eq("game_key", game_key).execute()
    
    should_parse = False
    parse_reason = None
    
    if new_status == "final" and game.get("parsed_at") is None:
        should_parse = True
        parse_reason = "final"
    elif new_status == "live" and is_live_sync_due(last_polled_at):
        should_parse = True
        parse_reason = "live_sync"
    
    if should_parse:
        log.info("%s: parsing (%s)", game_key, parse_reason)
        
        try:
            t_parse = perf_counter()
            parsed_league_id = parse_and_store_game(
                numeric_id=numeric_id,
                league_name=game.get("competitionname", "Unknown League"),
                game_date=matchtime,
                home_team_name=game.get("hometeam"),
                away_team_name=game.get("awayteam"),
                game_key=game_key,
                livestats_url=livestats_url,
                league_id=game.get("league_id"),
                organisation=game.get("organisation"),
                live=parse_reason == "live_sync",
            )
            parse_ms = round((perf_counter() - t_parse) * 1000, 1)
            log.info("%s: parse complete in %.1fms (pbp_total=%s)", game_key, parse_ms, metrics.get("pbp_total", "n/a"))

            if parse_reason == "final":
                game_db.table("game_schedule").update({
                    "parsed_at": now_iso,
                    "last_fingerprint": feed_fingerprint(data),
                }).eq("game_key", game_key).execute()

                # Game is final and stats are stored — recompute advanced
                # metrics for this game now instead of requiring a manual
                # backfill run. parsed_league_id is None if stats weren't
                # actually available yet (game marked final before the box
                # score was ready), so skip in that case.
                if parsed_league_id:
                    try:
                        log.info("%s: computing advanced stats (league=%s)", game_key, parsed_league_id)
                        compute_advanced_stats(parsed_league_id, [game_key])
                    except Exception as e:
                        log.error("%s: advanced stats computation failed: %s", game_key, e)

        except Exception as e:
            log.error("%s: parse failed: %s", game_key, e)
            game_db.table("game_schedule").update({
                "status": "error",
                "next_poll_at": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
            }).eq("game_key", game_key).execute()


# How often (in main-loop iterations) to sweep for game_schedule rows with
# no league_id — e.g. a fixture list imported straight into Supabase rather
# than through /api/parse. At POLL_INTERVAL=10s this runs about every 5
# minutes; it's a safety net, not time-critical, so it doesn't need to run
# every iteration.
BACKFILL_EVERY_N_LOOPS = 30

def run_worker():
    """Main worker loop - runs continuously polling games."""
    log.info("Worker started | poll_interval=%ds | schema=%s | supabase=%s...", POLL_INTERVAL, DB_SCHEMA, SUPABASE_URL[:30])

    loop_count = 0
    while not _shutdown_requested:
        try:
            games = get_due_games()

            if games:
                log.info("Found %d games due for polling", len(games))
                for game in games:
                    if _shutdown_requested:
                        log.warning("Shutdown requested — stopping mid-batch")
                        break
                    try:
                        poll_game(game)
                    except Exception as e:
                        log.error("Error polling %s: %s", game.get("game_key"), e)
            else:
                log.debug("No games due")

            if loop_count % BACKFILL_EVERY_N_LOOPS == 0:
                try:
                    backfilled = backfill_orphaned_schedule_rows()
                    if backfilled:
                        log.info("Backfilled league_id/team_ids for %d orphaned game_schedule row(s)", backfilled)
                except Exception as e:
                    log.error("Orphaned schedule backfill failed: %s", e)

        except Exception as e:
            log.error("Worker loop error: %s", e)

        loop_count += 1
        for _ in range(POLL_INTERVAL * 10):
            if _shutdown_requested:
                break
            time.sleep(0.1)

    log.info("Worker shut down cleanly.")


def run_probe():
    """
    Probe mode: fetch a single LiveStats URL once, print all metrics, then exit.
    Probe always outputs to stdout regardless of LOG_LEVEL.
    """
    url = PROBE_URL.strip()
    if "/data.json" not in url:
        numeric_id = url.rstrip("/").split("/")[-1]
        url = f"{LIVESTATS_BASE}/{numeric_id}/data.json"

    probe_key = os.environ.get("PROBE_GAME_KEY", "probe")

    print(f"\n{'='*60}")
    print(f"PROBE: {url}")
    print(f"{'='*60}")

    try:
        response, data, metrics = fetch_livestats_json(url, probe_key)
    except Exception as e:
        print(f"Probe request failed: {e}")
        sys.exit(1)

    print(f"\nResponse Headers:")
    print(f"   HTTP Status:       {metrics['status_code']}")
    print(f"   Content-Encoding:  {metrics['content_encoding']}")
    print(f"   Content-Length:     {metrics['content_length']}")
    print(f"   ETag:              {metrics['etag']}")
    print(f"   Last-Modified:     {metrics['last_modified']}")

    print(f"\nTransfer:")
    print(f"   Bytes downloaded:  {metrics['bytes_in']:,}")
    print(f"   Download time:     {metrics['download_ms']}ms")

    if data:
        pbp = data.get("pbp", [])
        teams = data.get("tm", {})
        print(f"\nGame Data:")
        print(f"   PBP events:        {len(pbp)}")
        if pbp:
            action_numbers = [e.get("actionNumber", 0) for e in pbp if e.get("actionNumber") is not None]
            if action_numbers:
                print(f"   Action# range:     {min(action_numbers)} - {max(action_numbers)}")
        for tid, team in teams.items():
            team_name = team.get("nameTeam", team.get("name", tid))
            players = team.get("pl", {})
            print(f"   Team: {team_name} ({len(players)} players)")

        status = detect_game_status(data, "scheduled")
        print(f"   Detected status:   {status}")

        json_size = len(json.dumps(data))
        print(f"   JSON size (raw):   {json_size:,} bytes")
    else:
        print(f"\nNo data returned (HTTP {metrics['status_code']})")

    print(f"\n{'='*60}")
    print(f"Probe complete.")
    print(f"{'='*60}")


if __name__ == "__main__":
    if PROBE_URL:
        run_probe()
    else:
        run_worker()
