"""
pdf_parser.py
Genius Sports post-game PDF ingestion pipeline.

Supported types:
  - FIBA Box Score       → player_stats + team_stats (public schema)
  - Play by Play         → live_events (public schema)
  - Line Up Analysis     → lineup_stats (public schema)
  - Player Plus/Minus    → player_plus_minus (public schema)
  - Rotations Summary    → rotations_summary (public schema)
  - Shot Chart           → skip (image-based, no extractable data)
  - Shot Areas           → skip (image-based, no extractable data)

game_key format for PDFs: PDF_{game_no}  e.g. PDF_5193600
All game data is written to the 'public' schema.
"""

import os
import re
import json
import hashlib
import logging
from datetime import datetime

import pdfplumber
from supabase import create_client, Client
from supabase.lib.client_options import ClientOptions

from app.utils.json_parser import (
    get_or_create_league,
    get_or_create_team,
    get_or_create_player,
    normalize_team_name,
    _escape_ilike,
    _slugify,
)
from app.utils.compute_advanced_stats import compute_advanced_stats

log = logging.getLogger("pdf_parser")

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

_pdf_game_db: Client = None
_pdf_ref_db: Client = None


def _get_pdf_game_db() -> Client:
    global _pdf_game_db
    if _pdf_game_db is None:
        _pdf_game_db = create_client(
            SUPABASE_URL, SUPABASE_KEY, options=ClientOptions(schema="public")
        )
    return _pdf_game_db


def _get_pdf_ref_db() -> Client:
    global _pdf_ref_db
    if _pdf_ref_db is None:
        _pdf_ref_db = create_client(
            SUPABASE_URL, SUPABASE_KEY, options=ClientOptions(schema="public")
        )
    return _pdf_ref_db


REPORT_TYPES = {
    "FIBA Box Score": "box_score",
    "Play by Play": "pbp",
    "Line Up Analysis": "lineup",
    "Player Plus/Minus": "plus_minus",
    "Rotations Summary": "rotations",
    "Shot Chart": "shot_chart",
    "Shot Areas": "shot_areas",
}

SKIP_TYPES = {"shot_chart", "shot_areas"}


def _strip_unknown_col(error_msg: str) -> str | None:
    """Extract the missing column name from a PGRST204 error message."""
    m = re.search(r"Could not find the '(\w+)' column", str(error_msg))
    return m.group(1) if m else None


def _drop_col(records: list, col: str) -> list:
    """Remove a key from every record dict."""
    return [{k: v for k, v in r.items() if k != col} for r in records]


def _upsert(table: str, records: list, conflict_col: str) -> int:
    """
    Upsert records into the public schema.
    - Auto-strips unknown columns (PGRST204) and retries.
    - Falls back to insert with ignore_duplicates if UNIQUE constraint missing (42P10).
    """
    if not records:
        return 0
    db = _get_pdf_game_db()
    max_retries = 20
    for attempt in range(max_retries):
        try:
            db.table(table).upsert(records, on_conflict=conflict_col).execute()
            print(f"✅  PDF: Upserted {len(records)} rows into public.{table}")
            return len(records)
        except Exception as e:
            err_str = str(e)
            if "PGRST204" in err_str:
                col = _strip_unknown_col(err_str)
                if col:
                    print(f"⚠️  PDF: public.{table} missing column '{col}' — stripping and retrying")
                    records = _drop_col(records, col)
                    continue
            if "42P10" in err_str:
                # No unique constraint on conflict column — fall back to insert ignore
                print(f"⚠️  PDF: public.{table} no UNIQUE constraint on '{conflict_col}' — using insert ignore")
                db.table(table).insert(records, count="exact").execute()
                print(f"✅  PDF: Inserted {len(records)} rows into public.{table} (no-constraint fallback)")
                return len(records)
            if "23503" in err_str:
                raise RuntimeError(
                    f"Foreign key violation on public.{table} — a referenced row is missing. "
                    f"Drop the FK constraint in Supabase: "
                    f"ALTER TABLE public.{table} DROP CONSTRAINT IF EXISTS fk_{table.replace('_','')}gamekey;"
                ) from e
            raise
    raise RuntimeError(f"_upsert: too many retries for public.{table}")


def _insert_batch(table: str, records: list, chunk_size: int = 200) -> int:
    """
    Insert records in chunks into the public schema.
    Auto-strips any column the table doesn't have yet (PGRST204) and retries
    the entire batch from scratch with the offending column removed.
    """
    if not records:
        return 0
    db = _get_pdf_game_db()
    max_retries = 20

    for attempt in range(max_retries):
        try:
            inserted = 0
            for i in range(0, len(records), chunk_size):
                chunk = records[i : i + chunk_size]
                db.table(table).insert(chunk).execute()
                inserted += len(chunk)
            print(f"✅  PDF: Inserted {inserted} rows into public.{table}")
            return inserted
        except Exception as e:
            err_str = str(e)
            col = _strip_unknown_col(err_str)
            if col and "PGRST204" in err_str:
                print(f"⚠️  PDF: public.{table} missing column '{col}' — stripping and retrying")
                records = _drop_col(records, col)
            else:
                raise
    raise RuntimeError(f"_insert_batch: too many retries for public.{table}")


def _parse_competition_components(competition: str) -> dict:
    """
    Split a Genius Sports competition string into structured components.

    Examples
    --------
    "REBA Summer League 14U Stop 3 FIBA"
        → parent_league="REBA Summer League FIBA", age_group="14U", round_name="Stop 3"
    "WEABL 2025-26 Round 12"
        → parent_league="WEABL 2025-26", age_group=None, round_name="Round 12"
    "NBL1 U18 Women"
        → parent_league="NBL1 Women", age_group="U18", round_name=None
    """
    text = competition.strip()
    age_group = None
    round_name = None

    # --- Age group (U14 / 14U style) ---
    age_pats = [
        r'\b(U\d{1,2}[WwMm]?)\b',   # U14, U16W, U18M
        r'\b(\d{1,2}U\+?)\b',        # 14U, 16U+
    ]
    for pat in age_pats:
        m = re.search(pat, text, re.IGNORECASE)
        if m:
            age_group = m.group(1).upper()
            text = text[: m.start()] + text[m.end():]
            break

    # --- Round / stop / week ---
    round_pats = [
        r'\b(Stop\s+\d+)\b',
        r'\b(Round\s+\d+)\b',
        r'\b(Week\s+\d+)\b',
        r'\b(Stage\s+\d+)\b',
        r'\b(Phase\s+\d+)\b',
        r'\b(Game\s+\d+)\b',
        r'\b(Match\s+\d+)\b',
        r'\b(Finals?|Playoffs?|Semifinals?|Quarterfinals?)\b',
    ]
    for pat in round_pats:
        m = re.search(pat, text, re.IGNORECASE)
        if m:
            round_name = " ".join(w.capitalize() for w in m.group(1).split())
            text = text[: m.start()] + text[m.end():]
            break

    parent_league = re.sub(r"\s{2,}", " ", text).strip().strip("-").strip()
    return {
        "parent_league": parent_league or competition.strip(),
        "age_group": age_group,
        "round_name": round_name,
    }


def _ensure_game_schedule_stub(game_key: str, meta: dict, league_id: str) -> None:
    """
    Insert a minimal game_schedule row so FK constraints on player_stats /
    team_stats / live_events are satisfied when uploading PDFs.
    Uses INSERT ... ON CONFLICT DO NOTHING so real rows created by the
    Excel/JSON flow are never overwritten.

    home_score / away_score are stored so that collision detection can
    distinguish two games that share the same Game No. but ended differently.
    """
    db = _get_pdf_game_db()
    stub: dict = {
        "game_key": game_key,
        "status": "final",
        "league_id": league_id,
        "competitionname": meta.get("competition", ""),
        "hometeam": meta.get("home_team_full", ""),
        "awayteam": meta.get("away_team_full", ""),
        "home_score": meta.get("home_score"),
        "away_score": meta.get("away_score"),
        "age_group": meta.get("age_group"),
        "round_name": meta.get("round_name"),
    }
    if meta.get("game_date"):
        stub["matchtime"] = meta["game_date"]

    # Retry loop: strip any columns unknown to this DB instance (PGRST204)
    # until the insert succeeds or a non-schema error occurs.
    for _attempt in range(8):
        try:
            db.table("game_schedule").insert(stub, count="exact").execute()
            print(f"✅  PDF: game_schedule stub created for {game_key}")
            return
        except Exception as e:
            err = str(e)
            if "23505" in err or "duplicate" in err.lower() or "unique" in err.lower():
                return  # Row already exists — leave it untouched
            elif "PGRST204" in err:
                col = _strip_unknown_col(err)
                if col and col in stub:
                    stub.pop(col)
                    continue  # retry with the offending column removed
            # Non-schema error or couldn't identify column — give up
            print(f"⚠️  PDF: could not create game_schedule stub for {game_key}: {e}")
            return


def _short_hash(text: str, length: int = 8) -> str:
    return hashlib.md5(text.encode()).hexdigest()[:length]


def _compact_date_str(date_str: str) -> str:
    """
    Convert a human-readable date string to YYYYMMDD (e.g. '29 March 2026' → '20260329').
    Returns '' if parsing fails.
    """
    import datetime
    if not date_str:
        return ""
    for fmt in ("%d %B %Y", "%d %b %Y", "%Y-%m-%d", "%d/%m/%Y", "%B %d %Y", "%b %d %Y"):
        try:
            return datetime.datetime.strptime(date_str.strip(), fmt).strftime("%Y%m%d")
        except ValueError:
            continue
    return ""


def _fetch_gs_row(game_key: str) -> dict | None:
    """
    Fetch a game_schedule row by game_key, enriched with the final scores.

    Score resolution order:
      1. game_schedule.home_score / away_score  (present after migration)
      2. team_stats.score grouped by side=1/2   (always present after box score upload)
      3. Neither — scores stay None (team-name-only check will be used)

    Returns the row dict (always has 'hometeam'; may have 'home_score'/'away_score'),
    or None if the game_key doesn't exist at all.
    """
    db = _get_pdf_game_db()

    # --- 1. Try game_schedule with score columns ---
    import sys as _sys
    row: dict | None = None
    for cols in ("hometeam,home_score,away_score", "hometeam"):
        try:
            r = (
                db.table("game_schedule")
                .select(cols)
                .eq("game_key", game_key)
                .maybe_single()
                .execute()
            )
            row = r.data if r else None
            break
        except Exception as e:
            _sys.stderr.write(f"[COLLISION] game_schedule query error (cols={cols}): {e}\n"); _sys.stderr.flush()
            if "PGRST204" in str(e) or "column" in str(e).lower():
                continue  # score columns missing — retry with fewer cols
            return None  # unexpected DB error

    if row is None:
        _sys.stderr.write(f"[COLLISION] no game_schedule row for {game_key}\n"); _sys.stderr.flush()
        return None  # game_key does not exist

    _sys.stderr.write(f"[COLLISION] gs row = {row}\n"); _sys.stderr.flush()

    # --- 2. If scores not available from game_schedule, read from team_stats ---
    if row.get("home_score") is None and row.get("away_score") is None:
        try:
            ts = (
                db.table("team_stats")
                .select("side,score,tot_spoints")
                .eq("game_key", game_key)
                .execute()
            )
            _sys.stderr.write(f"[COLLISION] team_stats = {ts.data if ts else None}\n"); _sys.stderr.flush()
            if ts and ts.data:
                for tr in ts.data:
                    side_val = str(tr.get("side", ""))
                    score_val = tr.get("score") if tr.get("score") is not None else tr.get("tot_spoints")
                    if side_val == "1" and score_val is not None:
                        row["home_score"] = score_val
                    elif side_val == "2" and score_val is not None:
                        row["away_score"] = score_val
        except Exception as ex:
            _sys.stderr.write(f"[COLLISION] team_stats query FAILED: {ex}\n"); _sys.stderr.flush()

    _sys.stderr.write(f"[COLLISION] final row = {row}\n"); _sys.stderr.flush()
    return row


def _is_same_game(existing_row: dict, meta: dict) -> bool:
    """
    Return True when `existing_row` (from game_schedule) looks like the same
    physical game as the PDF described by `meta`.

    Checks (in order):
      1. Home team name — if it differs clearly → different game.
      2. Final score  — if both sides have score data and the scores differ
                        → different game (even when teams are the same, e.g.
                        organiser reused a Game No. for a rematch).
    Returns True (same game) when we cannot determine otherwise.
    """
    existing_home = (existing_row.get("hometeam") or "").lower().strip()
    new_home = (
        meta.get("home_team_full") or meta.get("home_abbr") or ""
    ).lower().strip()

    # --- Team check ---
    if existing_home and new_home:
        if existing_home[:6] not in new_home and new_home[:6] not in existing_home:
            return False  # clearly different teams → different game

    # --- Score check (only when score columns are present in the row) ---
    e_hs = existing_row.get("home_score")
    e_as = existing_row.get("away_score")
    n_hs = meta.get("home_score")
    n_as = meta.get("away_score")

    import sys as _sys
    if all(x is not None for x in (e_hs, e_as, n_hs, n_as)):
        if int(e_hs) != int(n_hs) or int(e_as) != int(n_as):
            _sys.stderr.write(f"[COLLISION] score mismatch existing={e_hs}-{e_as} new={n_hs}-{n_as} DIFFERENT\n"); _sys.stderr.flush()
            return False
        _sys.stderr.write(f"[COLLISION] scores match {e_hs}-{e_as} SAME\n"); _sys.stderr.flush()
    else:
        _sys.stderr.write(f"[COLLISION] scores incomplete e=({e_hs},{e_as}) n=({n_hs},{n_as}) assuming SAME\n"); _sys.stderr.flush()

    return True  # same game or not enough info to tell


def _find_free_key(base: str, meta: dict) -> str:
    """
    Given a base key that is already taken by a DIFFERENT game, return the
    first available (free) key by trying:
      1. {base}_{YYYYMMDD}  — using the game date from meta
      2. {base}_b, _c, _d, _e, _f  — sequential letter suffixes

    A key is "free" if no game_schedule row exists for it, OR if the row that
    exists is already for THIS same game (safe to upsert).
    """
    date_compact = _compact_date_str(meta.get("game_date") or "")
    candidates: list[str] = []
    if date_compact:
        candidates.append(f"{base}_{date_compact}")
    candidates += [f"{base}_{s}" for s in ("b", "c", "d", "e", "f")]

    for key in candidates:
        row = _fetch_gs_row(key)
        if row is None:
            return key  # slot is free
        if _is_same_game(row, meta):
            return key  # same game already sitting here — safe to upsert

    return base  # exhausted options — fall back to original (shouldn't happen)


def _resolve_game_key_collision(candidate: str, meta: dict) -> str:
    """
    Entry point for collision resolution.

    If `candidate` game_key already exists in game_schedule for a DIFFERENT
    game (detected via team name or final score), return a new unique key.
    Otherwise return `candidate` unchanged (same game → normal upsert).

    Only called when the game_key was derived from the PDF (not user-supplied).
    """
    row = _fetch_gs_row(candidate)

    if row is None:
        return candidate  # no existing row — no collision

    if _is_same_game(row, meta):
        return candidate  # same game — upsert normally

    # Different game occupying this key — find a free slot
    return _find_free_key(candidate, meta)


def _parse_ma(val: str):
    """Parse 'M/A' format. Returns (made, attempted) or (None, None)."""
    if not val or "/" not in str(val):
        return None, None
    try:
        parts = str(val).split("/")
        return int(parts[0]), int(parts[1])
    except (ValueError, IndexError):
        return None, None


def _safe_int(val):
    if val is None:
        return None
    try:
        return int(str(val).strip())
    except (ValueError, TypeError):
        return None


def _safe_float(val):
    if val is None:
        return None
    try:
        return float(str(val).strip())
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# Header Parsing
# ---------------------------------------------------------------------------

# Lines that come after the team names in the header and are never a team name:
# the quarter grid, the scoring-by-interval table, coach labels and the box score
# section headers. Seeing one means the away team was not on a line of its own.
_HEADER_LABEL_RE = re.compile(
    r"^(Q1\b|Scoring by|Coach\b|Assistant Coach|Head Coach|Quarter Starters|Team/Coach|Starters\b)",
    re.IGNORECASE,
)
_HEADER_SECTION_RE = re.compile(r"\([A-Z0-9]{2,5}\)")
# Header fields that can share a line with a team name ("... 66 – 56 Game Duration: 01:39").
_HEADER_FIELD_RE = re.compile(r"\s*(Report Generated|Game Duration|Game No\.?|Start time)\s*:.*$")


def _clean_away_candidate(text: str):
    """The away team name in `text`; "" when only header fields are left (look
    further), None when it is a label or other header line (stop looking)."""
    c = _HEADER_FIELD_RE.sub("", text or "").strip()
    if not c:
        return ""
    if c.endswith(":") or c.startswith("("):
        return None
    if _HEADER_LABEL_RE.match(c) or _HEADER_SECTION_RE.search(c):
        return None
    if re.search(r"\d+\s+[–\-]\s+\d+", c):
        return None
    return c


def _detect_report_type(first_page_text: str) -> str:
    """Return canonical report type key or 'unknown'."""
    for label, key in REPORT_TYPES.items():
        if label in first_page_text:
            return key
    return "unknown"


def _parse_header(first_page_text: str) -> dict:
    """
    Extract game metadata from the first page of any Genius Sports PDF.

    Returns dict with keys:
      competition, report_type, venue, game_date, start_time,
      game_no, game_key, game_duration,
      home_team_full, away_team_full,
      home_score, away_score, quarter_scores,
      home_abbr, away_abbr, officials
    """
    meta = {}

    lines = [l for l in first_page_text.split("\n") if l.strip()]

    meta["report_type"] = _detect_report_type(first_page_text)

    # Competition + report type (line 1)
    for rt_label in REPORT_TYPES:
        m = re.match(rf"^(.*?)\s{{2,}}{re.escape(rt_label)}", lines[0])
        if m:
            meta["competition"] = m.group(1).strip()
            break
    else:
        meta["competition"] = lines[0].split("  ")[0].strip()

    # Venue + date (line 2)
    m = re.search(
        r"^(.*?),\s+(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+(\d+\s+\w+\s+\d{4})\s+Start time:\s+(\d+:\d+)",
        lines[1] if len(lines) > 1 else "",
    )
    if m:
        meta["venue"] = m.group(1).strip()
        try:
            meta["game_date"] = datetime.strptime(m.group(2), "%d %b %Y").strftime(
                "%Y-%m-%d"
            )
        except ValueError:
            meta["game_date"] = None
        meta["start_time"] = m.group(3)
    else:
        meta["venue"] = None
        meta["game_date"] = None
        meta["start_time"] = None

    # Game No.
    m = re.search(r"Game No\.\s*:\s*(\d+)", first_page_text)
    meta["game_no"] = m.group(1) if m else None
    # game_key is finalised below, after the score is parsed

    # Game Duration
    m = re.search(r"Game Duration\s*:\s*([\d:]+)", first_page_text)
    meta["game_duration"] = m.group(1) if m else None

    # Score line. Short names fit on one line with both teams
    # ("Team 3 66 – 84 Team 4"); long ones wrap, leaving the away team on a
    # later line ("City ... WEABL 66 – 56", "Report Generated: ...", "Copleston ...").
    score_line = None
    for line in lines:
        m = re.search(r"(.+?)\s+(\d+)\s+[–\-]\s+(\d+)(.*)$", line)
        if m and not score_line:
            score_line = m
            meta["home_team_full"] = m.group(1).strip()
            meta["home_score"] = _safe_int(m.group(2))
            meta["away_score"] = _safe_int(m.group(3))
            break

    # Build game_key.  Include the final score so two games that share a Game
    # No. (organiser error) always get distinct keys without any DB lookup.
    #   Same game re-uploaded  → same score → same key → normal upsert  ✓
    #   Different game, same no. → different score → different key       ✓
    if meta.get("game_no"):
        hs = meta.get("home_score")
        as_ = meta.get("away_score")
        if hs is not None and as_ is not None:
            meta["game_key"] = f"PDF_{meta['game_no']}_{hs}_{as_}"
        else:
            meta["game_key"] = f"PDF_{meta['game_no']}"
    else:
        meta["game_key"] = None

    # Away team: after the score on the same line, else the first line after it
    # that isn't "Report Generated", the quarter scores or the officials. Stop at
    # the quarter grid or coach labels: past them the names are box score
    # labels, which is how "Coach:" and "Quarter Starters:" became away teams.
    # Names may contain digits ("Team Gold 15U", "19+ Team 2").
    if score_line:
        meta["away_team_full"] = _clean_away_candidate(score_line.group(4)) or None
        sl_idx = next(
            (i for i, l in enumerate(lines) if re.search(r"\d+\s+[–\-]\s+\d+", l)),
            None,
        )
        if meta["away_team_full"] is None and sl_idx is not None:
            for candidate_line in lines[sl_idx + 1 :]:
                c = candidate_line.strip()
                if not c:
                    continue
                if c.startswith("(") or "Crew Chief" in c:
                    continue
                if re.search(r"\d+\s+[–\-]\s+\d+", c):
                    continue
                c_clean = _clean_away_candidate(c)
                if c_clean == "":
                    continue
                if c_clean is None:
                    break
                meta["away_team_full"] = c_clean
                break
    else:
        meta["home_team_full"] = None
        meta["away_team_full"] = None
        meta["home_score"] = None
        meta["away_score"] = None

    # Quarter scores e.g. "(20-16, 8-17, 17-9, 21-14)"
    m = re.search(r"\((\d+-\d+(?:,\s*\d+-\d+)*)\)", first_page_text)
    if m:
        meta["quarter_scores"] = [s.strip() for s in m.group(1).split(",")]
    else:
        meta["quarter_scores"] = []

    # Officials: "Crew Chief: X Umpire(s): Y , Z"
    m = re.search(r"Crew Chief:\s*(.+?)(?:Umpire\(s\):\s*(.+))?$", first_page_text, re.MULTILINE)
    if m:
        meta["officials"] = {
            "crew_chief": m.group(1).strip().rstrip(",").strip(),
            "umpires": m.group(2).strip() if m.group(2) else None,
        }
    else:
        meta["officials"] = None

    # Team abbreviations from section headers e.g. "Team Name (SOU)", "(TM3)", or "1 (one)"
    # Prefer matches followed by zero-width space (FIBA PDF section header marker).
    # Fall back to any (ABBR) on its own line if none found that way.
    # Allow 1-6 alphanumeric chars starting with letter OR digit (e.g. "14U", "R14U")
    abbrs = re.findall(r"\(([A-Za-z0-9]{1,6})\)\u200b", first_page_text)
    if len(abbrs) < 2:
        abbrs = []
        for _ln in first_page_text.splitlines():
            _m = re.match(r"^(.+?)\s*\(([A-Za-z0-9]{1,6})\)\s*$", _ln.strip())
            if _m and not re.search(r"\d{2}:\d{2}|\d+/\d+", _m.group(1)):
                abbrs.append(_m.group(2))
    meta["home_abbr"] = abbrs[0] if len(abbrs) > 0 else "HOME"
    meta["away_abbr"] = abbrs[1] if len(abbrs) > 1 else "AWAY"

    # Parse competition into components (parent league, age group, round)
    comp = meta.get("competition") or ""
    components = _parse_competition_components(comp)
    meta["parent_league"] = components["parent_league"]
    meta["age_group"] = components["age_group"]
    meta["round_name"] = components["round_name"]

    return meta


# ---------------------------------------------------------------------------
# Box Score Parser
# ---------------------------------------------------------------------------

_BS_ROW_RE = re.compile(
    r"^(\*?)(\d+)\s+(.+?)\s+(\d{1,3}:\d{2})\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(?:(-?\d+)\s+)?(-?\d+)$"
)

_BS_TOTALS_RE = re.compile(
    r"^Totals\s+(\d{1,3}:\d{2})\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(\d+/\d+)\s+([\d.]+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+"
    r"(-?\d+)\s+(?:(-?\d+)\s+)?(-?\d+)$"
)

_BS_TEAM_RE = re.compile(r"^Team/Coach\s+(.*)")

_SECTION_HEADER_RE = re.compile(
    r"^(.+?)\s*\(([A-Za-z0-9]{1,6})\)\s*(?:\u200b.*)?$"
)


def _parse_box_score_row(line: str):
    """
    Parse a player stat row from box score text.
    Returns dict or None.
    Columns: [*]Jersey Name Min FGM/A FG% 2PM/A 2P% 3PM/A 3P% FTM/A FT%
              OR DR TOT AS TO ST BS PF FD +/- EF PTS
    """
    line = line.strip()
    if not line:
        return None

    m = _BS_ROW_RE.match(line)
    if not m:
        return None

    starter = m.group(1) == "*"
    jersey = m.group(2)
    name = m.group(3).strip().rstrip(" (C)").strip()
    minutes = m.group(4)
    fgma = m.group(5)
    fgpct = _safe_float(m.group(6))
    tpma = m.group(7)
    tppct = _safe_float(m.group(8))
    thpma = m.group(9)
    thppct = _safe_float(m.group(10))
    ftma = m.group(11)
    ftpct = _safe_float(m.group(12))

    fgm, fga = _parse_ma(fgma)
    tpm, tpa = _parse_ma(tpma)
    thpm, thpa = _parse_ma(thpma)
    ftm, fta = _parse_ma(ftma)

    return {
        "starter": starter,
        "shirtnumber": jersey,
        "full_name": name,
        "sminutes": minutes,
        "sfieldgoalsmade": fgm,
        "sfieldgoalsattempted": fga,
        "sfieldgoalspercentage": fgpct,
        "stwopointersmade": tpm,
        "stwopointersattempted": tpa,
        "stwopointerspercentage": tppct,
        "sthreepointersmade": thpm,
        "sthreepointersattempted": thpa,
        "sthreepointerspercentage": thppct,
        "sfreethrowsmade": ftm,
        "sfreethrowsattempted": fta,
        "sfreethrowspercentage": ftpct,
        "sreboundsoffensive": _safe_int(m.group(13)),
        "sreboundsdefensive": _safe_int(m.group(14)),
        "sreboundstotal": _safe_int(m.group(15)),
        "sassists": _safe_int(m.group(16)),
        "sturnovers": _safe_int(m.group(17)),
        "ssteals": _safe_int(m.group(18)),
        "sblocks": _safe_int(m.group(19)),
        # BA (Blocks Against / sblocksreceived) is not present in Genius Sports
        # post-game PDF format — column does not appear in exported box scores.
        "sblocksreceived": None,
        "sfoulspersonal": _safe_int(m.group(20)),
        "sfoulson": _safe_int(m.group(21)),
        "splusminuspoints": _safe_int(m.group(22)),
        "eff_1": _safe_int(m.group(23)),   # None when EF column absent
        "spoints": _safe_int(m.group(24)),
    }


def _parse_totals_row(line: str):
    """Parse the Totals row. Returns dict or None."""
    line = line.strip()
    m = _BS_TOTALS_RE.match(line)
    if not m:
        return None

    fgm, fga = _parse_ma(m.group(2))
    tpm, tpa = _parse_ma(m.group(4))
    thpm, thpa = _parse_ma(m.group(6))
    ftm, fta = _parse_ma(m.group(8))

    return {
        "tot_sminutes": m.group(1),
        "tot_sfieldgoalsmade": fgm,
        "tot_sfieldgoalsattempted": fga,
        "tot_sfieldgoalspercentage": _safe_float(m.group(3)),
        "tot_stwopointersmade": tpm,
        "tot_stwopointersattempted": tpa,
        "tot_stwopointerspercentage": _safe_float(m.group(5)),
        "tot_sthreepointersmade": thpm,
        "tot_sthreepointersattempted": thpa,
        "tot_sthreepointerspercentage": _safe_float(m.group(7)),
        "tot_sfreethrowsmade": ftm,
        "tot_sfreethrowsattempted": fta,
        "tot_sfreethrowspercentage": _safe_float(m.group(9)),
        "tot_sreboundsoffensive": _safe_int(m.group(10)),
        "tot_sreboundsdefensive": _safe_int(m.group(11)),
        "tot_sreboundstotal": _safe_int(m.group(12)),
        "tot_sassists": _safe_int(m.group(13)),
        "tot_sturnovers": _safe_int(m.group(14)),
        "tot_ssteals": _safe_int(m.group(15)),
        "tot_sblocks": _safe_int(m.group(16)),
        "tot_sfoulspersonal": _safe_int(m.group(17)),
        "tot_sfoulson": _safe_int(m.group(18)),
        "splusminuspoints": _safe_int(m.group(19)),
        "tot_eff_1": _safe_int(m.group(20)),   # None when EF column absent
        "tot_spoints": _safe_int(m.group(21)),
    }


def _parse_footer_stats(text: str, home_abbr: str, away_abbr: str) -> tuple:
    """
    Parse the two-column footer stats block.
    Returns (home_extras, away_extras) dicts with tot_ keys.
    """
    home_e, away_e = {}, {}

    def _two_nums(pattern):
        m = re.search(pattern, text)
        if m:
            try:
                return int(m.group(1)), int(m.group(2))
            except (ValueError, IndexError):
                pass
        return None, None

    def _one_num(pattern):
        m = re.search(pattern, text)
        return _safe_int(m.group(1)) if m else None

    h, a = _two_nums(r"Points from Turnovers\s+(\d+)\s+(\d+)")
    if h is not None:
        home_e["tot_spointsfromturnovers"] = h
        away_e["tot_spointsfromturnovers"] = a

    m = re.search(r"Points in the Paint\s+(\d+)", text)
    m2 = re.search(r"Points in the Paint\s+\d+[^\d]+[\d.]+\s+(\d+)", text)
    if m:
        home_e["tot_spointsinthepaint"] = _safe_int(m.group(1))
    if m2:
        away_e["tot_spointsinthepaint"] = _safe_int(m2.group(1))

    h, a = _two_nums(r"Second Chance Points\s+(\d+)\s+(\d+)")
    if h is not None:
        home_e["tot_spointssecondchance"] = h
        away_e["tot_spointssecondchance"] = a

    m = re.search(r"Fast Break Points\s+(\d+)\s+(\d+)", text)
    if m:
        home_e["tot_spointsfastbreak"] = _safe_int(m.group(1))
        away_e["tot_spointsfastbreak"] = _safe_int(m.group(2))

    h, a = _two_nums(r"Bench Points\s+(\d+)\s+(\d+)")
    if h is not None:
        home_e["tot_sbenchpoints"] = h
        away_e["tot_sbenchpoints"] = a

    m = re.search(r"Biggest Lead\s+(\d+)[^\d]+(\d+)", text)
    if m:
        home_e["tot_sbiggestlead"] = m.group(1)
        away_e["tot_sbiggestlead"] = m.group(2)

    m = re.search(r"Biggest Scoring Run\s+(\d+)[^\d]+(\d+)", text)
    if m:
        home_e["tot_biggestscoringrun"] = m.group(1)
        away_e["tot_biggestscoringrun"] = m.group(2)

    n = _one_num(r"Lead Changes\s+(\d+)")
    if n is not None:
        home_e["tot_leadchanges"] = n
        away_e["tot_leadchanges"] = n

    n = _one_num(r"Times Tied\s+(\d+)")
    if n is not None:
        home_e["tot_timesscoreslevel"] = n
        away_e["tot_timesscoreslevel"] = n

    m = re.search(r"Time with Lead\s+([\d:]+)\s+([\d:]+)", text)
    if m:
        home_e["tot_timeleading"] = m.group(1)
        away_e["tot_timeleading"] = m.group(2)

    return home_e, away_e


def _parse_box_score(pdf, meta: dict, league_name: str, user_id: str, league_id: str = None) -> dict:
    """
    Parse FIBA Box Score PDF. Returns {player_count, team_count}.
    Writes to test.player_stats and test.team_stats.
    """
    game_key = meta["game_key"]
    league_id = league_id or get_or_create_league(league_name, user_id)
    ref_db = _get_pdf_ref_db()

    full_text = "\n".join(
        page.extract_text() or "" for page in pdf.pages
    )
    lines = full_text.split("\n")

    # We'll process the text to find two team sections
    # Section headers look like: "Team Name (ABR)" with optional zero-width space / assistant info
    # Player rows, Team/Coach row, Totals row follow

    team_sections = []
    current_section = None

    for line in lines:
        line_s = line.strip()
        if not line_s:
            continue

        # Section header detection: "SomeName (ABR)" pattern
        sh_m = _SECTION_HEADER_RE.match(line_s)
        if sh_m:
            raw_name = sh_m.group(1).strip()
            abbr = sh_m.group(2)
            # Must look like a team name (no stat-like content)
            if not re.search(r"\d{2}:\d{2}|\d+/\d+", raw_name):
                if current_section:
                    team_sections.append(current_section)
                current_section = {
                    "name": raw_name,
                    "abbr": abbr,
                    "players": [],
                    "totals": {},
                    "team_rebounds": {"or": 0, "dr": 0, "tot": 0},
                    "coach": None,
                }
                continue

        if current_section is None:
            continue

        # Coach line
        if line_s.startswith("Coach:"):
            current_section["coach"] = line_s.replace("Coach:", "").strip().split("  ")[0].strip()
            continue

        # DNP rows
        if line_s.endswith("DNP"):
            continue

        # Team/Coach rebounds row
        tc_m = _BS_TEAM_RE.match(line_s)
        if tc_m:
            parts = tc_m.group(1).strip().split()
            if len(parts) >= 3:
                current_section["team_rebounds"] = {
                    "or": _safe_int(parts[0]) or 0,
                    "dr": _safe_int(parts[1]) or 0,
                    "tot": _safe_int(parts[2]) or 0,
                }
            continue

        # Totals row
        if line_s.startswith("Totals "):
            totals = _parse_totals_row(line_s)
            if totals:
                current_section["totals"] = totals
            continue

        # Player row
        player_data = _parse_box_score_row(line_s)
        if player_data:
            current_section["players"].append(player_data)
        elif re.match(r"^\*?\d+\s+\S", line_s) and "/" in line_s:
            # Looks like a player row but didn't match — print for diagnosis
            print(f"🔍 UNMATCHED PLAYER ROW: {repr(line_s)}")

    if current_section:
        team_sections.append(current_section)

    if not team_sections:
        print(
            f"⚠️  PDF box_score: no team sections found for {game_key}. "
            f"First 30 lines of extracted text:\n"
            + "\n".join(repr(l) for l in lines[:30])
        )
    else:
        for sec in team_sections:
            print(
                f"🏀 PDF box_score: section '{sec['name']}' ({sec['abbr']}) "
                f"— {len(sec['players'])} player rows"
            )

    # Parse footer stats (below both team tables)
    # Footer appears after the last Totals row
    footer_idx = max(
        (i for i, l in enumerate(lines) if l.strip().startswith("Totals ")),
        default=len(lines) - 1,
    )
    footer_text = "\n".join(lines[footer_idx:])
    home_extras, away_extras = _parse_footer_stats(
        footer_text, meta.get("home_abbr", "HOME"), meta.get("away_abbr", "AWAY")
    )

    # Determine which section is home (side 1) and away (side 2)
    # First section = home, second = away (matches PDF order)
    home_abbr = meta.get("home_abbr", "")
    away_abbr = meta.get("away_abbr", "")

    def _get_side(section, idx):
        if section["abbr"] == home_abbr:
            return "1"
        if section["abbr"] == away_abbr:
            return "2"
        return str(idx + 1)

    player_records = []
    team_records = []
    extras_by_abbr = {
        home_abbr: home_extras,
        away_abbr: away_extras,
    }

    for idx, section in enumerate(team_sections):
        side = _get_side(section, idx)
        team_name = normalize_team_name(section["name"])
        team_id = get_or_create_team(league_id, team_name, user_id)

        # Team stats record
        team_rec = {
            "game_key": game_key,
            "league_id": league_id,
            "team_id": team_id,
            "name": team_name,
            "side": side,
            "score": meta.get("home_score") if side == "1" else meta.get("away_score"),
            "identifier_duplicate": f"{game_key}_{team_id}",
        }
        team_rec.update(section["totals"])
        # Merge team rebounds into totals
        tr = section["team_rebounds"]
        team_rec["tot_sreboundsteam"] = tr.get("tot", 0)
        team_rec["tot_sreboundsteamoffensive"] = tr.get("or", 0)
        team_rec["tot_sreboundsteamdefensive"] = tr.get("dr", 0)
        # Merge footer extras
        extras = extras_by_abbr.get(section["abbr"], {})
        team_rec.update(extras)

        # Quarter scores from meta
        qs = meta.get("quarter_scores", [])
        for qi, qs_val in enumerate(qs[:4], 1):
            parts = qs_val.split("-")
            if len(parts) == 2:
                if side == "1":
                    team_rec[f"p{qi}_score"] = _safe_int(parts[0])
                else:
                    team_rec[f"p{qi}_score"] = _safe_int(parts[1])

        if section.get("coach"):
            team_rec["coach"] = section["coach"]

        team_records.append(team_rec)

        # Player stats records
        for p in section["players"]:
            full_name = p["full_name"]
            player_id = get_or_create_player(
                full_name, team_id, p.get("shirtnumber"), team_name, league_id, user_id
            )

            p_rec = {
                "game_key": game_key,
                "league_id": league_id,
                "team_id": team_id,
                "player_id": player_id,
                "full_name": full_name,
                "team_name": team_name,
                "side": side,
                "identifier_duplicate": f"{game_key}_{team_id}_{p.get('shirtnumber', player_id)}",
            }
            for k, v in p.items():
                if k not in ("full_name",):
                    p_rec[k] = v

            player_records.append(p_rec)

    _ensure_game_schedule_stub(game_key, meta, league_id)
    pc = _upsert("player_stats", player_records, "identifier_duplicate")
    tc = _upsert("team_stats", team_records, "identifier_duplicate")

    return {"player_count": pc, "team_count": tc}


# ---------------------------------------------------------------------------
# Play-by-Play Parser
# ---------------------------------------------------------------------------

_PBP_HEADER_SENTINEL = "Game Time"
_QUARTER_RE = re.compile(r"^Quarter\s+(\d+)$", re.IGNORECASE)
_CLOCK_RE = re.compile(r"^\s{0,6}(\d{2}:\d{2})\s*(.*)", re.DOTALL)
_STARTERS_RE = re.compile(
    r"^((?:[A-Z]{2,5}|SOU|COP))\s+(\d+\s+\S+\s+\S+(?:\s+\d+\s+\S+\s+\S+)*)$"
)
_PLAYER_IN_EVENT_RE = re.compile(r"(\d+)\s+([A-Z][A-Z\-]+)\s+[A-Z]")
_SCORE_RE = re.compile(r"\b(\d+)[-–](\d+)\b")


def _action_type_from_desc(desc: str) -> str:
    desc_l = desc.lower()
    if "2pt fg" in desc_l or "3pt fg" in desc_l:
        if "made" in desc_l:
            return "2pts" if "2pt" in desc_l else "3pts"
        return "shot"
    if "free throw" in desc_l:
        return "freethrow"
    if "rebound" in desc_l:
        return "rebound"
    if "turnover" in desc_l:
        return "turnover"
    if "steal" in desc_l:
        return "steal"
    if "foul" in desc_l:
        return "foul"
    if "assist" in desc_l:
        return "assist"
    if "block" in desc_l:
        return "block"
    if "substitution" in desc_l:
        return "sub"
    if "jumpball" in desc_l or "jump ball" in desc_l:
        return "jumpball"
    return "event"


def _build_player_team_map(all_starters_lines: list) -> dict:
    """
    Build SURNAME.upper() → team_abbr mapping from starters lines like:
    "SOU 5 Dioramma A 8 Habbal A ..."
    """
    player_map = {}
    for line in all_starters_lines:
        parts = line.strip().split()
        if not parts:
            continue
        abbr = parts[0]
        i = 1
        while i < len(parts):
            if parts[i].isdigit():
                i += 1
                if i < len(parts):
                    surname = parts[i].upper()
                    player_map[surname] = abbr
                    i += 1
                    if i < len(parts) and len(parts[i]) == 1 and parts[i].isalpha():
                        i += 1
            else:
                i += 1
    return player_map


def _is_page_header_line(line: str) -> bool:
    """True if the line is part of the repeated per-page header block."""
    line_s = line.strip()
    triggers = [
        "Scoring by 5 Minute intervals",
        "Quarter Starters:",
        "Crew Chief:",
        "Game Duration:",
        "Report Generated:",
        "Start time:",
        "Game No.:",
        "Q1 Q2 Q3 Q4",
    ]
    for t in triggers:
        if line_s.startswith(t) or t in line_s:
            return True
    # The column header "Game Time   SOU   Score   Diff   COP"
    if re.match(r"^\s*Game Time\s+\S+\s+Score\s+Diff\s+\S+", line_s):
        return True
    # Scoring intervals data line (any team abbr followed by two numbers)
    if re.match(r"^\s*[A-Za-z][A-Za-z0-9]{1,4}\s+\d+\s+\d+", line_s) and "Scoring" not in line_s:
        return True
    return False


def _parse_action_fields(text: str, action_type: str) -> dict:
    """
    Extract structured fields from a PBP event description string.
    Returns dict with player_name, team_no, sub_type, qualifiers, success, scoring.
    """
    fields: dict = {
        "player_name": None,
        "team_no": None,
        "sub_type": None,
        "qualifiers": None,
        "success": None,
        "scoring": False,
    }
    tl = text.lower()

    # Player: "NN SURNAME[-PART] I" at start of description (all-caps surname)
    pm = re.match(r"(\d{1,2})\s+([A-Z][A-Z'\-]+(?:[-\s][A-Z][A-Z'\-]+)*)\s+([A-Z])\b", text)
    if pm:
        fields["team_no"] = pm.group(1)
        fields["player_name"] = f"{pm.group(2)} {pm.group(3)}"

    # Shot
    if action_type in ("shot", "2pts", "3pts"):
        fields["sub_type"] = "2pt" if "2pt fg" in tl else "3pt" if "3pt fg" in tl else None
        fields["success"] = "made" in tl
        fields["scoring"] = fields["success"]

    # Free throw
    if action_type == "freethrow":
        fields["sub_type"] = "free throw"
        fields["success"] = "made" in tl
        fields["scoring"] = fields["success"]

    # Rebound
    if action_type == "rebound":
        if "offensive" in tl:
            fields["sub_type"] = "offensive"
        elif "defensive" in tl:
            fields["sub_type"] = "defensive"

    # Foul
    if action_type == "foul":
        for st in ("shooting", "received", "drawn", "offensive", "technical", "flagrant", "clear path"):
            if st in tl:
                fields["sub_type"] = st
                break

    # Substitution
    if action_type == "sub":
        fields["sub_type"] = "in" if "substitution in" in tl else "out" if "substitution out" in tl else None

    # Qualifiers — stored as text[] in DB; return a Python list so PostgREST
    # serialises it correctly as a PostgreSQL array.
    qs = [q for q in (
        "fast break", "from turnover", "second chance",
        "in the paint", "outside the paint",
        "jump shot", "layup", "dunk", "hook shot",
    ) if q in tl]
    if qs:
        fields["qualifiers"] = qs   # list, not a joined string

    return fields


def _parse_pbp(pdf, meta: dict, league_id: str, home_team_id: str, away_team_id: str) -> dict:
    """
    Parse FIBA Play by Play PDF into live_events records.

    Layout analysis (layout=True, COL_SPLIT=46):
      Header positions: TM1@24  Score@40  Diff@47  TM2@63
      Rule: if chars 0-46 (after removing the clock token) contain any letter
            → the ENTIRE line is a home event (right side is continuation, not away).
      Otherwise → chars 46+ hold an away event; score may appear in chars 0-46.

    Orphan lines: some action text appears on a layout row BEFORE its clock
    (the clock sits on the next row). We buffer these and retroactively assign
    the clock when it arrives.

    Returns {event_count}.
    """
    game_key = meta["game_key"]
    home_abbr = meta.get("home_abbr", "HOME")
    away_abbr = meta.get("away_abbr", "AWAY")

    COL_SPLIT = 46
    abbr_to_team = {home_abbr: home_team_id, away_abbr: away_team_id}
    player_team_map: dict = {}   # SURNAME.upper() → team_abbr

    class _RawLine:
        __slots__ = ("period", "clock", "side", "text")
        def __init__(self, period, clock, side, text):
            self.period = period
            self.clock = clock
            self.side = side   # "home" | "away" | "score"
            self.text = text

    raw_lines: list = []
    current_period = 1
    current_clock = None
    pending_orphan: tuple | None = None  # (period, side, text) waiting for its clock
    # True after a clock-only (or clock+score) line: the *next* no-clock action
    # line is a continuation, not a new orphan.
    last_line_was_clock_only = False

    def _flush_orphan(clock):
        nonlocal pending_orphan
        if pending_orphan:
            raw_lines.append(_RawLine(pending_orphan[0], clock, pending_orphan[1], pending_orphan[2]))
            pending_orphan = None

    for page in pdf.pages:
        text_layout = page.extract_text(layout=True) or ""
        skip_header = True

        for raw_line in text_layout.split("\n"):
            if skip_header:
                if re.match(r"^\s*Game Time", raw_line):
                    skip_header = False
                continue

            if _is_page_header_line(raw_line):
                continue

            stripped = raw_line.strip()
            if not stripped:
                continue

            # Quarter starters: "ABBR N Surname I N2 Surname2 I2 ..."
            if re.match(r"^[A-Za-z][A-Za-z0-9]{1,4}\s+\d+\s+\S", stripped):
                _collect_starters(stripped, player_team_map)
                continue

            # Quarter header "Quarter N"
            qm = _QUARTER_RE.match(stripped)
            if qm:
                _flush_orphan(current_clock)
                current_period = int(qm.group(1))
                current_clock = None
                last_line_was_clock_only = False
                continue

            # Detect clock in first 10 chars
            clock_m = re.match(r"^\s{0,8}(\d{2}:\d{2})", raw_line)
            if clock_m:
                new_clock = clock_m.group(1)
                _flush_orphan(new_clock)   # retroactively give clock to any buffered orphan
                current_clock = new_clock

            # Split into home-column and away-column portions
            left = raw_line[:COL_SPLIT]
            right = raw_line[COL_SPLIT:].strip() if len(raw_line) > COL_SPLIT else ""

            # Check for action letters in home column (after removing clock token)
            left_no_clock = re.sub(r"^\s*\d{2}:\d{2}\s*", "", left).strip()
            has_home_letters = bool(re.search(r"[A-Za-z]", left_no_clock))

            # Strip leading diff value (bare number) from away column
            right_clean = re.sub(r"^-?\d+\s{2,}", "", right).strip()
            # A score line sometimes leaves just a lone diff number or counter — ignore it
            if re.match(r"^-?\d+$", right_clean) or re.match(r"^\(\d+\)$", right_clean):
                right_clean = ""

            score_in_left = bool(re.search(r"\d+-\d+", left_no_clock))

            if has_home_letters:
                # Entire line belongs to home team; right side is a text continuation
                full = re.sub(r"^\s*\d{2}:\d{2}\s*", "", (left + right)).strip()
                if clock_m:
                    # Action on same layout line as its clock — emit directly
                    raw_lines.append(_RawLine(current_period, current_clock, "home", full))
                    last_line_was_clock_only = False
                elif last_line_was_clock_only:
                    # Continuation that follows a clock-only / clock+score row —
                    # current_clock is already correct; emit directly so it merges
                    raw_lines.append(_RawLine(current_period, current_clock, "home", full))
                    # keep last_line_was_clock_only True: further continuations can follow
                else:
                    # True orphan: action appears before its clock row
                    if pending_orphan:
                        raw_lines.append(_RawLine(
                            pending_orphan[0], current_clock, pending_orphan[1], pending_orphan[2]))
                    pending_orphan = (current_period, "home", full)
            else:
                # Home column is empty (spaces / clock / score only)
                if right_clean:
                    raw_lines.append(_RawLine(current_period, current_clock, "away", right_clean))
                    last_line_was_clock_only = False
                if score_in_left:
                    # Preserve diff from the start of right (before it was cleaned)
                    diff_prefix = re.match(r"^(-?\d+)\s", right.strip()) if right else None
                    score_text = left_no_clock.strip()
                    if diff_prefix:
                        score_text = score_text + "   " + diff_prefix.group(1)
                    raw_lines.append(_RawLine(current_period, current_clock, "score", score_text))

                # Track whether this was effectively a clock-only line so the next
                # no-clock content line is treated as continuation, not a new orphan
                if clock_m and not right_clean and not has_home_letters:
                    last_line_was_clock_only = True
                elif not clock_m and not right_clean:
                    pass  # blank/score-only — don't change the flag
                elif right_clean:
                    last_line_was_clock_only = False

    _flush_orphan(current_clock)

    # ── Build events ─────────────────────────────────────────────────────────
    events = []
    action_counter = 0
    running_score: str | None = None
    running_diff: int | None = None

    # Merge consecutive lines with same (period, clock, side) into one text block.
    # Do NOT merge if the continuation line starts with its own player reference —
    # that signals a new event happening at the same clock, not a text wrap.
    _PLAYER_START_RE = re.compile(r"^\d{1,2}\s+[A-Z]")
    merged: list = []
    for rl in raw_lines:
        if (merged
                and merged[-1][0] == rl.period
                and merged[-1][1] == rl.clock
                and merged[-1][2] == rl.side
                and not _PLAYER_START_RE.match(rl.text)):
            merged[-1] = (merged[-1][0], merged[-1][1], merged[-1][2],
                          merged[-1][3] + " " + rl.text)
        else:
            merged.append([rl.period, rl.clock, rl.side, rl.text])

    for period, clock, side, text in merged:
        text = text.strip()
        if not text:
            continue

        if side == "score":
            # Diff is optional — may be absent if stripped to right-column earlier
            sm = re.search(r"(\d+-\d+)(?:\s+(-?\d+))?", text)
            if sm:
                running_score = sm.group(1)
                if sm.group(2):
                    running_diff = _safe_int(sm.group(2))
            continue

        # Extract and remove inline score+diff from action text
        inline_m = re.search(r"(\d+-\d+)\s+(-?\d+)", text)
        if inline_m:
            running_score = inline_m.group(1)
            running_diff = _safe_int(inline_m.group(2))
            text = re.sub(r"\s+\d+-\d+\s+-?\d+", "", text).strip()

        team_id = home_team_id if side == "home" else away_team_id if side == "away" else None

        # Refine team attribution from player surname lookup
        player_id = None
        pm = re.search(r"\b(\d{1,2})\s+([A-Z][A-Z'\-]+(?:[-\s][A-Z][A-Z'\-]+)*)\s+([A-Z])\b", text)
        if pm:
            jersey_num, surname, initial = pm.group(1), pm.group(2), pm.group(3)
            player_abbr = player_team_map.get(surname)
            if player_abbr and player_abbr in abbr_to_team:
                team_id = abbr_to_team[player_abbr]
            try:
                if team_id:
                    player_id = get_or_create_player(
                        f"{surname} {initial}", team_id, jersey_num, None, league_id
                    )
            except Exception as e:
                log.debug("PBP player lookup failed for '%s %s': %s", surname, initial, e)

        action_type = _action_type_from_desc(text)
        af = _parse_action_fields(text, action_type)
        action_counter += 1

        events.append({
            "game_key": game_key,
            "league_id": league_id,
            "team_id": team_id,
            "player_id": player_id,
            "player_name": af["player_name"],
            "team_no": af["team_no"],
            "action_number": action_counter,
            "period": period,
            "clock": clock,
            "action_type": action_type,
            "sub_type": af["sub_type"],
            "qualifiers": af["qualifiers"],
            "success": af["success"],
            "scoring": af["scoring"],
            "description": text,
            "score": running_score,
            "score_diff": running_diff,
        })

    if not events:
        return {"event_count": 0}

    _ensure_game_schedule_stub(game_key, meta, league_id)
    count = _insert_batch("live_events", events)
    return {"event_count": count}


def _collect_starters(line: str, player_map: dict) -> None:
    """Parse 'SOU 5 SURNAME I 8 SURNAME2 I2 ...' and populate player_map."""
    parts = line.strip().split()
    if not parts:
        return
    abbr = parts[0]
    i = 1
    while i < len(parts):
        if parts[i].isdigit():
            i += 1
            if i < len(parts):
                surname = parts[i].upper()
                player_map[surname] = abbr
                i += 1
                # Skip first-name initial if present
                if i < len(parts) and len(parts[i]) == 1 and parts[i].isalpha():
                    i += 1
        else:
            i += 1


# ---------------------------------------------------------------------------
# Lineup Analysis Parser
# ---------------------------------------------------------------------------

_LINEUP_STATS_RE = re.compile(
    r"^(.*?)\s+(\d{1,2}:\d{2})\s+(\d+-\d+)\s+(-?\d+)\s+([\d.]+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$"
)
_LINEUP_HEADER_WORDS = {
    "Lineup", "Time", "Score", "Diff", "Pts/Min", "Reb", "Stl", "Tov", "Ass"
}


def _normalize_lineup(raw: str) -> str:
    """Strip zero-width spaces and normalise spacing."""
    s = raw.replace("\u200b", "").strip()
    parts = [p.strip().rstrip("/").strip() for p in s.split("/") if p.strip().rstrip("/").strip()]
    return " / ".join(parts)


def _resolve_team_from_meta(meta: dict, league_id: str, user_id=None) -> dict:
    """
    Pre-resolve home and away team IDs from the PDF header metadata.
    Returns {"home": (name, team_id), "away": (name, team_id)}.
    """
    result = {}
    for side in ("home", "away"):
        raw = meta.get(f"{side}_team_full") or ""
        name = normalize_team_name(raw) if raw else None
        tid = get_or_create_team(league_id, name, user_id) if name else None
        result[side] = (name, tid)
    return result


def _is_known_team_header(line_s: str, known_names: list) -> str | None:
    """
    Check if a stripped line exactly matches one of the known team full names
    (after normalisation). Returns the matched name or None.
    """
    norm = normalize_team_name(line_s)
    for kn in known_names:
        if kn and norm and kn.lower() == norm.lower():
            return kn
    return None


def _parse_lineup(pdf, meta: dict, league_id: str) -> dict:
    """
    Parse Line Up Analysis PDF into lineup_stats records.
    Uses metadata-derived team names as anchors for section detection.
    """
    game_key = meta["game_key"]
    team_map = _resolve_team_from_meta(meta, league_id)
    home_name, home_tid = team_map["home"]
    away_name, away_tid = team_map["away"]
    known_names = [n for n in (home_name, away_name) if n]

    current_team_name = None
    current_team_id = None
    records = []

    PAGE_HEADER_TOKENS = {
        "WEABL", "Essex", "Game", "Report", "Crew", "Scoring", "Q1", "Q2", "Q3", "Q4",
    }

    for page in pdf.pages:
        text = page.extract_text() or ""
        in_page_header = True

        for line in text.split("\n"):
            line_s = line.strip()
            if not line_s:
                continue

            # Skip the per-page report header block
            if in_page_header:
                words_first = line_s.split()[0] if line_s.split() else ""
                # Column header signals end of per-page header
                if {"Lineup", "Time", "Score"}.issubset(set(line_s.split())):
                    in_page_header = False
                    continue
                # Detect a known team section header inside the header block too
                matched = _is_known_team_header(line_s, known_names)
                if matched:
                    name_norm = normalize_team_name(matched)
                    if name_norm == normalize_team_name(home_name or ""):
                        current_team_name, current_team_id = home_name, home_tid
                    else:
                        current_team_name, current_team_id = away_name, away_tid
                continue

            # Column header row — skip
            if {"Lineup", "Time"}.issubset(set(line_s.split())):
                continue

            # Team section header: must match a known team name exactly
            matched = _is_known_team_header(line_s, known_names)
            if matched:
                name_norm = normalize_team_name(matched)
                if name_norm == normalize_team_name(home_name or ""):
                    current_team_name, current_team_id = home_name, home_tid
                else:
                    current_team_name, current_team_id = away_name, away_tid
                continue

            # Lineup data row
            m = _LINEUP_STATS_RE.match(line_s)
            if m:
                raw_lineup = m.group(1)
                lineup_str = _normalize_lineup(raw_lineup)
                if not lineup_str:
                    continue

                ident = f"{game_key}_{_short_hash(lineup_str)}_{current_team_id or 'none'}"

                records.append({
                    "game_key": game_key,
                    "league_id": league_id,
                    "team_id": current_team_id,
                    "team_name": current_team_name,
                    "lineup": lineup_str,
                    "time_on_court": m.group(2),
                    "score": m.group(3),
                    "score_diff": _safe_int(m.group(4)),
                    "pts_per_min": _safe_float(m.group(5)),
                    "rebounds": _safe_int(m.group(6)),
                    "steals": _safe_int(m.group(7)),
                    "turnovers": _safe_int(m.group(8)),
                    "assists": _safe_int(m.group(9)),
                    "source_type": "pdf",
                    "identifier_duplicate": ident,
                })

    count = _upsert("lineup_stats", records, "identifier_duplicate")
    return {"lineup_count": count}


# ---------------------------------------------------------------------------
# Player Plus/Minus Parser
# ---------------------------------------------------------------------------

_PM_DATA_RE = re.compile(
    r"^(\d+)\s+(.+?)\s+(\d{2}:\d{2})\s+(\d{2}:\d{2})\s+"
    r"(\d+-\d+)\s+(\d+-\d+)\s+"
    r"(-?\d+)\s+(-?\d+)\s+"
    r"([\d.]+)\s+([\d.]+)\s+"
    r"(\d+)\s+(\d+)\s+"
    r"(\d+)\s+(\d+)\s+"
    r"(\d+)\s+(\d+)\s+"
    r"(\d+)\s+(\d+)$"
)


def _parse_plus_minus(pdf, meta: dict, league_id: str) -> dict:
    """
    Parse Player Plus/Minus Summary PDF into player_plus_minus records.
    Uses metadata-derived team names as anchors for section detection.
    Identifier: game_key + player_id for correct deduplication semantics.
    """
    game_key = meta["game_key"]
    team_map = _resolve_team_from_meta(meta, league_id)
    home_name, home_tid = team_map["home"]
    away_name, away_tid = team_map["away"]
    known_names = [n for n in (home_name, away_name) if n]

    current_team_name = None
    current_team_id = None
    records = []
    in_section = False
    skip_col_header = 0

    DATA_HEADER_WORDS = {"Mins", "Score", "Points", "Diff", "Assists", "Rebounds", "Steals", "Turnovers", "On", "Off", "No", "Name"}

    for page in pdf.pages:
        text = page.extract_text() or ""

        for line in text.split("\n"):
            line_s = line.strip()
            if not line_s:
                continue

            # Team section header: matched against known names from PDF header
            matched = _is_known_team_header(line_s, known_names)
            if matched:
                name_norm = normalize_team_name(matched)
                if name_norm == normalize_team_name(home_name or ""):
                    current_team_name, current_team_id = home_name, home_tid
                else:
                    current_team_name, current_team_id = away_name, away_tid
                in_section = True
                skip_col_header = 2  # skip the 2 column header lines that follow
                continue

            if skip_col_header > 0:
                # Skip "Mins Score Points Diff..." and "On Off On Off..." header rows
                if set(line_s.split()) & DATA_HEADER_WORDS:
                    skip_col_header -= 1
                    continue
                skip_col_header = 0

            if not in_section:
                continue

            m = _PM_DATA_RE.match(line_s)
            if not m:
                # If we hit a line that looks like a new team header or page header, reset
                if not re.search(r"\d", line_s) and len(line_s) > 3:
                    if set(line_s.split()) & DATA_HEADER_WORDS:
                        skip_col_header = 1
                continue

            jersey = m.group(1)
            player_name = m.group(2).strip()

            player_id = None
            try:
                player_id = get_or_create_player(
                    player_name, current_team_id, jersey, current_team_name, league_id
                )
            except Exception as e:
                log.warning("Could not resolve player '%s': %s", player_name, e)

            # Identifier: game_key + player_id (required uniqueness semantics)
            ident = f"{game_key}_{player_id or _short_hash(f'{current_team_id}{player_name}')}"

            records.append({
                "game_key": game_key,
                "league_id": league_id,
                "team_id": current_team_id,
                "player_id": player_id,
                "full_name": player_name,
                "shirt_number": jersey,
                "team_name": current_team_name,
                "mins_on": m.group(3),
                "mins_off": m.group(4),
                "score_on": m.group(5),
                "score_off": m.group(6),
                "pts_diff_on": _safe_int(m.group(7)),
                "pts_diff_off": _safe_int(m.group(8)),
                "pts_per_min_on": _safe_float(m.group(9)),
                "pts_per_min_off": _safe_float(m.group(10)),
                "assists_on": _safe_int(m.group(11)),
                "assists_off": _safe_int(m.group(12)),
                "rebounds_on": _safe_int(m.group(13)),
                "rebounds_off": _safe_int(m.group(14)),
                "steals_on": _safe_int(m.group(15)),
                "steals_off": _safe_int(m.group(16)),
                "turnovers_on": _safe_int(m.group(17)),
                "turnovers_off": _safe_int(m.group(18)),
                "source_type": "pdf",
                "identifier_duplicate": ident,
            })

    count = _upsert("player_plus_minus", records, "identifier_duplicate")
    return {"plus_minus_count": count}


# ---------------------------------------------------------------------------
# Rotations Summary Parser
# ---------------------------------------------------------------------------

_ROT_STATS_RE = re.compile(
    r"^(\d+)\s+(\d{2}:\d{2})\s+(\d+)\s+(\d{2}:\d{2})\s+(\d{2}:\d{2})\s+"
    r"(\d+-\d+)\s+(-?\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$"
)


def _parse_rotations(pdf, meta: dict, league_id: str) -> dict:
    """
    Parse Rotations Summary PDF into rotations_summary records.
    Uses metadata-derived team names as anchors for section detection.
    The lineup can wrap over multiple text lines; a stats line (matching
    _ROT_STATS_RE) always follows the complete lineup.
    """
    game_key = meta["game_key"]
    team_map = _resolve_team_from_meta(meta, league_id)
    home_name, home_tid = team_map["home"]
    away_name, away_tid = team_map["away"]
    known_names = [n for n in (home_name, away_name) if n]

    current_team_name = None
    current_team_id = None
    records = []
    lineup_buffer = []

    COL_HEADER_WORDS = {"Quarter", "Time", "Lineup", "Score", "Reb", "Stl", "Tov", "Ass",
                        "On", "Off", "Court", "Diff", "RebStlTovAss"}

    def flush_lineup():
        nonlocal lineup_buffer
        lineup_buffer = []

    for page in pdf.pages:
        text = page.extract_text() or ""

        for line in text.split("\n"):
            line_s = line.strip()
            if not line_s:
                continue

            # Team section header: matched against known names from PDF header
            matched = _is_known_team_header(line_s, known_names)
            if matched:
                flush_lineup()
                name_norm = normalize_team_name(matched)
                if name_norm == normalize_team_name(home_name or ""):
                    current_team_name, current_team_id = home_name, home_tid
                else:
                    current_team_name, current_team_id = away_name, away_tid
                continue

            # Skip pure column header rows
            words_set = set(line_s.split())
            if words_set & {"Quarter", "Time", "Lineup", "RebStlTovAss"}:
                flush_lineup()
                continue

            # Stats line: starts with a digit (quarter number) + MM:SS + ...
            m = _ROT_STATS_RE.match(line_s)
            if m:
                raw_lineup = " ".join(lineup_buffer)
                lineup_str = _normalize_lineup(raw_lineup)
                flush_lineup()

                if not lineup_str or current_team_id is None:
                    continue

                ident = f"{game_key}_{_short_hash(lineup_str + m.group(1) + m.group(2))}_{current_team_id}"

                records.append({
                    "game_key": game_key,
                    "league_id": league_id,
                    "team_id": current_team_id,
                    "team_name": current_team_name,
                    "lineup": lineup_str,
                    "quarter_on": _safe_int(m.group(1)),
                    "time_on": m.group(2),
                    "quarter_off": _safe_int(m.group(3)),
                    "time_off": m.group(4),
                    "time_on_court": m.group(5),
                    "score": m.group(6),
                    "score_diff": _safe_int(m.group(7)),
                    "rebounds": _safe_int(m.group(8)),
                    "steals": _safe_int(m.group(9)),
                    "turnovers": _safe_int(m.group(10)),
                    "assists": _safe_int(m.group(11)),
                    "source_type": "pdf",
                    "identifier_duplicate": ident,
                })
                continue

            # Lineup text line (contains zero-width space or "/" separators)
            if "\u200b" in line_s or re.search(r"\d+-\s+\w+\s+\w+\s*/", line_s):
                lineup_buffer.append(line_s)
                continue

            # Short continuation of lineup (e.g. "Ensoll H/" or "Yebila E/")
            if current_team_id and lineup_buffer and re.match(r"^[A-Z][a-z\-]+\s+[A-Z]/?$", line_s):
                lineup_buffer.append(line_s)

    count = _upsert("rotations_summary", records, "identifier_duplicate")
    return {"rotation_count": count}


# ---------------------------------------------------------------------------
# Which competition an upload goes into
# ---------------------------------------------------------------------------
# A league admin can list the PDF titles a competition accepts
# (competition_upload_names), so a title that differs from the competition's
# own name still lands in the right place. REBA SL splits a stop into one
# competition per age group while the PDFs carry one title for the stop
# ("REBA SL Bristol stop FIBA"); the age group in the team names
# ("Team Gold 15U") picks between them.

_AGE_GROUP_RE = re.compile(r"(?<![\w+])(U\d{1,2}[WM]?|\d{1,2}U|\d{1,2}\+)(?![\w+])", re.IGNORECASE)


def _age_group_of(team_names) -> str | None:
    """The age group every team name carries ("Team Gold 15U" -> "15U"), else None."""
    found = set()
    for name in team_names:
        m = _AGE_GROUP_RE.search(name or "")
        if not m:
            return None
        found.add(m.group(1).upper())
    return found.pop() if len(found) == 1 else None


def _pick_upload_target(candidates: list, age_group: str | None) -> str | None:
    """candidates: competitions sharing the PDF title ({league_id, age_group}).
    A competition for a different age group never wins; of the rest, one wins
    outright, or the one for the teams' age group. None when still unclear."""
    if age_group:
        candidates = [
            c for c in candidates
            if not c.get("age_group") or c["age_group"].upper() == age_group
        ]
    if len(candidates) == 1:
        return candidates[0]["league_id"]
    if age_group:
        exact = [c for c in candidates if (c.get("age_group") or "").upper() == age_group]
        if len(exact) == 1:
            return exact[0]["league_id"]
    return None


def _family_rows(db, root_id: str) -> list:
    """Every competition under root_id (not root_id itself)."""
    seen, out, frontier = {root_id}, [], [root_id]
    while frontier:
        rows = (
            db.table("competitions").select("league_id, name, age_group, stop, parent_league_id")
            .in_("parent_league_id", frontier).execute().data or []
        )
        rows = [r for r in rows if r["league_id"] not in seen]
        seen.update(r["league_id"] for r in rows)
        out.extend(rows)
        frontier = [r["league_id"] for r in rows]
    return out


def _upload_name_candidates(db, title: str) -> list:
    """Competitions that list this PDF title, with their age group."""
    try:
        rows = (
            db.table("competition_upload_names").select("league_id")
            .ilike("name", _escape_ilike(title.strip()))
            .execute().data or []
        )
    except Exception as e:
        # The table arrives with a website migration; until then, match by name only.
        log.warning("competition_upload_names lookup failed: %s", e)
        return []
    ids = list({r["league_id"] for r in rows})
    if not ids:
        return []
    comps = db.table("competitions").select("league_id, age_group").in_("league_id", ids).execute().data or []
    return comps


def _create_child_competition(db, parent: dict, title: str, age_group: str | None, user_id: str | None) -> str:
    """A new competition under a season for a title it hasn't seen, one per age
    group, recorded under the title so the next upload finds it."""
    name = f"{title} ({age_group})" if age_group else title
    slug = _slugify(name)
    if db.table("competitions").select("league_id").eq("slug", slug).limit(1).execute().data:
        import uuid as _uuid
        slug = f"{slug}-{str(_uuid.uuid4())[:8]}"
    row = {
        "name": name,
        "slug": slug,
        "parent_league_id": parent["league_id"],
        "season": parent.get("season"),
        "competition_id": parent.get("competition_id"),
        "is_public": parent.get("is_public"),
        "age_group": age_group,
    }
    if user_id:
        row["created_by"] = user_id
    new_id = db.table("competitions").insert(row).execute().data[0]["league_id"]
    db.table("competition_upload_names").insert(
        {"league_id": new_id, "name": title, **({"added_by": user_id} if user_id else {})}
    ).execute()
    return new_id


def _resolve_upload_competition(db, title: str, selected_id: str | None, team_names, user_id: str | None) -> dict:
    """Where a PDF goes. Returns {"league_id", "created"} or {"error"}.

    1. A competition that lists the PDF title, inside the picked competition's
       family when one was picked; the teams' age group settles a shared title.
    2. A competition in the picked family named exactly like the title.
    3. A picked season run as stops (its competitions carry an age group or a
       stop number) and a title it hasn't seen: a new competition under it for
       this title and age group.
    4. Otherwise the picked competition (a typed title can't spawn a duplicate).
    5. Nothing picked: find or create a competition by the title (as before).
    """
    age_group = _age_group_of(team_names)
    has_title = bool(title) and title.strip().lower() != "unknown"
    selected = None
    family = None
    if selected_id:
        found = (
            db.table("competitions")
            .select("league_id, name, season, competition_id, is_public, age_group")
            .eq("league_id", selected_id).limit(1).execute().data
        )
        if not found:
            return {"error": f"league_id {selected_id} does not exist"}
        selected = found[0]
        family = [selected] + _family_rows(db, selected_id)

    if has_title:
        candidates = _upload_name_candidates(db, title)
        if family is not None:
            family_ids = {c["league_id"] for c in family}
            candidates = [c for c in candidates if c["league_id"] in family_ids]
        target = _pick_upload_target(candidates, age_group)
        if target:
            return {"league_id": target, "created": False}

    if not selected:
        return {"league_id": get_or_create_league(title, user_id), "created": False}

    if has_title:
        named = [c for c in family if (c.get("name") or "").strip().lower() == title.strip().lower()]
        target = _pick_upload_target(named, age_group)
        if target:
            return {"league_id": target, "created": False}
        runs_as_stops = any(
            c.get("age_group") or c.get("stop") is not None
            for c in family if c.get("parent_league_id") == selected_id
        )
        if runs_as_stops:
            new_id = _create_child_competition(db, selected, title, age_group, user_id)
            return {"league_id": new_id, "created": True}

    return {"league_id": selected_id, "created": False}


# ---------------------------------------------------------------------------
# Main Entry Point
# ---------------------------------------------------------------------------

def parse_pdf(pdf_file, league_name: str, provided_game_key: str = None, user_id: str = None, league_id: str = None) -> dict:
    """
    Main entry point for PDF ingestion.

    Args:
        pdf_file:           File-like object (binary) or path string.
        league_name:        Used for entity resolution via get_or_create_league.
        provided_game_key:  Override game_key if already known (e.g. from prior upload).
        user_id:            Optional user UUID for created_by tracking.
        league_id:          Existing competitions.league_id to attach the game to.
                            When given it wins over league_name, so a typo or a
                            suffix like "FIBA" can't spawn a duplicate league.

    Returns:
        dict with keys: skipped, message, game_key, report_type, counts
    """
    if not SUPABASE_URL or not SUPABASE_KEY:
        return {"error": "Missing Supabase credentials"}

    try:
        with pdfplumber.open(pdf_file) as pdf:
            if not pdf.pages:
                return {"error": "PDF has no pages"}

            first_page_text = pdf.pages[0].extract_text() or ""
            report_type = _detect_report_type(first_page_text)

            # --- Skip types ---
            if report_type in SKIP_TYPES:
                return {
                    "skipped": True,
                    "message": f"Skipping '{report_type}' — embedded image, no extractable data",
                    "report_type": report_type,
                    "counts": {},
                }

            if report_type == "unknown":
                return {
                    "skipped": True,
                    "message": "Could not detect Genius Sports report type",
                    "report_type": "unknown",
                    "counts": {},
                }

            meta = _parse_header(first_page_text)

            # Override game_key if provided
            if provided_game_key:
                meta["game_key"] = provided_game_key

            if not meta.get("game_key"):
                return {"error": "Could not extract Game No. from PDF header"}

            game_key = meta["game_key"]

            # game_key already encodes the final score (PDF_{game_no}_{home}_{away}),
            # so two games sharing the same Game No. but ending differently will
            # naturally get different keys — no DB lookup required.

            # If no league_name provided (or generic fallback), derive from PDF header.
            # meta["competition"] is e.g. "WEABL 2025-26" — use it directly.
            if not league_name or league_name.lower() in ("unknown", ""):
                competition = meta.get("competition") or ""
                # Strip common report-type suffixes to get the base league name
                for suffix in [
                    " Play by Play", " Line Up Analysis", " Player Plus/Minus",
                    " Rotations Summary", " Shot Chart", " Shot Areas", " Box Score",
                ]:
                    competition = competition.replace(suffix, "")
                league_name = competition.strip() or "Unknown"

            resolved = _resolve_upload_competition(
                _get_pdf_ref_db(), league_name, league_id,
                [meta.get("home_team_full") or "", meta.get("away_team_full") or ""], user_id,
            )
            if "error" in resolved:
                return {"error": resolved["error"]}
            league_id = resolved["league_id"]
            found = (
                _get_pdf_ref_db().table("competitions")
                .select("name").eq("league_id", league_id).limit(1).execute()
            )
            if found.data:
                league_name = found.data[0]["name"]

            print(f"🏀 PDF parse: type={report_type}, game_key={game_key}, league={league_name}")

            counts = {}

            if report_type == "box_score":
                counts = _parse_box_score(pdf, meta, league_name, user_id, league_id=league_id)

            elif report_type == "pbp":
                # Resolve teams for PBP
                home_team_name = normalize_team_name(meta.get("home_team_full") or "")
                away_team_name = normalize_team_name(meta.get("away_team_full") or "")
                home_team_id = get_or_create_team(league_id, home_team_name, user_id) if home_team_name else None
                away_team_id = get_or_create_team(league_id, away_team_name, user_id) if away_team_name else None
                counts = _parse_pbp(pdf, meta, league_id, home_team_id, away_team_id)

            elif report_type == "lineup":
                counts = _parse_lineup(pdf, meta, league_id)

            elif report_type == "plus_minus":
                counts = _parse_plus_minus(pdf, meta, league_id)

            elif report_type == "rotations":
                counts = _parse_rotations(pdf, meta, league_id)

            # Box scores are what feed possessions/efg/ratings — recompute advanced
            # stats for the game as soon as one lands, so metrics are ready
            # without a manual backfill run.
            if report_type == "box_score" and league_id:
                try:
                    compute_advanced_stats(league_id, [game_key])
                except Exception as e:
                    log.error("Error computing advanced stats for league=%s: %s", league_id, e, exc_info=True)

            return {
                "skipped": False,
                "message": f"Parsed {report_type} for game {game_key}",
                "report_type": report_type,
                "game_key": game_key,
                "game_no": meta.get("game_no"),
                "game_date": meta.get("game_date"),
                "competition": meta.get("competition"),
                "venue": meta.get("venue"),
                "home_team": meta.get("home_team_full"),
                "away_team": meta.get("away_team_full"),
                "home_score": meta.get("home_score"),
                "away_score": meta.get("away_score"),
                "league_id": league_id,
                "league_name": league_name,
                "created_league_ids": [league_id] if resolved["created"] else [],
                "counts": counts,
            }

    except Exception as e:
        log.error("PDF parse error: %s", e, exc_info=True)
        return {"error": str(e)}


def parse_pdf_header_only(pdf_file) -> dict:
    """
    Extract metadata from a Genius Sports PDF without writing anything to the DB.

    Returns a dict with:
      report_type, game_key, game_no, game_date, competition,
      parent_league, age_group, round_name,
      home_team, away_team, home_score, away_score, venue
    """
    if not SUPABASE_URL or not SUPABASE_KEY:
        return {"error": "Missing Supabase credentials"}
    try:
        with pdfplumber.open(pdf_file) as pdf:
            if not pdf.pages:
                return {"error": "PDF has no pages"}
            first_page_text = pdf.pages[0].extract_text() or ""
            report_type = _detect_report_type(first_page_text)
            meta = _parse_header(first_page_text)
            return {
                "report_type": report_type,
                "game_key": meta.get("game_key"),
                "game_no": meta.get("game_no"),
                "game_date": meta.get("game_date"),
                "competition": meta.get("competition"),
                "parent_league": meta.get("parent_league"),
                "age_group": meta.get("age_group"),
                "round_name": meta.get("round_name"),
                "home_team": meta.get("home_team_full"),
                "away_team": meta.get("away_team_full"),
                "home_score": meta.get("home_score"),
                "away_score": meta.get("away_score"),
                "venue": meta.get("venue"),
            }
    except Exception as e:
        log.error("parse_pdf_header_only error: %s", e, exc_info=True)
        return {"error": str(e)}
