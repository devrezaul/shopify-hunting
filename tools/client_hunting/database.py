"""SQLite persistence layer for client hunting data."""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from typing import Any

from tools.client_hunting.config import DB_PATH

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Safe column name validator (prevents SQL injection in dynamic queries)
# ---------------------------------------------------------------------------

_SESSIONS_COLUMNS = {
    "session_id", "country", "current_niche_idx", "current_country_idx",
    "status", "started_at", "updated_at", "manually_stopped", "error",
    "countries_total", "completed_niches", "completed_countries",
}
_RECORDS_COLUMNS = {
    "id", "session_id", "fb_page_url", "store_root_url", "country", "niche",
    "status", "fb_page_id", "fb_page_creation_date", "fb_ad_library_link",
    "total_products", "emails", "error_log", "created_at", "updated_at",
    "phone", "primary_email",
}


def _safe_columns(table: str, fields: dict) -> dict:
    """Validate and return only known columns for *table*."""
    allowed = _SESSIONS_COLUMNS if table == "sessions" else _RECORDS_COLUMNS
    safe = {k: v for k, v in fields.items() if k in allowed}
    unknown = set(fields) - allowed
    if unknown:
        logger.warning("Ignoring unknown %s columns: %s", table, unknown)
    return safe

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sessions (
    session_id    TEXT PRIMARY KEY,
    country       TEXT,
    current_niche_idx INTEGER DEFAULT 0,
    status        TEXT DEFAULT 'running',
    started_at    TEXT,
    updated_at    TEXT,
    manually_stopped INTEGER DEFAULT 0,
    error         TEXT
);

    CREATE TABLE IF NOT EXISTS niche_progress (
        session_id    TEXT,
        country       TEXT DEFAULT '',
        niche         TEXT,
        phase         TEXT DEFAULT 'pending',
        status        TEXT DEFAULT 'pending',
        error         TEXT,
        UNIQUE(session_id, country, niche, phase)
    );

CREATE TABLE IF NOT EXISTS records (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id          TEXT NOT NULL,
    fb_page_url         TEXT,
    store_root_url      TEXT NOT NULL,
    country             TEXT NOT NULL,
    niche               TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'New',
    fb_page_id          TEXT,
    fb_page_creation_date TEXT,
    fb_ad_library_link  TEXT,
    total_products      INTEGER,
    emails              TEXT,
    error_log           TEXT,
    created_at          TEXT DEFAULT (datetime('now')),
    updated_at          TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS checkpoints (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id          TEXT,
    country             TEXT DEFAULT '',
    niche               TEXT,
    phase               TEXT,
    completed_items     TEXT,
    UNIQUE(session_id, country, niche, phase)
);

CREATE TABLE IF NOT EXISTS record_niches (
    record_id   INTEGER NOT NULL,
    niche       TEXT NOT NULL,
    session_id  TEXT NOT NULL,
    PRIMARY KEY (record_id, niche)
);
"""


class ClientHuntingDB:
    """Thread-safe SQLite database for client hunting data.

    All write operations are serialised via ``threading.Lock()``.
    """

    def __init__(self, db_path: str | None = None) -> None:
        self._path = str(db_path or DB_PATH)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------

    def _init_schema(self) -> None:
        """Create tables if they do not exist.

        Handles migration from the old records schema (which had 30+ columns
        including ``url``, ``store_name``, ``shopify_detected``, etc.) to
        the simplified schema.  If the old table is detected it is dropped
        and recreated.
        """
        with self._lock:
            # Detect old records schema and migrate
            old_cols = {
                "url", "store_name", "shopify_detected", "shopify_confidence",
                "trust_score", "facebook_page_id", "facebook_page_name",
                "facebook_followers", "industry", "ad_count", "ad_spend_estimate",
                "ad_years_active", "email", "address", "instagram",
                "tiktok", "pinterest", "youtube", "store_tech_stack",
                "store_tech_details", "store_theme", "store_speed_score",
                "store_mobile_friendly", "store_has_blog", "store_has_reviews",
                "store_has_newsletter", "store_has_live_chat",
                "store_estimated_traffic", "store_estimated_revenue", "notes",
            }
            existing_cols = {
                r[1]
                for r in self._conn.execute(
                    "PRAGMA table_info(records)"
                ).fetchall()
            }
            if existing_cols & old_cols:
                logger.warning(
                    "Detected old records schema (%d columns) — dropping and "
                    "recreating with %d columns.",
                    len(existing_cols), 15,
                )
                self._conn.execute("DROP TABLE IF EXISTS records")
                self._conn.commit()

            self._conn.executescript(_SCHEMA_SQL)
            # Migration: add multi-country support columns
            try:
                self._conn.execute(
                    "ALTER TABLE sessions ADD COLUMN countries_total INTEGER DEFAULT 1"
                )
            except sqlite3.OperationalError:
                pass  # Column already exists
            try:
                self._conn.execute(
                    "ALTER TABLE sessions ADD COLUMN current_country_idx INTEGER DEFAULT 0"
                )
            except sqlite3.OperationalError:
                pass  # Column already exists
            # Migration: add phone column to records
            try:
                self._conn.execute(
                    "ALTER TABLE records ADD COLUMN phone TEXT"
                )
            except sqlite3.OperationalError:
                pass  # Column already exists
            # Migration: add primary_email column to records
            try:
                self._conn.execute(
                    "ALTER TABLE records ADD COLUMN primary_email TEXT DEFAULT ''"
                )
            except sqlite3.OperationalError:
                pass  # Column already exists
            # Migration: populate record_niches from existing records — one-time
            # only (guarded by PRAGMA user_version). Legacy DBs whose records
            # predate the junction table get their niches backfilled once; after
            # that, cleanup_completed_session() can empty record_niches without
            # it being silently rebuilt from preserved records on every open.
            try:
                row = self._conn.execute("PRAGMA user_version").fetchone()
                if row is not None and row[0] < 1:
                    self._conn.execute("""
                        INSERT OR IGNORE INTO record_niches (record_id, niche, session_id)
                        SELECT id, niche, session_id FROM records
                        WHERE niche IS NOT NULL AND niche != ''
                    """)
                    self._conn.execute("PRAGMA user_version = 1")
                    self._conn.commit()
            except Exception:
                pass
            self._conn.commit()

            # Migration: add country column to checkpoints
            old_cp_cols = {
                r[1]
                for r in self._conn.execute(
                    "PRAGMA table_info(checkpoints)"
                ).fetchall()
            }
            if "country" not in old_cp_cols:
                logger.info("Migrating checkpoints: adding country column")
                self._conn.executescript("""
                    CREATE TABLE checkpoints_v2 (
                        id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                        session_id          TEXT,
                        country             TEXT DEFAULT '',
                        niche               TEXT,
                        phase               TEXT,
                        completed_items     TEXT,
                        UNIQUE(session_id, country, niche, phase)
                    );
                    INSERT INTO checkpoints_v2
                        (id, session_id, country, niche, phase, completed_items)
                    SELECT id, session_id, '', niche, phase, completed_items
                    FROM checkpoints;
                    DROP TABLE checkpoints;
                    ALTER TABLE checkpoints_v2 RENAME TO checkpoints;
                """)
                self._conn.commit()
                logger.info("checkpoints migration complete")

            # Migration: add country column to niche_progress
            old_niche_cols = {
                r[1]
                for r in self._conn.execute(
                    "PRAGMA table_info(niche_progress)"
                ).fetchall()
            }
            if "country" not in old_niche_cols:
                logger.info("Migrating niche_progress: adding country column")
                self._conn.executescript("""
                    CREATE TABLE niche_progress_v2 (
                        session_id    TEXT,
                        country       TEXT DEFAULT '',
                        niche         TEXT,
                        phase         TEXT DEFAULT 'pending',
                        status        TEXT DEFAULT 'pending',
                        error         TEXT,
                        UNIQUE(session_id, country, niche, phase)
                    );
                    INSERT INTO niche_progress_v2
                        (session_id, country, niche, phase, status, error)
                    SELECT session_id, '', niche, phase, status, error
                    FROM niche_progress;
                    DROP TABLE niche_progress;
                    ALTER TABLE niche_progress_v2 RENAME TO niche_progress;
                """)
                self._conn.commit()
                logger.info("niche_progress migration complete")

    # ------------------------------------------------------------------
    # Sessions
    # ------------------------------------------------------------------

    def create_session(self, session_id: str, country: str, countries_total: int = 1) -> bool:
        """Create a new session. Returns ``False`` if it already exists."""
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            try:
                self._conn.execute(
                    """INSERT INTO sessions (session_id, country, status, started_at, updated_at, countries_total)
                       VALUES (?, ?, 'running', ?, ?, ?)""",
                    (session_id, country, now, now, countries_total),
                )
                self._conn.commit()
                logger.info(
                    "Session created: %s (country=%s, total_countries=%d)",
                    session_id, country, countries_total,
                )
                return True
            except sqlite3.IntegrityError:
                logger.warning("Session already exists: %s", session_id)
                return False

    def update_session(self, session_id: str, **kwargs: Any) -> None:
        """Update session fields (e.g., ``status``, ``error``)."""
        if not kwargs:
            return
        now = datetime.now(timezone.utc).isoformat()
        kwargs["updated_at"] = now
        safe = _safe_columns("sessions", kwargs)
        sets = ", ".join(f"{k} = ?" for k in safe)
        vals = list(safe.values()) + [session_id]
        with self._lock:
            self._conn.execute(
                f"UPDATE sessions SET {sets} WHERE session_id = ?", vals
            )
            self._conn.commit()

    def get_session_checkpoint(self, session_id: str) -> dict[str, Any] | None:
        """Return checkpoint (niche_idx + country_idx) for a session, or None."""
        with self._lock:
            row = self._conn.execute(
                "SELECT current_niche_idx, current_country_idx FROM sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
        return (
            {
                "current_niche_idx": row["current_niche_idx"],
                "current_country_idx": row["current_country_idx"] or 0,
            }
            if row
            else None
        )

    def update_session_checkpoint(self, session_id: str, niche_idx: int) -> None:
        """Update the current_niche_idx checkpoint for a session."""
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET current_niche_idx = ?, updated_at = ? WHERE session_id = ?",
                (niche_idx, datetime.now(timezone.utc).isoformat(), session_id),
            )
            self._conn.commit()

    def get_unfinished_sessions(self) -> list[dict[str, Any]]:
        """Return sessions that can be resumed (not completed, not manually stopped).

        Includes ``failed`` sessions so crash recovery creates one session
        per week instead of a new session on every crash.

        Ordered by progress descending (country idx, then niche idx, then
        newest first) so resume continues the furthest-progressed session
        instead of restarting from an earlier point.
        """
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM sessions
                   WHERE status != 'completed'
                   AND manually_stopped != 1
                   ORDER BY current_country_idx DESC,
                            current_niche_idx DESC,
                            started_at DESC""",
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_stale_sessions_failed(
        self,
        exclude_session_id: str | None = None,
        stale_after_seconds: int = 600,
    ) -> int:
        """Mark ``'running'`` sessions as ``'failed'`` only if they are stale.

        A session counts as stale when its ``updated_at`` is older than
        *stale_after_seconds* — i.e. no heartbeat/checkpoint has been written
        for a while, meaning the process that owned it is dead or stuck.
        Fresh ``running`` sessions (live instances) are left untouched so a
        second orchestrator never clobbers an active run.

        The *exclude_session_id* is also left untouched (for resume scenarios).

        Returns the count of sessions that were marked.
        """
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=stale_after_seconds)
        ).isoformat()
        marked = 0
        with self._lock:
            rows = self._conn.execute(
                "SELECT session_id FROM sessions WHERE status = 'running' AND updated_at < ?",
                (cutoff,),
            ).fetchall()
            for row in rows:
                sid = row["session_id"]
                if exclude_session_id and sid == exclude_session_id:
                    continue
                self._conn.execute(
                    """UPDATE sessions
                       SET status = 'failed', error = 'Stale session',
                           updated_at = ?
                       WHERE session_id = ?""",
                    (datetime.now(timezone.utc).isoformat(), sid),
                )
                marked += 1
            self._conn.commit()
        if marked:
            logger.warning(
                "Marked %d stale running session(s) as 'failed' (excluded=%s)",
                marked, exclude_session_id or "<none>",
            )
        return marked

    def heartbeat(self, session_id: str) -> None:
        """Touch ``updated_at`` to signal the session is still alive.

        Called periodically by the orchestrator's background heartbeat task;
        used by :meth:`mark_stale_sessions_failed` to distinguish a live
        instance from a crashed one.
        """
        with self._lock:
            self._conn.execute(
                "UPDATE sessions SET updated_at = ? WHERE session_id = ?",
                (datetime.now(timezone.utc).isoformat(), session_id),
            )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Niche progress
    # ------------------------------------------------------------------

    def get_niche_progress(
        self, session_id: str, niche: str, country: str = '',
        phase: str | None = None,
    ) -> dict[str, Any] | None:
        """Return the progress record for a (session, country, niche) pair, or ``None``.

        Parameters
        ----------
        phase : str, optional
            If provided, only return the row matching this phase
            (e.g. ``'overall'``). Without it, the first matching row
            (any phase) is returned, which is ambiguous.
        """
        with self._lock:
            if phase:
                row = self._conn.execute(
                    """SELECT * FROM niche_progress
                       WHERE session_id = ? AND country = ? AND niche = ? AND phase = ?""",
                    (session_id, country, niche, phase),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """SELECT * FROM niche_progress
                       WHERE session_id = ? AND country = ? AND niche = ?""",
                    (session_id, country, niche),
                ).fetchone()
        return dict(row) if row else None

    def upsert_niche_progress(
        self,
        session_id: str,
        niche: str,
        phase: str,
        status: str,
        country: str = '',
        error: str | None = None,
    ) -> None:
        """Insert or update a niche progress record."""
        with self._lock:
            self._conn.execute(
                """INSERT INTO niche_progress (session_id, country, niche, phase, status, error)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(session_id, country, niche, phase)
                   DO UPDATE SET status = excluded.status, error = excluded.error""",
                (session_id, country, niche, phase, status, error),
            )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Records
    # ------------------------------------------------------------------

    def store_record(self, session_id: str, niche: str, data: dict[str, Any]) -> int:
        """Insert or update a store record (upsert by ``store_root_url`` + ``session_id``).

        ``data`` accepts the following keys:

        =====================  ==========  ====================================
        Key                    Required    Description
        =====================  ==========  ====================================
        ``fb_page_url``        Yes         Facebook page URL
        ``store_root_url``     Yes         Root store URL (unique per session)
        ``country``            Yes         Country code
        ``niche``              Yes         Niche keyword
        ``status``             No          Defaults to ``'New'``
        ``fb_page_id``         No          Facebook page ID
        ``fb_page_creation_date`` No       Page creation date string
        ``fb_ad_library_link`` No          Facebook Ad Library link
        ``total_products``     No          Integer product count
        ``emails``             No          Comma/newline-separated emails
        ``error_log``          No          Error message text
        =====================  ==========  ====================================

        Returns the row ID.
        """
        store_root_url = data.get("store_root_url", "")
        country = data.get("country", "")
        resolved_niche = data.get("niche", niche)

        fields = {
            "fb_page_url": data.get("fb_page_url", ""),
            "store_root_url": store_root_url,
            "country": country,
            "niche": resolved_niche,
            "status": data.get("status", "New"),
            "fb_page_id": data.get("fb_page_id"),
            "fb_page_creation_date": data.get("fb_page_creation_date"),
            "fb_ad_library_link": data.get("fb_ad_library_link"),
            "total_products": data.get("total_products"),
            "emails": data.get("emails"),
            "error_log": data.get("error_log"),
        }

        with self._lock:
            # Global dedup: check if store_root_url already exists across any session
            global_existing = self._conn.execute(
                """SELECT id, session_id, status FROM records
                   WHERE store_root_url = ?""",
                (store_root_url,),
            ).fetchone()

            if global_existing:
                if global_existing["session_id"] == session_id:
                    # Same session — update existing record (may be different niche)
                    fields["updated_at"] = datetime.now(timezone.utc).isoformat()
                    sets = ", ".join(f"{k} = ?" for k in fields)
                    vals = list(fields.values()) + [global_existing["id"]]
                    self._conn.execute(
                        f"UPDATE records SET {sets} WHERE id = ?", vals
                    )
                    row_id = global_existing["id"]
                else:
                    # Different session — skip, store already collected
                    logger.info(
                        "Cross-session dedup: store_root_url=%s already in session %s (status=%s), skipping",
                        store_root_url, global_existing["session_id"], global_existing["status"],
                    )
                    row_id = global_existing["id"]
            else:
                fields["session_id"] = session_id
                cols = ", ".join(fields.keys())
                placeholders = ", ".join("?" for _ in fields)
                cur = self._conn.execute(
                    f"INSERT INTO records ({cols}) VALUES ({placeholders})",
                    list(fields.values()),
                )
                row_id = cur.lastrowid

            # Accumulate niche in record_niches junction table
            if row_id and resolved_niche:
                self._conn.execute(
                    "INSERT OR IGNORE INTO record_niches (record_id, niche, session_id) VALUES (?, ?, ?)",
                    (row_id, resolved_niche, session_id),
                )

            self._conn.commit()
        return row_id

    def get_records_by_status(
        self, session_id: str, status: str | None = None
    ) -> list[dict[str, Any]]:
        """Return records for a session, optionally filtered by ``status``.

        If ``status`` is ``None``, all records for the session are returned.
        """
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    """SELECT * FROM records
                       WHERE session_id = ? AND status = ?
                       ORDER BY id ASC""",
                    (session_id, status),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """SELECT * FROM records
                       WHERE session_id = ?
                       ORDER BY id ASC""",
                    (session_id,),
                ).fetchall()
        return [dict(r) for r in rows]

    def get_records_by_niche(
        self, session_id: str, niche: str, status: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return records for a session+niche, optionally filtered by status.

        Uses the ``record_niches`` junction table to find all records
        associated with the given niche (including records that may have
        been updated to a different primary niche).
        """
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    """SELECT r.* FROM records r
                       JOIN record_niches rn ON r.id = rn.record_id
                       WHERE r.session_id = ? AND rn.niche = ? AND r.status = ?
                       ORDER BY r.id ASC""",
                    (session_id, niche, status),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """SELECT r.* FROM records r
                       JOIN record_niches rn ON r.id = rn.record_id
                       WHERE r.session_id = ? AND rn.niche = ?
                       ORDER BY r.id ASC""",
                    (session_id, niche),
                ).fetchall()
        return [dict(r) for r in rows]

    def update_record_status(
        self, session_id: str, store_root_url: str, status: str, **extra: Any
    ) -> None:
        """Update a record's status and optionally other fields.

        Extra keyword arguments are written directly into the row
        (e.g. ``fb_page_id=..., fb_page_creation_date=...``).

        The ``updated_at`` timestamp is always refreshed.
        """
        now = datetime.now(timezone.utc).isoformat()
        update_fields = {"status": status, "updated_at": now}
        update_fields.update(extra)
        safe = _safe_columns("records", update_fields)

        sets = ", ".join(f"{k} = ?" for k in safe)
        vals = list(safe.values()) + [session_id, store_root_url]

        with self._lock:
            self._conn.execute(
                f"UPDATE records SET {sets} WHERE session_id = ? AND store_root_url = ?",
                vals,
            )
            self._conn.commit()

    def get_record_niches(self, record_id: int) -> list[str]:
        """Return all niches associated with a record."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT niche FROM record_niches WHERE record_id = ? ORDER BY niche",
                (record_id,),
            ).fetchall()
        return [r["niche"] for r in rows]

    # ------------------------------------------------------------------
    # Checkpoints
    # ------------------------------------------------------------------

    def get_checkpoint(
        self, session_id: str, niche: str, phase: str, country: str = '',
    ) -> list[Any] | None:
        """Return the list of completed items for a checkpoint, or ``None``."""
        with self._lock:
            row = self._conn.execute(
                """SELECT completed_items FROM checkpoints
                   WHERE session_id = ? AND country = ? AND niche = ? AND phase = ?""",
                (session_id, country, niche, phase),
            ).fetchone()
        if row and row["completed_items"]:
            try:
                return json.loads(row["completed_items"])
            except (json.JSONDecodeError, TypeError):
                return None
        return None

    def save_checkpoint(
        self, session_id: str, niche: str, phase: str, completed_items: list[Any],
        country: str = '',
    ) -> None:
        """Save or update a checkpoint."""
        raw = json.dumps(completed_items, default=str)
        with self._lock:
            self._conn.execute(
                """INSERT INTO checkpoints (session_id, country, niche, phase, completed_items)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(session_id, country, niche, phase)
                   DO UPDATE SET completed_items = excluded.completed_items""",
                (session_id, country, niche, phase, raw),
            )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Stats
    # ------------------------------------------------------------------

    def get_session_stats(self, session_id: str) -> dict[str, Any]:
        """Return aggregate statistics for a session.

        Notes
        -----
        ``niches_completed`` counts *distinct* niche names across ALL
        countries in the session.
        """
        with self._lock:
            total_records = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM records WHERE session_id = ?",
                (session_id,),
            ).fetchone()["cnt"]

            niches_done = self._conn.execute(
                """SELECT COUNT(DISTINCT niche) AS cnt FROM niche_progress
                   WHERE session_id = ? AND phase = 'overall' AND status = 'completed'""",
                (session_id,),
            ).fetchone()["cnt"]

            niches_total = self._conn.execute(
                "SELECT COUNT(DISTINCT niche) AS cnt FROM niche_progress WHERE session_id = ?",
                (session_id,),
            ).fetchone()["cnt"]

        return {
            "session_id": session_id,
            "total_records": total_records,
            "niches_completed": niches_done,
            "niches_total": niches_total,
        }

    def get_session_summary(self, session_id: str) -> dict[str, Any]:
        """Return a comprehensive session summary for the final notification.

        Includes status breakdown, country completion, and niche progress.
        """
        with self._lock:
            session = self._conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()

            total_records = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM records WHERE session_id = ?",
                (session_id,),
            ).fetchone()["cnt"]

            statuses = ["Done", "Analyzed", "fb_checked", "New", "Skip"]
            breakdown: dict[str, int] = {}
            for st in statuses:
                cnt = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM records "
                    "WHERE session_id = ? AND status = ?",
                    (session_id, st),
                ).fetchone()["cnt"]
                breakdown[st] = cnt

            niches_done = self._conn.execute(
                """SELECT COUNT(DISTINCT niche) AS cnt FROM niche_progress
                   WHERE session_id = ? AND phase = 'overall' AND status = 'completed'""",
                (session_id,),
            ).fetchone()["cnt"]

            niches_total = self._conn.execute(
                "SELECT COUNT(DISTINCT niche) AS cnt "
                "FROM niche_progress WHERE session_id = ?",
                (session_id,),
            ).fetchone()["cnt"]

        return {
            "session_id": session_id,
            "status": session["status"] if session else "unknown",
            "total_records": total_records,
            "breakdown": breakdown,
            "niches_completed": niches_done,
            "niches_total": niches_total,
            "countries_completed": session["current_country_idx"] if session else 0,
            "countries_total": session["countries_total"] if session else 0,
        }

    # ------------------------------------------------------------------
    # Cleanup
    # ------------------------------------------------------------------

    def cleanup_completed_session(self) -> None:
        """Delete all ephemeral session data after a successful completion.

        Clears checkpoints, niche_progress, record_niches, and sessions
        tables while preserving the records table for historical data.
        """
        with self._lock:
            self._conn.execute("DELETE FROM checkpoints")
            self._conn.execute("DELETE FROM niche_progress")
            self._conn.execute("DELETE FROM record_niches")
            self._conn.execute("DELETE FROM sessions")
            self._conn.commit()
        logger.info("Cleaned ephemeral session data (checkpoints, niche_progress, record_niches, sessions)")

    def close(self) -> None:
        """Close the database connection."""
        try:
            self._conn.close()
        except Exception as exc:
            logger.warning("Error closing DB: %s", exc)
