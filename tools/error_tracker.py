"""
Runtime error tracker for AI Agentic Telegram System.

Hooks Python exceptions, integrates with existing loggers, and writes
structured errors to logs/_errors.json in the Jarvis _errors.json format.

Supports full error lifecycle:
  open → investigating → fixing → fixed → verified → wont_fix

Usage:
    import tools.error_tracker        # auto-start (install excepthook + logging handler)
    from tools.error_tracker import log  # manual logging
"""
import sys
import os
import re
import json
import glob
import hashlib
import logging
import threading
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
ERRORS_FILE = PROJECT_ROOT / "logs" / "_errors.json"
TRACKER_FILE = PROJECT_ROOT / ".opencode" / "tracker.json"

# Follow Jarvis convention: prefer _errors.json, fallback to tracker.json
if not ERRORS_FILE.exists() and TRACKER_FILE.exists():
    ERRORS_FILE = TRACKER_FILE

# Ensure the parent directory exists
ERRORS_FILE.parent.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Error patterns  —  matched against log-file lines
# ---------------------------------------------------------------------------
_ERROR_PATTERNS: list[re.Pattern] = [
    re.compile(r, re.IGNORECASE) for r in [
        r'\b(ERROR|CRITICAL|FATAL)\b',
        r'Traceback \(most recent call last\)',
        r'Exception:\s',
        r'Error:\s',
        r'Warning:\s',
        r'unhandled\s+exception',
        r'connection\s+(refused|reset|failed|error|timeout)',
        r'timeout',
        r'permission\s+denied',
        r'no\s+such\s+file',
        r'key\s+(error|not\s+found)',
        r'index\s+out\s+of\s+range',
        r'attribute\s+error',
        r'import\s+error',
        r'module\s+not\s+found',
        r'value\s+error',
        r'type\s+error',
        r'zero\s+division',
        r'failed',
    ]
]

# ---------------------------------------------------------------------------
# Valid statuses for the error lifecycle
# ---------------------------------------------------------------------------
VALID_STATUSES = frozenset({
    "open",
    "investigating",
    "fixing",
    "fixed",
    "verified",
    "wont_fix",
})


# ---------------------------------------------------------------------------
# ErrorTracker
# ---------------------------------------------------------------------------
class ErrorTracker:
    """Central error tracker for the AI Agentic Telegram System.

    Responsibilities:
      - Discover log files across the project tree.
      - Scan log files for known error patterns.
      - Persist structured error records to ``logs/_errors.json``.
      - Deduplicate errors via MD5 hash of the traceback.
      - Support manual logging from application code.
      - Track full error lifecycle (open → investigating → … → verified).
    """

    def __init__(self, errors_path: Path = ERRORS_FILE) -> None:
        self.errors_path = errors_path
        self.errors_path.parent.mkdir(parents=True, exist_ok=True)

    # -----------------------------------------------------------------------
    # Log discovery
    # -----------------------------------------------------------------------
    _EXCLUDE_PATTERNS: list[re.Pattern] = [
        re.compile(r) for r in [
            r"\.py$",
            r"\.pyc$",
            r"\.pyo$",
            r"__pycache__",
            r"_errors\.json$",
            r"\.git/",
            r"node_modules/",
        ]
    ]

    @staticmethod
    def _is_excluded(rel_path: str) -> bool:
        """Return True if *rel_path* should be excluded from scanning."""
        for pat in ErrorTracker._EXCLUDE_PATTERNS:
            if pat.search(rel_path):
                return True
        return False

    def discover_logs(self) -> list[str]:
        """Return a sorted list of relative log-file paths under the project."""
        seen: set[str] = set()

        # Common log-file globs
        for pat in [
            "**/*.log",
            "**/*.log.*",
            "**/logs/*",
            "**/log/*",
            "**/tmp/*",
            "**/error*",
            "**/data/logs/*",
        ]:
            for p in glob.iglob(str(PROJECT_ROOT / pat), recursive=True):
                pp = Path(p)
                if pp.is_file() and pp.stat().st_size > 0:
                    rel = str(pp.relative_to(PROJECT_ROOT))
                    if not self._is_excluded(rel):
                        seen.add(rel)

        # Common log directories (flat listing)
        for dname in ["logs", "log", "tmp", "data/logs"]:
            d = PROJECT_ROOT / dname
            if d.is_dir():
                for child in d.iterdir():
                    if child.is_file() and child.stat().st_size > 0:
                        rel = str(child.relative_to(PROJECT_ROOT))
                        if not self._is_excluded(rel):
                            seen.add(rel)

        # Temporary files named after the project
        project_name = PROJECT_ROOT.name.lower()
        for pat in [f"/tmp/{project_name}*", f"/tmp/{project_name[:8]}*"]:
            for p in glob.glob(pat):
                if os.path.isfile(p):
                    seen.add(p)

        return sorted(seen)

    # -----------------------------------------------------------------------
    # Persistence helpers
    # -----------------------------------------------------------------------
    def _load(self) -> list[dict[str, Any]]:
        """Load the current list of error records from the JSON store.

        The file stores ``{"errors": [...]}`` at the top level.
        """
        if self.errors_path.exists():
            try:
                data = json.loads(self.errors_path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and "errors" in data:
                    return data["errors"]
                if isinstance(data, list):
                    return data  # tolerate bare list
                return []
            except (json.JSONDecodeError, OSError):
                return []
        return []

    def _save(self, errors: list[dict[str, Any]]) -> None:
        """Persist the error list to the JSON store."""
        self.errors_path.parent.mkdir(parents=True, exist_ok=True)
        self.errors_path.write_text(
            json.dumps({"errors": errors}, indent=2, default=str, ensure_ascii=False),
            encoding="utf-8",
        )

    # -----------------------------------------------------------------------
    # ID generation
    # -----------------------------------------------------------------------
    def _next_id(self, errors: list[dict[str, Any]]) -> str:
        """Generate a monotonically increasing error ID (TRK-001, TRK-002 …)."""
        ids: list[int] = []
        for e in errors:
            raw = e.get("id", "")
            if raw.startswith("TRK-"):
                try:
                    ids.append(int(raw.split("-")[1]))
                except (ValueError, IndexError):
                    pass
        return f"TRK-{(max(ids) + 1) if ids else 1:03d}"

    # -----------------------------------------------------------------------
    # Deduplication
    # -----------------------------------------------------------------------
    _URL_NORMALIZE_RE = re.compile(r'https?://[^\s"\'<>]+')
    _TIMESTAMP_RE = re.compile(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}')

    @staticmethod
    def _normalize_message(msg: str) -> str:
        """Strip URLs and timestamps to avoid dedup failures."""
        msg = ErrorTracker._URL_NORMALIZE_RE.sub("<URL>", msg)
        msg = ErrorTracker._TIMESTAMP_RE.sub("<TS>", msg)
        return msg

    def _is_dup(
        self,
        errors: list[dict[str, Any]],
        msg: str,
        src: str,
    ) -> bool:
        """Return True if an identical error already exists (any status).

        Strips ``:lineno`` suffixes from file paths before comparison
        to handle entries written by ``ErrorTrackerHandler.emit()``.
        """
        normalized_msg = self._normalize_message(msg)
        src_stripped = re.sub(r':\d+$', '', src)
        for e in errors:
            e_file_stripped = re.sub(r':\d+$', '', e.get("file", ""))
            if (
                self._normalize_message(e.get("message", "")) == normalized_msg
                and e_file_stripped == src_stripped
            ):
                return True
        return False

    # -----------------------------------------------------------------------
    # Log scanning
    # -----------------------------------------------------------------------
    def scan_logs(self) -> int:
        """Scan all discovered log files for error patterns.

        Returns the number of *new* errors ingested.
        """
        count = 0
        for rel in self.discover_logs():
            fp = Path(rel) if rel.startswith("/") else PROJECT_ROOT / rel
            if not fp.exists():
                continue
            try:
                text = fp.read_text(errors="replace", encoding="utf-8")
            except Exception:
                continue

            for i, line in enumerate(text.split("\n"), 1):
                stripped = line.strip()
                if not stripped:
                    continue
                for pat in _ERROR_PATTERNS:
                    if pat.search(stripped):
                        self._ingest({
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "file": rel,
                            "message": stripped[:300],
                            "fixed": False,
                            "status": "open",
                            "severity": (
                                "critical" if "FATAL" in stripped
                                else "high" if "CRITICAL" in stripped
                                else "high" if "ERROR" in stripped
                                else "medium"
                            ),
                            "location": {
                                "files": [f"{rel}:{i}"],
                                "traceback": "",
                            },
                            "root_cause": "",
                            "fix_applied": "",
                            "source_log": rel,
                            "hash": "",
                            "discovered_at": datetime.now(timezone.utc).isoformat(),
                            "discovered_by": "error_tracker",
                        })
                        count += 1
                        break
        return count

    def _ingest(self, entry: dict[str, Any]) -> None:
        """Insert a single error entry, deduplicating as needed."""
        with _lock:
            errors = self._load()
            if self._is_dup(errors, entry["message"], entry.get("file", "")):
                return
            entry["id"] = self._next_id(errors)
            errors.append(entry)
            self._save(errors)

    # -----------------------------------------------------------------------
    # Public API
    # -----------------------------------------------------------------------
    def log(
        self,
        summary: str,
        description: str = "",
        location: str = "",
        severity: str = "medium",
        status: str = "open",
        exc_info: Optional[tuple] = None,
        source_log: str = "",
    ) -> str:
        """Manually log an error.

        Parameters
        ----------
        summary:
            Short one-line error message (truncated to 300 chars).
        description:
            Longer human-readable description.
        location:
            File path or identifier for where the error occurred.
        severity:
            One of ``"low"``, ``"medium"``, ``"high"``, ``"critical"``.
        status:
            One of ``VALID_STATUSES`` (default ``"open"``).
        exc_info:
            Standard Python exception-info tuple ``(type, value, traceback)``.
        source_log:
            Name of the log file this error was sourced from (if any).

        Returns
        -------
        The generated error ID (e.g. ``"TRK-004"``).
        """
        if status not in VALID_STATUSES:
            status = "open"

        with _lock:
            errors = self._load()

            # Deduplicate by MD5 hash of the full traceback
            tb_text = ""
            h = ""
            if exc_info:
                tb_text = "".join(traceback.format_exception(*exc_info))
                h = hashlib.md5(tb_text.encode(), usedforsecurity=False).hexdigest()
                for e in errors:
                    if (
                        e.get("hash") == h
                        and e.get("status", "open") in ("open", "investigating", "fixing")
                    ):
                        return e["id"]  # already tracked

            # Deduplicate for non-exception entries (by message + source)
            if not exc_info:
                normalized = self._normalize_message(summary)
                file_src = location or source_log or ""
                file_src_stripped = re.sub(r':\d+$', '', file_src)
                for e in errors:
                    e_file = re.sub(r':\d+$', '', e.get("file", ""))
                    if (
                        self._normalize_message(e.get("message", "")) == normalized
                        and e_file == file_src_stripped
                    ):
                        return e.get("id", "")

            entry: dict[str, Any] = {
                "id": self._next_id(errors),
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "file": location or source_log or "",
                "message": summary[:300],
                "fixed": status == "fixed",
                "status": status,
                "severity": severity,
                "description": description,
                "location": {
                    "files": [location] if location else [],
                    "traceback": tb_text,
                },
                "root_cause": "",
                "fix_applied": "",
                "source_log": source_log,
                "hash": h,
                "discovered_at": datetime.now(timezone.utc).isoformat(),
                "discovered_by": "manual",
            }
            errors.append(entry)
            self._save(errors)
            return entry["id"]

    def update_status(self, error_id: str, new_status: str) -> bool:
        """Update the status of an existing error record.

        Returns ``True`` if the error was found and updated.
        """
        if new_status not in VALID_STATUSES:
            raise ValueError(
                f"Invalid status {new_status!r}. "
                f"Valid: {', '.join(sorted(VALID_STATUSES))}"
            )

        with _lock:
            errors = self._load()
            for e in errors:
                if e.get("id") == error_id:
                    e["status"] = new_status
                    e["fixed"] = new_status == "fixed"
                    self._save(errors)
                    return True
            return False

    def update_fix(
        self,
        error_id: str,
        root_cause: str,
        fix_applied: str,
        status: str = "fixed",
    ) -> bool:
        """Record the root cause and fix for an error, and update its status."""
        if status not in VALID_STATUSES:
            status = "fixed"

        with _lock:
            errors = self._load()
            for e in errors:
                if e.get("id") == error_id:
                    e["root_cause"] = root_cause
                    e["fix_applied"] = fix_applied
                    e["status"] = status
                    e["fixed"] = status == "fixed"
                    self._save(errors)
                    return True
            return False

    def get_error(self, error_id: str) -> Optional[dict[str, Any]]:
        """Retrieve a single error record by ID."""
        errors = self._load()
        for e in errors:
            if e.get("id") == error_id:
                return e
        return None

    def get_errors(
        self,
        status: Optional[str] = None,
        severity: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Query errors with optional filters, newest first."""
        errors = self._load()
        if status:
            errors = [e for e in errors if e.get("status") == status]
        if severity:
            errors = [e for e in errors if e.get("severity") == severity]
        errors.sort(key=lambda e: e.get("timestamp", ""), reverse=True)
        return errors[:limit]

    def count_by_status(self) -> dict[str, int]:
        """Return a count of errors grouped by status."""
        errors = self._load()
        counts: dict[str, int] = {s: 0 for s in VALID_STATUSES}
        for e in errors:
            st = e.get("status", "open")
            if st in counts:
                counts[st] += 1
            else:
                counts[st] = 1
        return counts

    def purge_resolved(self) -> int:
        """Remove all entries with final/resolved statuses.

        Purged statuses: ``fixed``, ``verified``, ``wont_fix``.

        Returns the number of entries purged.
        """
        with _lock:
            errors = self._load()
            before = len(errors)
            errors = [
                e for e in errors
                if e.get("status") not in ("fixed", "verified", "wont_fix")
            ]
            self._save(errors)
        return before - len(errors)

    # -----------------------------------------------------------------------
    # Run once
    # -----------------------------------------------------------------------
    def run(self) -> dict[str, Any]:
        """Perform a full scan cycle and return summary statistics."""
        sources = self.discover_logs()
        new = self.scan_logs()
        with _lock:
            errors = self._load()
        return {
            "log_sources": sources,
            "total": len(errors),
            "new": new,
        }


# ---------------------------------------------------------------------------
# Module-level singleton for convenience
# ---------------------------------------------------------------------------
_tracker: ErrorTracker | None = None
_initialized: bool = False


def init(
    errors_path: Path | str | None = None,
    use_excepthook: bool = True,
    use_handler: bool = True,
) -> ErrorTracker:
    """Initialize the error tracker singleton.

    Installs the global exception hook and logging handler unless
    explicitly disabled.  Safe to call multiple times — subsequent
    calls are no-ops.

    Parameters
    ----------
    errors_path:
        Custom path to ``_errors.json``.  Defaults to
        ``PROJECT_ROOT / "logs" / "_errors.json"``.
    use_excepthook:
        Install ``sys.excepthook`` (default ``True``).
    use_handler:
        Add ``ErrorTrackerHandler`` to the root logger (default ``True``).

    Returns
    -------
    The singleton ``ErrorTracker`` instance.
    """
    global _tracker, _initialized
    if _initialized and _tracker is not None:
        return _tracker

    if errors_path is not None:
        _tracker = ErrorTracker(Path(errors_path))
    else:
        _tracker = ErrorTracker()

    if use_excepthook:
        sys.excepthook = _excepthook

    if use_handler:
        logging.getLogger().addHandler(ErrorTrackerHandler())

    _initialized = True
    return _tracker


def log(
    summary: str,
    description: str = "",
    location: str = "",
    severity: str = "medium",
    status: str = "open",
    exc_info: Optional[tuple] = None,
    source_log: str = "",
) -> str:
    """Convenience wrapper around ``ErrorTracker.log``.

    Auto-initializes the tracker on first call if ``init()`` has not
    been called explicitly.
    """
    if _tracker is None:
        init()
    return _tracker.log(summary, description, location, severity, status, exc_info, source_log)


# ---------------------------------------------------------------------------
# Global exception hook  —  catches *any* unhandled exception
# ---------------------------------------------------------------------------
def _excepthook(typ: type, val: BaseException, tb: Any) -> None:
    tracker = _tracker or init(use_excepthook=False, use_handler=False)
    tracker.log(
        f"Unhandled {typ.__name__}: {val}",
        severity="critical",
        exc_info=(typ, val, tb),
    )


# ---------------------------------------------------------------------------
# Logging handler  —  forwards ``logging.ERROR``+ records to the tracker
# ---------------------------------------------------------------------------
class ErrorTrackerHandler(logging.Handler):
    """A ``logging.Handler`` that feeds error-level log records to the tracker."""

    def __init__(self, tracker: ErrorTracker | None = None) -> None:
        super().__init__(level=logging.ERROR)
        self.tracker = tracker or _tracker

    def emit(self, record: logging.LogRecord) -> None:
        log_entry = self.format(record)
        if self.tracker is None:
            return
        self.tracker.log(
            record.getMessage()[:120],
            description=(
                f"[{record.levelname}] {record.name}: {record.getMessage()}"
            ),
            location=f"{record.pathname}:{record.lineno}" if hasattr(record, "pathname") else "",
            severity="critical" if record.levelno >= logging.CRITICAL else "high",
            source_log=getattr(record, "filename", ""),
        )


# ---------------------------------------------------------------------------
# NOTE: No auto-scan on import.
# Run a scan explicitly with:  from tools.error_tracker import _tracker; _tracker.run()
# ---------------------------------------------------------------------------
