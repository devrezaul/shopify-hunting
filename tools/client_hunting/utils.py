"""Utility helpers for the Client Hunting Tool."""
from __future__ import annotations

import json
import secrets
import logging
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from tools.client_hunting.config import NICHES_FILE, COUNTRIES_FILE

logger = logging.getLogger(__name__)

def generate_session_id() -> str:
    """Generate a unique session identifier.

    Format: ``ch_YYYYMMDD_HHMMSS_xxxxxx`` where the suffix is a
    cryptographically random hex string.
    """
    now = datetime.now(timezone.utc)
    ts = now.strftime("%Y%m%d_%H%M%S")
    suffix = secrets.token_hex(3)  # 6 hex chars
    return f"ch_{ts}_{suffix}"


def load_niches() -> list[str]:
    """Load the list of niche keywords from ``niches.json``.

    Returns
    -------
    List of niche strings, or an empty list if the file is missing/invalid.
    """
    return _load_string_list(NICHES_FILE, "niches")


def load_countries() -> list[dict[str, str]]:
    """Load the list of countries from ``countries.json``.

    Expected format: ``[{"code": "US", "name": "United States"}, ...]``

    Returns
    -------
    List of country dicts, or an empty list if the file is missing/invalid.
    """
    try:
        data = json.loads(COUNTRIES_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            validated: list[dict[str, str]] = []
            for item in data:
                if isinstance(item, dict) and "code" in item and "name" in item:
                    validated.append({"code": str(item["code"]), "name": str(item["name"])})
            if not validated:
                logger.warning("countries.json contains no valid country entries")
            return validated
        logger.warning("countries.json is not a list — returning empty")
        return []
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        logger.warning("Failed to load countries.json: %s", exc)
        return []


def validate_data_files() -> list[str]:
    """Validate that the required data files exist and have content.

    Returns
    -------
    A list of error messages (empty if everything is valid).
    """
    errors: list[str] = []
    for label, path in [("niches.json", NICHES_FILE), ("countries.json", COUNTRIES_FILE)]:
        if not path.exists():
            errors.append(f"Missing {label}: {path}")
            continue
        if path.stat().st_size == 0:
            errors.append(f"Empty {label}: {path}")
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not data:
                errors.append(f"{label} has no data")
        except (json.JSONDecodeError, OSError) as exc:
            errors.append(f"Invalid {label}: {exc}")
    return errors


def sanitize_url(url: str) -> str:
    """Normalise and validate a URL.

    * Ensures the URL has a scheme (defaults to ``https://``).
    * Lowercases the netloc.
    * Strips trailing whitespace.
    """
    url = url.strip()
    if not url:
        return ""
    if "://" not in url:
        url = "https://" + url
    parsed = urlparse(url)
    # Rebuild with lowercase netloc and no fragment
    clean = parsed._replace(netloc=parsed.netloc.lower(), fragment="").geturl()
    return clean

def _load_string_list(path: Path, label: str) -> list[str]:
    """Load a JSON file containing a list of strings."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            strings = [str(item) for item in data if isinstance(item, str)]
            if not strings:
                logger.warning("%s contains no valid string entries", label)
            return strings
        logger.warning("%s is not a list — returning empty", label)
        return []
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        logger.warning("Failed to load %s: %s", label, exc)
        return []
