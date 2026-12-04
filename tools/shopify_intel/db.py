import sqlite3
import hashlib
import json
from datetime import datetime, timezone
from threading import Lock
from pathlib import Path

import config
from tools.shopify_intel.logger import get_logger, log_error

DB_PATH = config.DATABASES_DIR / "shopify_intel.db"
_lock = Lock()
log = get_logger("db")

def _conn():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(str(DB_PATH))

def _ensure_table():
    with _lock:
        try:
            conn = _conn()
            conn.execute("""
                CREATE TABLE IF NOT EXISTS stores (
                    domain            TEXT PRIMARY KEY,
                    first_seen_date   TEXT NOT NULL,
                    scan_status       TEXT DEFAULT 'pending',
                    last_scan_hash    TEXT DEFAULT '',
                    source            TEXT DEFAULT '',
                    launch_date       TEXT DEFAULT '',
                    last_scanned_at   TEXT DEFAULT '',
                    brand             TEXT DEFAULT '',
                    owner_email       TEXT DEFAULT '',
                    all_emails        TEXT DEFAULT '',
                    product_count     INTEGER DEFAULT 0,
                    store_data        TEXT DEFAULT '{}'
                )""")
            _migrate_v1(conn)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_scan_status ON stores(scan_status)")
            conn.commit()
            conn.close()
        except Exception as e:
            log_error(log, "Failed to ensure database table", e)
            raise

def _migrate_v1(conn):
    existing = [r[1] for r in conn.execute("PRAGMA table_info(stores)").fetchall()]
    drops = ["niche_detected", "store_state", "audit_generated", "client_contacted", "lead_score", "priority"]
    for col in drops:
        if col in existing:
            conn.execute(f"ALTER TABLE stores DROP COLUMN {col}")
    adds = {
        "brand": "TEXT DEFAULT ''",
        "owner_email": "TEXT DEFAULT ''",
        "all_emails": "TEXT DEFAULT ''",
        "product_count": "INTEGER DEFAULT 0",
    }
    for col, typ in adds.items():
        if col not in existing:
            conn.execute(f"ALTER TABLE stores ADD COLUMN {col} {typ}")

def init():
    _ensure_table()
    log.info("Database initialized at %s", DB_PATH)

def compute_hash(domain: str, products: list, meta: dict, page_count: int) -> str:
    raw = json.dumps({"domain": domain, "products": products, "meta": meta, "pages": page_count}, sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]

def is_known(domain: str) -> bool:
    _ensure_table()
    with _lock:
        try:
            conn = _conn()
            row = conn.execute("SELECT 1 FROM stores WHERE domain=?", (domain,)).fetchone()
            conn.close()
            return row is not None
        except Exception as e:
            log_error(log, f"is_known check failed for {domain}", e)
            return False

def get_status(domain: str) -> str | None:
    _ensure_table()
    with _lock:
        try:
            conn = _conn()
            row = conn.execute("SELECT scan_status FROM stores WHERE domain=?", (domain,)).fetchone()
            conn.close()
            return row[0] if row else None
        except Exception as e:
            log_error(log, f"get_status failed for {domain}", e)
            return None

def insert(domain: str, source: str = "", launch_date: str = "") -> bool:
    _ensure_table()
    now = datetime.now(timezone.utc).isoformat()
    with _lock:
        try:
            conn = _conn()
            cur = conn.execute(
                "INSERT OR IGNORE INTO stores(domain, first_seen_date, source, launch_date, scan_status) VALUES(?,?,?,?,?)",
                (domain, now, source, launch_date, "pending"),
            )
            inserted = cur.rowcount > 0
            conn.commit()
            conn.close()
            if inserted:
                log.info("Inserted %s (source=%s, launch=%s)", domain, source, launch_date)
            return inserted
        except Exception as e:
            log_error(log, f"Insert failed for {domain}", e)
            return False

def pop_next():
    _ensure_table()
    with _lock:
        try:
            conn = _conn()
            row = conn.execute(
                "SELECT domain, source, launch_date FROM stores WHERE scan_status='pending' ORDER BY first_seen_date ASC LIMIT 1"
            ).fetchone()
            if row:
                conn.execute("UPDATE stores SET scan_status='scanning' WHERE domain=?", (row[0],))
                conn.commit()
                log.info("Popped %s for scanning", row[0])
            conn.close()
            return row
        except Exception as e:
            log_error(log, "pop_next failed", e)
            return None

def mark(domain: str, status: str, **kwargs):
    _ensure_table()
    sets = ["scan_status=?"]
    vals = [status]
    for k, v in kwargs.items():
        sets.append(f"{k}=?")
        vals.append(v)
    vals.append(domain)
    with _lock:
        try:
            conn = _conn()
            conn.execute(f"UPDATE stores SET {', '.join(sets)} WHERE domain=?", vals)
            conn.commit()
            conn.close()
            log.info("Marked %s as %s", domain, status)
        except Exception as e:
            log_error(log, f"mark {domain} -> {status} failed", e)

def mark_done(domain: str, brand: str = "", owner_email: str = "", all_emails: str = "",
              product_count: int = 0, scan_hash: str = "", store_data: str = "{}"):
    now = datetime.now(timezone.utc).isoformat()
    mark(domain, "done",
         brand=brand,
         owner_email=owner_email,
         all_emails=all_emails,
         product_count=product_count,
         last_scan_hash=scan_hash,
         last_scanned_at=now,
         store_data=store_data)

def pending_count() -> int:
    _ensure_table()
    try:
        conn = _conn()
        n = conn.execute("SELECT COUNT(*) FROM stores WHERE scan_status='pending'").fetchone()[0]
        conn.close()
        return n
    except Exception as e:
        log_error(log, "pending_count failed", e)
        return 0

def total_count() -> int:
    _ensure_table()
    try:
        conn = _conn()
        n = conn.execute("SELECT COUNT(*) FROM stores").fetchone()[0]
        conn.close()
        return n
    except Exception as e:
        log_error(log, "total_count failed", e)
        return 0

def done_count() -> int:
    _ensure_table()
    try:
        conn = _conn()
        n = conn.execute("SELECT COUNT(*) FROM stores WHERE scan_status='done'").fetchone()[0]
        conn.close()
        return n
    except Exception as e:
        log_error(log, "done_count failed", e)
        return 0

def queue_stats() -> dict:
    _ensure_table()
    try:
        conn = _conn()
        rows = conn.execute("SELECT scan_status, COUNT(*) FROM stores GROUP BY scan_status").fetchall()
        conn.close()
        return {r[0]: r[1] for r in rows}
    except Exception as e:
        log_error(log, "queue_stats failed", e)
        return {}

def reset_stuck():
    _ensure_table()
    with _lock:
        try:
            conn = _conn()
            cur = conn.execute(
                "UPDATE stores SET scan_status='pending' WHERE scan_status IN ('scanning','error')"
            )
            n = cur.rowcount
            if n:
                conn.commit()
                log.info("Reset %d stuck stores to pending", n)
            conn.close()
            return n
        except Exception as e:
            log_error(log, "reset_stuck failed", e)
            return 0

def all_stores() -> list:
    _ensure_table()
    try:
        conn = _conn()
        rows = conn.execute(
            "SELECT domain, scan_status, brand, owner_email, all_emails, product_count, launch_date, source, first_seen_date, last_scanned_at FROM stores ORDER BY first_seen_date DESC"
        ).fetchall()
        conn.close()
        return rows
    except Exception as e:
        log_error(log, "all_stores failed", e)
        return []

def export_done_rows() -> list[dict]:
    _ensure_table()
    try:
        conn = _conn()
        rows = conn.execute(
            "SELECT domain, brand, launch_date, product_count, owner_email, all_emails, "
            "source, first_seen_date, last_scanned_at "
            "FROM stores WHERE scan_status='done' ORDER BY last_scanned_at ASC"
        ).fetchall()
        conn.close()
        return [
            {
                "domain": r[0],
                "brand": r[1],
                "launch_date": r[2],
                "product_count": r[3],
                "owner_email": r[4],
                "all_emails": r[5],
                "source": r[6],
                "first_seen_date": r[7],
                "last_scanned_at": r[8],
            }
            for r in rows
        ]
    except Exception as e:
        log_error(log, "export_done_rows failed", e)
        return []
