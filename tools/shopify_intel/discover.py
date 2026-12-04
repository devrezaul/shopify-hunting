import re
import json
import time
import queue
import threading
import requests
from datetime import datetime, timezone, timedelta

import tools.shopify_intel.db as db
import config
from tools.shopify_intel.logger import get_logger, log_error

log = get_logger("discover")

_candidate_q = queue.Queue(maxsize=10000)
_stop = threading.Event()
_stats = {"found": 0, "added": 0, "old": 0, "dup": 0, "errors": 0}
_sl = threading.Lock()
_RE = re.compile(r'([a-z0-9][a-z0-9\-]{2,})\.myshopify\.com')

_URLSCAN_Q = {
    "urlscan_page": "page.url:myshopify.com",
    "urlscan_task": "task.url:myshopify.com",
    "urlscan_domain": "page.domain:myshopify.com",
}

def _stat(k, n=1):
    with _sl:
        _stats[k] = _stats.get(k, 0) + n

def _http(url, **kw):
    try:
        return requests.get(url, headers=config.HEADERS, timeout=config.SHOPIFY_REQUEST_TIMEOUT, **kw)
    except Exception as e:
        log.warning("%s: HTTP request failed: %s", url.split("/")[2] if "//" in url else url, e)
        return None

def _extract(text: str) -> list:
    out = set()
    for m in _RE.finditer(text.lower()):
        d = m.group(0)
        if d not in config.EXCLUDE_DOMAINS:
            out.add(d)
    return list(out)

def _push(domain: str, source: str, urlscan_hint: str = ""):
    if domain in config.EXCLUDE_DOMAINS or len(domain) < 8:
        return
    try:
        _candidate_q.put_nowait((domain, source, urlscan_hint))
        _stat("found")
        log.debug("Candidate queued: %s from %s", domain, source)
    except queue.Full:
        log.warning("Candidate queue full, dropped %s", domain)

def _is_shopify_store(domain: str, timeout: int = 10) -> bool:
    try:
        r = requests.get(f"https://{domain}", headers=config.HEADERS, timeout=timeout, allow_redirects=True)
        if r.status_code not in (200, 301, 302):
            return False
        html_lower = r.text.lower()[:2000]
        if "shopify" in html_lower or "myshopify" in html_lower:
            return True
        if "x-shopid" in {k.lower(): v for k, v in r.headers.items()}:
            return True
        return False
    except Exception:
        return False

def get_launch_date(domain: str, urlscan_hint: str = "") -> tuple:
    cutoff = datetime.now(timezone.utc) - timedelta(days=config.SHOPIFY_FILTER_DAYS)
    dates = []

    if urlscan_hint:
        try:
            d = datetime.strptime(urlscan_hint[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
            if d < cutoff:
                log.debug("%s rejected by urlscan hint: %s", domain, urlscan_hint[:10])
                return False, urlscan_hint[:10]
            dates.append(urlscan_hint[:10])
        except ValueError:
            pass

    base = f"https://{domain}"
    products_ok = True
    try:
        r = requests.get(
            f"{base}/products.json?limit=1&sort_by=created_at&order=asc",
            headers=config.HEADERS, timeout=8, allow_redirects=True,
        )
        if r.status_code == 404:
            log.warning("%s domain does not exist (404)", domain)
            return False, ""
        if r.status_code == 200:
            try:
                prods = r.json().get("products", [])
                if prods:
                    raw = (prods[0].get("created_at") or "")[:10]
                    if raw:
                        try:
                            pd = datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                            if pd < cutoff:
                                log.info("%s rejected by product date: %s", domain, raw)
                                return False, raw
                            dates.append(raw)
                        except ValueError:
                            pass
                else:
                    log.debug("%s has 0 products, treating as new", domain)
            except Exception:
                log.warning("%s products.json not valid JSON, verifying store", domain)
                products_ok = False
        else:
            log.warning("%s products.json returned HTTP %s, verifying store", domain, r.status_code)
            products_ok = False
    except Exception as e:
        log.warning("%s products.json request failed: %s", domain, e)
        products_ok = False

    if not products_ok and not dates:
        if not _is_shopify_store(domain):
            log.info("%s not a valid Shopify store, rejected", domain)
            return False, ""
        log.info("%s valid Shopify store (password/under construction), accepting", domain)

    if not dates:
        log.info("%s no date found, passing as brand new", domain)
        return True, ""
    return True, min(dates)

def _age_worker(end_time: float):
    while time.time() < end_time and not _stop.is_set():
        try:
            domain, source, hint = _candidate_q.get(timeout=1)
        except queue.Empty:
            continue
        try:
            if db.is_known(domain):
                _stat("dup")
                log.debug("%s already in DB, skipped", domain)
                continue
            passes, launch_date = get_launch_date(domain, hint)
            if not passes:
                _stat("old")
                continue
            added = db.insert(domain, source, launch_date)
            if added:
                _stat("added")
                log.info("Queued %s from %s (launch=%s)", domain, source, launch_date)
            else:
                _stat("dup")
                log.debug("%s insert race, dup", domain)
        except Exception as e:
            log_error(log, f"age_worker error for {domain}", e)
            _stat("errors")
        finally:
            try:
                _candidate_q.task_done()
            except Exception:
                pass

def _src_urlscan(qtype: str):
    log.info("Querying urlscan: %s", qtype)
    r = _http("https://urlscan.io/api/v1/search/",
              params={"q": _URLSCAN_Q[qtype], "size": 100})
    if not r or r.status_code != 200:
        log.warning("urlscan %s returned HTTP %s", qtype, r.status_code if r else "N/A")
        return
    results = r.json().get("results", [])
    log.info("urlscan %s returned %d results", qtype, len(results))
    for result in results:
        hint = (result.get("task") or {}).get("time", "")[:10]
        for field in ("page", "task"):
            for d in _extract(result.get(field, {}).get("url", "")):
                _push(d, qtype, hint)

def _src_crtsh():
    log.info("Querying crt.sh")
    r = _http("https://crt.sh/",
              params={"q": "%.myshopify.com", "output": "json", "exclude": "expired"})
    if not r or r.status_code != 200:
        log.warning("crt.sh returned HTTP %s", r.status_code if r else "N/A")
        return
    try:
        certs = r.json()
        log.info("crt.sh returned %d certs", len(certs))
        for cert in certs:
            for d in _extract(cert.get("name_value", "")):
                _push(d, "crtsh")
    except Exception as e:
        log_error(log, "crt.sh parse failed", e)

def _src_netlas():
    log.info("Querying Netlas")
    r = _http("https://app.netlas.io/api/domains/",
              params={"q": "*.myshopify.com", "fields": "domain,a", "source_type": "include"})
    if not r or r.status_code != 200:
        log.warning("Netlas returned HTTP %s", r.status_code if r else "N/A")
        return
    items = r.json().get("items", [])
    log.info("Netlas returned %d items", len(items))
    for item in items:
        d = item.get("data", {}).get("domain", "")
        if ".myshopify.com" in d:
            for extracted in _extract(d):
                _push(extracted, "netlas")

def _src_sitedossier():
    log.info("Querying SiteDossier")
    for page in range(1, 6):
        r = _http(f"http://www.sitedossier.com/parentdomain/myshopify.com/{page}")
        if not r or r.status_code != 200:
            log.warning("SiteDossier page %d failed", page)
            break
        found = _extract(r.text)
        if not found:
            log.info("SiteDossier page %d had 0 results, stopping", page)
            break
        log.info("SiteDossier page %d found %d", page, len(found))
        for d in found:
            _push(d, "sitedossier")
        time.sleep(2)

def _src_commoncrawl():
    log.info("Querying CommonCrawl")
    r_idx = _http("https://index.commoncrawl.org/collinfo.json")
    if not r_idx or r_idx.status_code != 200:
        log.warning("CommonCrawl index info failed")
        return
    try:
        indexes = r_idx.json()
    except Exception as e:
        log_error(log, "CommonCrawl index parse failed", e)
        return
    for idx in indexes[:2]:
        api = idx["cdx-api"]
        log.info("CommonCrawl using index: %s", idx.get("id", "?"))
        for page in range(5):
            r = _http(api, params={
                "url": "*.myshopify.com",
                "output": "json", "limit": 100,
                "fl": "url,timestamp", "page": page,
            })
            if not r or r.status_code != 200 or not r.text.strip():
                break
            lines = r.text.strip().split("\n")
            log.debug("CommonCrawl page %d: %d lines", page, len(lines))
            for line in lines:
                try:
                    data = json.loads(line)
                    ts = data.get("timestamp", "")
                    hint = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}" if len(ts) >= 8 else ""
                    for d in _extract(data.get("url", "")):
                        _push(d, "commoncrawl", hint)
                except Exception:
                    pass
            time.sleep(3)

SOURCES = [
    ("urlscan_page", lambda: _src_urlscan("urlscan_page"), 240),
    ("urlscan_task", lambda: _src_urlscan("urlscan_task"), 270),
    ("urlscan_domain", lambda: _src_urlscan("urlscan_domain"), 300),
    ("crtsh", _src_crtsh, 600),
    ("netlas", _src_netlas, 700),
    ("sitedossier", _src_sitedossier, 900),
    ("commoncrawl", _src_commoncrawl, 1800),
]

def _source_worker(fn, interval: int, end_time: float):
    while time.time() < end_time and not _stop.is_set():
        try:
            fn()
        except Exception as e:
            log_error(log, "source worker error", e)
            _stat("errors")
        for _ in range(interval):
            if _stop.is_set() or time.time() >= end_time:
                return
            time.sleep(1)

def run_batch(duration_seconds: int) -> dict:
    global _stop, _stats
    _stop = threading.Event()
    with _sl:
        _stats = {"found": 0, "added": 0, "old": 0, "dup": 0, "errors": 0}
    while not _candidate_q.empty():
        try:
            _candidate_q.get_nowait()
        except queue.Empty:
            break
    end_time = time.time() + duration_seconds
    log.info("Starting discovery batch for %d seconds", duration_seconds)

    threads = []
    for name, fn, interval in SOURCES:
        t = threading.Thread(target=_source_worker, args=(fn, interval, end_time), daemon=True, name=f"src-{name}")
        t.start()
        threads.append(t)
        log.debug("Started source thread: %s", name)
    for i in range(4):
        t = threading.Thread(target=_age_worker, args=(end_time,), daemon=True, name=f"age-{i}")
        t.start()
        threads.append(t)
    while time.time() < end_time:
        time.sleep(5)
    _stop.set()
    for t in threads:
        t.join(timeout=15)
    with _sl:
        final = dict(_stats)
    log.info("Discovery batch complete: %s", final)
    return final
