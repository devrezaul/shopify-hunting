import json
import random
import re
import time
from datetime import datetime, timezone
import requests
from bs4 import BeautifulSoup

import config
from tools.shopify_intel.logger import get_logger, log_error

log = get_logger("scanner")

_EMAIL_RE = re.compile(r'[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}')
_GENERIC_LOCAL = {
    "info", "admin", "contact", "hello", "support", "team",
    "sales", "help", "service", "mail", "enquiries", "enquiry",
    "noreply", "no-reply", "donotreply",
}
_PERSONAL_DOMAINS = (
    "@gmail.", "@outlook.", "@hotmail.", "@yahoo.",
    "@icloud.", "@proton.", "@zoho.", "@aol.", "@live.",
)

CONTACT_KEYWORDS = [
    "contact", "email", "reach", "question", "inquir", "help",
    "write", "send", "touch", "mailto", "address", "service",
]

EMAIL_NOISE = [
    "shopify.com", "myshopify.com",
    "example.com", "noreply", "no-reply", "donotreply",
    "sentry.io", "cdn.", "mailer", "schema", "proxy",
    "akamai", "webpack", "jquery", "transactional", "cloudflare",
    "google", "apple.com", "facebook.com", "twitter.com",
    "instagram.com", "w3.org",
    "stripe.com", "paypal.com", "amazon.com", "afterpay",
    "klarna", "affirm", "braintree", "adyen",
    "klaviyo.com", "mailchimp", "omnisend", "sendgrid",
    "constantcontact", "campaignmonitor", "drip.com",
]

POLICY_PATHS = [
    "/policies/privacy-policy", "/policies/refund-policy",
    "/policies/shipping-policy", "/policies/terms-of-service",
    "/policies/legal-notice",
]
CONTACT_PATHS = [
    "/pages/contact", "/pages/contact-us", "/pages/about",
    "/pages/about-us", "/pages/get-in-touch", "/contact",
]

_LAST_GET = 0.0

def _get(url, timeout=None):
    global _LAST_GET
    elapsed = time.time() - _LAST_GET
    if elapsed < 1.5:
        time.sleep(1.5 - elapsed)
    _LAST_GET = time.time()
    headers = {"User-Agent": random.choice(config.USER_AGENTS), "Accept-Language": "en-US,en;q=0.9"}
    try:
        return requests.get(url, headers=headers, timeout=timeout or config.SHOPIFY_REQUEST_TIMEOUT, allow_redirects=True)
    except Exception as e:
        log_error(log, f"HTTP GET failed: {url}", e)
        return None

def _is_owner_email(email: str) -> bool:
    el = email.lower()
    return not any(noise in el for noise in EMAIL_NOISE)

def _score_email(email: str, context: str) -> int:
    score = 0
    el = email.lower()
    cl = context.lower()
    score += sum(2 for kw in CONTACT_KEYWORDS if kw in cl)
    if any(p in el for p in _PERSONAL_DOMAINS):
        score += 3
    local = el.split("@")[0]
    if local in _GENERIC_LOCAL:
        score -= 2
    return score

def _extract_from_lines(lines: list) -> list:
    results = {}
    for i, line in enumerate(lines):
        raw = _EMAIL_RE.findall(line)
        if not raw:
            continue
        ctx = " ".join(lines[max(0, i-3): min(len(lines), i+4)])
        for email in raw:
            if not _is_owner_email(email):
                continue
            score = _score_email(email, ctx)
            if email not in results or score > results[email]:
                results[email] = score
    return sorted(results.items(), key=lambda x: -x[1])

def _extract_from_url(url: str) -> list:
    r = _get(url)
    if not r or r.status_code != 200:
        return []
    try:
        soup = BeautifulSoup(r.text, "html.parser")
        text = soup.get_text(separator="\n")
        lines = [l.strip() for l in text.splitlines() if l.strip()]
        return _extract_from_lines(lines)
    except Exception as e:
        log_error(log, f"Email extraction failed: {url}", e)
        return []

def extract_contact_info(base: str, homepage_html: str) -> dict:
    all_candidates = {}

    def _merge(emails: list, bonus: int):
        for email, score in emails:
            total = score + bonus
            if email not in all_candidates or total > all_candidates[email]:
                all_candidates[email] = total

    for path in POLICY_PATHS:
        _merge(_extract_from_url(base + path), bonus=5)
        time.sleep(0.2)
    for path in CONTACT_PATHS:
        _merge(_extract_from_url(base + path), bonus=3)
        time.sleep(0.2)
    try:
        soup_h = BeautifulSoup(homepage_html, "html.parser")
        lines_h = [l.strip() for l in soup_h.get_text(separator="\n").splitlines() if l.strip()]
        _merge(_extract_from_lines(lines_h), bonus=0)
    except Exception as e:
        log_error(log, "Homepage email parse failed", e)

    sorted_emails = [e for e, _ in sorted(all_candidates.items(), key=lambda x: -x[1])]
    owner_email = sorted_emails[0] if sorted_emails else ""
    all_emails = " | ".join(sorted_emails[:5])

    phones = set()
    try:
        soup_p = BeautifulSoup(homepage_html, "html.parser")
        for a in soup_p.find_all("a", href=re.compile(r"^tel:")):
            p = a["href"].replace("tel:", "").strip()
            if len(re.sub(r"\D", "", p)) >= 7:
                phones.add(p)
    except Exception as e:
        log_error(log, "Phone extraction failed", e)

    log.info("Contact info: %d emails, %d phones", len(sorted_emails), len(phones))
    return {
        "owner_email": owner_email,
        "all_emails": all_emails,
        "phones": " | ".join(sorted(phones)[:3]),
    }

def scan_store(domain: str, source: str, launch_date: str = "") -> tuple:
    base = f"https://{domain}"
    t0 = time.time()
    raw_data = {}
    log.info("Starting scan: %s (source=%s, launch=%s)", domain, source, launch_date or "?")

    rp = _get(f"{base}/products.json?limit=31")
    if rp and rp.status_code == 200:
        try:
            products = rp.json().get("products", [])
            raw_data["products"] = products
        except Exception as e:
            log_error(log, f"products.json parse failed for {domain}", e)
            products = []
    else:
        products = []
    product_count = len(products)
    raw_data["product_count"] = product_count
    log.info("%s: %d products", domain, product_count)

    rc = _get(f"{base}/collections.json?limit=250")
    if rc and rc.status_code == 200:
        try:
            cols = rc.json().get("collections", [])
        except Exception:
            cols = []
    else:
        cols = []
    raw_data["collections"] = cols

    rh = _get(base)
    if rh is None:
        if rp and rp.status_code == 200:
            log.warning("%s: homepage unreachable but API works, continuing with limited data", domain)
            html = ""
            raw_data["homepage_html"] = html
            soup = BeautifulSoup("", "html.parser")
            custom_domain = ""
        else:
            log.warning("%s: unreachable (HTTP N/A)", domain)
            return None, "unreachable", raw_data
    elif rh.status_code == 429:
        log.warning("%s: HTTP 429 (rate limited), retrying after 3s...", domain)
        time.sleep(3)
        rh = _get(base)
        if rh is None or rh.status_code == 429:
            if rp and rp.status_code == 200:
                log.warning("%s: homepage rate limited but API works, continuing with limited data", domain)
                html = ""
                raw_data["homepage_html"] = html
                soup = BeautifulSoup("", "html.parser")
                custom_domain = ""
            else:
                log.warning("%s: rate limited and no API fallback", domain)
                return None, "unreachable (HTTP 429)", raw_data
        else:
            html = rh.text
            raw_data["homepage_html"] = html
            soup = BeautifulSoup(html, "html.parser")
            custom_domain = rh.url if "myshopify.com" not in rh.url else ""
    elif rh.status_code == 404:
        log.warning("%s: unreachable (HTTP 404)", domain)
        return None, "unreachable", raw_data
    elif rh.status_code not in (200, 301, 302):
        log.warning("%s: unreachable HTTP %d", domain, rh.status_code)
        return None, f"unreachable (HTTP {rh.status_code})", raw_data
    else:
        html = rh.text
        raw_data["homepage_html"] = html
        soup = BeautifulSoup(html, "html.parser")

        if "password_page" in html or "Enter store using password" in html or "/password" in rh.url:
            log.warning("%s: password locked", domain)
            return None, "locked", raw_data

        custom_domain = rh.url if "myshopify.com" not in rh.url else ""
    raw_data["custom_domain"] = custom_domain

    meta = {}
    rm = _get(f"{base}/meta.json")
    if rm and rm.status_code == 200:
        try:
            meta = rm.json()
            raw_data["meta"] = meta
        except Exception as e:
            log_error(log, f"meta.json parse failed for {domain}", e)

    brand = meta.get("name", "")
    city = meta.get("city", "")
    country = meta.get("country", "")
    currency = meta.get("currency", "")
    if not brand:
        og = soup.find("meta", property="og:site_name")
        if og:
            brand = og.get("content", "").strip()
    if not brand and products:
        brand = products[0].get("vendor", "").strip()
    if not brand:
        tt = soup.find("title")
        if tt:
            brand = tt.get_text().strip().split("|")[0].strip()
    log.info("%s brand=%s, location=%s/%s, currency=%s", domain, brand or "?", city or "?", country or "?", currency or "?")

    if not launch_date and products:
        sorted_prods = sorted(products, key=lambda p: p.get("created_at", ""))
        if sorted_prods:
            launch_date = (sorted_prods[0].get("created_at") or "")[:10]

    last_activity = ""
    rn = _get(f"{base}/products.json?limit=1&sort_by=updated_at&order=desc")
    if rn and rn.status_code == 200:
        try:
            pn = rn.json().get("products", [])
            if pn:
                last_activity = (pn[0].get("updated_at") or "")[:10]
        except Exception:
            pass

    rpg = _get(f"{base}/pages.json")
    if rpg and rpg.status_code == 200:
        try:
            pages_l = rpg.json().get("pages", [])
        except Exception:
            pages_l = []
    else:
        pages_l = []
    handles = [p.get("handle", "").lower() for p in pages_l]
    raw_data["pages"] = pages_l

    contact = extract_contact_info(base, html)

    elapsed = round(time.time() - t0, 1)

    lead = {
        "domain": domain,
        "brand": brand,
        "city": city,
        "country": country,
        "currency": currency,
        "launch_date": launch_date,
        "last_activity": last_activity,
        "product_count": product_count,
        "owner_email": contact["owner_email"],
        "all_emails": contact["all_emails"],
        "phones": contact["phones"],
        "custom_domain": custom_domain,
        "scanned_at": datetime.now(timezone.utc).isoformat()[:19],
        "source": source,
        "scan_duration": f"{elapsed}s",
    }

    raw_data["contact"] = contact
    raw_data["lead"] = lead
    raw_data["handles"] = handles

    log.info("%s scan complete — duration=%ss", domain, elapsed)
    return lead, "ok", raw_data
