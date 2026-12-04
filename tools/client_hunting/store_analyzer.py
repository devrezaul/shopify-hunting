"""Store analyzer — extract total_products and emails only."""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, Callable

import html
import httpx
import phonenumbers
import urllib.parse
from bs4 import BeautifulSoup
from email_validator import validate_email, EmailNotValidError

logger = logging.getLogger(__name__)

_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0.0.0 Safari/537.36"
)

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")

# ── Obfuscated email patterns ───────────────────────────────────────────────
#
# IMPORTANT: these patterns MUST stay bounded (``{1,N}`` instead of ``+``).
# The previous unbounded ``([a-zA-Z0-9._%+-]+)`` forms backtracked
# quadratically on pages containing a single long alphanumeric run (inline
# base64/font/metadata blobs). One 726 KB store page containing a 74 KB run
# cost ~14 minutes of CPU *per pattern* and blocked the whole asyncio event
# loop (Telegram stopped responding). Bounded + anchored patterns are linear:
# the same page now scans in ~40 ms.
_LOCAL_PART_PAT = r"[A-Za-z0-9._%+-]{1,64}"
_DOMAIN_PAT = r"[A-Za-z0-9.-]{1,253}"
_TLD_PAT = r"[A-Za-z]{2,24}"
_OBF_START = r"(?<![A-Za-z0-9._%+-])"
_OBF_END = r"(?![A-Za-z0-9.-])"

_OBFUSCATED_EMAIL_RE = re.compile(
    _OBF_START
    + rf"({_LOCAL_PART_PAT})\s*\[(?:at|@)\]\s*"
    + rf"({_DOMAIN_PAT})\s*\[(?:dot|\.)\]\s*"
    + rf"({_TLD_PAT})"
    + _OBF_END,
    re.IGNORECASE,
)

# ``user (at) domain (dot) tld``
_OBFUSCATED_PAREN_AT_RE = re.compile(
    _OBF_START
    + rf"({_LOCAL_PART_PAT})\s*\(at\)\s*"
    + rf"({_DOMAIN_PAT})\s*\(dot\)\s*"
    + rf"({_TLD_PAT})"
    + _OBF_END,
    re.IGNORECASE,
)

# ``user (@) domain (.) tld``
_OBFUSCATED_PAREN_SYM_RE = re.compile(
    _OBF_START
    + rf"({_LOCAL_PART_PAT})\s*\(@\)\s*"
    + rf"({_DOMAIN_PAT})\s*\(\.\)\s*"
    + rf"({_TLD_PAT})"
    + _OBF_END,
    re.IGNORECASE,
)

# Cheap substring gate: skip the obfuscated scans entirely for the vast
# majority of pages that contain no obfuscation markers at all.
_OBF_MARKERS = ("[at]", "(at)", "[dot]", "(dot)")

# Never scan more than this many characters of a single page. Protects the
# process against pathological inputs of any shape (regex, HTML entity
# decoding, phone matching) while still covering the useful document body.
_MAX_SCAN_CHARS = 2_000_000

# Hard wall-clock budget for the CPU-bound part of a single page. The work is
# executed on a worker thread, so exceeding this only drops that page's
# extraction — it can never freeze the event loop / Telegram polling.
_PAGE_CPU_TIMEOUT_S = 20.0

# Low-quality local-parts to skip
_LOW_QUALITY_LOCALPARTS = {
    "noreply", "no-reply", "donotreply", "do-not-reply", "info", "hello",
    "support", "admin", "webmaster", "mailer-daemon", "gdpr", "privacy",
    "unsubscribe", "service", "help", "team", "office", "enquiries", "inquiries",
    "test", "example", "user", "username", "your", "yourname", "name",
}

# Domains to always skip
_SKIP_EMAIL_DOMAINS = {
    "klaviyo.com", "shopify.com", "shopifycs.com", "myshopify.com",
    "mailchimp.com", "sentry.io", "sentry-cdn.com", "intercom.io",
    "zendesk.com", "godaddy.com", "wordpress.com", "wpengine.com",
    "wix.com", "squarespace.com", "google.com", "googleapis.com",
    "facebook.com", "instagram.com", "youtube.com", "twitter.com",
    "stripe.com", "paypal.com", "example.com", "domain.com",
    "yourdomain.com", "yourstore.com", "your-store.com", "test.com",
    "localhost",
}

# Static page/policy paths.  Used ONLY as a last-resort fallback when dynamic
# discovery (see :func:`_discover_page_urls`) finds no real pages — e.g. fully
# JS-rendered menus. Previously the scan checked all of these by default, which
# hit 404s / rate limits on stores that customise their slugs.
_EMAIL_PAGES: tuple[str, ...] = (
    "/",  # Homepage (contains full HTML including footer)
    # Shopify auto-generated policy pages (highest value)
    "/policies/privacy-policy",
    "/policies/terms-of-service",
    "/policies/refund-policy",
    "/policies/shipping-policy",
    # Common policy page paths
    "/pages/privacy-policy",
    "/pages/terms-of-service",
    "/pages/refund-policy",
    "/pages/shipping-policy",
    "/privacy",
    "/privacy-policy",
    "/terms",
    "/terms-of-service",
    "/terms-conditions",
    "/return-policy",
    "/shipping-policy",
    "/shipping",
    # Contact / About
    "/contact",
    "/contact-us",
    "/pages/contact",
    "/pages/contact-us",
    "/about",
    "/about-us",
    "/pages/about",
    "/pages/about-us",
    # Existing pages (keep all)
    "/contact.html",
    "/about.html",
    "/imprint",
    "/impressum",
    "/legal",
    "/legal-notice",
)

# Maximum number of dynamically-discovered pages to scan for emails, keeping
# the request budget small (homepage + discovered pages) to avoid rate limits.
_MAX_DISCOVERED_PAGES = 12


def _same_origin(netloc_a: str, netloc_b: str) -> bool:
    """True if two netlocs point at the same site (ignoring www.)."""
    def _norm(n: str) -> str:
        return n.lower().strip().rstrip(".").removeprefix("www.")
    return _norm(netloc_a) == _norm(netloc_b)


def _path_priority(path: str) -> tuple[int, str]:
    """Order discovered paths: policies first, then contact/about, then rest."""
    parts = path.strip("/").split("/")
    category = parts[0].lower() if parts else ""
    leaf = parts[-1].lower() if parts else ""
    if category == "policies":
        return (0, leaf)
    if category == "pages":
        if leaf in {"contact", "contact-us", "about", "about-us"}:
            return (1, leaf)
        return (2, leaf)
    return (3, path.lower())


def _extract_hrefs(html_text: str) -> list[str]:
    """Return every ``href`` on the page. Runs on a worker thread."""
    if len(html_text) > _MAX_SCAN_CHARS:
        html_text = html_text[:_MAX_SCAN_CHARS]
    return [
        a.get("href", "")
        for a in BeautifulSoup(html_text, "lxml").select("a[href]")
    ]


async def _discover_page_urls(
    client: httpx.AsyncClient, base: str, homepage_html: str | None,
) -> list[str]:
    """Discover the store's real page/policy URLs at runtime.

    Two sources are combined:
    1. In-site ``/pages/*`` and ``/policies/*`` links from the homepage HTML.
    2. ``sitemap_pages_*.xml`` entries from the sitemap index (catches pages
       that are not linked on the homepage).

    Returns absolute URLs, policies first, then contact/about pages, then the
    rest, capped at ``_MAX_DISCOVERED_PAGES``.  Never guesses slugs, so no
    blind 404 requests.
    """
    policies: set[str] = set()
    pages: set[str] = set()
    base_host = urllib.parse.urlparse(base).netloc

    def _add_href(href: str) -> None:
        try:
            joined = urllib.parse.urljoin(base, href)
            up = urllib.parse.urlparse(joined)
            if up.scheme not in ("http", "https"):
                return
            if not _same_origin(up.netloc, base_host):
                return
            path = urllib.parse.unquote(up.path).rstrip("/")
        except Exception:
            return
        if path.startswith("/policies/"):
            policies.add(path)
        elif path.startswith("/pages/"):
            pages.add(path)

    if homepage_html:
        try:
            # BeautifulSoup parsing is CPU-bound — keep it off the event loop.
            for href in await asyncio.to_thread(_extract_hrefs, homepage_html):
                _add_href(href)
        except Exception:
            pass

    # Sitemap ground truth for pages (verbatim locs, params preserved).
    try:
        resp = await client.get(f"{base}/sitemap.xml")
        if resp.status_code == 200:
            for loc in re.findall(r"<loc>([^<]+)</loc>", resp.text):
                if "sitemap_pages" not in loc.lower():
                    continue
                try:
                    resp_pages = await client.get(loc.strip())
                except Exception:
                    continue
                if resp_pages.status_code == 200:
                    for ploc in re.findall(
                        r"<loc>([^<]+)</loc>", resp_pages.text,
                    ):
                        _add_href(ploc.strip())
    except Exception:
        pass

    candidates = sorted(
        (p for p in (policies | pages) if p != "/"),
        key=_path_priority,
    )
    return [base + p for p in candidates[:_MAX_DISCOVERED_PAGES]]

def rank_emails(emails: list[str], domain: str) -> dict[str, Any]:
    """Rank discovered emails by quality and return the best candidate.

    Categorisation:
        GMAIL        — ``@gmail.com`` addresses (owner's personal email).
        SAME_DOMAIN  — addresses whose domain matches the store domain.
        OTHER        — everything else.

    Priority: **GMAIL** > **SAME_DOMAIN** > **OTHER**.

    Within each category addresses are sorted alphabetically.

    Parameters
    ----------
    emails:
        List of raw email strings (already validated, normalised).
    domain:
        The store's root domain (e.g. ``\"store.com\"``).

    Returns
    -------
    dict with keys:
        ``primary_email`` (str) — best single email or ``\"\"``.
        ``all_emails_ranked`` (list[str]) — all emails in ranked order.
        ``ranking`` (str) — one of ``\"gmail\"``, ``\"same_domain\"``, ``\"other\"``.
    """
    if not emails:
        return {"primary_email": "", "all_emails_ranked": [], "ranking": "other"}

    # Normalise domain: strip protocol, www, trailing slash
    clean_domain = domain.lower().rstrip("/")
    for prefix in ("https://", "http://", "www."):
        if clean_domain.startswith(prefix):
            clean_domain = clean_domain[len(prefix):]
    # Keep only hostname
    clean_domain = clean_domain.split("/")[0]

    gmail: list[str] = []
    same_domain: list[str] = []
    other: list[str] = []

    for email in emails:
        e = email.strip()
        if not e:
            continue
        at_idx = e.rfind("@")
        if at_idx == -1:
            other.append(e)
            continue
        email_domain = e[at_idx + 1:].lower()
        if email_domain == "gmail.com":
            gmail.append(e)
        elif clean_domain and (email_domain == clean_domain or email_domain.endswith("." + clean_domain)):
            same_domain.append(e)
        else:
            other.append(e)

    gmail.sort(key=str.lower)
    same_domain.sort(key=str.lower)
    other.sort(key=str.lower)

    all_ranked = gmail + same_domain + other

    ranking: str
    if gmail:
        ranking = "gmail"
        primary = gmail[0]
    elif same_domain:
        ranking = "same_domain"
        primary = same_domain[0]
    else:
        ranking = "other"
        primary = other[0] if other else ""

    return {
        "primary_email": primary,
        "all_emails_ranked": all_ranked,
        "ranking": ranking,
    }


# ---------------------------------------------------------------------------
# StoreAnalyzer
# ---------------------------------------------------------------------------


class StoreAnalyzer:
    """Analyze a store to extract total_products and emails.

    Uses httpx to fetch store pages and extract useful data.
    """

    async def analyze(
        self,
        url: str,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        """Analyze a store URL.

        All CPU-bound work (HTML parsing, regexes, phone matching) runs on a
        worker thread with a hard timeout, so a pathological page can never
        block the event loop. ``should_stop`` is polled between pages so
        ``/stop_client_hunting`` takes effect within seconds.

        Returns a dict with:
        - total_products: int (0 if could not determine)
        - emails: str (comma-separated unique emails, empty string if none)
        - phones: str (comma-separated unique phones in E.164 format)
        - primary_email: str (best single email, or empty string)
        - all_emails_ranked: list[str] (all unique emails ranked by quality)
        """
        result: dict[str, Any] = {
            "url": url,
            "total_products": 0,
            "emails": "",
            "phones": "",
        }

        def _stopped() -> bool:
            return bool(should_stop and should_stop())

        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(10.0),
                follow_redirects=True,
                headers={"User-Agent": _UA},
            ) as client:
                # ---- Product count ----
                result["total_products"] = await self._count_products(client, url)
                if _stopped():
                    return result

                # ---- Emails & Phones — DUAL PASS (httpx + Playwright) ----
                all_emails: set[str] = set()
                all_phones: set[str] = set()
                base = url.rstrip("/")

                # Fetch the homepage once — reused for email extraction AND
                # for discovering which pages/policies actually exist.
                homepage_html = (
                    await self._fetch_with_retry(client, base)
                )[1]

                # Dynamically discover real pages/policies instead of guessing
                # slugs (guessing hits 404s and causes rate limits).
                discovered = await _discover_page_urls(client, base, homepage_html)
                page_urls = [base]
                for pu in discovered:
                    if pu.rstrip("/") not in {
                        u.rstrip("/") for u in page_urls
                    }:
                        page_urls.append(pu)

                # Static list is the last resort — only used when discovery
                # found nothing (e.g. JS-only menus).
                if not discovered:
                    for p in _EMAIL_PAGES:
                        if p != "/" and base + p not in page_urls:
                            page_urls.append(base + p)

                # ── Pass 1: httpx (fast, parallel-friendly) ──
                semaphore = asyncio.Semaphore(3)

                async def _fetch_with_semaphore(page_url: str) -> tuple[str, str | None]:
                    async with semaphore:
                        return await self._fetch_with_retry(client, page_url)

                # Reuse the homepage fetched above; only fetch the other pages.
                if homepage_html is not None:
                    httpx_results: list[tuple[str, str | None]] = [
                        (base, homepage_html)
                    ]
                    fetch_urls = page_urls[1:]
                else:
                    httpx_results = []
                    fetch_urls = page_urls

                tasks = [_fetch_with_semaphore(pu) for pu in fetch_urls]
                httpx_results.extend(await asyncio.gather(*tasks))

                playwright_fallback_urls: list[str] = []
                for page_url, html_content in httpx_results:
                    if _stopped():
                        break
                    if html_content is None:
                        playwright_fallback_urls.append(page_url)
                        continue
                    if self._is_blocked_response(html_content):
                        playwright_fallback_urls.append(page_url)
                        continue
                    try:
                        found_emails, found_phones = await self._analyze_page_cpu(
                            html_content, page_url,
                        )
                        all_emails.update(found_emails)
                        all_phones.update(found_phones)
                    except Exception:
                        playwright_fallback_urls.append(page_url)

                # ── Pass 2: Playwright (only for URLs httpx failed on) ──
                if playwright_fallback_urls and not _stopped():
                    pw_results = await self._fetch_all_with_playwright(playwright_fallback_urls)
                    for html_content, visible_text in pw_results:
                        if _stopped():
                            break
                        try:
                            if html_content:
                                found_emails, found_phones = await self._analyze_page_cpu(
                                    html_content, base,
                                )
                                all_emails.update(found_emails)
                                all_phones.update(found_phones)
                            if visible_text:
                                all_phones.update(
                                    await self._phones_cpu(visible_text)
                                )
                        except Exception:
                            continue

                # Deduplicate and sort, case-insensitive
                unique: dict[str, str] = {}
                for e in all_emails:
                    key = e.lower()
                    if key not in unique:
                        unique[key] = e
                deduped_emails = sorted(unique.values())
                result["emails"] = ", ".join(deduped_emails)
                result["phones"] = ", ".join(sorted(all_phones))

                # Rank emails and determine primary
                ranked = rank_emails(deduped_emails, url)
                result["primary_email"] = ranked["primary_email"]
                result["all_emails_ranked"] = ranked["all_emails_ranked"]

        except Exception as exc:
            logger.debug("Store analysis failed for %s: %s", url, exc)

        return result

    # ------------------------------------------------------------------
    # CPU-bound page work (always executed off the event loop)
    # ------------------------------------------------------------------

    @staticmethod
    def _page_cpu_work(html_text: str) -> tuple[list[str], list[str]]:
        """Extract emails and phones from one page. Runs on a worker thread."""
        if len(html_text) > _MAX_SCAN_CHARS:
            html_text = html_text[:_MAX_SCAN_CHARS]
        soup = BeautifulSoup(html_text, "lxml")
        clean_text = StoreAnalyzer._html_to_text(html_text)
        emails = StoreAnalyzer._extract_emails_from_html(
            html_text, soup, clean_text=clean_text,
        )
        phones = {
            p.strip()
            for p in StoreAnalyzer._extract_phones_from_text(clean_text).split(",")
            if p.strip()
        }
        # tel: links survive only in the raw HTML, not in the visible text.
        phones.update(StoreAnalyzer._extract_tel_phones(html_text))
        return sorted(emails), sorted(phones)

    async def _analyze_page_cpu(
        self, html_text: str, page_url: str,
    ) -> tuple[list[str], list[str]]:
        """Run :meth:`_page_cpu_work` in a thread with a hard timeout."""
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._page_cpu_work, html_text),
                timeout=_PAGE_CPU_TIMEOUT_S,
            )
        except asyncio.TimeoutError:
            logger.warning(
                "Page CPU budget exceeded (%.0fs) — skipping extraction: %s",
                _PAGE_CPU_TIMEOUT_S, page_url,
            )
            return [], []
        except Exception as exc:
            logger.debug("Page extraction failed for %s: %s", page_url, exc)
            return [], []

    async def _phones_cpu(self, text: str) -> set[str]:
        """Phone extraction for already-rendered text, off the event loop."""
        def _work() -> set[str]:
            return {
                p.strip()
                for p in StoreAnalyzer._extract_phones_from_text(text).split(",")
                if p.strip()
            }

        try:
            return await asyncio.wait_for(
                asyncio.to_thread(_work), timeout=_PAGE_CPU_TIMEOUT_S,
            )
        except asyncio.TimeoutError:
            logger.warning(
                "Phone extraction budget exceeded (%.0fs) — skipping",
                _PAGE_CPU_TIMEOUT_S,
            )
            return set()
        except Exception as exc:
            logger.debug("Phone extraction failed: %s", exc)
            return set()

    # ------------------------------------------------------------------
    # Playwright fallback
    # ------------------------------------------------------------------

    async def _fetch_all_with_playwright(
        self, urls: list[str],
    ) -> list[tuple[str | None, str | None]]:
        """Fetch multiple pages in a single Playwright browser session.

        One browser, sequential pages (to avoid overloading the store).
        Returns list of (html, visible_text) tuples, one per URL.
        """
        try:
            from playwright.async_api import async_playwright
        except ImportError:
            return [(None, None)] * len(urls)

        results: list[tuple[str | None, str | None]] = []
        pw = None
        browser = None
        context = None
        try:
            pw = await async_playwright().start()
            browser = await pw.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-setuid-sandbox"],
            )
            context = await browser.new_context(
                user_agent=_UA,
                viewport={"width": 1280, "height": 720},
            )
            page = await context.new_page()

            # Block unnecessary resources for faster loading
            async def _block_unnecessary(route):
                blocked_types = {"image", "media", "font"}
                if route.request.resource_type in blocked_types:
                    await route.abort()
                else:
                    await route.continue_()

            await page.route("**/*", _block_unnecessary)

            for url in urls:
                try:
                    await page.goto(url, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_timeout(1000)
                    html_content = await page.content()
                    visible_text = await page.evaluate("() => document.body.innerText")
                    results.append((html_content, visible_text))
                except Exception:
                    results.append((None, None))
        except Exception:
            if not results:
                results = [(None, None)] * len(urls)
        finally:
            if context is not None:
                try:
                    await context.close()
                except Exception:
                    pass
            if browser is not None:
                try:
                    await browser.close()
                except Exception:
                    pass
            if pw is not None:
                try:
                    await pw.stop()
                except Exception:
                    pass
        return results

    # ------------------------------------------------------------------
    # Product count
    # ------------------------------------------------------------------

    @staticmethod
    async def _count_products(client: httpx.AsyncClient, url: str) -> int:
        """Try multiple strategies to determine the total number of products.

        1. Parse /products.json (Shopify JSON endpoint) with binary search.
        2. Parse sitemap.xml for product URLs.
        3. Check collection pages for count indicators.
        4. Check pagination for "of X" patterns.

        Returns the count or 0 if it could not be determined.
        """
        base = url.rstrip("/")

        # Strategy 1: /products.json (Shopify JSON API)
        count = await _count_from_products_json(client, base)
        if count > 0:
            return count

        # Strategy 2: sitemap.xml
        count = await _count_from_sitemap(client, base)
        if count > 0:
            return count

        # Strategy 3: collection pages
        count = await _count_from_collections(client, base)
        if count > 0:
            return count

        # Strategy 4: pagination on main page
        count = await _count_from_pagination(client, base)
        if count > 0:
            return count

        return 0

    # ------------------------------------------------------------------
    # Phone extraction
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_tel_phones(html_text: str) -> set[str]:
        """Return E.164 numbers from ``href="tel:..."`` links only.

        A cheap regex scan — no ``PhoneNumberMatcher`` — so we keep tel-link
        coverage without a second expensive pass over the whole page (the
        matcher costs ~0.6 s per 1.4 MB and holds the GIL).
        """
        phones: set[str] = set()
        if len(html_text) > _MAX_SCAN_CHARS:
            html_text = html_text[:_MAX_SCAN_CHARS]
        for tel_match in re.finditer(
            r'href=["\']tel:([^"\']+)', html_text, re.IGNORECASE,
        ):
            try:
                raw = urllib.parse.unquote(tel_match.group(1)).strip()
                parsed = phonenumbers.parse(raw, None)
                if phonenumbers.is_valid_number(parsed):
                    phones.add(
                        phonenumbers.format_number(
                            parsed, phonenumbers.PhoneNumberFormat.E164,
                        )
                    )
            except Exception:
                continue
        return phones

    @staticmethod
    def _extract_phones_from_text(text: str) -> str:
        """Extract phone numbers from text content.

        1. Parse ``tel:`` links
        2. Use ``phonenumbers.PhoneNumberMatcher`` on full text
        3. Validate and normalise to E.164

        Returns comma-separated unique validated phones (E.164 format).
        """
        phones = StoreAnalyzer._extract_tel_phones(text)

        # PhoneNumberMatcher on the (clean) text
        for match in phonenumbers.PhoneNumberMatcher(text, None):
            try:
                if phonenumbers.is_valid_number(match.number):
                    phones.add(
                        phonenumbers.format_number(
                            match.number, phonenumbers.PhoneNumberFormat.E164,
                        )
                    )
            except Exception:
                continue

        return ", ".join(sorted(phones))

    # ------------------------------------------------------------------
    # Blocked-response detection
    # ------------------------------------------------------------------

    @staticmethod
    def _is_blocked_response(text: str) -> bool:
        """Check if the page response is a challenge/block page (Cloudflare, etc).

        Returns ``True`` if the text appears to be a security challenge
        rather than real page content.
        """
        if not text or len(text) < 200:
            return True
        blocked_indicators = [
            "Checking your browser",
            "Just a moment...",
            "Enable JavaScript",
            "Attention Required",
            "Cloudflare",
            "cf-browser-verification",
            "cf-challenge",
            "Please turn JavaScript on",
            "DDoS protection",
            "security check",
        ]
        text_lower = text.lower()
        for indicator in blocked_indicators:
            if indicator.lower() in text_lower:
                return True
        return False

    # ------------------------------------------------------------------
    # Retry logic for HTTP fetches
    # ------------------------------------------------------------------

    async def _fetch_with_retry(
        self, session: httpx.AsyncClient, url: str, max_retries: int = 3
    ) -> tuple[str, str | None]:
        """Fetch URL with retry and exponential backoff.

        Returns ``(url, html_content_or_None)``.

        Parameters
        ----------
        session:
            The ``httpx.AsyncClient`` to use.
        url:
            The fully-qualified URL to fetch.
        max_retries:
            Maximum number of attempts (default 3).

        Returns
        -------
        Tuple of ``(url, html_text)`` where ``html_text`` is ``None`` if
        all retries were exhausted or the response was blocked.
        """
        delays = [2, 5, 10]  # seconds
        for attempt in range(max_retries):
            try:
                resp = await session.get(url, timeout=10, follow_redirects=True)
                if resp.status_code == 200 and not self._is_blocked_response(resp.text):
                    return (url, resp.text)
                elif attempt < max_retries - 1:
                    await asyncio.sleep(delays[min(attempt, len(delays) - 1)])
            except Exception:
                if attempt < max_retries - 1:
                    await asyncio.sleep(delays[min(attempt, len(delays) - 1)])
        return (url, None)

    # ------------------------------------------------------------------
    # Email extraction helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _decode_cfemail(cfemail_hex: str) -> str:
        """Decode Cloudflare's XOR-obfuscated email from ``data-cfemail``.

        First 2 hex chars = XOR key, rest = encoded bytes XOR'd against key.
        Returns decoded email or empty string on failure.
        """
        try:
            if len(cfemail_hex) < 2:
                return ""
            key = int(cfemail_hex[:2], 16)
            encrypted = bytes.fromhex(cfemail_hex[2:])
            decoded = "".join(chr(b ^ key) for b in encrypted)
            return decoded
        except (ValueError, TypeError):
            return ""

    @staticmethod
    def _html_to_text(html_text: str) -> str:
        """Strip script, style, noscript tags and decode HTML entities.

        Returns clean text suitable for email/phone extraction.
        """
        clean = re.sub(
            r'<(script|style|noscript)[^>]*>.*?</\1>',
            '',
            html_text,
            flags=re.DOTALL | re.IGNORECASE,
        )
        clean = html.unescape(clean)
        return clean

    @staticmethod
    def _extract_emails_from_html(
        html_text: str,
        soup: BeautifulSoup,
        clean_text: str | None = None,
    ) -> set[str]:
        """Extract and validate emails from HTML using multiple strategies.

        1. ``mailto:`` links (bonus, not primary)
        2. Cloudflare ``data-cfemail``
        3. HTML entity decode
        4. Obfuscated patterns (``[at]`` / ``[dot]``)
        5. Standard regex
        6. Filter low-quality / known-bad addresses
        7. Validate with ``email-validator``

        ``html_text`` is capped at :data:`_MAX_SCAN_CHARS` and the obfuscated
        scans are skipped when no obfuscation marker is present, so this
        function is linear in the page size (see the note on the regex
        constants above).

        Returns a set of validated, normalised email addresses.
        """
        if len(html_text) > _MAX_SCAN_CHARS:
            logger.warning(
                "Email scan truncated: %d > %d chars",
                len(html_text), _MAX_SCAN_CHARS,
            )
            html_text = html_text[:_MAX_SCAN_CHARS]

        valid_emails: set[str] = set()

        # ── 1. mailto: links (bonus) ──
        for a in soup.select('a[href^="mailto:"]'):
            try:
                href = a.get("href", "")
                raw = href.replace("mailto:", "", 1)
                raw = urllib.parse.unquote(raw.split("?")[0]).strip()
                if raw and "@" in raw:
                    email_info = validate_email(raw, check_deliverability=False)
                    valid_emails.add(email_info.normalized)
            except (EmailNotValidError, Exception):
                continue

        # ── 1.5 JSON-LD structured data ──
        for script in soup.select('script[type="application/ld+json"]'):
            try:
                import json
                data = json.loads(script.string)
                # Handle both dict and list of dicts
                items = data if isinstance(data, list) else [data]
                for item in items:
                    if isinstance(item, dict):
                        for val in item.values():
                            if isinstance(val, str) and "@" in val:
                                try:
                                    email_info = validate_email(val, check_deliverability=False)
                                    valid_emails.add(email_info.normalized)
                                except (EmailNotValidError, Exception):
                                    pass
                            elif isinstance(val, dict):
                                email_val = val.get("email", "")
                                if email_val and "@" in email_val:
                                    try:
                                        email_info = validate_email(email_val, check_deliverability=False)
                                        valid_emails.add(email_info.normalized)
                                    except (EmailNotValidError, Exception):
                                        pass
            except Exception:
                continue

        # ── 2. Cloudflare data-cfemail ──
        for el in soup.select("[data-cfemail]"):
            try:
                cf = el.get("data-cfemail", "")
                if cf:
                    decoded = StoreAnalyzer._decode_cfemail(cf)
                    if decoded and "@" in decoded:
                        email_info = validate_email(decoded, check_deliverability=False)
                        valid_emails.add(email_info.normalized)
            except (EmailNotValidError, Exception):
                continue

        # ── 3. HTML entity decode ──
        decoded_html = html.unescape(html_text)

        # ── 4. Obfuscated patterns (only when a marker is actually present) ──
        lowered = decoded_html.lower()
        if any(marker in lowered for marker in _OBF_MARKERS):
            for pattern in (
                _OBFUSCATED_EMAIL_RE,
                _OBFUSCATED_PAREN_AT_RE,
                _OBFUSCATED_PAREN_SYM_RE,
            ):
                for match in pattern.finditer(decoded_html):
                    email = (
                        f"{match.group(1)}@"
                        f"{match.group(2)}.{match.group(3)}"
                    )
                    try:
                        email_info = validate_email(
                            email, check_deliverability=False,
                        )
                        valid_emails.add(email_info.normalized)
                    except EmailNotValidError:
                        pass

        # ── 5. Standard regex (raw + clean text) ──
        StoreAnalyzer._collect_standard_emails(decoded_html, valid_emails)

        if clean_text is None:
            clean_text = StoreAnalyzer._html_to_text(html_text)
        StoreAnalyzer._collect_standard_emails(clean_text, valid_emails)

        return valid_emails

    @staticmethod
    def _collect_standard_emails(text: str, valid_emails: set[str]) -> None:
        """Add every ``local@domain.tld`` match in *text* that passes filters."""
        for match in _EMAIL_RE.finditer(text):
            raw_email = match.group(0)
            local = raw_email.split("@")[0].lower()
            domain = raw_email.split("@")[1].lower()

            if local in _LOW_QUALITY_LOCALPARTS:
                continue
            if domain in _SKIP_EMAIL_DOMAINS:
                continue
            # Filter image noise (@2x, @3x, 1x patterns)
            if re.match(r"^\d+x?$", local):
                continue
            if "@2x" in raw_email.lower() or "@3x" in raw_email.lower():
                continue

            try:
                email_info = validate_email(raw_email, check_deliverability=False)
                valid_emails.add(email_info.normalized)
            except EmailNotValidError:
                pass


_PRODUCTS_PAGE_SIZE = 250
_MAX_PRODUCT_PAGES = 100


async def _count_from_products_json(client: httpx.AsyncClient, base: str) -> int:
    """Count products via Shopify's public ``/products.json`` endpoint.

    Uses ``limit=250`` (the maximum page size).  When the whole catalog fits
    on page 1 the count is exact in a single request.  Otherwise a short
    binary search over page numbers locates the first page that is not full.

    Returns the total product count, or ``0`` if the store isn't Shopify or
    on any failure.
    """

    async def _fetch_page(page: int) -> list | None:
        """Fetch a single page of products.  Returns list or ``None``."""
        try:
            url = f"{base}/products.json?limit={_PRODUCTS_PAGE_SIZE}&page={page}"
            resp = await client.get(url)
            if resp.status_code != 200:
                return None
            ct = resp.headers.get("content-type", "")
            if ct and not ct.startswith("application/json"):
                return None
            try:
                data = resp.json()
            except Exception:
                return None
            products = data.get("products")
            if not isinstance(products, list):
                return None
            return products
        except Exception:
            return None

    async def _page_count(page: int) -> int | None:
        prods = await _fetch_page(page)
        return None if prods is None else len(prods)

    first = await _page_count(1)
    if first is None or first == 0:
        return 0
    if first < _PRODUCTS_PAGE_SIZE:
        return first  # exact count, single request

    # More than one page: find the first page that is not full.
    low, high = 1, 2  # `low` is always a known-full page.
    while True:
        count = await _page_count(high)
        if count is None or count < _PRODUCTS_PAGE_SIZE:
            break
        low = high
        if high >= _MAX_PRODUCT_PAGES:
            return low * _PRODUCTS_PAGE_SIZE  # hit the ceiling
        high = min(high * 2, _MAX_PRODUCT_PAGES)

    # Binary search [low, high] for the last full page.
    while low < high:
        mid = (low + high + 1) // 2
        count = await _page_count(mid)
        if count is None or count < _PRODUCTS_PAGE_SIZE:
            high = mid - 1
        else:
            low = mid

    partial_count = await _page_count(low + 1)
    if partial_count is None:
        partial_count = 0
    return low * _PRODUCTS_PAGE_SIZE + partial_count


async def _count_from_sitemap(client: httpx.AsyncClient, base: str) -> int:
    """Count products via a store's sitemap.

    Reads the sitemap index (``/sitemap.xml``), follows each
    ``sitemap_products_*.xml`` URL verbatim (preserving Shopify's
    ``?from=…&to=…`` query params — bare URLs now return 400), and counts the
    ``<loc>`` entries whose path starts with ``/products/``.
    """
    product_sitemaps: list[str] = []
    for idx_url in (f"{base}/sitemap.xml", f"{base}/sitemap_index.xml"):
        try:
            resp = await client.get(idx_url)
            if resp.status_code != 200:
                continue
            found = [
                loc.strip()
                for loc in re.findall(r"<loc>([^<]+)</loc>", resp.text)
                if "sitemap_products" in loc.lower()
            ]
            if found:
                product_sitemaps = found
                break
        except Exception:
            continue

    total = 0
    for sm_url in product_sitemaps:
        try:
            resp = await client.get(sm_url)
            if resp.status_code != 200:
                continue
            count = len(
                re.findall(r"<loc>[^<]*/products/[^<]*</loc>", resp.text, re.IGNORECASE)
            )
            if count > 0:
                total += count
        except Exception:
            continue
    return total


_COUNT_PATTERNS = [
    r"(\d[\d,]*)\s+(?:products?|results?|items?)",
    r"(?:products?|results?|items?)\s+(\d[\d,]*)",
    r"total\s+(?:of\s+)?(\d[\d,]+)",
    r"showing\s+\d+[\–\-]\d+\s+of\s+(\d[\d,]+)",
]


def _extract_product_count(text: str) -> int:
    """Return the first positive "N products/results/items" count in text."""
    for pat in _COUNT_PATTERNS:
        match = re.search(pat, text, re.IGNORECASE)
        if match:
            num = int(match.group(1).replace(",", ""))
            if num > 0:
                return num
    return 0


def _extract_pagination_count(soup: BeautifulSoup) -> int:
    """Return the "of X" total from pagination links, or 0."""
    pag_text = " ".join(
        a.get_text(strip=True)
        for a in soup.find_all("a", href=re.compile(r"\?page=\d+", re.I))
    )
    match = re.search(r"of\s+(\d[\d,]*)", pag_text, re.IGNORECASE)
    if match:
        num = int(match.group(1).replace(",", ""))
        return num if num > 0 else 0
    return 0


def _counts_from_html(html_text: str) -> int:
    """Parse a listing page and return its product count (0 if unknown).

    Runs on a worker thread — BeautifulSoup parsing is CPU-bound.
    """
    if len(html_text) > _MAX_SCAN_CHARS:
        html_text = html_text[:_MAX_SCAN_CHARS]
    soup = BeautifulSoup(html_text, "lxml")
    count = _extract_product_count(soup.get_text())
    if count > 0:
        return count
    return _extract_pagination_count(soup)


async def _count_from_collections(client: httpx.AsyncClient, base: str) -> int:
    """Check collection pages for product count indicators."""
    collection_paths = [
        "/collections/all",
        "/collections",
        "/collections/all/products",
    ]
    for path in collection_paths:
        try:
            resp = await client.get(f"{base}{path}")
            if resp.status_code != 200:
                continue
            count = await asyncio.to_thread(_counts_from_html, resp.text)
            if count > 0:
                return count

        except Exception:
            continue
    return 0


async def _count_from_pagination(client: httpx.AsyncClient, base: str) -> int:
    """Check pagination for total count on main / collection listing."""
    try:
        resp = await client.get(base)
        if resp.status_code != 200:
            return 0
        return await asyncio.to_thread(_counts_from_html, resp.text)

    except Exception:
        pass
    return 0
