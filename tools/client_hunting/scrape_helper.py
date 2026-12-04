"""Standalone subprocess helper for Facebook Ad Library scraping.

Follows product_research stage2.py pattern exactly:
- Synchronous Playwright, browser per niche
- 100 max scroll iterations, 800ms wait, 4-stall detection
- ``div.xh8yej3`` card selector, store-like URL CTA filter
- Process-level memory isolation — when this script exits, the OS
  reclaims all Chromium / Playwright memory.

Usage::

    python scrape_helper.py --niche "fashion" --country US \\
        --url "https://..." --max-cards 3000

Outputs a JSON array of store dicts to stdout. Logs to stderr.
Exits 0 on success (even if no stores found), 1 on fatal error.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from playwright.sync_api import sync_playwright

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from tools.client_hunting.scraper import FacebookScraper

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] scrape_helper: %(message)s",
)
logger = logging.getLogger("scrape_helper")

CARD_SELECTOR = "div.xh8yej3"
MAX_SCROLLS = 300
SCROLL_WAIT_MS = 800
STALL_LIMIT = 4

# Extracts (fb_url, cta_urls) pairs from loaded ad cards. Kept as a single
# source of truth so a retry after "execution context destroyed" reuses it.
_EXTRACT_CARD_JS = """() => {
    const results = [];
    const seen = new Set();

    function extractUrl(href) {
        if (!href) return null;
        if (href.includes('l.facebook.com/l.php') || href.includes('l.php?u=')) {
            const m = href.match(/[?&]u=([^&]+)/);
            if (m) try { return decodeURIComponent(m[1]); } catch(e) {}
        }
        return href;
    }

    function getCtaUrls(card) {
        const urls = [];
        const seenUrls = new Set();
        for (const a of card.querySelectorAll('a[href]')) {
            let h = a.getAttribute('href');
            if (!h || h.startsWith('#') || h.startsWith('javascript:')) continue;
            if (h.includes('/ads/library') || h.includes('source=')) continue;
            let real = extractUrl(h);
            if (!real) continue;
            try {
                const u = new URL(real);
                if (u.hostname.includes('facebook.com') || u.hostname.includes('fb.com')) continue;
            } catch(e) { continue; }
            if (seenUrls.has(real)) continue;
            seenUrls.add(real);
            urls.push(real);
        }
        return urls;
    }

    function getFbPageUrl(card) {
        for (const a of card.querySelectorAll('a[href]')) {
            const h = a.getAttribute('href');
            if (h && (h.includes('facebook.com/') || h.includes('fb.com/')) && !h.includes('/ads/library') && !h.includes('l.php')) {
                try {
                    const u = new URL(h);
                    if (u.hostname.includes('facebook.com') || u.hostname.includes('fb.com')) return u.origin + u.pathname.replace(/\\/$/, '');
                } catch(e) {}
            }
        }
        return null;
    }

    const cards = document.querySelectorAll('div.xh8yej3');
    for (const card of cards) {
        const text = card.innerText || '';
        if (!text.includes('Library ID') || text.includes('ads use this creative')) continue;
        const ctaUrls = getCtaUrls(card);
        if (ctaUrls.length === 0) continue;
        const fbUrl = getFbPageUrl(card);
        if (fbUrl && !seen.has(fbUrl)) {
            seen.add(fbUrl);
            results.push({ fb_url: fbUrl, cta_urls: ctaUrls });
        }
    }
    return results;
}"""


def _handle_route(route):
    try:
        if route.request.resource_type in {"image", "media", "font"}:
            route.abort()
        else:
            route.continue_()
    except Exception:
        pass


def _first_store_url(cta_urls: list[str]) -> str:
    """Return the first CTA that looks like a store URL (query/fragment stripped).

    Card CTA URLs come in many formats (the extraction JS unwraps
    ``l.facebook.com/l.php`` redirects). Accepted store paths are Shopify
    ``/products/``, ``/collections/`` and ``/pages/``; junk filtering (app
    markets, attribution trackers, social platforms, short-drama/novel
    landers) lives in :meth:`FacebookScraper._is_valid_store_url`.

    Returns ``""`` when no CTA qualifies.
    """
    for cta in cta_urls:
        clean = cta.split("?")[0].split("#")[0]
        if FacebookScraper._is_valid_store_url(clean):
            return clean
    return ""


def scrape(niche: str, country: str, url: str, max_cards: int) -> list[dict]:
    stores: list[dict] = []

    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
        )
        context = browser.new_context(
            viewport={"width": 1920, "height": 1080},
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
        )
        context.route("**/*", _handle_route)
        page = context.new_page()

        success = False
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(1500)

            for _ in range(5):
                ok = page.evaluate("() => document && document.body !== null")
                if ok:
                    break
                page.wait_for_timeout(3000)

            if not page.evaluate("() => document && document.body !== null"):
                raise Exception("Page failed to load (null body)")

            page.wait_for_timeout(3000)

            prev_count = 0
            stall_count = 0

            def reload_page() -> None:
                page.goto(url, wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(3000)

            for scroll_step in range(MAX_SCROLLS):
                try:
                    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                except Exception:
                    pass
                page.wait_for_timeout(SCROLL_WAIT_MS)

                try:
                    count = page.evaluate(
                        f"document.querySelectorAll('{CARD_SELECTOR}').length"
                    )
                except Exception:
                    # Execution context destroyed (page navigated away, e.g.
                    # a redirect or login/challenge) — reload the target and
                    # resume instead of failing the whole niche scrape.
                    logger.warning(
                        "Scroll %d: execution context lost — reloading page",
                        scroll_step + 1,
                    )
                    try:
                        reload_page()
                        count = page.evaluate(
                            f"document.querySelectorAll('{CARD_SELECTOR}').length"
                        )
                    except Exception:
                        logger.warning(
                            "Scroll %d: reload failed — stopping scroll",
                            scroll_step + 1,
                        )
                        break

                if count >= max_cards:
                    logger.info(
                        "Card cap reached (%d >= %d)", count, max_cards,
                    )
                    break
                if count == prev_count:
                    stall_count += 1
                else:
                    if count > prev_count:
                        logger.info(
                            "Scroll %d: cards=%d (+%d)",
                            scroll_step + 1, count, count - prev_count,
                        )
                    stall_count = 0
                if stall_count >= STALL_LIMIT:
                    logger.info(
                        "Stall limit reached at %d cards", count,
                    )
                    break
                prev_count = count

            logger.info("Loaded %d cards for niche=%s", count, niche)

            raw_fb_urls = []
            try:
                raw_fb_urls = page.evaluate(_EXTRACT_CARD_JS)
            except Exception:
                # Execution context destroyed (page navigated away, e.g. a
                # redirect or login/challenge) — reload once and retry.
                logger.warning(
                    "Card extraction lost execution context — reloading once",
                )
                try:
                    reload_page()
                    raw_fb_urls = page.evaluate(_EXTRACT_CARD_JS)
                except Exception as exc:
                    logger.exception(
                        "Card extraction failed after reload: %s", exc,
                    )
                    raise

            logger.info("Extracted %d raw card pairs", len(raw_fb_urls))

            seen_pages: dict[str, dict] = {}
            for raw in raw_fb_urls:
                fb_url = raw.get("fb_url", "")
                cta_urls = raw.get("cta_urls", [])

                # First store-like CTA (any of /products/, /collections/,
                # /pages/, /store/, root, ...) with junk URLs filtered out
                store_url = _first_store_url(cta_urls)
                if not store_url:
                    continue

                actual_url = FacebookScraper._resolve_facebook_redirect(store_url)
                if not FacebookScraper._is_valid_store_url(actual_url):
                    continue

                store_root = FacebookScraper._strip_to_root_domain(actual_url)
                if not store_root:
                    continue

                fb_page = FacebookScraper._canonical_fb_page_url(fb_url)
                if not fb_page or "facebook.com" not in fb_page:
                    continue

                if fb_page not in seen_pages:
                    seen_pages[fb_page] = {
                        "fb_page_url": fb_page,
                        "store_root_url": store_root,
                        "niche": niche,
                        "country": country,
                    }

            stores = list(seen_pages.values())
            logger.info("After filtering: %d unique stores", len(stores))
            success = True

        except Exception as exc:
            logger.exception("Scrape failed: %s", exc)
            raise

        finally:
            context.close()
            browser.close()

    return stores


def main():
    parser = argparse.ArgumentParser(
        description="Scrape Facebook Ad Library for store URLs (subprocess helper)",
    )
    parser.add_argument("--niche", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--max-cards", type=int, default=3000)
    args = parser.parse_args()

    try:
        stores = scrape(
            niche=args.niche,
            country=args.country,
            url=args.url,
            max_cards=args.max_cards,
        )
        json.dump(stores, sys.stdout, indent=2)
        sys.stdout.flush()
    except Exception:
        logger.exception("Fatal error in scrape_helper")
        json.dump([], sys.stdout)
        sys.stdout.flush()
        sys.exit(1)


if __name__ == "__main__":
    main()
