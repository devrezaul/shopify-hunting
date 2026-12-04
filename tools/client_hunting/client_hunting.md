# Client Hunting Module — Technical Reference

## 1. Overview & Purpose

The Client Hunting module is a 7-phase (plus Phase 3.5) data pipeline that
discovers Shopify store owners who are actively running video ads on Facebook,
enriches their business data (emails, phone numbers, product counts), and
persists the results to both a local SQLite database and a Notion database for
downstream outreach.

**Inputs:**

- `niches.json` — 100–200 keyword phrases (e.g. `"50% off today"`,
  `"AI gadget"`, `"vegan skincare"`) that are searched one-by-one on Facebook
  Ad Library.
- `countries.json` — 4–15 country objects with `{code, name}` pairs (e.g.
  `{"code": "US", "name": "United States"}`).

**Outputs:**

- SQLite database at `data/databases/client_hunting.db` — all raw scraped
  records, enriched metadata, checkpoint state, session tracking.
- Notion database pages — one page per qualified lead, with 10 mapped
  properties (Task, Status, Country, Store, Proposal Type, Keyword/Niche,
  Emails, Facebook Page, Total Products, Ad Library).

**Schedule:** Weekly, default Monday 22:00 Asia/Dhaka (configurable via
`SCHEDULE_DAY`, `SCHEDULE_HOUR`, `SCHEDULE_MINUTE`, `TIMEZONE` in `.env`).

**Design principle:** each niche+country pair runs as an isolated mini-pipeline
inside a larger session loop. If the process crashes mid-way, the next `start()`
call detects an unfinished session and resumes from the last checkpoint rather
than starting from scratch.

---

## 2. Architecture

```
+-----------------------------------------------------------------+
|                    ClientHuntingOrchestrator                     |
|      (start / stop / pause / resume + checkpoint resume)         |
+--+---+---+-------+---------+---------+---------+---------------+
   |   |   |       |         |         |         |
   v   v   v       v         v         v         v
+--+ +--+ +-----+ +-------+ +-------+ +-------+ +-----------+
|FB | |SQL| |Shop | |FB Page| |Store  | |Notion | |Completion |
|1-2| |ite| |Verif| |Enrich | |Analyz | |Client | |Phase 7    |
|SP | |3  | |3.5  | |4      | |5      | |6      | |           |
+--+ +--+ +-----+ +-------+ +-------+ +-------+ +-----------+
 |   (FB 1-2 runs in a separate OS subprocess for OOM isolation)
```

**Module dependency graph:**

```
orchestrator.py ──> scrape_helper.py (subprocess), database.py,
                    shopify_verifier.py, store_analyzer.py,
                    notion_client.py, notifier.py, connectivity.py,
                    rate_limiter.py, utils.py, scraper.py (static methods)

scrape_helper.py ──> scraper.py (static utility methods)
                     ──> Playwright (sync API)

store_analyzer.py ──> httpx, BeautifulSoup, Playwright, phonenumbers,
                      email-validator

scraper.py ──> Playwright (async API — static methods only used by
               orchestrator + scrape_helper; async scraping is unused)

notion_client.py ──> httpx, rate_limiter.py, country_names.py

database.py ──> sqlite3 (stdlib)

config.py ──> (all modules read from here)

country_names.py ──> orchestrator.py, notion_client.py
```

**Data flow (high-level):**

1. `orchestrator.py:start()` loads niches + countries, creates/reuses a
   session, then enters a nested loop: outer = countries, inner = niches.
2. For each niche, `_run_niche_pipeline()` (orchestrator.py:420) executes
   Phases 1–3, 3.5, 4, 5, 6, 7 in sequence.
3. Phase 1-2 launches `scrape_helper.py` as a **separate OS subprocess**
   (`asyncio.create_subprocess_exec`). The helper runs synchronous
   Playwright in isolation; when it exits, the kernel reclaims all
   Chromium + renderer memory, preventing OOM across niches.
4. The helper prints JSON lines (`{fb_page_url, store_root_url, niche,
   country}`) to stdout; the orchestrator parses each line.
5. Phase 3 (`database.store_record()`) upserts into SQLite with
   cross-session dedup (database.py:358).
6. Phase 3.5 (`ShopifyVerifier.verify()`) marks non-Shopify as `Skip`
   (shopify_verifier.py:40).
7. Phase 4 opens `{fb_page_url}?sk=about_profile_transparency` in
   Playwright, extracts page ID + creation date + emails.
8. Phase 5 runs `StoreAnalyzer.analyze()` with dual-pass httpx+Playwright
   for product counts, emails, phones.
9. Phase 6 creates Notion page if no duplicate exists.
10. Phase 7 marks the niche as completed and persists session checkpoint.

---

## 3. File Inventory

| File                           | Lines | Role                                                                                                              |
| ------------------------------ | ----- | ----------------------------------------------------------------------------------------------------------------- |
| `orchestrator.py`              | ~1355 | Pipeline orchestration: 7-phase loop, lifecycle (start/stop/pause/resume), checkpoint resume, scheduling          |
| `store_analyzer.py`            | 856   | Email extraction (7 strategies), phone extraction, product counting (4 strategies), dual-pass httpx+Playwright    |
| `database.py`                  | 661   | SQLite persistence: 5 tables, schema migration (destructive), thread-safe writes, session/checkpoint storage      |
| `scraper.py`                   | 617   | **Utility methods only** (`_build_ads_library_url`, `_resolve_facebook_redirect`, `_is_valid_store_url`, etc.) — async scraping runtime is unused after subprocess migration |
| `scrape_helper.py`             | 266   | **New** — Synchronous Playwright helper launched as a subprocess for Phase 1-2. Produces JSON lines on stdout. Uses `scraper.py` static methods for URL utilities. Matches product_research stage2.py pattern: 300 scrolls, 800ms wait, 4-stall detection |
| `notion_client.py`             | 531   | Notion API CRUD: schema validation, property mapping (v2 + legacy v1), rate-limited requests, duplicate detection |
| `country_names.py`             | 216   | ISO 3166-1 alpha-2 to full name mapping (208 entries)                                                             |
| `connectivity.py`              | 183   | Dual-probe internet monitor (TCP + HTTP), debounced status transitions                                            |
| `utils.py`                     | ~165  | Session ID generator, niche/country file loaders, URL sanitizer — removed `compute_trust_score` (dead code)      |
| `notifier.py`                  | 97    | Telegram notifications with exponential backoff (2 retries, 2s/4s delays)                                         |
| `config.py`                    | 94    | All `.env` variable bindings, path definitions, Settings namespace                                                |
| `rate_limiter.py`              | 76    | Token-bucket async rate limiter (configurable rate + burst)                                                       |
| `shopify_verifier.py`          | 98    | 4-method Shopify detection: X-ShopId header, meta generator, CDN assets, /admin redirect                          |
| `validate_pipeline.py`         | 342   | 5-niche end-to-end validation, pre-flight checks (Playwright + Notion), temp DB isolation                         |
| `__init__.py`                  | 35    | Public API exports (8 classes + settings namespace)                                                               |
| `tests/test_client_hunting.py` | ~1165 | ~113 tests covering all modules                                                                                   |

---

## 4. Pipeline Phases

### Phase 1-2: Facebook Ad Library Collection + Product URL Filtering

(orchestrator.py:452-517, scrape_helper.py)

**Process isolation:** Phase 1-2 runs in a **separate OS subprocess** to
prevent Chromium memory accumulation from causing OOM crashes across
niches. The orchestrator launches `scrape_helper.py` via
`asyncio.create_subprocess_exec` with:
- `--niche`, `--country`, `--max-cards` (default 3000) CLI args
- 600s subprocess timeout (safety net; actual scroll time ~240s max)
- Stdout parsed line-by-line for JSON results
- Stderr captured for logging

**Helper pattern** — `scrape_helper.py` mirrors product_research
`stage2.py`:

| Parameter | Value |
|---|---|
| Max scroll iterations | 300 |
| Scroll wait | 800ms |
| Stall detection | 4 attempts with no new cards |
| Card selector | `div.xh8yej3` |
| Viewport | 1920×1080 |
| Resource blocking | images, media, font |

**URL construction** — `FacebookScraper._build_ads_library_url()`
(scraper.py:599-627):

```
base = "https://www.facebook.com/ads/library/"
?active_status=active
&ad_type=all
&country={country}
&is_targeted_country=false
&media_type=video
&publisher_platforms[0]=facebook
&q={niche}
&search_type=keyword_unordered
&sort_data[mode]=relevancy_monthly_grouped
&sort_data[direction]=desc
```

**Date range** — `_add_date_range()` (orchestrator.py:1243-1262) appends
`start_date[min]={yesterday}` and `start_date[max]={today}`.

**URL filtering** — `FacebookScraper._is_valid_store_url()` (scraper.py:191-222):

- Requires a store path marker: `/products/`, `/collections/`, or `/pages/`
  (Shopify store/product/catalog link formats)
- Excludes 47 domains: amazon._ (19 variants), temu.com, walmart._,
  target.com, ebay.\*, etsy.com, aliexpress.com, alibaba.com, bestbuy.com,
  homedepot.com, lowes.com, costco.com, shopify.com, myshopify.com
- Rejects junk hosts (substring match): app markets (`play.google.com`,
  `apps.apple.com`), attribution trackers (`adjust.com`, `appsflyer`),
  social platforms (youtube, instagram, tiktok, etc.), and short-drama /
  novel app landers (`dramabox`, `storyreel`, `vibeshort`, `dramawave`,
  `goodnovel`, `fixbt`, `zrgnovel`, `h5short`, `netshort`, ...)
- Rejects junk ad-lander paths (`db_land_page`, `/w2a/`, `/v\d+/`,
  `h5-landing-page`, `adlanding`, `advertorial`)
- Subdomain check: `host.endswith(f".{excluded}")`

**Redirect resolution** — `FacebookScraper._resolve_facebook_redirect()`
(scraper.py:165-188):

- Extracts `u` query param from `l.facebook.com/l.php` or
  `lm.facebook.com/l.php` tracker URLs.

**Deduplication** — by canonical `fb_page_url` per scrape run (handled in
`scrape_helper.py`, analogous to scraper.py:541-547).

**Retry:** 3 attempts; DNS errors trigger a 10-second wait and fresh
subprocess launch (orchestrator.py:464-508).

### Phase 3: Initial Lead Database Storage

(orchestrator.py:528-555)

- Calls `store_record()` (database.py:358-442) for each scraped store.
- Uses `store_root_url + session_id` as the upsert key.
- **Cross-session dedup** (database.py:400-423): if `store_root_url`
  already exists in ANY session, the record is skipped (not re-inserted).
- Writes to `record_niches` junction table for multi-niche tracking.
- Persists a `"stored"` checkpoint (orchestrator.py:548-555) so resume
  skips Phases 1-3.5 entirely.

### Phase 3.5: Shopify Verification

(orchestrator.py:557-587)

- `ShopifyVerifier.verify()` (shopify_verifier.py:40-92) uses 4 methods:
  1. **X-ShopId header** — fastest; HEAD request, checks for
     `x-shopid` response header.
  2. **Meta generator** — GET page body, looks for
     `<meta name="generator" content="Shopify" />`.
  3. **CDN assets** — checks for `cdn.shopify.com` in page source.
  4. **/admin redirect** — follows `/admin` redirect chain; if any
     intermediate or final host contains `"shopify"`, returns `True`.
- Any single positive indicator returns `True`.
- Non-Shopify stores: `status = "Skip"`, `error_log = "Not a Shopify store"`
  (orchestrator.py:575-577).

### Phase 4: Facebook Page Enrichment

(orchestrator.py:590-636, `_enrich_facebook_page()` at line 761)

- Opens `{fb_page_url}?sk=about_profile_transparency` with Playwright.
- Closes login modal (`[aria-label="Close"]`) if it appears.
- Extracts:
  - `fb_page_id` — regex `(\d{10,})\s*Page\s*ID` (orchestrator.py:840-844)
  - `fb_page_creation_date` — two regex patterns:
    1. `(\d{1,2}\s+\w+(?:\s+\d{4})?)\s*\n\s*Creation\s*date`
    2. `Page\s*created[:\s]*(\d{1,2}\s+\w+(?:\s+\d{4})?)`
  - Date parser `_parse_facebook_date()` (orchestrator.py:1227-1258):
    handles `"16 December 2020"` and `"19 March"` (no-year) formats.
  - `fb_ad_library_link` — built from `fb_page_id`.
- Also loads `/about` page for:
  - Emails via `_extract_fb_page_emails()` (orchestrator.py:997-1019)
  - Phone numbers via `phonenumbers.PhoneNumberMatcher`
  - JSON-LD structured data

**Status transitions (orchestrator.py:963-988):**
| Condition | Status | error_log |
|---|---|---|
| Enrichment exception | `New` (unchanged) | `"FB enrichment failed: {error}"` |
| No `fb_page_id` found | `Skip` | `"No fb_page_id found ..."` |
| Success | `fb_checked` | (cleared) |

`TargetClosedError` suppression is active during Phase 4 Playwright usage
(orchestrator.py:777-793).

### Phase 5: Store Qualification & Enrichment

(orchestrator.py:639-686, `_qualify_and_enrich_store()` at line 1025)

**Age validation:** `PAGE_AGE_LIMIT_DAYS = 50` (orchestrator.py:59).
If `fb_page_creation_date` is set and `age_days > 50`, the record is
immediately set to `Skip` (orchestrator.py:1049-1062).

**Store analysis:** `StoreAnalyzer.analyze()` (store_analyzer.py:228-336):

- Product counting (4 strategies, see Section 9) — count-only, minimal
  requests (1 request for small stores via `limit=250`)
- Email extraction (7 strategies, see Section 9)
- Phone extraction (tel: links + phonenumbers library)
- Dual-pass architecture: httpx first (10 concurrent, 10s timeout, 3
  retries at [2s, 5s, 10s]), Playwright fallback for blocked/failed URLs.

**Merging:** Facebook page emails and phones from Phase 4 are merged with
store-discovered values (orchestrator.py:1099-1119).

**Status transitions (orchestrator.py:1054-1130):**
| Condition | Status |
|---|---|
| `age > 50` | `Skip` |
| Analysis exception | `Skip` |
| Success | `Analyzed` |

### Phase 6: Notion Lead Sync

(orchestrator.py:689-740, `_sync_to_notion()` at line 1143)

- Creates a Notion page with 10 mapped properties (see Section 8).
- Duplicate check via `NotionClient.find_existing()` (notion_client.py:232-269)
  — queries the Notion database for existing `Store` URL match.
- Rate-limited by `TokenBucketRateLimiter` (3.0 RPS, burst=1 hardcoded
  at notion_client.py:42 and orchestrator.py:1192).
- Status: `Analyzed -> Done` (orchestrator.py:708-709).

### Phase 7: Completion

(orchestrator.py:742-755)

- Sets niche progress phase `"overall"` to `"completed"`.
- Updates session-level checkpoint (niche index).
- Returns to the outer country+niche loop in `_run_pipeline()`.

---

## 5. Status State Machine

```
                   +----------+
                   |   New    |  <-- Default on Phase 3 insert
                   +----+-----+
                        |
             +----------+----------+
             |          |          |
        Phase 3.5   Phase 4    Phase 4 (error)
             |          |          |
             v          v          v
      [Not Shopify]  fb_checked   New (error_log)
             |          |
             |     +----+--------------+
             |     |    |              |
             |  Phase 5  [age > 50]  [analysis fails]
             |     |      |              |
             |     v      v              v
             |  Analyzed  Skip          Skip
             |     |
             |  Phase 6
             |     |
             |     v
             |   Done
             v
           Skip
```

**All `update_record_status()` call sites:**

| Lines     | Phase | Trigger                          | From -> To                   |
| --------- | ----- | -------------------------------- | ---------------------------- |
| 575-577   | 3.5   | `verify()` returned `False`      | `New -> Skip`                |
| 964-969   | 4     | Exception during enrichment      | `New -> New` (error_log set) |
| 976-981   | 4     | No `fb_page_id` extracted        | `New -> Skip`                |
| 983-988   | 4     | Success: page_id + data found    | `New -> fb_checked`          |
| 1054-1062 | 5     | `age_days > PAGE_AGE_LIMIT_DAYS` | `fb_checked -> Skip`         |
| 1084-1089 | 5     | Analysis exception               | `fb_checked -> Skip`         |
| 1122-1130 | 5     | Analysis success                 | `fb_checked -> Analyzed`     |
| 708-709   | 6     | Notion page created              | `Analyzed -> Done`           |

**Note:** Phase 4 errors do NOT advance the record to `Skip`; they keep it
at `New` with an `error_log`. This allows re-processing on the next session
(database.py:400-423 cross-session dedup means the URL is already stored, but
the pipeline can re-attempt Phase 4 on a future run if the status is still
`New`).

---

## 6. Checkpoint & Resume System

**5 checkpoint types** stored in the `checkpoints` table:

| Phase   | Checkpoint Key      | Saved At                | Read By Resume?                           |
| ------- | ------------------- | ----------------------- | ----------------------------------------- |
| Phase 3 | `"stored"`          | orchestrator.py:553-555 | Yes — `_run_niche_pipeline()` line 436    |
| Phase 4 | `"fb_enrichment"`   | orchestrator.py:634-636 | **No** — tech debt                        |
| Phase 5 | `"analysis"`        | orchestrator.py:684-686 | **No** — tech debt                        |
| Phase 6 | `"notion_sync"`     | orchestrator.py:738-740 | **No** — tech debt                        |
| Session | `current_niche_idx` | database.py:256-263     | Yes — `get_session_checkpoint()` line 198 |

**Resume flow** (orchestrator.py `start()` / `_start_locked()`):

1. **Instance lock**: `_try_acquire_lock()` takes an exclusive `fcntl.flock`
   on `CLIENT_HUNTING_DIR/orchestrator.lock` (non-blocking). A second
   instance is refused with a Telegram warning; the lock is released
   automatically if the process dies (no stale-lock cleanup needed).
2. `get_unfinished_sessions()` (database.py:329-348) returns sessions
   where `status != 'completed'` AND `manually_stopped != 1` (includes
   `'failed'` sessions for crash recovery), ordered by **progress
   descending** — `current_country_idx DESC, current_niche_idx DESC,
   started_at DESC` — so resume continues the *furthest-progressed*
   session instead of restarting from an earlier one.
3. Failed sessions are reset to `"running"` (orchestrator.py:171-174).
4. `mark_stale_sessions_failed()` (database.py:350-394) marks `'running'`
   sessions as `'failed'` **only when stale** (no `updated_at` write for
   `stale_after_seconds` = 600s, i.e. no heartbeat/checkpoint from a live
   process). A fresh `running` session — a live instance — is never
   clobbered, so two orchestrators can no longer kill each other's runs.
   The session being resumed (`exclude_session_id`) is always skipped.
5. A background heartbeat task (orchestrator.py `_heartbeat_loop`, 15s
   interval) touches `sessions.updated_at` for the whole run, so a live
   pipeline is never mistaken for a stale one. The task is cancelled in
   the `finally` block that ends every run.
6. Indices from `sessions.current_country_idx` and
   `sessions.current_niche_idx` determine where to resume.
7. In `_run_niche_pipeline()` (line 436): if a `"stored"` checkpoint
   exists for `(session_id, niche)`, Phases 1-3.5 are skipped entirely.
8. Niche-level skip via `get_niche_progress()` (line 362): if a niche
   already shows `status='completed'`, it is skipped.
9. Country resume: the outer loop starts from `start_country_idx` and
   allows the inner loop to resume from `start_niche_idx` (line 343).

**Tech debt:** Checkpoints for phases 4-6 (`fb_enrichment`, `analysis`,
`notion_sync`) are written but never consulted by the resume logic. The
pipeline re-fetches records by status (`"New"`, `"fb_checked"`,
`"Analyzed"`) which acts as an implicit checkpoint.

---

## 7. Database Schema

### Table: `sessions` (10 columns)

| Column                | Type    | Default     | Notes                                       |
| --------------------- | ------- | ----------- | ------------------------------------------- |
| `session_id`          | TEXT PK | —           | Format: `ch_YYYYMMDD_HHMMSS_xxxxxx`         |
| `country`             | TEXT    | —           | First country code in the session           |
| `current_niche_idx`   | INTEGER | 0           | Resume pointer (niche index)                |
| `status`              | TEXT    | `'running'` | One of: running, completed, failed, stopped |
| `started_at`          | TEXT    | —           | ISO 8601                                    |
| `updated_at`          | TEXT    | —           | ISO 8601                                    |
| `manually_stopped`    | INTEGER | 0           | 1 = user requested stop                     |
| `error`               | TEXT    | —           | Crash error message                         |
| `countries_total`     | INTEGER | 1           | Total countries (ALTER TABLE migration)     |
| `current_country_idx` | INTEGER | 0           | Resume pointer (country index, ALTER TABLE) |

### Table: `niche_progress` (6 columns)

| Column       | Type                                  | Default     | Notes                                                                                        |
| ------------ | ------------------------------------- | ----------- | -------------------------------------------------------------------------------------------- |
| `session_id` | TEXT                                  | —           | FK to sessions                                                                               |
| `country`    | TEXT                                  | `''`        | Added via table rename migration                                                             |
| `niche`      | TEXT                                  | —           | Niche keyword                                                                                |
| `phase`      | TEXT                                  | `'pending'` | Phase name (scraping, storing, shopify_check, fb_enrichment, analysis, notion_sync, overall) |
| `status`     | TEXT                                  | `'pending'` | running, completed, failed, pending                                                          |
| `error`      | TEXT                                  | —           | Error message if failed                                                                      |
| UNIQUE       | `(session_id, country, niche, phase)` |             |                                                                                              |

### Table: `records` (17 columns)

| Column                  | Type          | Default           | Notes                                          |
| ----------------------- | ------------- | ----------------- | ---------------------------------------------- |
| `id`                    | INTEGER PK    | AUTOINCREMENT     |                                                |
| `session_id`            | TEXT NOT NULL | —                 | FK to sessions                                 |
| `fb_page_url`           | TEXT          | —                 | Canonical Facebook page URL                    |
| `store_root_url`        | TEXT NOT NULL | —                 | Root domain (https://store.com)                |
| `country`               | TEXT NOT NULL | —                 | ISO 3166-1 alpha-2                             |
| `niche`                 | TEXT NOT NULL | —                 | Primary niche keyword                          |
| `status`                | TEXT NOT NULL | `'New'`           | New, Skip, fb_checked, Analyzed, Done          |
| `fb_page_id`            | TEXT          | —                 | 10+ digit Facebook page ID                     |
| `fb_page_creation_date` | TEXT          | —                 | YYYY-MM-DD                                     |
| `fb_ad_library_link`    | TEXT          | —                 | Generated from fb_page_id                      |
| `total_products`        | INTEGER       | —                 | From StoreAnalyzer                             |
| `emails`                | TEXT          | —                 | Comma-separated                                |
| `phone`                 | TEXT          | —                 | E.164, comma-separated (ALTER TABLE migration) |
| `primary_email`         | TEXT          | `''`              | Best-ranked email (ALTER TABLE migration)      |
| `error_log`             | TEXT          | —                 | Phase failure details                          |
| `created_at`            | TEXT          | `datetime('now')` |                                                |
| `updated_at`            | TEXT          | `datetime('now')` |                                                |

### Table: `checkpoints` (5 columns)

| Column            | Type                         | Default       | Notes                                        |
| ----------------- | ---------------------------- | ------------- | -------------------------------------------- |
| `id`              | INTEGER PK                   | AUTOINCREMENT |                                              |
| `session_id`      | TEXT                         | —             | FK to sessions                               |
| `niche`           | TEXT                         | —             | Niche keyword                                |
| `phase`           | TEXT                         | —             | stored, fb_enrichment, analysis, notion_sync |
| `completed_items` | TEXT                         | —             | JSON array of store_root_url                 |
| UNIQUE            | `(session_id, niche, phase)` |               |                                              |

### Table: `record_niches` (3 columns)

| Column       | Type                 | Default | Notes            |
| ------------ | -------------------- | ------- | ---------------- |
| `record_id`  | INTEGER NOT NULL     | —       | FK to records.id |
| `niche`      | TEXT NOT NULL        | —       | Niche keyword    |
| `session_id` | TEXT NOT NULL        | —       | FK to sessions   |
| PK           | `(record_id, niche)` |         |                  |

### Migration Strategy (database.py:97-200)

1. **Old schema detection** (database.py:107-130): if the `records` table has
   any of the 30+ legacy columns (url, store_name, shopify_detected,
   trust_score, etc.), the table is **dropped** (`DROP TABLE IF EXISTS
records`) and recreated from `_SCHEMA_SQL`. This is destructive — no
   data backup is performed.

2. **Column additions** via `ALTER TABLE` with `try/except`
   `sqlite3.OperationalError`:
   - `sessions.countries_total` (line 136-140)
   - `sessions.current_country_idx` (line 142-146)
   - `records.phone` (line 148-153)
   - `records.primary_email` (line 155-160)

3. **niche_progress country column** (database.py:173-200): detected by
   checking `PRAGMA table_info(niche_progress)` for the `"country"` column.
   Migration uses a table rename swap: `niche_progress` ->
   `niche_progress_v2` -> `DROP` old -> `ALTER TABLE ... RENAME TO`.

4. **record_niches population** (database.py:162-170): one-time
   `INSERT OR IGNORE ... SELECT id, niche, session_id FROM records` to
   backfill from existing records.

---

## 8. Notion Integration

### Property Mapping (notion_client.py:391-525)

| Pipeline Key         | Notion Property  | Type            | Source                                             |
| -------------------- | ---------------- | --------------- | -------------------------------------------------- |
| `lead_title`         | `Task`           | title (primary) | `{store_url} \| {country_full_name}`               |
| `status_select`      | `Status`         | status          | `"New Leads"`                                      |
| `country_full_name`  | `Country`        | rich_text       | ISO code -> COUNTRY_NAMES mapping                  |
| `store_root_url`     | `Store`          | url             | Raw store URL                                      |
| `proposal_type`      | `Proposal Type`  | select          | `"Winning Product Research"`                       |
| `keyword_niche`      | `Keyword/Niche`  | rich_text       | Record's niches, comma-joined                      |
| `emails`             | `Emails`         | rich_text       | Truncated to 2000 chars (notion_client.py:440-445) |
| `fb_page_url`        | `Facebook Page`  | url             | Raw Facebook page URL                              |
| `total_products`     | `Total Products` | number          | Integer                                            |
| `fb_ad_library_link` | `Ad Library`     | url             | Generated from fb_page_id                          |

### Legacy v1 Properties (notion_client.py:468-523)

These are included only when the new v2 keys are absent, providing backward
compatibility:

| Pipeline Key         | Notion Property | Type                                      |
| -------------------- | --------------- | ----------------------------------------- |
| `url`                | `URL`           | title (if `lead_title` absent)            |
| `store_name`         | `Store Name`    | rich_text                                 |
| `shopify_detected`   | `Shopify`       | checkbox (if `total_products` absent)     |
| `niche`              | `Niche`         | select (if `keyword_niche` absent)        |
| `trust_score`        | `Trust Score`   | number                                    |
| `country` (legacy)   | `Country`       | rich_text (if `country_full_name` absent) |
| `store_tech_stack`   | `Tech Stack`    | select                                    |
| `facebook_followers` | `FB Followers`  | number                                    |
| `phone`              | `Phone Number`  | rich_text (truncated 2000 chars)          |

### Schema Validation (notion_client.py:152-161, 358-385)

1. `create_record()` calls `_build_properties(data)` then
   `validate_properties(properties)`.
2. `get_database_schema()` (notion_client.py:332-356) fetches
   `GET /databases/{id}` and caches the result in `_schema_cache`.
3. `validate_properties()` (notion_client.py:358-385) iterates property
   names; any name missing from the Notion schema is logged and returned
   as an `unknown` list.
4. If unknown properties exist, the API call is aborted with a `ValueError`.

### Rate Limiting

- `TokenBucketRateLimiter`: rate=3.0 RPS, burst=1 (hardcoded at
  notion_client.py:42 and orchestrator.py:1192).
- `_request_with_retry()` (notion_client.py:59-128): exponential backoff on
  HTTP 429, max 3 retries.
- `NOTION_RATE_LIMIT_BURST` env var (config.py:60) **is never read** by the
  rate limiter constructors — they always use `burst=1`. This is dead code.

---

## 9. Extraction Strategies

### 7 Email Strategies (store_analyzer.py:542-688)

All strategies feed into `_extract_emails_from_html()` which returns a
`set[str]` of validated, normalised emails.

1. **mailto: links** (line 558) — `soup.select('a[href^="mailto:"]')`,
   extracts the email after `mailto:`, URL-decodes, validates.

2. **JSON-LD** (line 570) — `script[type="application/ld+json"]`, parses
   JSON, walks dict/list recursively for values containing `@` or keys
   named `"email"`.

3. **Cloudflare data-cfemail** (line 597) — XOR decode via
   `_decode_cfemail()` (store_analyzer.py:510-524). First 2 hex chars =
   key, rest XOR'd against key.

4. **HTML entity decode** (line 609) — `html.unescape()` to reveal
   obfuscated email addresses, then standard regex on the result.

5. **Obfuscated patterns** (lines 612-639) — three regexes:
   - `user [at] domain [dot] tld`
   - `user (at) domain (dot) tld`
   - `user (@) domain (.) tld`

6. **Standard regex** `_EMAIL_RE` (line 642) — with quality filtering:
   - Low-quality local-parts skipped (`_LOW_QUALITY_LOCALPARTS`, 20+ entries
     at store_analyzer.py:34-39): noreply, no-reply, donotreply, info,
     hello, support, admin, webmaster, mailer-daemon, gdpr, privacy,
     unsubscribe, service, help, team, office, enquiries, inquiries, test,
     example, user, username, your, yourname, name.
   - Known-bad domains skipped (`_SKIP_EMAIL_DOMAINS`, 27+ entries at
     store_analyzer.py:42-51): klaviyo, mailchimp, shopify, myshopify,
     sentry, intercom, zendesk, godaddy, wordpress, wpengine, wix,
     squarespace, google, facebook, instagram, twitter, stripe, paypal,
     example, localhost, etc.
   - Image noise filtered: `@2x`, `@3x`, `^\d+x?$`.

7. **Clean-text extraction** (line 664) — strip `<script>`, `<style>`,
   `<noscript>` tags (store_analyzer.py:532-539), then regex on remaining
   text.

### Email Ranking (store_analyzer.py:97-175)

`rank_emails(emails, domain)` orders discovered emails:

1. **Gmail** (`@gmail.com`) — highest priority (owner's personal email)
2. **Same-domain** (email domain matches store domain or is a subdomain)
3. **Other** — everything else

Returns `{primary_email, all_emails_ranked, ranking}`.

### Phone Extraction (store_analyzer.py:396-434)

1. `tel:` link regex: `re.finditer(r'href="tel:([^"]+)"', text)`
2. `phonenumbers.PhoneNumberMatcher` on raw HTML + clean text
3. Validated via `phonenumbers.is_valid_number()`
4. Normalised to E.164 format

### 4 Product Counting Strategies (store_analyzer.py:827-975)

| Strategy               | Function                                 | Method                                            | Max page |
| ---------------------- | ---------------------------------------- | ------------------------------------------------- | -------- |
| 1. /products.json      | `_count_from_products_json()` (line 827) | `limit=250`, single request if <250, else page-count binary search | 100      |
| 2. sitemap.xml         | `_count_from_sitemap()` (line 895)       | Index + child `sitemap_products_*.xml` locs (params preserved) | —        |
| 3. Collection pages    | `_count_from_collections()` (line 930)   | Regex patterns on text                            | —        |
| 4. Homepage pagination | `_count_from_pagination()` (line 975)    | "of X" / "X products"                             | —        |

Strategy 1 (`/products.json`) only counts — never parses products line by
line. Page 1 is fetched with `limit=250`: if fewer than 250 products come
back, the count is exact in **1 request**. Otherwise the first non-full page
is found by doubling then binary searching page numbers (~4-5 requests for
up to 2,500 products). `/products/count.json` is NOT used — it 404s on
modern Shopify stores (admin-only endpoint).

### 4 Shopify Detection Methods (shopify_verifier.py:40-92)

| Method             | Request      | Check                                              |
| ------------------ | ------------ | -------------------------------------------------- |
| 1. X-ShopId header | HEAD         | `"x-shopid"` in response header keys               |
| 2. Meta generator  | GET          | `content="shopify"` AND `name="generator"` in HTML |
| 3. CDN assets      | GET          | `cdn.shopify.com` in page source                   |
| 4. /admin redirect | GET `/admin` | Any host in redirect chain contains `"shopify"`    |

### Pages Checked for Emails (store_analyzer.py)

**Dynamic discovery** (`_discover_page_urls`, store_analyzer.py): the scan
list is built at runtime from the store's *actual* pages, not guessed slugs:

- Homepage HTML is parsed for in-site `/pages/*` and `/policies/*` links
  (policy pages are only linked in the footer; `sitemap_policies_1.xml` is
  404 on most stores).
- `/sitemap.xml` is read and `sitemap_pages_*.xml` locs are followed verbatim
  (query params preserved) to catch pages not linked on the homepage.
- URLs are percent-decoded, deduped, and ordered policies → contact/about →
  rest, capped at `_MAX_DISCOVERED_PAGES = 12`.
- Scan targets = homepage + discovered pages only (no blind slug guessing,
  so no 404 churn or rate-limit hits). Verified live: orvelle.store
  (12 products, 6 policies) and shevitalityshop.com (21 products, 5 policies).

`_EMAIL_PAGES` (31 static paths) is now used **only as a last-resort
fallback** when discovery finds nothing (e.g. fully JS-rendered menus).

### Dual-Pass Architecture (store_analyzer.py:220-277)

**Pass 1 — httpx:**

- `asyncio.Semaphore(3)` — 3 concurrent requests
- `httpx.Timeout(10.0)` — 10-second timeout
- `_fetch_with_retry()` (store_analyzer.py:471-503): 3 retries at [2s, 5s, 10s]
- Blocked response detection via `_is_blocked_response()` (store_analyzer.py:441-465):
  checks for Cloudflare challenges, page length < 200 chars, JavaScript
  required indicators.

**Pass 2 — Playwright:**

- Only for URLs where httpx returned `None` or a blocked response.
- Single browser session, sequential page loads.
- Blocked resource types (image, media, font) for speed.
- `page.wait_for_timeout(1000)` between navigations.

---

## 10. Connectivity & Error Handling

### ConnectivityMonitor (connectivity.py:37-183)

**Dual-probe strategy:**

1. **TCP probe** — `asyncio.open_connection()` to `8.8.8.8:53` and
   `1.1.1.1:53` with 3s timeout.
2. **HTTP fallback** — GET `https://www.google.com/generate_204`, expects
   status 204.

**Debounce parameters:**
| Parameter | Default | Description |
|---|---|---|
| `check_interval` | 5.0s | Time between probe cycles |
| `probe_timeout` | 3.0s | Per-probe timeout |
| `failure_threshold` | 2 | Consecutive failures before declaring offline |
| `success_threshold` | 1 | Consecutive successes before declaring online |

**API:** `connectivity.wait_for_online()` blocks until internet is restored
(uses `asyncio.Event` internally). Pipeline phases call this before every
network operation.

### Notifier (notifier.py:13-97)

- Exponential backoff: 2s, then 4s (2 retries max).
- 15s timeout per `send_message()` call.
- Graceful disabled mode when `bot_token` or `chat_id` is empty/missing.
- Uses `telegram.Bot` standalone (no polling, no Application).
- `send_progress()` wraps `send_message()` with structured format.

### Error Handling Patterns

| Layer             | Strategy             | Details                                                                      |
| ----------------- | -------------------- | ---------------------------------------------------------------------------- |
| Error tracker     | `track_error()`      | Integrates with `tools/error_tracker.py` (orchestrator.py:53)                |
| Scraper retry     | 3 attempts           | DNS errors detected; 10s wait + fresh browser (orchestrator.py:464-508)      |
| HTTP fetch retry  | 3 attempts           | [2s, 5s, 10s] delays (store_analyzer.py:471-503)                             |
| Notion API retry  | 3 attempts           | Exponential backoff on 429 (notion_client.py:59-128)                         |
| TargetClosedError | Suppressed           | Both in scraper (scraper.py:122-137) and Phase 4 (orchestrator.py:779-793)   |
| Crash resilience  | Session = `"failed"` | Set in `finally` block (orchestrator.py:223)                                 |
| Chrome cleanup    | `pkill`              | Kills leftover processes via `_kill_chrome_processes()` (scraper.py:571-592) |

---

## 11. Scheduling

`_schedule_weekly()` (orchestrator.py:1315-1355):

- Uses `AsyncIOScheduler` from `apscheduler` with a `CronTrigger`.
- Configurable via `.env`:
  - `SCHEDULE_DAY` (default `"mon"`) — day of week (3-letter or 0-6)
  - `SCHEDULE_HOUR` (default `22`) — 0-23
  - `SCHEDULE_MINUTE` (default `0`) — 0-59
  - `TIMEZONE` (default `"Asia/Dhaka"`) — IANA timezone name
- `replace_existing=True` + `id="weekly_client_hunting"` for idempotent
  scheduling.
- `start_scheduler()` (orchestrator.py:288-299) is for system boot — sets
  up the cron job without starting an immediate session.
- `start()` (orchestrator.py:233) auto-schedules the next weekly run on
  completion.
- Timezone fallback: if `pytz.timezone()` fails, defaults to UTC
  (orchestrator.py:1331-1335).

---

## 12. Configuration Reference

All `.env` variables are bound in `config.py` (94 lines total):

| Variable                    | Default      | Module           | Purpose                                                                                                                                   |
| --------------------------- | ------------ | ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `NOTION_TOKEN`              | `""`         | notion_client.py | Notion API bearer token                                                                                                                   |
| `NOTION_CLIENTS_HUNTING_DB` | `""`         | notion_client.py | Notion database UUID                                                                                                                      |
| `TELEGRAM_BOT_TOKEN`        | `""`         | notifier.py      | Telegram bot token                                                                                                                        |
| `TELEGRAM_CHAT_ID`          | `0`          | notifier.py      | Target chat ID                                                                                                                            |
| `TIMEZONE`                  | `Asia/Dhaka` | orchestrator.py  | Scheduler timezone                                                                                                                        |
| `SCHEDULE_DAY`              | `mon`        | orchestrator.py  | Cron day_of_week                                                                                                                          |
| `SCHEDULE_HOUR`             | `22`         | orchestrator.py  | Cron hour                                                                                                                                 |
| `SCHEDULE_MINUTE`           | `0`          | orchestrator.py  | Cron minute                                                                                                                               |
| `PLAYWRIGHT_HEADLESS`       | `true`       | scraper.py       | Headless mode for Playwright                                                                                                              |
| `PAGE_NAV_TIMEOUT`          | `0`          | scraper.py       | Navigation timeout (ms, 0 = no timeout)                                                                                                   |
| `PAGE_SCROLL_TIMEOUT`       | `0`          | scraper.py       | Scroll timeout (ms, 0 = no timeout)                                                                                                       |
| `NOTION_RATE_LIMIT_BURST`   | `1`          | notion_client.py | Read at config.py:60 and used by both rate limiter constructors |
| `NOTION_RATE_LIMIT_RPS`     | `3.0`        | notion_client.py | Float in config.py:59 |

---

## 13. Validation & Testing

### validate_pipeline.py (342 lines)

**Pre-flight checks** (validate_pipeline.py:71-122):

1. Playwright Chromium availability — tries `async_playwright().start()` and
   checks `p.chromium` is not null.
2. Notion database reachability — `GET /databases/{id}` with bearer token.

**5 test niches** (validate_pipeline.py:37-43):

```
"50% off today", "add to cart", "affordable",
"AI gadget", "Amazon finds"
```

**Isolation:**

- `NoopNotifier` (validate_pipeline.py:52-65) — logs but suppresses Telegram
  messages.
- Temp database — `tempfile.mktemp(suffix=".db")` (validate_pipeline.py:215).
- `niches.json` backup/restore — in-memory save, overwrite with test niches,
  restore in `finally` block (validate_pipeline.py:139-150).

**Scheduler config display** (validate_pipeline.py:156-191): prints cron
trigger details and next fire time via `CronTrigger.get_next_fire_time()`.

### Tests (tests/test_client_hunting.py, 1165 lines, ~113 tests)

Covers all modules: scraper filtering, URL resolution, Shopify verification,
email extraction, product counting, database CRUD, Notion property mapping,
orchestrator lifecycle, checkpoint resume, rate limiter, connectivity
monitor, notifier.

---

## 14. Key Constants

| Constant                         | Value                | Location                  |
| -------------------------------- | -------------------- | ------------------------- |
| `PAGE_AGE_LIMIT_DAYS`            | 50                   | orchestrator.py:59        |
| `_HEARTBEAT_INTERVAL_S`          | 15s                  | orchestrator.py:71        |
| `_STALE_SESSION_SECONDS`         | 600s                 | orchestrator.py:72        |
| `MAX_CARDS`                      | 3000                 | scraper.py:33 (unused by subprocess; `--max-cards` CLI arg is 3000) |
| `MAX_SCROLLS`                   | 300                  | scrape_helper.py:41      |
| `SCROLL_WAIT_MS`                | 800                  | scrape_helper.py:42      |
| `STALL_LIMIT`                   | 4                    | scrape_helper.py:43      |
| `SUBPROCESS_TIMEOUT`             | 600s                 | orchestrator.py:71       |
| `HEARTBEAT_INTERVAL`             | 15s                  | scraper.py:33            |
| `NOTION_RATE_LIMIT_RPS`          | 3.0                  | config.py:59             |
| `NOTION_RATE_LIMIT_BURST`        | 1                    | config.py:60             |
| Playwright `wait_for_timeout`    | 1000ms               | store_analyzer.py:342     |
| HTTP client timeout              | 10.0s                | store_analyzer.py:208     |
| HTTP retry delays                | [2, 5, 10]s          | store_analyzer.py:492     |
| `_EMAIL_PAGES` count             | 31 paths (fallback only) | store_analyzer.py:57-93  |
| `_LOW_QUALITY_LOCALPARTS`        | 20+ entries          | store_analyzer.py:35-40   |
| `_SKIP_EMAIL_DOMAINS`            | 27+ entries          | store_analyzer.py:43-52   |
| `_MAX_DISCOVERED_PAGES`          | 12                   | store_analyzer.py:97      |
| `_PRODUCTS_PAGE_SIZE`            | 250                  | store_analyzer.py:833     |
| `_MAX_PRODUCT_PAGES`             | 100                  | store_analyzer.py:834     |
| Notion query `page_size` max     | 100                  | notion_client.py:272      |
| Connectivity `check_interval`    | 5.0s                 | connectivity.py:44        |
| Connectivity `failure_threshold` | 2                    | connectivity.py:46        |
| Connectivity `probe_timeout`     | 3.0s                 | connectivity.py:45        |

---

## 15. Tech Debt & Known Issues

1. **Checkpoints for phases 4-6 are now consulted** (orchestrator.py:665-713,
   769-815): `fb_enrichment`, `analysis`, and `notion_sync` checkpoints are
   saved `incrementally per record` and read on resume so a mid-phase crash
   skips already-processed records (re-enriching Facebook pages, re-scanning
   stores, or re-creating Notion pages). Record status fields (`New`,
   `fb_checked`, `Analyzed`) remain the primary gate.

2. **Scraper resilience fixes** (scrape_helper.py): card-extraction JS was
   unified into the `_EXTRACT_CARD_JS` module constant (scrape_helper.py:47),
   and both the scroll loop and card extraction now recover from lost
   execution contexts (page reload + resume, scrape_helper.py:158-230)
   instead of failing the whole niche scrape. Also fixed an
   `UnboundLocalError` on `fb_phones` in orchestrator.py (init moved out of
   the try block) and a missing `await` on `_discover_page_urls`
   (store_analyzer.py:318) that silently disabled dynamic page discovery.

3. **Destructive database migration** (database.py:107-130): If the old
   30+ column schema is detected, `records` is dropped with `DROP TABLE
IF EXISTS`. No data backup or migration path is provided. Any existing
   data in the old schema is permanently lost.

4. **Phase 4 Playwright start failure edge case** (orchestrator.py:929-933):
   If the Playwright browser fails to launch during Phase 4 enrichment,
   the exception is caught and `enrichment_error` is set, leading to
   `status="New"` with `error_log` (orchestrator.py:964-969). However, if
   the exception occurs _before_ the try block at line 802 (e.g.
   `async_playwright().start()` fails at line 795), the error is not
   written to the database at all — the exception propagates to the outer
   handler at orchestrator.py:608-619 which logs but does not update the
   record's status.

5. **Process-level lock now added — resolved.** `orchestrator.py` holds an
   exclusive `fcntl.flock` on `CLIENT_HUNTING_DIR/orchestrator.lock` for the
   lifetime of a run (`_try_acquire_lock`/`_release_lock`), so only one
   orchestrator instance can scrape the database at a time. Combined with
   the stale-session heartbeat (see §6), a second instance is refused up
   front instead of clobbering a live run. `database.py` still uses
   `threading.Lock()` for in-process thread safety.

6. **`scraper.py` contains unused async scraping runtime** (scraper.py:54-564):
   After the subprocess migration, `FacebookScraper`'s `__aenter__`/`__aexit__`
   and `_scroll_page()` are no longer called by the orchestrator. Only static
   utility methods (`_build_ads_library_url`, `_resolve_facebook_redirect`,
   `_is_valid_store_url`, `_strip_to_root_domain`, `_canonical_fb_page_url`)
   are used. The async scraping code could be removed in a future cleanup,
   but is retained for reference and backward compatibility.
