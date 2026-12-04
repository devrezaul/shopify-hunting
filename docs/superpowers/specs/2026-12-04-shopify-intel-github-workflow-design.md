# Shopify Intel GitHub Workflow Design

## Intent

Make `/home/rezaul/Shopify Hunting` run the existing `shopify_intel` pipeline on GitHub Actions without changing `shopify_intel` functionality. Approved: **option 2**, no functional changes to `tools/shopify_intel`, minimal no-functional-change wrapper + workflow + SQLite state + secrets.

## Goals

- GitHub Actions `workflow_dispatch`, no cron schedule.
- Run existing `ShopifyIntelAgent` hunting cycle to completion in a one-shot runner (not `handle_command`, not fire-and-forget `asyncio.create_task`).
- Preserve SQLite runtime state `data/databases/shopify_intel.db` across workflow runs.
- Use GitHub secrets sourced from base `/home/rezaul/Assistant/.env` / existing repo config without printing secret values.
- Keep `tools/shopify_intel/*` byte-identical.

## Non-goals / Anti-goals

- No changes to `shopify_intel` scanner/discovery/Notion behavior.
- No `shopify_leadflow` substitution.
- No `python -m client_hunting run`.
- No functional rewrite of `ShopifyIntelAgent`.
- No secret values in git, logs, or output.

## Constraints

- `/home/rezaul/Shopify Hunting`, remote `https://github.com/devrezaul/shopify-hunting.git`, branch `main`.
- Python `3.12`, `PYTHONPATH=.`, pip `-r requirements.txt`.
- `ShopifyIntelAgent` vendored unchanged; original `agents/shopify_intel_agent/agent.py` source is read-only.
- `shopify_intel` references `config.SHOPIFY_REQUEST_TIMEOUT` and `config.SHOPIFY_FILTER_DAYS`; repo `config.py` supplies defaults `15` and `30` without touching `tools/shopify_intel`.
- `shopify_intel` SQLite `DB_PATH = config.DATABASES_DIR / "shopify_intel.db"`; `.gitignore` ignores runtime `data/` but workflow uses `git add -f` for DB.
- Secrets: `NOTION_TOKEN`, `NOTION_SHOPIFY_HUNTING_DB`, `NOTION_CLIENTS_HUNTING_DB`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TIMEZONE`, `NOTION_VERSION`, `SHOPIFY_REQUEST_TIMEOUT`, `SHOPIFY_FILTER_DAYS` where needed; no scheduled loop in this plan.
- (◪ from supermemory, Client Hunting uses no-cron state-persist workflow; do not blindly reuse `python -m client_hunting run`.)

## Approaches Considered

1. Workflow only — rejected: no CLI and `handle_command` returns before `_hunting_cycle` completes.
2. Minimal no-functional-change wrapper + workflow + SQLite state + secrets — **approved**.
3. `shopify_leadflow` — rejected by user; `shopify_intel` is the target.

## Review Focus

- Missing `SHOPIFY_REQUEST_TIMEOUT` / `SHOPIFY_FILTER_DAYS` would silently yield no scan results; tests assert defaults exist.
- Fire-and-forget `asyncio.create_task` would end workflow before hunting finishes; test asserts awaited `_hunting_cycle`.
- `shopify_intel` edits would risk behavior breakage; verify source diff empty.
- Secret printing is forbidden; sync reads env silently and never echoes values.
- GitHub ignored `data/` must not prevent DB persistence; verify `git add -f`.
