# Shopify Hunting

Standalone snapshot of `shopify_intel`, preserving the original working import layout and source unchanged.

- Original source: `/home/rezaul/Assistant/tools/shopify_intel`
- Package preserved at `tools/shopify_intel`
- Required support files are vendored unchanged for compatibility:
  - `config.py`
  - `tools/__init__.py`
  - `tools/shopify_intel/`
  - `tools/client_hunting/`
  - `tools/error_tracker.py`
  - `core/__init__.py`
  - `core/tool_coordinator.py`
  - `agents/shopify_intel_agent/agent.py` (unchanged `ShopifyIntelAgent`)
- No functional changes were made to `shopify_intel` or vendored agent source.

## Use

```bash
python -m pip install -r requirements.txt
export PYTHONPATH=.   # repo root on Python path so `config`, `tools.*` imports work
```

Create a local `.env` (not committed) for existing configuration. Runtime `data/`, `logs/`, `*.db`, `.env`, and `__pycache__/` are ignored locally.

## GitHub Actions

Workflow `.github/workflows/shopify-hunting.yml` is **`workflow_dispatch` only** (no cron schedule). It runs Python 3.12, installs `requirements.txt`, and executes `PYTHONPATH=. python scripts/run_shopify_intel.py` for one full `ShopifyIntelAgent` hunting cycle.

Required repo secrets (never commit or print values): `NOTION_TOKEN`, `NOTION_SHOPIFY_HUNTING_DB`, `NOTION_CLIENTS_HUNTING_DB`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TIMEZONE`, `NOTION_VERSION`, `SHOPIFY_REQUEST_TIMEOUT`, `SHOPIFY_FILTER_DAYS`. Defaults are provided for `TELEGRAM_CHAT_ID=0`, `TIMEZONE=Asia/Dhaka`, `NOTION_VERSION=2022-06-28`, `SHOPIFY_REQUEST_TIMEOUT=15`, `SHOPIFY_FILTER_DAYS=30`.

SQLite runtime state `data/databases/shopify_intel.db` is restored from git and saved by `if: always()`; the workflow uses `git add -f data/databases/shopify_intel.db`, commits `[skip ci]`, and pushes state on `main`.
