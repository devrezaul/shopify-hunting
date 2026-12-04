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
- No functional changes were made to `shopify_intel` or vendored support code.

## Use

```bash
python -m pip install -r requirements.txt
export PYTHONPATH=.   # repo root on Python path so `config`, `tools.*` imports work
```

Create a local `.env` (not committed) for existing configuration. Runtime `data/`, `logs/`, databases, and `__pycache__/` are ignored.

This repo is intentionally a snapshot; runtime state is not committed.
