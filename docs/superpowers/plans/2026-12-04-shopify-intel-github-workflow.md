# Shopify Intel GitHub Workflow Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `/home/rezaul/Shopify Hunting` run existing `shopify_intel` on GitHub Actions without changing `tools/shopify_intel`.

**Architecture:** Add a tiny `scripts/run_shopify_intel.py` one-shot runner that constructs unchanged `ShopifyIntelAgent`, resets stuck work, and awaits `_hunting_cycle(...)`; add `workflow_dispatch` GitHub workflow with no cron, Python 3.12, `PYTHONPATH=.`, secrets, and SQLite `data/databases/shopify_intel.db` restore/save; vendor `agents/shopify_intel_agent/agent.py` unchanged; add missing `SHOPIFY_REQUEST_TIMEOUT=15` / `SHOPIFY_FILTER_DAYS=30` defaults in repo `config.py`.

**Tech Stack:** Python 3.12, asyncio, SQLite, GitHub Actions, `gh`, existing `requests`, `beautifulsoup4`, `httpx`, `python-dotenv`, Notion client in `tools.client_hunting`.

**Spec:** `docs/superpowers/specs/2026-12-04-shopify-intel-github-workflow-design.md`

## Global Constraints

- Work in `/home/rezaul/Shopify Hunting`; remote `https://github.com/devrezaul/shopify-hunting.git`; branch `main`.
- No changes to `tools/shopify_intel/*`; byte-identical source required.
- No functional changes to `shopify_intel`; wrapper/config/workflow only.
- No cron schedule; `workflow_dispatch` only.
- `PYTHONPATH=.`; `python -m pip install -r requirements.txt`.
- Secrets `NOTION_TOKEN`, `NOTION_SHOPIFY_HUNTING_DB`, `NOTION_CLIENTS_HUNTING_DB`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TIMEZONE`, `NOTION_VERSION`, `SHOPIFY_REQUEST_TIMEOUT`, `SHOPIFY_FILTER_DAYS`.
- Never print secret values; `.env` not committed; `data/`, `logs/`, `*.db`, `__pycache__` ignored.
- Runtime DB `data/databases/shopify_intel.db`, force-add on workflow state commit.
- `SHOPIFY_REQUEST_TIMEOUT` default `15`; `SHOPIFY_FILTER_DAYS` default `30`.
- No `asyncio.create_task`; one-shot runner must await hunting completion.
- (◪ from supermemory, no scheduled/cron preference and no-blind-copy `python -m client_hunting run`.)

## Review Focus

- **Missing config keys**: `config.SHOPIFY_REQUEST_TIMEOUT` / `config.SHOPIFY_FILTER_DAYS` absent would silently break scanner/discovery; test asserts defaults.
- **Early workflow exit**: `handle_command` + `asyncio.create_task` returns before work; test asserts `_hunting_cycle` awaited.
- **Source regression**: `tools/shopify_intel` must remain byte-identical; verify `diff -ru`.
- **Secret leakage**: sync secrets without printing values; verify no `.env` staged/committed.
- **State loss**: ignored `data/` must not prevent DB restore/save; verify `git add -f data/databases/shopify_intel.db` and artifact/upload or pushed state.
- **Vendored agent drift**: `agents/shopify_intel_agent/agent.py` copied unchanged; verify diff against `/home/rezaul/Assistant/agents/shopify_intel_agent/agent.py`.
- **No Notion credentials**: empty `NOTION_TOKEN`/`NOTION_SHOPIFY_HUNTING_DB` should not crash; existing `NotionClient` returns/logs safely; workflow can run discovery-only.

---

### Task 1: Missing Shopify Config Defaults

**Files:**
- Modify: `config.py`
- Test: `tests/test_shopify_config.py`

**Interfaces:**
- Consumes: `os.getenv`, root `config`.
- Produces: `config.SHOPIFY_REQUEST_TIMEOUT: int`, `config.SHOPIFY_FILTER_DAYS: int`.

- [ ] **Step 1: Write the failing test**

```python
def test_shopify_intel_required_config_defaults_exist(monkeypatch):
    import importlib, config
    monkeypatch.delenv("SHOPIFY_REQUEST_TIMEOUT", raising=False)
    monkeypatch.delenv("SHOPIFY_FILTER_DAYS", raising=False)
    config = importlib.reload(config)
    assert config.SHOPIFY_REQUEST_TIMEOUT == 15
    assert config.SHOPIFY_FILTER_DAYS == 30
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PYTHONPATH=. pytest tests/test_shopify_config.py::test_shopify_intel_required_config_defaults_exist -v`
Expected: FAIL with `AttributeError: module 'config' has no attribute 'SHOPIFY_REQUEST_TIMEOUT'`

- [ ] **Step 3: Add `SHOPIFY_REQUEST_TIMEOUT=15` and `SHOPIFY_FILTER_DAYS=30` defaults in `config.py`**

Append near existing paths/Notion config; read env `int(os.getenv("SHOPIFY_REQUEST_TIMEOUT", "15"))`, `int(os.getenv("SHOPIFY_FILTER_DAYS", "30"))`. Do not edit `tools/shopify_intel`.

- [ ] **Step 4: Run test to verify it passes**

Run: `PYTHONPATH=. pytest tests/test_shopify_config.py::test_shopify_intel_required_config_defaults_exist -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add config.py tests/test_shopify_config.py
git commit -m "fix: add shopify_intel config defaults"
```

### Task 2: One-Shot Runner Without Changing shopify_intel

**Files:**
- Create: `scripts/run_shopify_intel.py`
- Create: `agents/__init__.py`
- Create: `agents/shopify_intel_agent/__init__.py`
- Create: `agents/shopify_intel_agent/agent.py`
- Test: `tests/test_run_shopify_intel.py`

**Interfaces:**
- Consumes: `agents.shopify_intel_agent.agent.ShopifyIntelAgent`, `tools.shopify_intel.db as sdb`.
- Produces: `async def run_once() -> None`, `def main() -> int`.
- `main()` calls `asyncio.run(run_once())`; `run_once()` constructs `ShopifyIntelAgent()`, relies on constructor `sdb.init()`, calls `sdb.reset_stuck()`, awaits `agent._hunting_cycle(timestamp)`.
- `timestamp = datetime.now(ZoneInfo(config.TIMEZONE)).strftime("%Y-%m-%d_%H-%M-%S")`.
- CLI command: `PYTHONPATH=. python scripts/run_shopify_intel.py`.

- [ ] **Step 1: Write failing test**

```python
def test_run_once_awaits_hunting_cycle_and_does_not_create_task(monkeypatch):
    # monkeypatch ShopifyIntelAgent with FakeAgent recording reset_stuck + awaited cycle
    asyncio.run(run_once())
    assert called["reset_stuck"] is True
    assert called["hunting_cycle"].startswith(...) or called["hunting_cycle"]  # batch timestamp recorded
```

Test asserts source has no `asyncio.create_task` in runner and does not call `handle_command`.

- [ ] **Step 2: Run test to verify it fails**

Run: `PYTHONPATH=. pytest tests/test_run_shopify_intel.py -v`
Expected: FAIL because `scripts.run_shopify_intel` does not exist.

- [ ] **Step 3: Vendor `ShopifyIntelAgent` unchanged**

Copy `/home/rezaul/Assistant/agents/shopify_intel_agent/agent.py` to `agents/shopify_intel_agent/agent.py`, `__init__.py` empty, `agents/__init__.py` unchanged; `diff` output empty.

- [ ] **Step 4: Create `scripts/run_shopify_intel.py`**

Implement `async def run_once() -> None` and `def main() -> int`, awaiting `_hunting_cycle`. Do not modify `tools/shopify_intel` or `agents/shopify_intel_agent/agent.py`.

- [ ] **Step 5: Run tests**

Run: `PYTHONPATH=. pytest tests/test_run_shopify_intel.py -v`
Expected: PASS

- [ ] **Step 6: Verify no shopify_intel changes**

Run: `diff -ru --exclude=__pycache__ /home/rezaul/Assistant/tools/shopify_intel tools/shopify_intel`
Expected: no output

- [ ] **Step 7: Commit**

```bash
git add scripts/run_shopify_intel.py agents tests/test_run_shopify_intel.py
git commit -m "feat: add one-shot shopify_intel runner"
```

### Task 3: GitHub Actions Workflow Contract + Secrets

**Files:**
- Create: `.github/workflows/shopify-hunting.yml`
- Create: `tests/test_workflow.py`
- Modify: `README.md`

**Interfaces:**
- Workflow trigger `on.workflow_dispatch`.
- Step runs `PYTHONPATH=. python scripts/run_shopify_intel.py`.
- Env maps `secrets.NOTION_TOKEN`, `secrets.NOTION_SHOPIFY_HUNTING_DB`, `secrets.NOTION_CLIENTS_HUNTING_DB`, `secrets.TELEGRAM_BOT_TOKEN`, `secrets.TELEGRAM_CHAT_ID`, `secrets.TIMEZONE`, `secrets.NOTION_VERSION`, `secrets.SHOPIFY_REQUEST_TIMEOUT`, `secrets.SHOPIFY_FILTER_DAYS`.
- State restore `data/databases/shopify_intel.db`, state save `if: always()`, `git add -f data/databases/shopify_intel.db`, `git commit ...`, `git push`. No scheduled trigger.
- Secret creation uses `gh secret set ... --repo devrezaul/shopify-hunting`; reads base env without echo.

- [ ] **Step 1: Write failing workflow contract test**

```python
def test_shopify_hunting_workflow_contract():
    text = Path(".github/workflows/shopify-hunting.yml").read_text()
    assert "workflow_dispatch" in text and "schedule" not in text
    assert "PYTHONPATH=." in text
    assert "python scripts/run_shopify_intel.py" in text
    assert "pip install -r requirements.txt" in text
    for secret in ["NOTION_TOKEN","NOTION_SHOPIFY_HUNTING_DB","NOTION_CLIENTS_HUNTING_DB","TELEGRAM_BOT_TOKEN","TELEGRAM_CHAT_ID","TIMEZONE","NOTION_VERSION","SHOPIFY_REQUEST_TIMEOUT","SHOPIFY_FILTER_DAYS"]:
        assert secret in text
    assert "data/databases/shopify_intel.db" in text
    assert "git add -f" in text
    assert "if: always()" in text
```

- [ ] **Step 2: Run test to verify it fails**

Run: `PYTHONPATH=. pytest tests/test_workflow.py::test_shopify_hunting_workflow_contract -v`
Expected: FAIL because workflow missing

- [ ] **Step 3: Create workflow**

Use `actions/checkout@v4`, `actions/setup-python@v5`, `permissions.contents: write`, `concurrency.cancel-in-progress: false`, `timeout-minutes`, `PYTHONUNBUFFERED=1`. No `on.schedule`. No secret echo.

- [ ] **Step 4: Create GitHub secrets from base env without printing values**

Use `gh secret set NOTION_TOKEN --repo devrezaul/shopify-hunting`, etc. Source `/home/rezaul/Assistant/.env`; never `cat` it; never print values; skip empty values. `TELEGRAM_CHAT_ID` can be `0` if not present but existing base value preferred. `TIMEZONE` default `Asia/Dhaka`, `NOTION_VERSION` `2022-06-28`, `SHOPIFY_REQUEST_TIMEOUT` `15`, `SHOPIFY_FILTER_DAYS` `30`.

- [ ] **Step 5: Run workflow contract tests**

Run: `PYTHONPATH=. pytest tests/test_workflow.py -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add .github/workflows/shopify-hunting.yml tests/test_workflow.py README.md
git commit -m "feat: add shopify hunting github workflow"
```

### Task 4: End-to-End Verification + Dispatch

**Files:**
- No new code unless tests fail.

- [ ] **Step 1: Compile**

Run: `python -m compileall -q config.py tools core agents scripts`
Expected: no output, exit 0

- [ ] **Step 2: Run full test suite**

Run: `PYTHONPATH=. pytest -q`
Expected: `N passed`, no failures

- [ ] **Step 3: Verify no source drift**

Run: `diff -ru --exclude=__pycache__ /home/rezaul/Assistant/tools/shopify_intel tools/shopify_intel`
Expected: no output

Run: `diff -u /home/rezaul/Assistant/agents/shopify_intel_agent/agent.py agents/shopify_intel_agent/agent.py`
Expected: no output

- [ ] **Step 4: Verify no secrets staged/committed**

Run: `git status --short`, `git check-ignore .env data/logs...`, `git ls-files | grep -E '(^|/)\\.env|\\.db$' || true`
Expected: no `.env`, no `data/`, no `*.db`, no secret values in output

- [ ] **Step 5: Dispatch GitHub workflow**

Run: `gh workflow run shopify-hunting.yml -R devrezaul/shopify-hunting --ref main`
Then: `gh run list -R devrezaul/shopify-hunting --workflow shopify-hunting.yml --limit 1`
Expected: `workflow_dispatch`, `main`, conclusion `success`

- [ ] **Step 6: Commit verification state if workflow commits runtime DB**

No manual source changes; inspect diff before accepting any runtime-state commit.
