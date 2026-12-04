def test_shopify_intel_required_config_defaults_exist(monkeypatch):
    import importlib

    import config

    monkeypatch.delenv("SHOPIFY_REQUEST_TIMEOUT", raising=False)
    monkeypatch.delenv("SHOPIFY_FILTER_DAYS", raising=False)
    config = importlib.reload(config)
    assert config.SHOPIFY_REQUEST_TIMEOUT == 15
    assert config.SHOPIFY_FILTER_DAYS == 30
