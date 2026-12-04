import logging
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

_loggers: dict[str, logging.Logger] = {}

def get_logger(name: str) -> logging.Logger:
    if name in _loggers:
        return _loggers[name]
    logger = logging.getLogger(f"shopify_intel.{name}")
    logger.setLevel(logging.INFO)
    fh = logging.FileHandler(LOG_DIR / "shopify_intel.log")
    fh.setLevel(logging.INFO)
    fh.setFormatter(logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(name)s  %(message)s"
    ))
    if not logger.handlers:
        logger.addHandler(fh)
    _loggers[name] = logger
    return logger

def log_error(logger: logging.Logger, msg: str, exc: Exception | None = None) -> None:
    if exc:
        logger.error("%s: %s", msg, exc, exc_info=True)
    else:
        logger.error(msg)
