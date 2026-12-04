"""Telegram notification sender for client hunting progress."""
from __future__ import annotations

import asyncio
import logging

from telegram import Bot
from telegram.request import HTTPXRequest

logger = logging.getLogger(__name__)


class Notifier:
    """Send proactive Telegram notifications about hunting sessions.

    Uses ``telegram.Bot`` (standalone — no Application, no polling).
    This is the correct PTB v21 pattern for background messaging.
    """

    def __init__(self, bot_token: str, chat_id: int) -> None:
        self._disabled = not bot_token or not chat_id
        if self._disabled:
            logger.info(
                "Notifier disabled — no bot token and/or chat ID configured. "
                "All notification calls will be silently skipped."
            )
            self._bot = None
            self._chat_id = 0
            return

        request = HTTPXRequest(
            read_timeout=20.0,
            connect_timeout=10.0,
            write_timeout=10.0,
            pool_timeout=2.0,
            connection_pool_size=2,
        )
        self._bot = Bot(token=bot_token, request=request)
        self._chat_id = chat_id

    async def send_message(self, text: str) -> bool:
        """Send a plain text message to the configured chat.

        Implements 2 retries with exponential backoff (2s, 4s).

        Parameters
        ----------
        text:
            The message text (max 4096 chars recommended).

        Returns
        -------
        ``True`` on success, ``False`` on failure.
        """
        if self._disabled:
            return False

        max_retries = 2
        for attempt in range(max_retries + 1):
            try:
                await asyncio.wait_for(
                    self._bot.send_message(chat_id=self._chat_id, text=text),
                    timeout=15.0,
                )
                logger.debug("Notification sent: %.80s", text)
                return True
            except asyncio.TimeoutError:
                logger.error(
                    "Notifier timed out sending message (attempt %d/%d)",
                    attempt + 1, max_retries + 1,
                )
            except Exception as exc:
                logger.error(
                    "Notifier failed to send message (attempt %d/%d): %s",
                    attempt + 1, max_retries + 1, exc,
                )

            if attempt < max_retries:
                await asyncio.sleep(2.0 * (attempt + 1))  # 2s, then 4s

        return False

    async def send_progress(
        self,
        session_id: str,
        niche: str,
        phase: str,
        progress: str,
    ) -> None:
        """Send a structured progress update notification."""
        text = (
            f"\U0001F50D Client Hunting Session {session_id}\n"
            f"Niche: {niche}\n"
            f"Phase: {phase}\n"
            f"Status: {progress}"
        )
        await self.send_message(text)
