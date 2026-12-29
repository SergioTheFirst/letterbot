"""Choose a single outbound channel before making any network request."""
from __future__ import annotations

from typing import Callable

from mailbot_v26.max_config import MaxDelivery
from mailbot_v26.pipeline.telegram_payload import TelegramPayload
from mailbot_v26.worker import max_sender
from mailbot_v26.worker.telegram_sender import DeliveryResult

Sender = Callable[[TelegramPayload], DeliveryResult]


def select_sender(destination: MaxDelivery | None, telegram: Sender) -> Sender:
    if destination is None:
        return telegram

    def send(payload: TelegramPayload) -> DeliveryResult:
        return max_sender.send_max(destination, payload.html_text)

    return send
