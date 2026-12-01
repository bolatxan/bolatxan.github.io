"""
LeadFlow AI — Telegram Lead Qualification & CRM Webhook Bot
============================================================
Production-oriented Python template demonstrating:
- Async Telegram bot conversation flow (aiogram / webhook or polling)
- LLM-powered intent detection & structured JSON lead extraction
- Reliable CRM / Google Sheets webhook delivery with retries
- Instant Telegram admin notifications for qualified leads
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import httpx

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("leadflow_bot")


class LeadStage(str, Enum):
    GREETING = "greeting"
    COLLECTING_SCOPE = "collecting_scope"
    COLLECTING_BUDGET = "collecting_budget"
    QUALIFIED = "qualified"


@dataclass
class LeadSession:
    telegram_user_id: int
    username: str
    stage: LeadStage = LeadStage.GREETING
    service_type: str | None = None
    budget_range: str | None = None
    timeline: str | None = None
    summary: str | None = None
    lead_score: int = 0
    created_at: str = ""

    def __post_init__(self) -> None:
        if not self.created_at:
            self.created_at = datetime.now(timezone.utc).isoformat()


class LLMLeadExtractor:
    """Extracts structured lead attributes from free-form Telegram messages."""

    SYSTEM_PROMPT = (
        "You are a B2B lead qualification assistant. Extract JSON with keys: "
        "intent (inquiry|pricing|support|spam), service_type, budget_range, "
        "timeline, lead_score (0-100), and next_reply (concise helpful response)."
    )

    def __init__(self, api_key: str, model: str = "gpt-4o-mini") -> None:
        self.api_key = api_key
        self.model = model

    async def analyze_message(self, user_text: str, session: LeadSession) -> dict[str, Any]:
        payload = {
            "model": self.model,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": self.SYSTEM_PROMPT},
                {
                    "role": "user",
                    "content": json.dumps(
                        {"current_session": asdict(session), "message": user_text}
                    ),
                },
            ],
            "temperature": 0.2,
        }

        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {self.api_key}"},
                json=payload,
            )
            resp.raise_for_status()
            raw_content = resp.json()["choices"][0]["message"]["content"]
            return json.loads(raw_content)


class CRMWebhookDispatcher:
    """Sends qualified lead payloads to CRM / Google Sheets / n8n webhooks."""

    def __init__(self, webhook_url: str, max_retries: int = 3) -> None:
        self.webhook_url = webhook_url
        self.max_retries = max_retries

    async def sync_lead(self, session: LeadSession) -> bool:
        body = {
            "event": "lead.qualified",
            "source": "telegram_bot",
            "lead": asdict(session),
        }
        async with httpx.AsyncClient(timeout=10.0) as client:
            for attempt in range(1, self.max_retries + 1):
                try:
                    response = await client.post(self.webhook_url, json=body)
                    response.raise_for_status()
                    logger.info(
                        "Synced lead %s to CRM webhook (status=%s)",
                        session.telegram_user_id,
                        response.status_code,
                    )
                    return True
                except httpx.HTTPError as exc:
                    logger.warning(
                        "CRM sync attempt %s/%s failed: %s",
                        attempt,
                        self.max_retries,
                        exc,
                    )
                    await asyncio.sleep(1.5 * attempt)
        return False


class LeadFlowService:
    """Coordinates session state, LLM extraction, CRM sync, and admin alerts."""

    def __init__(
        self,
        extractor: LLMLeadExtractor,
        crm_dispatcher: CRMWebhookDispatcher,
        bot_token: str,
        admin_chat_id: str,
    ) -> None:
        self.extractor = extractor
        self.crm = crm_dispatcher
        self.bot_token = bot_token
        self.admin_chat_id = admin_chat_id
        self.sessions: dict[int, LeadSession] = {}

    async def handle_incoming_message(
        self, user_id: int, username: str, text: str
    ) -> str:
        session = self.sessions.setdefault(
            user_id, LeadSession(telegram_user_id=user_id, username=username)
        )
        extracted = await self.extractor.analyze_message(text, session)

        session.service_type = extracted.get("service_type") or session.service_type
        session.budget_range = extracted.get("budget_range") or session.budget_range
        session.timeline = extracted.get("timeline") or session.timeline
        session.lead_score = int(extracted.get("lead_score", session.lead_score))
        session.summary = text[:240]

        if session.service_type and session.budget_range:
            session.stage = LeadStage.QUALIFIED
            synced = await self.crm.sync_lead(session)
            if synced:
                await self._notify_admin(session)

        return extracted.get(
            "next_reply",
            "Thanks for the details! Could you share your target budget and timeline?",
        )

    async def _notify_admin(self, session: LeadSession) -> None:
        alert_text = (
            f"New Qualified Lead (Score {session.lead_score}/100)\n"
            f"User: @{session.username}\n"
            f"Service: {session.service_type}\n"
            f"Budget: {session.budget_range}\n"
            f"Timeline: {session.timeline or 'Flexible'}"
        )
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        async with httpx.AsyncClient(timeout=10.0) as client:
            await client.post(
                url, json={"chat_id": self.admin_chat_id, "text": alert_text}
            )


def load_service_from_env() -> LeadFlowService:
    return LeadFlowService(
        extractor=LLMLeadExtractor(api_key=os.environ.get("OPENAI_API_KEY", "")),
        crm_dispatcher=CRMWebhookDispatcher(
            webhook_url=os.environ.get("CRM_WEBHOOK_URL", "https://example.com/webhook")
        ),
        bot_token=os.environ.get("TELEGRAM_BOT_TOKEN", ""),
        admin_chat_id=os.environ.get("ADMIN_CHAT_ID", ""),
    )


if __name__ == "__main__":
    logger.info("LeadFlow AI service module loaded. Configure .env to run webhook/polling.")
