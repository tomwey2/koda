"""Slack Socket Mode adapter with strict single-owner allowlist (koda-slack)."""

from __future__ import annotations

from typing import Any

from koda.config import KodaSettings
from koda.domain.models import (
    AuditEntry,
    CommandEnvelope,
    CommandType,
    MessageRecord,
    OwnerIdentity,
    RunRecord,
    SessionRecord,
)
from koda.storage.repository import KodaRepository
from koda.streams.broker import StreamBroker
from koda.streams.keys import COMMANDS_MAXLEN, COMMANDS_STREAM


class SlackOwnerGuard:
    """Enforces `KODA_SLACK_OWNER_USER_ID` allowlist before any Slack event is processed."""

    def __init__(self, settings: KodaSettings, repo: KodaRepository) -> None:
        self._owner_user_id = settings.slack_owner_user_id.strip()
        self._allowed_channels = set(settings.slack_allowed_channel_ids)
        self._repo = repo

    async def verify_request(
        self,
        *,
        user_id: str | None,
        channel_id: str | None = None,
        action: str = "slack.event",
    ) -> bool:
        """Return True only if user matches owner allowlist (and optional channel allowlist)."""
        if not self._owner_user_id or not user_id or user_id != self._owner_user_id:
            await self._repo.append_audit(
                AuditEntry(
                    actor=user_id or "unknown",
                    channel="slack",
                    action="slack.access_denied",
                    target=channel_id,
                    metadata={"attempted_action": action},
                )
            )
            return False

        if self._allowed_channels and channel_id and channel_id not in self._allowed_channels:
            await self._repo.append_audit(
                AuditEntry(
                    actor=user_id,
                    channel="slack",
                    action="slack.channel_denied",
                    target=channel_id,
                    metadata={"attempted_action": action},
                )
            )
            return False

        return True


class SlackChannelAdapter:
    """Thin Slack Socket Mode bridge delegating strictly to Koda Core & Redis Streams."""

    def __init__(
        self,
        *,
        settings: KodaSettings,
        repo: KodaRepository,
        broker: StreamBroker,
    ) -> None:
        self._settings = settings
        self._repo = repo
        self._broker = broker
        self.guard = SlackOwnerGuard(settings, repo)

    async def handle_owner_message(
        self,
        *,
        user_id: str,
        channel_id: str,
        text: str,
        thread_ts: str | None = None,
    ) -> RunRecord | None:
        """Validate owner identity and enqueue a chat turn onto `koda:commands`."""
        allowed = await self.guard.verify_request(
            user_id=user_id,
            channel_id=channel_id,
            action="slack.message",
        )
        if not allowed:
            return None

        session = SessionRecord(
            title=text[:48] or "Slack Conversation",
            channel="slack",
            external_thread_id=thread_ts or channel_id,
        )
        await self._repo.create_session(session)
        run = RunRecord(
            session_id=session.id,
            command_type=CommandType.CHAT_TURN,
            input_payload={"content": text, "channel_id": channel_id},
        )
        await self._repo.create_run(run)
        await self._repo.add_message(
            MessageRecord(
                session_id=session.id,
                run_id=run.id,
                role="user",
                content=text,
            )
        )
        cmd = CommandEnvelope(
            run_id=run.id,
            command_type=CommandType.CHAT_TURN,
            session_id=session.id,
            actor=OwnerIdentity(owner_id=self._settings.owner_id, channel="slack"),
            payload={"session_id": session.id, "content": text},
        )
        await self._broker.xadd(
            COMMANDS_STREAM,
            {"run_id": run.id, "payload": cmd.model_dump_json()},
            maxlen=COMMANDS_MAXLEN,
        )
        return run

    async def run_socket_mode(self) -> None:
        """Start Slack Bolt AsyncSocketModeHandler (requires configured Slack tokens)."""
        from slack_bolt.adapter.socket_mode.async_handler import AsyncSocketModeHandler
        from slack_bolt.async_app import AsyncApp

        bot_token = self._settings.slack_bot_token.get_secret_value()
        app_token = self._settings.slack_app_token.get_secret_value()
        if not bot_token or not app_token or not self._settings.slack_owner_user_id:
            raise RuntimeError(
                "KODA_SLACK_BOT_TOKEN, KODA_SLACK_APP_TOKEN, and KODA_SLACK_OWNER_USER_ID "
                "must be set to run `koda slack`."
            )

        app = AsyncApp(token=bot_token)

        @app.event("message")
        async def _on_message(event: dict[str, Any], say: Any) -> None:
            if event.get("bot_id"):
                return
            run = await self.handle_owner_message(
                user_id=str(event.get("user", "")),
                channel_id=str(event.get("channel", "")),
                text=str(event.get("text", "")),
                thread_ts=event.get("thread_ts"),
            )
            if run is not None:
                await say(f"Accepted by Koda (`{run.id}`). Streaming reply shortly...")

        handler: Any = AsyncSocketModeHandler(app, app_token)
        await handler.start_async()
