"""Environment-driven settings for Koda services."""

from __future__ import annotations

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class KodaSettings(BaseSettings):
    """Typed configuration loaded from environment variables (prefix: KODA_)."""

    model_config = SettingsConfigDict(
        env_prefix="KODA_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Core API / Auth
    host: str = "127.0.0.1"
    port: int = 8780
    owner_id: str = "owner"
    api_token: SecretStr = SecretStr("dev-local-owner-token")
    cors_origins: list[str] = Field(
        default_factory=lambda: [
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "http://localhost:8780",
            "http://127.0.0.1:8780",
        ]
    )

    # Redis / Valkey Streams
    redis_url: str = "redis://127.0.0.1:6379/0"
    max_queue_depth: int = 100
    run_stream_ttl_seconds: int = 1800
    max_run_retries: int = 3
    claim_idle_ms: int = 30_000
    sse_keepalive_seconds: float = 15.0

    # Persistent System of Record
    db_path: str = "./data/koda.db"

    # LLM Abstraction & Budgets
    llm_provider: str = "mock"
    llm_model: str = "mock-koda-v1"
    llm_base_url: str = ""
    llm_api_key: SecretStr = SecretStr("")
    llm_max_tokens: int = 2048
    llm_max_tool_steps: int = 6
    llm_daily_budget_usd: float = 5.0

    # Downstream Connectors
    cleankoda_base_url: str = "http://127.0.0.1:8000"
    cleankoda_api_token: SecretStr = SecretStr("")
    flowkoda_base_url: str = "http://127.0.0.1:8788"
    flowkoda_api_token: SecretStr = SecretStr("")
    flowkoda_mcp_enabled: bool = True

    # Deterministic Observer & Watchdog (Phase 2)
    observer_poll_interval_seconds: float = 10.0
    observer_cooldown_seconds: int = 1800
    observer_approval_sla_minutes: int = 15
    observer_task_stall_minutes: int = 15
    observer_enrich_with_llm: bool = True

    # Slack Socket Mode
    slack_bot_token: SecretStr = SecretStr("")
    slack_app_token: SecretStr = SecretStr("")
    slack_owner_user_id: str = ""
    slack_allowed_channel_ids: list[str] = Field(default_factory=list)
