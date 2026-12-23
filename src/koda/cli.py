"""CLI entrypoints for decoupled Koda services (`koda api | worker | observer | slack`)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import signal
import sys

import uvicorn

from koda.api.app import create_app
from koda.channels.slack import SlackChannelAdapter
from koda.config import KodaSettings
from koda.connectors.base import AgentConnector
from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.llm.client import create_llm_client
from koda.observer.rules import ObserverRuleConfig
from koda.observer.runner import KodaObserver
from koda.storage.repository import KodaRepository
from koda.streams.broker import RedisStreamBroker
from koda.worker.runner import KodaWorker


def _install_shutdown_signals(stop_event: asyncio.Event) -> None:
    """Register graceful SIGINT/SIGTERM handlers that trigger `stop_event`."""
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)


async def _run_worker(settings: KodaSettings, consumer_name: str) -> None:
    stop_event = asyncio.Event()
    _install_shutdown_signals(stop_event)
    repo = KodaRepository(settings.db_path)
    broker = RedisStreamBroker(settings.redis_url)
    await repo.initialize()
    llm_client = create_llm_client(settings)
    print(
        f"Starting koda worker ({consumer_name}) "
        f"[llm={settings.llm_provider}:{settings.llm_model}] ...",
        flush=True,
    )
    try:
        connectors: list[AgentConnector] = [
            CleanKodaConnector(
                settings.cleankoda_base_url,
                api_token=settings.cleankoda_api_token.get_secret_value(),
            ),
            FlowKodaConnector(
                settings.flowkoda_base_url,
                api_token=settings.flowkoda_api_token.get_secret_value(),
                use_mcp_discovery=settings.flowkoda_mcp_enabled,
            ),
        ]
        worker = KodaWorker(
            settings=settings,
            repo=repo,
            broker=broker,
            llm_client=llm_client,
            connectors=connectors,
            consumer_name=consumer_name,
        )
        await worker.run_forever(stop_event=stop_event)
    finally:
        await broker.close()
        await repo.close()
        print(f"Stopped koda worker ({consumer_name}).", flush=True)


async def _run_observer(settings: KodaSettings) -> None:
    stop_event = asyncio.Event()
    _install_shutdown_signals(stop_event)
    repo = KodaRepository(settings.db_path)
    broker = RedisStreamBroker(settings.redis_url)
    await repo.initialize()
    print("Starting koda observer ...", flush=True)
    try:
        observer = KodaObserver(
            repo=repo,
            broker=broker,
            cleankoda=CleanKodaConnector(
                settings.cleankoda_base_url,
                api_token=settings.cleankoda_api_token.get_secret_value(),
            ),
            flowkoda=FlowKodaConnector(
                settings.flowkoda_base_url,
                api_token=settings.flowkoda_api_token.get_secret_value(),
                use_mcp_discovery=False,
            ),
            poll_interval_seconds=settings.observer_poll_interval_seconds,
            cooldown_seconds=settings.observer_cooldown_seconds,
            rule_config=ObserverRuleConfig(
                approval_sla_minutes=settings.observer_approval_sla_minutes,
                task_stall_minutes=settings.observer_task_stall_minutes,
            ),
            enrich_with_llm=settings.observer_enrich_with_llm,
            max_queue_depth=settings.max_queue_depth,
        )
        await observer.run_forever(stop_event=stop_event)
    finally:
        await broker.close()
        await repo.close()
        print("Stopped koda observer.", flush=True)


async def _run_slack(settings: KodaSettings) -> None:
    repo = KodaRepository(settings.db_path)
    broker = RedisStreamBroker(settings.redis_url)
    await repo.initialize()
    print("Starting koda slack (Socket Mode) ...", flush=True)
    try:
        adapter = SlackChannelAdapter(settings=settings, repo=repo, broker=broker)
        await adapter.run_socket_mode()
    finally:
        await broker.close()
        await repo.close()
        print("Stopped koda slack.", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="koda",
        description="Koda Control Plane CLI (`02 · Redis Streams + SSE`)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    api_p = sub.add_parser("api", help="Run stateless FastAPI API & SSE Bridge")
    api_p.add_argument("--host", default=None)
    api_p.add_argument("--port", type=int, default=None)

    worker_p = sub.add_parser("worker", help="Run consumer-group AI & Proposal worker")
    worker_p.add_argument("--consumer", default="worker-1")

    sub.add_parser("observer", help="Run deterministic CleanKoda SSE + FlowKoda observer")
    sub.add_parser("slack", help="Run Slack Socket Mode adapter")

    args = parser.parse_args(argv)
    settings = KodaSettings()

    try:
        if args.command == "api":
            host = args.host or settings.host
            port = args.port or settings.port
            uvicorn.run(create_app(settings=settings), host=host, port=port)
            return 0
        if args.command == "worker":
            asyncio.run(_run_worker(settings, consumer_name=args.consumer))
            return 0
        if args.command == "observer":
            asyncio.run(_run_observer(settings))
            return 0
        if args.command == "slack":
            asyncio.run(_run_slack(settings))
            return 0
    except KeyboardInterrupt:
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
