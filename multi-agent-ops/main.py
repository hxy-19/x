from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

from core.config import SystemConfig
from system import MultiAgentSystem


def setup_logging(config: SystemConfig) -> None:
    log_dir = Path(config.log_file).parent
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(config.log_file, encoding="utf-8"),
        ],
    )


async def run_system(config: SystemConfig) -> None:
    system = MultiAgentSystem(config)
    await system.run_forever()


async def submit_task(config_path: str, name: str, payload_str: str) -> None:
    from core.message_bus import MessageBus, Message, MessageType
    bus = MessageBus()
    q = bus.register_agent("cli")
    msg = Message(
        msg_type=MessageType.COMMAND,
        sender="cli",
        receiver="orchestrator",
        action="submit_task",
        payload={"name": name, "payload": json.loads(payload_str) if payload_str else {}},
    )
    await bus.publish(msg)


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-Agent Collaborative Operations System")
    subparsers = parser.add_subparsers(dest="command")

    run_parser = subparsers.add_parser("run", help="Start the system")
    run_parser.add_argument("--config", "-c", default="config.json", help="Config file path")

    status_parser = subparsers.add_parser("status", help="Show system status")
    status_parser.add_argument("--config", "-c", default="config.json")

    init_parser = subparsers.add_parser("init", help="Generate default config file")
    init_parser.add_argument("--output", "-o", default="config.json")

    args = parser.parse_args()

    if args.command == "init":
        cfg = SystemConfig.default()
        cfg.save(args.output)
        print(f"Default config written to: {args.output}")
        return

    if args.command == "status":
        config = SystemConfig.from_file(args.config)
        print(json.dumps({"system": config.system_name, "version": config.version,
                          "agents": len(config.agents)}, indent=2))
        return

    config = SystemConfig.from_file(args.config)
    setup_logging(config)

    try:
        asyncio.run(run_system(config))
    except KeyboardInterrupt:
        print("\nSystem stopped by user")


if __name__ == "__main__":
    main()
