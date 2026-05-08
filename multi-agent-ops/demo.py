from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from typing import Any

sys.path.insert(0, ".")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)

from core.config import SystemConfig
from core.message_bus import Message, MessageType
from system import MultiAgentSystem


def p(msg: str) -> None:
    print(msg, flush=True)


async def demo_workflow(system: MultiAgentSystem) -> None:
    orchestrator = system.get_agent("orchestrator")
    scheduler = system.get_agent("scheduler")
    monitor = system.get_agent("monitor")
    reporter = system.get_agent("reporter")

    if not orchestrator:
        p("Orchestrator not found!")
        return

    p("\n" + "=" * 60)
    p("  Multi-Agent Ops System - Interactive Demo")
    p("=" * 60)

    await asyncio.sleep(1.5)

    p("\n[1] Submitting individual tasks...")
    for i in range(3):
        await orchestrator.send("orchestrator", "submit_task", {
            "name": f"data_processing_{i}",
            "payload": {"source": f"dataset_{i}", "operation": "transform"},
            "priority": "HIGH" if i == 0 else "MEDIUM",
        })
        await asyncio.sleep(0.2)

    await asyncio.sleep(3)

    p("\n[2] Submitting a workflow (multi-step pipeline)...")
    await orchestrator.send("orchestrator", "submit_workflow", {
        "name": "etl_pipeline",
        "steps": [
            {"name": "extract", "payload": {"source": "database"}, "priority": "HIGH"},
            {"name": "transform", "payload": {"rules": ["normalize", "dedupe"]}},
            {"name": "load", "payload": {"destination": "warehouse"}},
        ],
    })

    await asyncio.sleep(3)

    p("\n[3] Adding scheduled tasks...")
    if scheduler:
        await scheduler.send("scheduler", "add_schedule", {
            "name": "hourly_cleanup",
            "interval": 3600,
            "task": {
                "name": "data_processing_0",
                "payload": {"type": "cleanup"},
                "priority": "LOW",
            },
        })

    await asyncio.sleep(2)

    p("\n[4] Checking system metrics...")
    if monitor:
        await monitor.send("monitor", "get_metrics", {"history_count": 5})

    await asyncio.sleep(2)

    p("\n[5] Generating reports...")
    if reporter:
        await reporter.send("reporter", "generate_report", {"type": "summary"})
        await reporter.send("reporter", "generate_report", {"type": "tasks"})

    await asyncio.sleep(2)

    p("\n[6] System status snapshot:")
    status = system.get_status()
    p(json.dumps(status, indent=2, default=str))

    p("\n[7] Shared memory contents:")
    mem_dump = await system.memory.dump()
    for k, v in mem_dump.items():
        p(f"  {k}: {v}")

    p("\n[8] Message bus history (last 15):")
    for msg_dict in system.bus.get_history(limit=15):
        p(f"  [{msg_dict['msg_type']}] {msg_dict['sender']} -> {msg_dict['receiver']}: {msg_dict['action']}")

    p("\n[9] Task queue status:")
    p(f"  Orchestrator queue size: {orchestrator._task_queue.qsize()}")
    p(f"  Total tasks tracked: {len(orchestrator._tasks)}")
    for tid, task in orchestrator._tasks.items():
        p(f"    [{tid}] {task.name} -> {task.status.name} (assigned: {task.assigned_to})")

    p("\n[10] Agent registry:")
    for aid, info in orchestrator._agent_registry.items():
        p(f"    [{aid}] type={info.get('agent_type')} status={info.get('status')} processed={info.get('processed', 0)}")

    p("\n" + "=" * 60)
    p("  Demo complete!")
    p("=" * 60)


async def run_demo() -> None:
    config = SystemConfig.default()
    system = MultiAgentSystem(config)
    await system.start()

    try:
        await demo_workflow(system)
        p("\nDemo finished. Shutting down...")
    except KeyboardInterrupt:
        pass
    finally:
        await system.stop()


def main() -> None:
    p("Starting Multi-Agent Ops System Demo...")
    try:
        asyncio.run(run_demo())
    except KeyboardInterrupt:
        p("\nDemo stopped by user")


if __name__ == "__main__":
    main()
