from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class SharedMemory:
    def __init__(self, persist_path: str | None = None) -> None:
        self._store: dict[str, Any] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()
        self._persist_path = persist_path
        self._change_log: list[dict] = []
        if persist_path:
            self._load_from_disk(persist_path)

    def _load_from_disk(self, path: str) -> None:
        p = Path(path)
        if p.exists():
            try:
                with open(p, "r", encoding="utf-8") as f:
                    self._store = json.load(f)
                logger.info("SharedMemory: loaded %d keys from %s", len(self._store), path)
            except Exception:
                logger.exception("SharedMemory: failed to load from %s", path)

    def _persist_to_disk(self) -> None:
        if not self._persist_path:
            return
        try:
            Path(self._persist_path).parent.mkdir(parents=True, exist_ok=True)
            with open(self._persist_path, "w", encoding="utf-8") as f:
                json.dump(self._store, f, ensure_ascii=False, indent=2)
        except Exception:
            logger.exception("SharedMemory: failed to persist")

    async def get(self, key: str, default: Any = None) -> Any:
        async with self._global_lock:
            return self._store.get(key, default)

    async def set(self, key: str, value: Any, owner: str = "system") -> None:
        async with self._global_lock:
            old = self._store.get(key)
            self._store[key] = value
            self._change_log.append({
                "key": key, "old": old, "new": value,
                "owner": owner, "ts": time.time(),
            })
            if len(self._change_log) > 2000:
                self._change_log = self._change_log[-2000:]
            self._persist_to_disk()

    async def delete(self, key: str, owner: str = "system") -> bool:
        async with self._global_lock:
            if key in self._store:
                old = self._store.pop(key)
                self._change_log.append({
                    "key": key, "old": old, "new": None,
                    "owner": owner, "ts": time.time(), "op": "delete",
                })
                self._persist_to_disk()
                return True
            return False

    async def keys(self, prefix: str = "") -> list[str]:
        async with self._global_lock:
            if not prefix:
                return list(self._store.keys())
            return [k for k in self._store if k.startswith(prefix)]

    async def dump(self) -> dict[str, Any]:
        async with self._global_lock:
            return dict(self._store)

    def get_change_log(self, limit: int = 100) -> list[dict]:
        return self._change_log[-limit:]
