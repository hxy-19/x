from __future__ import annotations

import importlib
import importlib.util
import logging
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class PluginBase(ABC):
    def __init__(self, name: str, version: str = "1.0.0") -> None:
        self.name = name
        self.version = version
        self.enabled = True

    @abstractmethod
    async def initialize(self, context: dict[str, Any]) -> None:
        ...

    @abstractmethod
    async def execute(self, **kwargs: Any) -> Any:
        ...

    async def cleanup(self) -> None:
        pass

    def __repr__(self) -> str:
        return f"<Plugin {self.name} v{self.version}>"


class PluginManager:
    def __init__(self, plugin_dir: str = "plugins") -> None:
        self._plugin_dir = plugin_dir
        self._plugins: dict[str, PluginBase] = {}
        self._context: dict[str, Any] = {}

    def set_context(self, **kwargs: Any) -> None:
        self._context.update(kwargs)

    def register(self, plugin: PluginBase) -> None:
        self._plugins[plugin.name] = plugin
        logger.info("Plugin registered: %s v%s", plugin.name, plugin.version)

    def unregister(self, name: str) -> None:
        plugin = self._plugins.pop(name, None)
        if plugin:
            logger.info("Plugin unregistered: %s", name)

    async def load_plugins(self) -> None:
        plugin_path = Path(self._plugin_dir)
        if not plugin_path.exists():
            return
        for file in plugin_path.glob("*.py"):
            if file.name.startswith("_") or file.stem in ("plugin_base", "__init__"):
                continue
            try:
                spec = importlib.util.spec_from_file_location(file.stem, file)
                if spec and spec.loader:
                    module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(module)
                    if hasattr(module, "register"):
                        plugin = module.register()
                        if isinstance(plugin, PluginBase):
                            self.register(plugin)
            except Exception:
                logger.exception("Failed to load plugin: %s", file)

    async def initialize_all(self) -> None:
        for name, plugin in self._plugins.items():
            if plugin.enabled:
                try:
                    await plugin.initialize(self._context)
                    logger.info("Plugin initialized: %s", name)
                except Exception:
                    logger.exception("Failed to initialize plugin: %s", name)

    async def execute_plugin(self, name: str, **kwargs: Any) -> Any:
        plugin = self._plugins.get(name)
        if not plugin or not plugin.enabled:
            raise ValueError(f"Plugin not found or disabled: {name}")
        return await plugin.execute(**kwargs)

    async def cleanup_all(self) -> None:
        for name, plugin in self._plugins.items():
            try:
                await plugin.cleanup()
            except Exception:
                logger.exception("Failed to cleanup plugin: %s", name)

    def list_plugins(self) -> list[dict[str, Any]]:
        return [
            {"name": p.name, "version": p.version, "enabled": p.enabled}
            for p in self._plugins.values()
        ]
