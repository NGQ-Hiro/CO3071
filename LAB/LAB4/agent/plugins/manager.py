import importlib
import logging
import threading

from plugins.base import BasePlugin

log = logging.getLogger("plugins")


class PluginManager:
    def __init__(self):
        self._lock = threading.Lock()  # reload (etcd thread) and apply (collect thread) must not overlap
        self._loaded = {}  # "module.Class" -> instance, in config order

    def _load(self, name):
        # etcd has no password, so only our own package may be imported
        if not name.startswith("plugins.") or name.count(".") < 2:
            log.warning("plugin refused (must be plugins.<module>.<Class>): %s", name)
            return None
        try:
            module, cls = name.rsplit(".", 1)
            plugin = getattr(importlib.import_module(module), cls)()
            if not isinstance(plugin, BasePlugin):
                raise TypeError("not a BasePlugin")
            plugin.initialize()
            log.info("plugin loaded: %s", name)
            return plugin
        except Exception as e:
            log.warning("plugin %s failed to load: %s", name, e)
            return None

    def reload(self, names):
        with self._lock:
            for name in list(self._loaded):
                if name not in names:
                    self._finalize(name, self._loaded.pop(name))
            new = {}
            for name in names:
                plugin = self._loaded.get(name) or self._load(name)  # unchanged plugins keep their state
                if plugin:
                    new[name] = plugin
            self._loaded = new

    def apply(self, metrics):
        with self._lock:
            for name, plugin in self._loaded.items():
                try:
                    metrics = plugin.run(metrics)
                except Exception as e:  # one bad plugin must not stop the collect loop
                    log.warning("plugin %s error: %s", name, e)
            return metrics

    def stop(self):
        with self._lock:
            for name, plugin in self._loaded.items():
                self._finalize(name, plugin)
            self._loaded = {}

    @staticmethod
    def _finalize(name, plugin):
        try:
            plugin.finalize()
        except Exception as e:
            log.warning("plugin %s finalize error: %s", name, e)
