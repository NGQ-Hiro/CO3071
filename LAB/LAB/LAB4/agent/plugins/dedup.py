import logging

from plugins.base import BasePlugin

log = logging.getLogger("plugins")


class DedupPlugin(BasePlugin):
    """Drop a value that is the same as the last one sent for that metric."""

    def initialize(self):
        self.last = {}

    def run(self, metrics):
        out = []
        for m in metrics:
            if self.last.get(m["metric"]) != m["value"]:
                self.last[m["metric"]] = m["value"]
                out.append(m)
        log.info("dedup: kept %d, dropped %d (same value as last)", len(out), len(metrics) - len(out))
        return out
