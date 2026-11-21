import json
import logging
import threading
from contextlib import contextmanager

import etcd3

log = logging.getLogger("config")

METRICS = ["cpu", "memory", "disk read", "disk write", "net in", "net out"]
DEFAULT = {"interval": 5, "metrics": list(METRICS), "plugins": []}


class RWLock:
    """Many readers at once, one writer alone. Python has no built-in one."""

    def __init__(self):
        self._c = threading.Condition()
        self._readers = 0
        self._writing = False

    @contextmanager
    def read(self):
        with self._c:
            while self._writing:
                self._c.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._c:
                self._readers -= 1
                if not self._readers:
                    self._c.notify_all()

    @contextmanager
    def write(self):
        with self._c:
            while self._writing or self._readers:
                self._c.wait()
            self._writing = True
        try:
            yield
        finally:
            with self._c:
                self._writing = False
                self._c.notify_all()


class Config:
    def __init__(self):
        self._lock = RWLock()
        self._v = json.loads(json.dumps(DEFAULT))
        self.changed = threading.Event()  # wakes the collect loop at once

    def get(self):
        with self._lock.read():
            return json.loads(json.dumps(self._v))  # a copy

    def set(self, v):
        with self._lock.write():
            self._v = v
        self.changed.set()


def parse(raw):
    """Bytes from etcd -> valid config dict. Raise ValueError if anything is wrong."""
    d = json.loads(raw)
    if not isinstance(d, dict):
        raise ValueError("config must be a JSON object")
    v = {
        "interval": d.get("interval", DEFAULT["interval"]),
        "metrics": d.get("metrics", DEFAULT["metrics"]),
        "plugins": d.get("plugins", DEFAULT["plugins"]),
    }
    if not isinstance(v["interval"], int) or isinstance(v["interval"], bool) or v["interval"] < 1:
        raise ValueError("interval must be an int >= 1")
    if not isinstance(v["metrics"], list) or any(m not in METRICS for m in v["metrics"]):
        raise ValueError(f"metrics must be a list of {METRICS}")
    if not isinstance(v["plugins"], list) or any(not isinstance(p, str) for p in v["plugins"]):
        raise ValueError("plugins must be a list of strings")
    return v


def run(etcd_host, key, cfg, plugins):
    """Thread: keep cfg (and the plugin list) equal to etcd. Reconnect and re-read on any error."""

    def apply(raw):
        try:
            v = json.loads(json.dumps(DEFAULT)) if raw is None else parse(raw)
        except ValueError as e:  # includes bad JSON
            log.warning("bad config ignored: %s", e)
            return
        if v != cfg.get():
            cfg.set(v)
            plugins.reload(v["plugins"])
            log.info("config now: %s", v)

    while True:
        broken = threading.Event()
        watch_id = None
        client = None
        try:
            client = etcd3.client(host=etcd_host, port=2379)
            apply(client.get(key)[0])  # read first, so a change made while we were down is not lost

            def on_event(resp):
                if isinstance(resp, Exception):
                    broken.set()
                    return
                for ev in resp.events:
                    apply(ev.value if isinstance(ev, etcd3.events.PutEvent) else None)

            watch_id = client.add_watch_callback(key, on_event)
            while not broken.is_set():
                broken.wait(30)
                apply(client.get(key)[0])  # slow resync, also detects a dead connection
        except Exception as e:
            log.warning("etcd config error: %s", e)
        finally:
            if client is not None and watch_id is not None:
                try:
                    client.cancel_watch(watch_id)
                except Exception:
                    pass
        broken.wait(5)
