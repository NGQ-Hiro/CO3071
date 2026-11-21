# Run: uv run python test_agent.py   (no etcd or server needed)
import json
import threading

import config
from plugins.manager import PluginManager

# config: defaults, valid, invalid
assert config.parse(b"{}") == config.DEFAULT
assert config.parse(json.dumps({"interval": 2, "metrics": ["cpu"], "plugins": ["plugins.dedup.DedupPlugin"]}))["interval"] == 2
for bad in [b"[]", b"not json", b'{"interval": 0}', b'{"interval": "5"}', b'{"metrics": ["gpu"]}', b'{"plugins": [1]}']:
    try:
        config.parse(bad)
        raise SystemExit(f"should be refused: {bad}")
    except ValueError:
        pass

# Config: get() returns a copy, set() wakes the collect loop
cfg = config.Config()
cfg.get()["interval"] = 99
assert cfg.get()["interval"] == 5
cfg.set({"interval": 1, "metrics": [], "plugins": []})
assert cfg.changed.is_set() and cfg.get()["interval"] == 1

# RWLock: 5 readers and writers together, no deadlock
lock, n = config.RWLock(), [0]
def work(i):
    for _ in range(200):
        if i % 2:
            with lock.write():
                n[0] += 1
        else:
            with lock.read():
                n[0]
ts = [threading.Thread(target=work, args=(i,)) for i in range(5)]
[t.start() for t in ts]
[t.join(10) for t in ts]
assert not any(t.is_alive() for t in ts) and n[0] == 400

# plugins: dedup, refuse outside plugins.*, reload keeps state, removal
pm = PluginManager()
pm.reload(["os.system", "plugins.nope.Nope", "plugins.dedup.DedupPlugin"])
assert list(pm._loaded) == ["plugins.dedup.DedupPlugin"]
m = [{"metric": "cpu", "value": 1.0}]
assert pm.apply(m) == m and pm.apply(m) == []  # same value dropped
pm.reload(["plugins.dedup.DedupPlugin"])
assert pm.apply(m) == []  # state kept
pm.reload([])
assert pm.apply(m) == m
print("ok")
