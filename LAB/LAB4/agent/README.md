# Agent (design)

One agent runs in each monitored pod. It collects metrics, runs plugins, and sends data to the gRPC server. It also takes live config from etcd and sends a heartbeat.

## 1. Threads

```
agent pod (hostname = pod name)
├─ main thread       gRPC stream: receive Command → run (allow-list) → send CommandResult
├─ collect thread    loop: cfg = config.get() → collect(cfg.metrics) → plugins.apply() → out queue → sleep(cfg.interval)
├─ config thread     etcd watch /monitor/config/<host> → validate → config.set() → plugins.reload()
└─ heartbeat thread  lease TTL 5s → put /monitor/heartbeat/<host> → refresh every 2.5s
```

```
Collect ─► Plugin chain ─► out queue ─► gRPC stream ─► server
                ▲
   Config (RW lock) ◄── etcd watch
```

## 2. Files

```
agent/
├─ agent.py          main, starts threads, gRPC stream, reconnect loop
├─ collector.py      from LAB2 (no change)
├─ config.py         RWLock + Config + etcd watch
├─ heartbeat.py      lease + put + refresh
├─ plugins/
│   ├─ base.py       BasePlugin: initialize(), run(metrics), finalize()
│   ├─ manager.py    load / reload / apply plugins
│   └─ dedup.py      example plugin: drop a value that did not change
├─ monitor.proto     copy
├─ pyproject.toml    uv project (Python 3.10)
├─ Dockerfile        from LAB2 + etcd3
└─ k8s.yaml          StatefulSet monitor-agent (3 replicas)
```

## 3. Config (`config.py`)

- `Config` holds `interval`, `metrics`, `plugins`. Defaults: `5`, all 6 metrics, `[]`.
- `RWLock`: many readers at once, one writer alone. About 20 lines with `threading.Condition`. Python has no built-in one.
- `get()` returns a **copy** under the read lock. `set()` swaps the values under the write lock.
- Readers: collect thread, plugin manager. Writer: etcd watch callback.
- Checks before `set()`: `interval` is an int ≥ 1, every metric name is one of the 6, `plugins` is a list of strings. Bad value → log it, keep the old config.
- At start: read the key once. Missing key or etcd down → use defaults, retry every 5 s.

## 4. Plugins

```
BasePlugin
├─ initialize()          once, when loaded (has default parameters)
├─ run(metrics) -> list  metrics = [{"metric": "cpu", "value": 12.5}, ...]; return what to send
└─ finalize()            when removed or at stop
```

- `apply(metrics)`: call each plugin in list order. The output of one is the input of the next.
- `reload(names)`: compare with the loaded list. Removed → `finalize()`. New → import and `initialize()`. Unchanged → keep (keeps its state).
- Name format: `<module>.<Class>`, loaded with `importlib.import_module`.
- **Security:** the module name must start with `plugins.`. etcd has no password, so anyone could otherwise load any Python module.
- A plugin error or an unknown class → log it and skip that plugin. The collect loop never stops.
- `DedupPlugin`: keeps the last value of each metric, drops the new one if it is equal. The first round sends everything.

## 5. gRPC and reconnect

- On start the agent sends a "hello" result so the server learns the hostname (as in Lab 2).
- Commands: `uptime`, `date`, `hostname` only. Not allowed → exit code 127. Timeout → 124.
- New: if the stream breaks (server restart), wait 1 s, 2 s, 4 s … up to 10 s, then reconnect. Clear the out queue on reconnect.

## 6. Run

| Setting | Source |
|---|---|
| `--server` | `monitor-server.monitor:50051` |
| `--etcd` | `etcd-0.etcd-service.etcd.svc.cluster.local` |
| `--hostname` | default: pod name |
| `--iface` | `eth0` |

## 7. Not in this design

- No TLS, no etcd auth.
- CPU, memory and disk are host-level numbers inside a pod, so pods on one VM show similar values. Only network is per pod.

## 8. Risk

- `etcd3==0.12.0` is old. We have not tested it with etcd 3.6, `grpcio 1.48.2` and `protobuf 3.20.3`. **Do a small test first** (put, get, watch, lease).
