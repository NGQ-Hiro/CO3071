# Lab 4 - Overview

Lab 4 joins Labs 1-3 into one monitoring tool. New in Lab 4: **plugins** in the agent, and a **Kafka bridge** on the server.

## 1. Big picture

```mermaid
flowchart LR
  subgraph K8S["Kubernetes Cluster"]
    direction LR
    subgraph AGENTS["Monitor Agent pods"]
      direction TB
      A1["agent pod 1<br/>Collect · Plugin · RPC"]
      A2["agent pod 2<br/>Collect · Plugin · RPC"]
      A3["agent pod 3<br/>Collect · Plugin · RPC"]
    end
    S["gRPC Server<br/>(1 pod)"]
    subgraph KAFKA["Kafka (3 brokers)"]
      direction TB
      K1[("kafka-0")]
      K2[("kafka-1")]
      K3[("kafka-2")]
    end
    AN["Analyze App<br/>(1 pod)"]
    E[("etcd<br/>(1 pod)")]
  end

  AGENTS <-->|"send data / send cmd"| S
  S <-->|"send data / send cmd"| KAFKA
  KAFKA <-->|"consume data / produce cmd"| AN
  E <-->|"update configurations / heartbeat"| AGENTS
```

| Line | Meaning |
|---|---|
| Agents ⇄ gRPC Server | metrics go up, commands go down |
| gRPC Server ⇄ Kafka | server produces metrics to Kafka, consumes commands from Kafka |
| Kafka ⇄ Analyze App | app consumes metrics, produces commands |
| etcd ⇄ Agents | agents watch config, and send heartbeat (the server also watches the heartbeat) |

The whole tool runs **inside one K8s cluster**, and everything is a **pod**. We do not draw nodes.

## 2. Components

| Part | Job | From lab |
|---|---|---|
| Collect module | read cpu, memory, disk read/write, net in/out | 2 |
| Plugin module | filter or change data before sending | 4 |
| RPC module | gRPC stream to the server (data up, commands down) | 2 |
| gRPC server | broker between agents (gRPC) and Kafka | 2 + 4 |
| etcd | live config + heartbeat | 3 |
| Kafka | stores metrics and commands | 1 |
| Analyze app | reads metrics, shows charts on a web page (Flask), sends commands from a form | 4 |

Each component has its own folder with a design (`README.md`). Shared rules (names, etcd keys, Kafka topics, images) are in [contracts.md](contracts.md).

```
LAB4/
├─ contracts.md        shared names, keys, topics
├─ agent/              Collect + Plugin + RPC + config + heartbeat   (3 pods, StatefulSet)
├─ grpc-server/        gRPC ⇄ Kafka broker + global view              (1 pod)
├─ kafka/              3 brokers, topics metrics + commands           (3 pods)
├─ analyze-app/        web page: metric charts + command form         (1 pod)
└─ etcd/               config + heartbeat store                       (1 pod)
```

## 3. Metrics flow (up)

```
Collect ─► Plugin ─► RPC ──gRPC──► Server ──produce──► Kafka ──consume──► Analyze App ─► web page
```

1. Collect reads the metrics.
2. Plugin step filters them (example: skip a value if it is the same as the last one).
3. RPC sends them to the server on the open stream.
4. Server produces them to a Kafka topic.
5. Analyze app consumes and draws charts.

## 4. Command flow (down)

```
Analyze App ──produce──► Kafka ──consume──► Server ──gRPC──► Agent (run) ──result──► Server
```

1. Analyze app writes a command (dummy is enough) to a Kafka commands topic.
2. Server reads it and finds the agent by hostname.
3. Server sends it down the stream.
4. Agent runs it and sends the result back.

The server is a **broker**: agents speak only gRPC, the analyze side speaks only Kafka.

## 5. Config flow (etcd)

```
you ─ etcdctl put ─► etcd /monitor/config/<HOSTNAME> ─ watch ─► agent (lock) ─► collect loop + plugins
agent ─ put + lease (TTL) ─► etcd /monitor/heartbeat/<HOSTNAME> ─ watch prefix ─► server (alive / dead)
```

Config format (key `/monitor/config/<HOSTNAME>`):

```json
{
  "interval": 5,
  "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
  "plugins": ["<PLUGIN_MODULE>.<PLUGIN_CLASS>"]
}
```

A change in etcd updates `interval`, `metrics` and `plugins` live, with no restart.

## 6. Plugin design

```
plugin/
├─ base.py     BasePlugin: initialize(), run(), finalize()
└─ dedup.py    example: do not send a value that did not change
```

- `PluginManager` reads the plugin list from config.
- It loads each class with `importlib.import_module("<module>")` + `getattr(module, "<class>")`.
- `initialize()` once, `run()` every collect round, `finalize()` at stop or when the plugin leaves the config.

## 7. Deploy view (all in K8s)

```
K8s cluster
├─ ns monitor : monitor-agent-0, -1, -2 (StatefulSet), monitor-server (1), analyze-app (1)
├─ ns etcd    : etcd-0
└─ ns kafka   : kafka-0, kafka-1, kafka-2
```

## 8. Build order

```
1 kafka + etcd  →  2 grpc-server  →  3 agent  →  4 analyze-app
```

| Step | Folder | Work | Check |
|---|---|---|---|
| 1 | `kafka/`, `etcd/` | apply yaml, create topics, seed config | topics have ISR 3, `etcdctl get` works |
| 2 | `grpc-server/` | add Kafka bridge + heartbeat watch to the Lab 2 server | a console metric appears in the `metrics` topic |
| 3 | `agent/` | add config, heartbeat, plugins, reconnect to the Lab 2 agent | change config in etcd, the agent follows at once |
| 4 | `analyze-app/` | web page: consumer + charts + command form | open `http://192.168.64.2:30080`, charts move, press `uptime`, it runs on the agent |

Test `etcd3` with a tiny script before step 3 (see `agent/README.md`, Risk).

## 9. Submission

- Group demo. Score = features and completeness.
- One zip per group: `<StudentID1>_<StudentID2>.zip` with all config files and code.

## 10. Open points

- The PDF gives no Kafka topic names or message format. We chose them in `contracts.md`.
- Lab 1 Kafka is not deployed yet and has 2 brokers. We change it to 3 (see `kafka/README.md`).
- `etcd3==0.12.0` is untested with etcd 3.6 and `protobuf==3.20.3`.
- 3 Kafka brokers on 2 small VMs may run out of memory.

## 11. From the PDF vs our choice

| From the PDF (Lab 3 / Lab 4) | Our choice (can be cut) |
|---|---|
| etcd config watch, live update (Lab 4) | key `/monitor/config/<pod>`, fields `interval` `metrics` `plugins` |
| heartbeat key with lease TTL 5 s, refresh TTL/2, server watches prefix (Lab 3 sample) | StatefulSet so pod name = key name |
| gRPC agent ⇄ server, Kafka, analyze app (Lab 4 figure) | topics `metrics` / `commands`, JSON format |
| plugin load by module + class (Lab 4) | `plugins.` prefix rule, dedup example |
| | `status` table, reconnect backoff, `--auto-cpu` |

When an agent dies: K8s restarts the pod, the heartbeat key ends after 5 s, the server marks it dead and logs it. A command for it is dropped. No alert.
