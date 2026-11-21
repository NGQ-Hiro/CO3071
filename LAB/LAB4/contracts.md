# Contracts (shared by all components)

Every component follows these rules. Change them here first.

## 1. Names

| What | Value |
|---|---|
| Namespaces | `monitor` (agents, server, analyze app), `etcd`, `kafka` |
| Agent pods | StatefulSet `monitor-agent` → `monitor-agent-0`, `-1`, `-2`. Hostname = pod name (stable, so etcd keys stay valid after a restart) |
| gRPC server | `monitor-server.monitor:50051` |
| etcd | `etcd-0.etcd-service.etcd.svc.cluster.local:2379` |
| Kafka bootstrap | `kafka-service.kafka.svc.cluster.local:9092` |

## 2. etcd keys

```
/monitor
├─ config/<hostname>      JSON, written by you, read by the agent (watch)
└─ heartbeat/<hostname>   JSON, written by the agent (lease TTL 5s), read by the server (watch prefix)
```

Config value (same as the lab):
```json
{"interval": 5,
 "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
 "plugins": ["plugins.dedup.DedupPlugin"]}
```

Heartbeat value: `{"status": "alive", "ts": 1731200000.0}`

## 3. gRPC (unchanged from Lab 2)

`monitor.proto`: `rpc CommandStream (stream AgentMessage) returns (stream Command)`.
Each component folder keeps its own copy of the file.

## 4. Kafka topics

| Topic | Partitions | Replicas | Key | Value (JSON) | Producer → Consumer |
|---|---|---|---|---|---|
| `metrics` | 3 | 3 | hostname | `{"time": 1731200000.1, "hostname": "monitor-agent-0", "metric": "cpu", "value": 12.5}` | gRPC server → analyze app |
| `commands` | 1 | 3 | hostname | `{"id": "c1", "hostname": "monitor-agent-0", "name": "uptime"}` | analyze app → gRPC server |

- Key = hostname, so one pod's metrics stay in order.
- Consumer groups: `analyze-app` (metrics), `grpc-server` (commands). Both start at `latest`.
- Commands the agent accepts: `uptime`, `date`, `hostname` (allow-list from Lab 2).

## 5. Images (all built on the ARM64 VM, imported into containerd on both nodes)

| Image | Folder | Python | Main libraries |
|---|---|---|---|
| `monitor-agent:0.1` | `agent/` | 3.10 | grpcio 1.48.2, protobuf 3.20.3, etcd3 0.12.0 |
| `monitor-server:0.1` | `grpc-server/` | 3.10 | grpcio 1.48.2, protobuf 3.20.3, etcd3 0.12.0, confluent-kafka |
| `analyze-app:0.1` | `analyze-app/` | 3.10 | confluent-kafka only |

shortcut: `monitor.proto` is copied into `agent/` and `grpc-server/`. Move it to a shared folder if it changes often.
