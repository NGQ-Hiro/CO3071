# gRPC server (design)

One pod. It is the broker between the agents (gRPC) and Kafka. It also keeps the global view of the system.

## 1. Threads

```
gRPC server pod
├─ gRPC servicer      one reader thread + one command queue per connected agent (Lab 2)
├─ Kafka producer     every Metric from an agent → topic metrics (key = hostname)
├─ Kafka consumer     topic commands → put into the queue of that agent
├─ etcd watch         prefix /monitor/heartbeat/ → alive table
└─ console (stdin)    debug: "<host> <command>" and "status"
```

```
agents ──gRPC──► servicer ──► producer ──► Kafka metrics
agents ◄─gRPC─── queue[host] ◄── consumer ◄── Kafka commands
```

## 2. Files

```
grpc-server/
├─ server.py          servicer, console, main (from LAB2)
├─ kafka_bridge.py    producer + consumer thread
├─ heartbeat_watch.py etcd watch → alive table
├─ monitor.proto      copy
├─ pyproject.toml     uv project (Python 3.10)
├─ Dockerfile
└─ k8s.yaml           Deployment + Service monitor-server:50051
```

## 3. Data flow

**Metrics (up)**
1. The reader thread gets a `Metric` from the stream.
2. It updates `latest[host][metric] = (time, value)`.
3. It produces JSON to `metrics`: `produce(key=host, value=json)`, then `poll(0)`.

**Commands (down)**
1. The consumer thread polls `commands`.
2. It parses the JSON and calls `send_command(host, name)` (same function as Lab 2).
3. Unknown host → print "no agent connected" and drop the message.
4. The agent runs it and returns a `CommandResult`. The server prints it.

## 4. Global view (kept in memory)

| Data | Source |
|---|---|
| `latest[host][metric]` | gRPC metrics |
| `alive[host]` | etcd heartbeat watch: PutEvent = alive, DeleteEvent = dead |
| `connected` | `agents` dict (open gRPC stream) |

Console command `status` prints a table: host, alive, connected, last metrics.
Alive (etcd) and connected (gRPC) are two different signals. Showing both helps debugging.

## 5. Kafka settings

- Producer: `acks=all`, `linger.ms=100`. A delivery error goes to a callback and is logged. Buffer full → drop the metric and log it.
- Consumer: group `grpc-server`, `auto.offset.reset=latest` (do not replay old commands).
- Library: `confluent-kafka` (same as the Lab 1 PDF).

## 6. Settings

| Env | Default |
|---|---|
| `PORT` | `50051` |
| `ETCD_HOST` | `etcd-0.etcd-service.etcd.svc.cluster.local` |
| `KAFKA_BOOTSTRAP` | `kafka-service.kafka.svc.cluster.local:9092` |

## 7. Failure cases

| Case | Behaviour |
|---|---|
| Kafka down | keep serving gRPC, drop metrics, log. Producer retries by itself |
| etcd down | keep serving gRPC, the alive table is not updated |
| Agent disconnects | remove its queue (Lab 2). The agent reconnects by itself |
| Server restarts | agents reconnect, `latest` starts empty |

## 8. Not in this design

- Command results are only printed, not sent to Kafka.
- No storage on disk. No TLS.
- A command for an unknown host is dropped, not retried.
