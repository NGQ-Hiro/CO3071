# Analyze app (design)

One pod. It reads metrics from Kafka and shows them on a small web page. A form on the page sends commands to Kafka. It does not know gRPC or the agents. It only talks to Kafka.

```
Kafka metrics ──► consumer thread ──► memory (last 120 points per host + metric)
                                            │
browser ◄── index.html + Chart.js ◄── GET /data (poll every 2 s)
browser ──► POST /command ──► Kafka commands
```

## 1. Files

```
analyze-app/
├─ analyze.py             Flask app + consumer thread + producer
├─ static/index.html      the page: command form, table, one chart per metric
├─ static/chart.umd.min.js  Chart.js 4.4.1 (in the image, no CDN needed)
├─ pyproject.toml         uv project: confluent-kafka, flask
├─ Dockerfile
└─ k8s.yaml               Deployment + NodePort Service 30080
```

## 2. Behaviour

| Route | Does |
|---|---|
| `GET /` | the page |
| `GET /data` | `{now, hosts: {host: {metric: [[time, value], ...]}}}` |
| `POST /command` | body `{"hostname": "...", "name": "uptime"}` → produce to `commands`. Names allowed: `uptime`, `date`, `hostname`. Else 400 |

- Consumer: topic `metrics`, group `analyze-app`, `auto.offset.reset=latest`. A bad message is logged and skipped.
- The page: a table (host, seconds since the last metric, last values), one line chart per metric with one line per host, and 3 command buttons for the chosen host.
- "last seen" comes from the metric time. This app does not read etcd.
- The command result is not shown here. It appears in the gRPC server log.

## 3. Settings

| Env | Default |
|---|---|
| `KAFKA_BOOTSTRAP` | `kafka-service.kafka.svc.cluster.local:9092` |
| `PORT` | `8080` |

## 4. Run

```bash
docker build -t analyze-app:0.1 .            # on the VM, then import into containerd on both nodes
kubectl apply -f k8s.yaml
# open http://192.168.64.2:30080  (any node IP works)
```

## 5. Not in this design

- No login, no TLS. Flask's own server (lab only).
- No saved history. Restart = empty charts. At most 120 points per line.
- No auto rule (`--auto-cpu` was removed) and no stdin console.
- No command result on the page.
