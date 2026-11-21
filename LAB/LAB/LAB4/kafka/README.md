# Kafka (design)

Kafka stores the metrics and the commands. It runs as 3 broker pods in the cluster. No code to write here, only config.

```
ns kafka
├─ kafka-0 ┐
├─ kafka-1 ├─ StatefulSet (KRaft: each pod is broker + controller)
├─ kafka-2 ┘
└─ Service kafka-service (headless): 9092 client, 9093 controller
```

## 1. Based on Lab 1

Lab 1 has `LAB1/kafka.yaml` with **2** brokers. Lab 1 step 8 (Kafka) is **not done yet** (see `LAB1/note.md`). For this lab we use 3 brokers, so we change the file:

| What | Lab 1 | Lab 4 |
|---|---|---|
| `replicas` | 2 | 3 |
| `controller.quorum.voters` | `0@kafka-0…,1@kafka-1…` | add `2@kafka-2.kafka-service.kafka.svc.cluster.local:9093` |
| `controller.quorum.bootstrap.servers` | kafka-0, kafka-1 | add kafka-2 |
| Replication settings | none | add the 4 lines below |
| Heap | default | env `KAFKA_HEAP_OPTS=-Xms512m -Xmx512m` (3 brokers share 2 small VMs) |
| Storage | 10Gi each | check VM disk, `2Gi` is enough for a demo |

Lines to add to `base.properties`:
```
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
```
Without the last two, the consumer group data lives on one broker only.

## 2. Topics

See `../contracts.md` section 4.
```bash
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 --topic metrics --partitions 3 --replication-factor 3
kubectl exec -n kafka kafka-0 -- /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 --topic commands --partitions 1 --replication-factor 3
```

## 3. Steps

```
local-path StorageClass → namespace kafka → kubectl apply -f kafka.yaml → wait 3 pods Running → create topics → test
```

1. `kubectl get storageclass` (need `local-path`; etcd needs it too).
2. `kubectl create namespace kafka`, then `kubectl apply -f kafka.yaml`.
3. `kubectl get pods -n kafka -o wide` until 3 pods are Running (2 VMs, so 2 pods share one node).
4. Create the topics.
5. Check: `kafka-topics.sh --describe --topic metrics` shows 3 partitions, each with 3 replicas, ISR = 3.
6. Quick test: console producer in `kafka-0`, console consumer in `kafka-1`.

## 4. How others connect

- Inside the cluster: `kafka-service.kafka.svc.cluster.local:9092`. The brokers advertise `kafka-N.kafka-service.kafka.svc.cluster.local`, which pods can resolve.
- The `/etc/hosts` step in Lab 1 step 8 is only for a client **outside** the cluster, such as a test script on the VM. Pods do not need it.

## 5. Risk

- 3 brokers on 2 VMs use a lot of memory. If pods are killed (OOMKilled), lower the heap or use 2 brokers (then `replication-factor 2`, `min.insync.replicas=1`).
- The image is `apache/kafka:latest`, which can change. Pin a version after the first successful run.
- The `CLUSTER_ID` in the file must stay the same on all 3 pods.
