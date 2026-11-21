# etcd (design)

One pod. The custom etcd for our app (Lab 3). It is **not** the Kubernetes etcd in `kube-system`.

```
ns etcd
├─ etcd-0              StatefulSet, 1 replica
└─ Service etcd-service (headless): 2379 client, 2380 peer, 8080 metrics
```

## 1. Files

```
etcd/
└─ etcd.yaml    copy of LAB3/etcd.yaml (no change)
```

Needs the `local-path` StorageClass (1Gi volume). Address inside the cluster: `etcd-0.etcd-service.etcd.svc.cluster.local:2379`.

## 2. What it stores

See `../contracts.md` section 2.

| Key | Written by | Read by | How |
|---|---|---|---|
| `/monitor/config/<host>` | you (`etcdctl put`) | agent | watch (etcd pushes the change) |
| `/monitor/heartbeat/<host>` | agent, with a 5 s lease | server | watch prefix. Put = alive, Delete = dead |

## 3. Setup

```bash
kubectl apply -f etcd.yaml
kubectl get pods -n etcd                                         # etcd-0 Running
kubectl exec -it etcd-0 -n etcd -- etcdctl member list -wtable   # like Figure 1 of Lab 3
```

## 4. Use (also the demo)

```bash
# give each agent its first config
for i in 0 1 2; do
  kubectl exec -n etcd etcd-0 -- etcdctl put /monitor/config/monitor-agent-$i \
    '{"interval":5,"metrics":["cpu","memory","disk read","disk write","net in","net out"],"plugins":[]}'
done

# change live: agent 0 sends only cpu every 2 s, with the dedup plugin
kubectl exec -n etcd etcd-0 -- etcdctl put /monitor/config/monitor-agent-0 \
  '{"interval":2,"metrics":["cpu"],"plugins":["plugins.dedup.DedupPlugin"]}'

# who is alive
kubectl exec -n etcd etcd-0 -- etcdctl get --prefix /monitor/heartbeat/ --keys-only

# kill one: the key disappears after about 5 s
kubectl -n monitor delete pod monitor-agent-1
```

## 5. Notes

- 1 replica = no high availability. If the volume is lost, config is lost. Keep the seed commands above.
- No password and no TLS. This is why the agent only loads plugins named `plugins.*`.
- Do not write to the Kubernetes etcd for any of this.
