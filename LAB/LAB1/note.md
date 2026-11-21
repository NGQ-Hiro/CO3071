# Lab 1: Kubernetes + Kafka (UTM, Ubuntu 24.04 ARM64)

```
Master VM (192.168.64.2) ──┐
                           ├─ Kubernetes cluster ─ nginx test ─ Kafka
Worker VM (192.168.64.3) ──┘
```

Never write passwords or join tokens in this file. VM login is in `../vm-notes.md`.

## Status

| Step | Done |
|---|---|
| 1 Prepare master | yes |
| 2 Clone worker + fix | yes |
| 3 `/etc/hosts` | yes |
| 4 `kubeadm init` | yes |
| 5 kubeconfig + taint + Calico | yes |
| 6 Join worker | yes (both nodes Ready) |
| 7 nginx test | yes (screenshot by user) |
| 8 Kafka | no |

## 1. Prepare master

```bash
# swap off
sudo swapoff -a
sudo sed -i '/swap/ s/^/#/' /etc/fstab
free -h                                   # Swap = 0B

# firewall off (no SELinux on Ubuntu)
sudo ufw disable
sudo systemctl disable ufw.service

# kernel modules + network settings
printf 'overlay\nbr_netfilter\n' | sudo tee /etc/modules-load.d/k8s.conf
printf 'net.bridge.bridge-nf-call-iptables = 1\nnet.ipv4.ip_forward = 1\nnet.bridge.bridge-nf-call-ip6tables = 1\n' | sudo tee /etc/sysctl.d/k8s.conf
sudo modprobe overlay
sudo modprobe br_netfilter
sudo sysctl --system | grep -E "ip_forward|bridge-nf"

# repos
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
curl -fsSL https://pkgs.k8s.io/core:/stable:/v1.34/deb/Release.key | sudo gpg --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v1.34/deb/ /" | sudo tee /etc/apt/sources.list.d/kubernetes.list
sudo apt update -y

# containerd
sudo apt install containerd.io -y
containerd config default | sudo tee /etc/containerd/config.toml > /dev/null
sudo sed -i "s|^\(\s*\)sandbox = .*|\1sandbox = 'registry.k8s.io/pause:3.10.1'|; s/SystemdCgroup = false/SystemdCgroup = true/" /etc/containerd/config.toml
grep -nE "sandbox =|SystemdCgroup" /etc/containerd/config.toml    # pause:3.10.1 and true
sudo systemctl enable containerd
sudo systemctl restart containerd

# kubernetes tools
sudo apt install kubelet kubeadm kubectl -y
sudo systemctl enable kubelet
sudo reboot
```

Check after reboot: `systemctl is-active containerd`, `kubeadm version -o short`, `free -h | grep Swap`.

Note: containerd v2 uses the key `sandbox`, not `sandbox_image` (the PDF is older).

## 2. Clone master to worker

```
master: sudo poweroff → UTM: right-click master → Clone… → name "worker"
```

1. Start only `worker`.
2. **Change the worker MAC** (UTM: stop worker → Edit → Network → MAC Address → Random). A clone keeps the same MAC. Same MAC = lost packets and SSH time-outs.
3. On the worker:
   ```bash
   sudo hostnamectl set-hostname worker
   sudo rm /etc/machine-id /var/lib/dbus/machine-id
   sudo systemd-machine-id-setup
   sudo ln -sf /etc/machine-id /var/lib/dbus/machine-id
   sudo rm /etc/ssh/ssh_host_*
   sudo dpkg-reconfigure openssh-server
   sudo reboot
   ```
4. Check: `hostname -I` is a new IP (192.168.64.3). `ip -br link show enp0s1` differs from master.

## 3. `/etc/hosts` on BOTH nodes

```bash
echo "192.168.64.2 master
192.168.64.3 worker" | sudo tee -a /etc/hosts
ping -c 2 master
ping -c 2 worker
```

The cloned worker still has the old line `127.0.1.1 master`. It wins over the new line, so `master` points to the worker itself and `kubeadm join` hangs at "Running pre-flight checks". Fix it on the worker:

```bash
sudo sed -i 's/^127.0.1.1.*/127.0.1.1 worker/' /etc/hosts
getent hosts master            # must print 192.168.64.2 master
nc -zv -w 5 master 6443        # succeeded (after kubeadm init on master)
```

Final `/etc/hosts` on the worker:

```
127.0.0.1 localhost
127.0.1.1 worker
192.168.64.2 master
192.168.64.3 worker
```

Leave the master's own `127.0.1.1 master` line as it is.

If an IP changes after a restart, update this on both nodes.

## 4. Master: init

Pod range `10.244.0.0/16` avoids a clash with the VM network `192.168.64.x` (Calico default is `192.168.0.0/16`).

```bash
sudo kubeadm init --control-plane-endpoint=master --pod-network-cidr=10.244.0.0/16
```

Save the **worker** join command (second one, no `--control-plane`) in a private place. Get it again with:

```bash
sudo kubeadm token create --print-join-command
```

## 5. Master: kubectl, taint, Calico

```bash
mkdir -p $HOME/.kube
sudo cp -i /etc/kubernetes/admin.conf $HOME/.kube/config
sudo chown $(id -u):$(id -g) $HOME/.kube/config
kubectl taint nodes master node-role.kubernetes.io/control-plane:NoSchedule-

curl -fsSLO https://raw.githubusercontent.com/projectcalico/calico/v3.26.3/manifests/calico.yaml
sed -i 's|# - name: CALICO_IPV4POOL_CIDR|- name: CALICO_IPV4POOL_CIDR|; s|#   value: "192.168.0.0/16"|  value: "10.244.0.0/16"|' calico.yaml
grep -n -A1 "CALICO_IPV4POOL_CIDR" calico.yaml       # no # on both lines
kubectl apply -f calico.yaml
```

## 6. Worker: join

Must run as root. Use `sudo`, or `sudo su` first.

```bash
sudo kubeadm join master:6443 --token <TOKEN> --discovery-token-ca-cert-hash sha256:<HASH>
```

Then on master (wait 2–3 minutes):

```bash
kubectl get nodes                       # master + worker = Ready
kubectl get pods --all-namespaces       # all Running
kubectl label node worker node-role.kubernetes.io/worker=worker
```

## 7. Test with nginx

```bash
kubectl create deployment web-app --image nginx --replicas 2
kubectl expose deployment web-app --type NodePort --port 80
kubectl get svc web-app                 # note the port 3xxxx
kubectl get pods -o wide                # one pod on each node
curl http://192.168.64.2:<NODEPORT>     # "Welcome to nginx!"
```

## 8. Kafka (from the PDF, not done yet)

```
namespace → local-path StorageClass → kafka.yaml (2 brokers) → topic → /etc/hosts for pods → Python test
```

1. `kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml`
2. `kubectl create namespace kafka`
3. Copy `kafka.yaml` from the PDF (pages 7–8), then `kubectl apply -f kafka.yaml`
4. `kubectl get pods -n kafka -o wide` until both pods are Running
5. Create a topic:
   `kubectl exec -it kafka-0 -n kafka -- /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic <TOPIC_NAME>`
6. Add the two pod IPs to `/etc/hosts`:
   ```
   <POD_KAFKA_0_IP> kafka-0 kafka-0.kafka-service.kafka.svc.cluster.local
   <POD_KAFKA_1_IP> kafka-1 kafka-1.kafka-service.kafka.svc.cluster.local
   ```
7. Python 3.10 venv + `pip install confluent_kafka`, then run the producer and consumer from the PDF (page 9).

## Reset a broken cluster (on each node)

```bash
sudo kubeadm reset -f
sudo rm -rf /etc/kubernetes /var/lib/etcd /var/lib/kubelet/* /etc/cni/net.d $HOME/.kube
sudo reboot
```

Then start again from step 4.

## Problems we met

| Problem | Fix |
|---|---|
| Installer has no DHCP (Bridged) | UTM Network = Shared Network |
| Black screen after reboot | VM may be fine. Test SSH. If it times out: Stop → Play |
| `Permission denied` in VS Code | Use `Host master` with `User hieu` in `~/.ssh/config` |
| Worker SSH times out, ping loss | Clone has the same MAC. Change it in UTM |
| `user is not running as root` on join | Use `sudo kubeadm join ...` |
| Join hangs at "Running pre-flight checks" | `getent hosts master` on worker shows `127.0.1.1`. Fix `/etc/hosts` (step 3) |
| Nodes `NotReady` | Calico missing or still starting. Wait, then check pods |
