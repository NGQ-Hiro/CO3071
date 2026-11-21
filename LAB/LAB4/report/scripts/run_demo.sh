#!/usr/bin/env bash
# Lab 4 demo + proof. Run ON THE MASTER VM, from anywhere:
#   report/scripts/run_demo.sh            run every step in order
#   report/scripts/run_demo.sh list       show the step names
#   report/scripts/run_demo.sh 22 70      run only steps whose name contains "22" or "70"
#
# Each step: runs the commands, saves the output to report/logs/<step>.txt,
# and wraps the PROOF lines in @@...@@ (the LaTeX report shows them bold green).
# A step is PASS only if enough proof lines were found. No proof = FAIL.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)   # LAB4 folder
LOGS=$ROOT/report/logs
RAW=$LOGS/raw
mkdir -p "$RAW"
cd "$ROOT"

WORKER=${WORKER:-worker}          # name in /etc/hosts (Lab 1)
NODE_IP=${NODE_IP:-192.168.64.2}  # any node IP, for the NodePort
KT="kubectl exec -n kafka kafka-0 --"
KBIN=/opt/kafka/bin
ETCDCTL="kubectl exec -n etcd etcd-0 -- etcdctl --endpoints=http://127.0.0.1:2379"
srv_pod() { kubectl get pod -n monitor -l app=monitor-server --sort-by=.metadata.creationTimestamp -o name | tail -1; }  # newest pod: an old one may still be Terminating
CFG='{"interval": 5, "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"], "plugins": ["plugins.dedup.DedupPlugin"]}'
FAILED=0
SUMMARY=()

x() { printf '$ %s\n' "$*"; "$@"; }                       # show a command, then run it
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
want() { [ $# -eq 1 ] && return 0; local n=$1; shift; for a in "$@"; do [[ $n == *$a* ]] && return 0; done; return 1; }

# run_step <name> <function> <min proof lines> <proof regex (ERE, no backslash)>
run_step() {
  local name=$1 fn=$2 min=$3 re=$4
  want "$name" "${ARGS[@]}" || return 0
  echo "### $name"
  # never lose proof: an older log of this step moves to logs/history/
  if [ -f "$LOGS/$name.txt" ]; then
    mkdir -p "$LOGS/history"; mv "$LOGS/$name.txt" "$LOGS/history/$name.$(date +%Y%m%d-%H%M%S).txt"
  fi
  # keep plain ASCII only: no '@' (it is our marker), no CR, no colours
  "$fn" 2>&1 | tr -cd '\11\12\40-\77\101-\176' > "$RAW/$name.txt"
  RE="$re" awk '/^[$] / {print; next} $0 ~ ENVIRON["RE"] {print "@@" $0 "@@"; next} {print}' \
    "$RAW/$name.txt" > "$LOGS/$name.txt"
  local n; n=$(grep -c '^@@' "$LOGS/$name.txt")
  local r="PASS  $name ($n proof lines)"
  if [ "$n" -lt "$min" ]; then r="FAIL  $name (found $n, need $min, looking for: $re)"; FAILED=1; fi
  SUMMARY+=("$r"); echo "$r"
}

# ---------- steps (functions) ----------
s_nodes()   { x kubectl get nodes -o wide; }
s_storage() {
  kubectl get sc local-path >/dev/null 2>&1 || x kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.30/deploy/local-path-storage.yaml
  x kubectl rollout status deploy/local-path-provisioner -n local-path-storage --timeout=120s
  x kubectl get sc
}

s_etcd_apply() { x kubectl apply -f etcd/etcd.yaml; }
s_etcd_ready() {
  x kubectl rollout status sts/etcd -n etcd --timeout=180s
  x kubectl get pods -n etcd -o wide
}
s_etcd_kv() {
  x $ETCDCTL endpoint health
  x $ETCDCTL put /monitor/test hello
  x $ETCDCTL get /monitor/test --print-value-only
  x $ETCDCTL del /monitor/test
}
seed_config() { for i in 0 1 2; do x $ETCDCTL put /monitor/config/monitor-agent-$i "$CFG"; done; }
s_etcd_config() { seed_config; x $ETCDCTL get --prefix /monitor/config/; }

s_kafka_apply() { x kubectl apply -f kafka/kafka.yaml; }
s_kafka_ready() {
  x kubectl rollout status sts/kafka -n kafka --timeout=600s
  x kubectl get pods -n kafka -o wide
  x kubectl get pvc -n kafka
}
s_kafka_topics() {
  x $KT $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic metrics --partitions 3 --replication-factor 3
  x $KT $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic commands --partitions 1 --replication-factor 3
  x $KT $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic metrics
  x $KT $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic commands
}

TAR=/tmp/lab4-images.tar
# shortcut: no docker on the master -> use $TAR built on the Mac (same arm64 Dockerfiles); upgrade: install docker there
if ! command -v docker >/dev/null; then D=""; elif docker info >/dev/null 2>&1; then D="docker"; else D="sudo docker"; fi
IMAGES="monitor-agent:0.3 monitor-server:0.3 analyze-app:0.3"
s_images_build() {
  if [ -z "$D" ]; then
    echo "no docker on this VM: images were built on the Mac (docker build, linux/arm64) and copied to $TAR"
    x ls -l $TAR
    x tar -xOf $TAR manifest.json | grep -oE '(monitor-agent|monitor-server|analyze-app):0.3' | sort -u | sed 's/$/ prebuilt-on-mac/'
    return
  fi
  x $D build -q -t monitor-agent:0.3 agent
  x $D build -q -t monitor-server:0.3 grpc-server
  x $D build -q -t analyze-app:0.3 analyze-app
  x $D images --format '{{.Repository}}:{{.Tag}} {{.ID}} {{.Size}}'
}
s_images_import() {
  [ -n "$D" ] && x $D save -o $TAR $IMAGES
  echo "--- master"
  x sudo ctr -n k8s.io images import /tmp/lab4-images.tar
  echo "--- worker"
  x scp /tmp/lab4-images.tar "$WORKER":/tmp/lab4-images.tar
  x ssh -t "$WORKER" 'sudo ctr -n k8s.io images import /tmp/lab4-images.tar'
  echo "--- check on master"
  sudo ctr -n k8s.io images ls -q | grep -E 'monitor-|analyze-'
  echo "--- check on worker"
  ssh -t "$WORKER" "sudo ctr -n k8s.io images ls -q | grep -E 'monitor-|analyze-'"
}

s_server_deploy() {
  x kubectl apply -f grpc-server/k8s.yaml
  x kubectl rollout status deploy/monitor-server -n monitor --timeout=180s
  x sleep 5
  x kubectl logs -n monitor $(srv_pod) --tail=15
}
s_agent_deploy() {
  x kubectl apply -f agent/k8s.yaml
  x kubectl rollout status sts/monitor-agent -n monitor --timeout=300s
  x kubectl get pods -n monitor -o wide
}
s_agent_config_log() { x kubectl logs -n monitor monitor-agent-0 --tail=30; }
s_etcd_heartbeat()   { x $ETCDCTL get --prefix /monitor/heartbeat/; }
s_server_alive()     {  # the server log is long, keep only the heartbeat lines
  # the server logs "alive" only when a heartbeat key is created for an agent it does not know as alive,
  # so: agents down (keys expire) -> fresh server -> agents up
  echo "--- agents down, wait for the 5 s leases to end"
  x kubectl scale sts/monitor-agent -n monitor --replicas=0
  x sleep 10
  echo "--- restart the server (it now knows no agent)"
  x kubectl rollout restart deploy/monitor-server -n monitor
  x kubectl rollout status deploy/monitor-server -n monitor --timeout=180s
  echo "--- agents up: each one creates its heartbeat key"
  x kubectl scale sts/monitor-agent -n monitor --replicas=3
  x kubectl rollout status sts/monitor-agent -n monitor --timeout=300s
  x sleep 10
  # newest pod only: the old one can still be terminating (python as PID 1 ignores SIGTERM)
  local P; P=$(kubectl get pod -n monitor -l app=monitor-server --sort-by=.metadata.creationTimestamp -o name | tail -1)
  echo "\$ kubectl logs -n monitor $P | grep -E 'alive|DEAD'"
  kubectl logs -n monitor "$P" | grep -E 'alive|DEAD'
}
s_kafka_metrics() {
  x $KT $KBIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic metrics \
    --from-beginning --max-messages 6 --timeout-ms 30000
}
s_config_live() {
  local t; t=$(now)
  x $ETCDCTL put /monitor/config/monitor-agent-0 '{"interval": 2, "metrics": ["cpu", "memory"], "plugins": []}'
  x sleep 4
  x kubectl logs -n monitor monitor-agent-0 --since-time="$t"
  echo "--- restore"
  x $ETCDCTL put /monitor/config/monitor-agent-0 "$CFG"
}
s_config_bad() {
  local t; t=$(now)
  x $ETCDCTL put /monitor/config/monitor-agent-0 'this is not json'
  x sleep 3
  x kubectl logs -n monitor monitor-agent-0 --since-time="$t"
  x kubectl get pod monitor-agent-0 -n monitor
  echo "--- restore"
  x $ETCDCTL put /monitor/config/monitor-agent-0 "$CFG"
}
s_plugin_dedup() {
  local t; t=$(now)
  x sleep 22   # 4 collect rounds (interval 5 s) after the config was restored
  x kubectl logs -n monitor monitor-agent-0 --since-time="$t"
}

s_analyze_deploy() {
  x kubectl apply -f analyze-app/k8s.yaml
  x kubectl rollout status deploy/analyze-app -n monitor --timeout=180s
  x kubectl get pods,svc -n monitor -o wide
}
s_analyze_data() {
  x sleep 10
  printf '$ curl -s http://%s:30080/data | head -c 400\n' "$NODE_IP"
  curl -s "http://$NODE_IP:30080/data" | head -c 400; echo
}
s_command_ok() {
  local t; t=$(now)
  printf '$ curl -X POST http://%s:30080/command  {hostname: monitor-agent-0, name: uptime}\n' "$NODE_IP"
  curl -s -w '\nHTTP %{http_code}\n' -X POST -H 'Content-Type: application/json' \
    -d '{"hostname":"monitor-agent-0","name":"uptime"}' "http://$NODE_IP:30080/command"
  x sleep 6
  x kubectl logs -n monitor $(srv_pod) --since-time="$t"
}
s_command_three() {
  local t c; t=$(now)
  for c in uptime date hostname; do
    printf '$ curl -X POST http://%s:30080/command  {hostname: monitor-agent-1, name: %s}\n' "$NODE_IP" "$c"
    curl -s -w '\nHTTP %{http_code}\n' -X POST -H 'Content-Type: application/json' \
      -d "{\"hostname\":\"monitor-agent-1\",\"name\":\"$c\"}" "http://$NODE_IP:30080/command"
  done
  x sleep 8
  x kubectl logs -n monitor $(srv_pod) --since-time="$t"
}
s_command_rejected() {
  printf '$ curl -X POST http://%s:30080/command  {hostname: monitor-agent-0, name: rm}\n' "$NODE_IP"
  curl -s -w '\nHTTP %{http_code}\n' -X POST -H 'Content-Type: application/json' \
    -d '{"hostname":"monitor-agent-0","name":"rm"}' "http://$NODE_IP:30080/command"
}
s_command_agent_reject() {  # skip the web check: write a bad command straight into Kafka, the agent must still refuse it
  local t; t=$(now)
  printf '$ echo {id: bad00001, hostname: monitor-agent-2, name: rm} | kafka-console-producer --topic commands\n'
  echo '{"id":"bad00001","hostname":"monitor-agent-2","name":"rm"}' | kubectl exec -i -n kafka kafka-0 -- $KBIN/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic commands
  x sleep 8
  x kubectl logs -n monitor $(srv_pod) --since-time="$t"
}
s_agent_down() {
  local t; t=$(now)
  echo "--- scale agents 3 -> 2: monitor-agent-2 stops, its heartbeat lease ends after 5 s"
  x kubectl scale sts/monitor-agent -n monitor --replicas=2
  x sleep 16
  x kubectl logs -n monitor $(srv_pod) --since-time="$t"
  echo "--- scale agents 2 -> 3: monitor-agent-2 comes back"
  x kubectl scale sts/monitor-agent -n monitor --replicas=3
  x kubectl rollout status sts/monitor-agent -n monitor --timeout=300s
  x sleep 8
  x kubectl logs -n monitor $(srv_pod) --since-time="$t"
}
s_summary() { kubectl get pods -A -o wide | grep -E 'NAMESPACE|monitor|etcd|kafka'; }

# ---------- order of steps: name, function, min proof lines, proof regex ----------
ARGS=("$@")
if [ "${1:-}" = list ]; then grep -oE '^run_step [0-9]+_[a-z_]+' "$0" | cut -d' ' -f2; exit 0; fi
[ "${1:-}" = list ] || true

run_step 00_nodes            s_nodes            2 '[ ]Ready[ ]'
run_step 01_storage          s_storage          1 'local-path'
run_step 10_etcd_apply       s_etcd_apply       2 'created|unchanged|configured'
run_step 11_etcd_ready       s_etcd_ready       1 'etcd-0 +1/1 +Running'
run_step 12_etcd_kv          s_etcd_kv          2 'is healthy|^hello$'
run_step 13_etcd_config      s_etcd_config      3 '^/monitor/config/monitor-agent-[0-2]$'
run_step 20_kafka_apply      s_kafka_apply      2 'created|unchanged|configured'
run_step 21_kafka_ready      s_kafka_ready      6 'kafka-[0-2] +1/1 +Running|Bound'
run_step 22_kafka_topics     s_kafka_topics     4 'Isr: [0-9],[0-9],[0-9]'
run_step 30_images_build     s_images_build     3 '^(monitor-agent|monitor-server|analyze-app):0.3 '
run_step 31_images_import    s_images_import    6 'docker.io/library/(monitor-agent|monitor-server|analyze-app):0.3$'
run_step 40_server_deploy    s_server_deploy    1 'gRPC server running'
run_step 50_agent_deploy     s_agent_deploy     3 'monitor-agent-[0-2] +1/1 +Running'
run_step 51_agent_config_log s_agent_config_log 1 'config now|plugin loaded'
run_step 52_etcd_heartbeat   s_etcd_heartbeat   3 '^/monitor/heartbeat/monitor-agent-[0-2]$'
run_step 53_server_alive     s_server_alive     3 'agent monitor-agent-[0-2] is alive'
run_step 54_kafka_metrics    s_kafka_metrics    3 'monitor-agent-[0-2]'
run_step 55_config_live      s_config_live      1 'config now.*interval.: 2'
run_step 56_config_bad       s_config_bad       2 'bad config ignored|monitor-agent-0 +1/1 +Running'
run_step 57_plugin_dedup     s_plugin_dedup     2 'dedup: kept [0-9]+, dropped [1-9]'
run_step 60_analyze_deploy  s_analyze_deploy   1 'analyze-app.* 1/1 +Running'
run_step 61_analyze_data     s_analyze_data     1 '"hosts"'
run_step 62_command_ok       s_command_ok       2 'HTTP 200|[[]monitor-agent-0[]] result .* exit=0'
run_step 64_command_three    s_command_three    3 '[[]monitor-agent-1[]] result .* exit=0'
run_step 63_command_rejected s_command_rejected 1 'HTTP 400'
run_step 65_command_agent_reject s_command_agent_reject 1 '[[]monitor-agent-2[]] result .* exit=127'
run_step 70_agent_down      s_agent_down       2 'monitor-agent-2 is DEAD|monitor-agent-2 is alive'
run_step 80_summary          s_summary          9 ' Running '

echo; echo "======== RESULT ========"
printf '%s\n' "${SUMMARY[@]}"
exit $FAILED
