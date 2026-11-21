import argparse
import logging
import queue
import socket
import subprocess
import threading
import time

import grpc

import config
import heartbeat
import monitor_pb2 as pb
import monitor_pb2_grpc as rpc
from collector import collect
from plugins.manager import PluginManager

log = logging.getLogger("agent")

# only these commands may run (allow-list from Lab 2)
ALLOWED = {"uptime": ["uptime"], "date": ["date"], "hostname": ["hostname"]}


def run_command(cmd, host):
    argv = ALLOWED.get(cmd.name)
    if argv is None:
        return pb.CommandResult(id=cmd.id, hostname=host, exit_code=127, output=f"not allowed: {cmd.name}")
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=10)
        return pb.CommandResult(id=cmd.id, hostname=host, exit_code=p.returncode, output=(p.stdout + p.stderr).strip())
    except subprocess.TimeoutExpired:
        return pb.CommandResult(id=cmd.id, hostname=host, exit_code=124, output="timeout")


def collect_loop(cfg, plugins, outq, host, iface):
    while True:
        c = cfg.get()
        now = time.time()
        values = collect(iface, c["metrics"])
        items = plugins.apply([{"metric": k, "value": v} for k, v in values.items()])
        for it in items:
            m = pb.Metric(time=now, hostname=host, metric=it["metric"], value=it["value"])
            try:
                outq.put_nowait(pb.AgentMessage(metric=m))
            except queue.Full:
                log.warning("out queue full, metric dropped")  # server is slow or away
        cfg.changed.wait(c["interval"])  # a new config wakes us at once
        cfg.changed.clear()


def stream_once(server, host, outq):
    """One gRPC connection. Returns when the stream breaks."""
    stop = threading.Event()

    def messages():
        # the first message tells the server who we are
        yield pb.AgentMessage(result=pb.CommandResult(id="hello", hostname=host, exit_code=0, output="connected"))
        while not stop.is_set():
            try:
                yield outq.get(timeout=1)
            except queue.Empty:
                pass

    try:
        with grpc.insecure_channel(server) as ch:
            for cmd in rpc.MonitorStub(ch).CommandStream(messages()):
                outq.put(pb.AgentMessage(result=run_command(cmd, host)))
    finally:
        stop.set()  # so the old generator does not steal messages from the next connection


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default="monitor-server.monitor:50051")
    ap.add_argument("--etcd", default="etcd-0.etcd-service.etcd.svc.cluster.local")
    ap.add_argument("--hostname", default=socket.gethostname())  # in a pod this is the pod name
    ap.add_argument("--iface", default="eth0")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    cfg, plugins, outq = config.Config(), PluginManager(), queue.Queue(maxsize=1000)
    for target, args in [
        (config.run, (a.etcd, f"/monitor/config/{a.hostname}", cfg, plugins)),
        (heartbeat.run, (a.etcd, a.hostname)),
        (collect_loop, (cfg, plugins, outq, a.hostname, a.iface)),
    ]:
        threading.Thread(target=target, args=args, daemon=True).start()

    delay = 1
    try:
        while True:
            started = time.time()
            try:
                stream_once(a.server, a.hostname, outq)
            except grpc.RpcError as e:
                log.warning("stream broke: %s", e.code())
            delay = 1 if time.time() - started > 30 else min(delay * 2, 10)  # backoff 1,2,4,8,10 s
            while not outq.empty():  # old metrics are stale
                outq.get_nowait()
            time.sleep(delay)
    except KeyboardInterrupt:
        plugins.stop()


if __name__ == "__main__":
    main()
