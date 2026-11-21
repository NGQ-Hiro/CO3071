import argparse
import logging
import os
import queue
import sys
import threading
import uuid
from concurrent import futures

import grpc

import heartbeat_watch
import monitor_pb2 as pb
import monitor_pb2_grpc as rpc
from kafka_bridge import Bridge

agents = {}  # hostname -> Queue of Commands waiting for that agent (= connected)
latest = {}  # hostname -> {metric: (time, value)}
alive = {}   # hostname -> bool, from the etcd heartbeat
lock = threading.Lock()
bridge = None


def send_command(host, name):
    with lock:
        q = agents.get(host)
    if q is None:
        print(f"no agent connected: {host}")
        return
    q.put(pb.Command(id=uuid.uuid4().hex[:8], name=name))


class Servicer(rpc.MonitorServicer):
    def CommandStream(self, request_iterator, context):
        q = queue.Queue()

        def reader():
            host = None
            try:
                for msg in request_iterator:
                    kind = msg.WhichOneof("payload")
                    m = getattr(msg, kind)
                    if host is None:  # first message tells us who this agent is
                        host = m.hostname
                        with lock:
                            agents[host] = q
                    if kind == "metric":
                        latest.setdefault(host, {})[m.metric] = (m.time, m.value)
                        bridge.publish(m)
                    elif m.id != "hello":
                        print(f"[{m.hostname}] result {m.id} exit={m.exit_code}: {m.output}")
            except grpc.RpcError:
                pass  # agent went away
            finally:
                if host is not None:
                    with lock:
                        if agents.get(host) is q:
                            del agents[host]
                q.put(None)  # wake the loop below so the stream ends

        threading.Thread(target=reader, daemon=True).start()
        while True:
            cmd = q.get()
            if cmd is None:
                return
            yield cmd


def status():
    print(f"{'host':20} {'alive':6} {'connected':10} last metrics")
    for h in sorted(set(alive) | set(agents) | set(latest)):
        vals = " ".join(f"{k}={v[1]:.1f}" for k, v in latest.get(h, {}).items())
        print(f"{h:20} {str(alive.get(h, False)):6} {str(h in agents):10} {vals}")


def console():
    """Type '<hostname> <command>' to send a command to one agent, or 'status'."""
    for line in sys.stdin:
        parts = line.split(maxsplit=1)
        if parts == ["status"]:
            status()
        elif len(parts) == 2:
            send_command(parts[0], parts[1].strip())
        elif parts:
            print("usage: <hostname> <command>  |  status")


def serve(port):
    global bridge
    bridge = Bridge(os.environ.get("KAFKA_BOOTSTRAP", "kafka-service.kafka.svc.cluster.local:9092"), send_command)
    etcd_host = os.environ.get("ETCD_HOST", "etcd-0.etcd-service.etcd.svc.cluster.local")
    threading.Thread(target=heartbeat_watch.run, args=(etcd_host, alive), daemon=True).start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    rpc.add_MonitorServicer_to_server(Servicer(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"gRPC server running on :{port}")
    threading.Thread(target=console, daemon=True).start()
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("Shutting down...")
        bridge.flush()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", 50051)))
    serve(ap.parse_args().port)
