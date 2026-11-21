import argparse
import queue
import sys
import threading
import uuid
from concurrent import futures

import grpc

import monitor_pb2 as pb
import monitor_pb2_grpc as rpc

agents = {}  # hostname -> Queue of Commands waiting for that agent
lock = threading.Lock()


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
                        print(f"[{m.time:.0f}] {m.hostname} {m.metric}={m.value:.2f}")
                    else:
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


def console():
    """Type '<hostname> <command>' to send a command to one agent."""
    for line in sys.stdin:
        parts = line.split(maxsplit=1)
        if len(parts) == 2:
            send_command(parts[0], parts[1].strip())
        elif parts:
            print("usage: <hostname> <command>")


def serve(port):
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


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=50051)
    serve(ap.parse_args().port)
