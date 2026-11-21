import json
import os
import threading
import time
import uuid
from collections import defaultdict, deque

from confluent_kafka import Consumer, Producer
from flask import Flask, jsonify, request

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-service.kafka.svc.cluster.local:9092")
ALLOWED = {"uptime", "date", "hostname"}  # same allow-list as the agent
POINTS = 120  # points kept for each host and metric

data = defaultdict(lambda: defaultdict(lambda: deque(maxlen=POINTS)))  # host -> metric -> [(time, value)]
lock = threading.Lock()
producer = Producer({"bootstrap.servers": BOOTSTRAP})
app = Flask(__name__, static_folder="static", static_url_path="/static")


def consume():
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "analyze-app", "auto.offset.reset": "latest"})
    c.subscribe(["metrics"])
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"consumer: {msg.error()}", flush=True)
            time.sleep(1)
            continue
        try:
            d = json.loads(msg.value())
            point = (float(d["time"]), float(d["value"]))
            with lock:
                data[d["hostname"]][d["metric"]].append(point)
        except (ValueError, KeyError, TypeError):
            print(f"bad metric message: {msg.value()!r}", flush=True)


@app.get("/")
def index():
    return app.send_static_file("index.html")


@app.get("/data")
def get_data():
    with lock:
        hosts = {h: {m: list(pts) for m, pts in ms.items()} for h, ms in data.items()}
    return jsonify(now=time.time(), hosts=hosts)


@app.post("/command")
def command():
    d = request.get_json(silent=True) or {}
    host, name = d.get("hostname"), d.get("name")
    if not isinstance(host, str) or not host:
        return jsonify(error="hostname is required"), 400
    if name not in ALLOWED:
        return jsonify(error=f"name must be one of {sorted(ALLOWED)}"), 400
    msg = {"id": uuid.uuid4().hex[:8], "hostname": host, "name": name}
    producer.produce("commands", key=host, value=json.dumps(msg))
    producer.flush(5)
    return jsonify(sent=msg)


if __name__ == "__main__":
    threading.Thread(target=consume, daemon=True).start()
    # shortcut: Flask's own threaded server, no login, fine for a lab demo. Use gunicorn for anything real.
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), threaded=True)
