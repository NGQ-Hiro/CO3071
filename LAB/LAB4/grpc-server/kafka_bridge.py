import json
import logging
import threading

from confluent_kafka import Consumer, Producer

log = logging.getLogger("kafka")


class Bridge:
    """metrics: gRPC -> Kafka topic `metrics`. commands: Kafka topic `commands` -> send_command(host, name)."""

    def __init__(self, bootstrap, send_command):
        self.send_command = send_command
        self.bootstrap = bootstrap
        self.producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 100})
        threading.Thread(target=self._consume, daemon=True).start()

    def publish(self, m):
        value = json.dumps({"time": m.time, "hostname": m.hostname, "metric": m.metric, "value": m.value})
        try:
            self.producer.produce("metrics", key=m.hostname, value=value, on_delivery=self._done)
        except BufferError:
            log.warning("kafka buffer full, metric dropped")  # Kafka is down: keep serving gRPC
        self.producer.poll(0)

    @staticmethod
    def _done(err, msg):
        if err:
            log.warning("metric not delivered: %s", err)

    def _consume(self):
        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": "grpc-server",
                      "auto.offset.reset": "latest"})  # latest: do not replay old commands
        c.subscribe(["commands"])
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("consumer: %s", msg.error())
                continue
            try:
                d = json.loads(msg.value())
                self.send_command(d["hostname"], d["name"])
            except (ValueError, KeyError, TypeError):
                log.warning("bad command message: %r", msg.value())

    def flush(self):
        self.producer.flush(5)
