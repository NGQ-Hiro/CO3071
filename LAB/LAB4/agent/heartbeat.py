import json
import logging
import time

import etcd3

log = logging.getLogger("heartbeat")
TTL = 5


def run(etcd_host, host):
    """Thread: put /monitor/heartbeat/<host> with a 5 s lease and refresh it every TTL/2 (Lab 3)."""
    key = f"/monitor/heartbeat/{host}"
    while True:
        try:
            client = etcd3.client(host=etcd_host, port=2379)
            lease = client.lease(TTL)
            while True:
                client.put(key, json.dumps({"status": "alive", "ts": time.time()}), lease=lease)
                lease.refresh()
                time.sleep(TTL / 2)
        except Exception as e:  # etcd down or lease expired: start again with a new lease
            log.warning("heartbeat error: %s", e)
            time.sleep(2)
