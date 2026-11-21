import logging
import threading

import etcd3

log = logging.getLogger("heartbeat")
PREFIX = "/monitor/heartbeat/"


def run(etcd_host, alive):
    """Thread: keep alive[host] = True/False equal to the heartbeat keys in etcd (Put = alive, Delete = dead)."""
    while True:
        broken = threading.Event()
        try:
            client = etcd3.client(host=etcd_host, port=2379)
            alive.clear()
            for _, meta in client.get_prefix(PREFIX):
                alive[meta.key.decode().rsplit("/", 1)[1]] = True

            def on_event(resp):
                if isinstance(resp, Exception):
                    broken.set()
                    return
                for ev in resp.events:
                    host = ev.key.decode().rsplit("/", 1)[1]
                    is_put = isinstance(ev, etcd3.events.PutEvent)
                    if alive.get(host) != is_put:
                        log.info("agent %s is %s", host, "alive" if is_put else "DEAD")
                    alive[host] = is_put

            watch_id = client.add_watch_prefix_callback(PREFIX, on_event)
            while not broken.wait(30):
                client.get(PREFIX)  # a dead connection raises here
            client.cancel_watch(watch_id)
        except Exception as e:
            log.warning("etcd heartbeat watch error: %s", e)
        broken.wait(5)
