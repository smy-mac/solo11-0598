"""Test-only launcher for commit barriers and restricted-sandbox pipe checks."""
import json
import os
import signal
import sys
import threading
from types import SimpleNamespace

from snapshot_relations import store as store_module
from snapshot_relations.service import Handler, open_store, serve
from snapshot_relations.store import Error, encode

# Test-only budget shrink hooks (the production CLI never reads these).
if os.environ.get('SR_TEST_KEY_LIMIT'):
    store_module.KEY_LIMIT = int(os.environ['SR_TEST_KEY_LIMIT'])
if os.environ.get('SR_TEST_VERSION_LIMIT'):
    store_module.VERSION_LIMIT = int(os.environ['SR_TEST_VERSION_LIMIT'])


class PipeSocket:
    def __init__(self, read_fd, write_fd):
        self.reader = os.fdopen(read_fd, 'rb', buffering=0)
        self.writer = os.fdopen(write_fd, 'wb', buffering=0)
        self.timeout = None

    def settimeout(self, timeout):
        self.timeout = timeout

    def recv(self, size):
        import select
        if not select.select([self.reader], [], [], self.timeout)[0]:
            raise TimeoutError
        return self.reader.read(size)

    def sendall(self, data):
        while data:
            size = self.writer.write(data)
            data = data[size:]

    def close(self):
        self.reader.close()
        self.writer.close()


def run_handler(pair, server):
    sock = PipeSocket(*pair)
    try:
        Handler(sock, None, server)
    finally:
        sock.close()


def main(path, spec, phase, lifetime):
    endpoint = json.loads(spec)
    barrier_slot = os.environ.get('SR_BARRIER_SLOT')
    barrier_slot = int(barrier_slot) if barrier_slot else None

    def barrier(current, **context):
        if current == phase and (barrier_slot is None or context.get('slot') == barrier_slot):
            print(json.dumps({'barrier': current, **context}), flush=True)
            while True:
                signal.pause()

    if 'pipes' not in endpoint:
        serve(path, 0, barrier=barrier, lifetime=float(lifetime),
              shared=bool(endpoint.get('shared')))
        return
    with open_store(path, barrier=barrier, lifetime=float(lifetime),
                    shared=bool(endpoint.get('shared'))) as store:
        stopped = threading.Event()
        signal.signal(signal.SIGTERM, lambda *_: stopped.set())
        server = SimpleNamespace(store=store)
        threads = [threading.Thread(target=run_handler, args=(pair, server), daemon=True)
                   for pair in endpoint['pipes']]
        for thread in threads:
            thread.start()
        print('{"pipes":true}', flush=True)
        stopped.wait()
        for thread in threads:
            thread.join(timeout=.1)


if __name__ == '__main__':
    try:
        main(*sys.argv[1:])
    except (Error, OSError) as exc:
        print(encode(dict(ok=False, error=str(exc))), file=sys.stderr)
        raise SystemExit(1)
