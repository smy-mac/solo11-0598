"""Bounded loopback protocol and explicit per-connection transaction lifecycle."""
import fcntl
import hashlib
import hmac
import json
import secrets
import signal
import socket
import socketserver
import sqlite3
import threading
import time
from pathlib import Path
from contextlib import contextmanager

from .store import Error, MAX_INT, MIN_KEY, RELATIONS, Store, encode

FRAME = 32768
FIELDS = {
    'begin': ('', ''), 'abort': ('', ''), 'status': ('', ''), 'collect': ('', ''),
    'outcome': ('slot', ''), 'commit': ('', 'slot step'), 'pending': ('', ''),
    'get': ('relation key', ''), 'delete': ('relation key', ''),
    'put': ('relation key row', ''), 'scan': ('relation lower upper limit', 'cursor'),
    'suspend': ('slot step review', ''), 'approve': ('token', ''), 'abandon': ('token', ''),
}


def integer(value, low=MIN_KEY, high=MAX_INT):
    if type(value) is not int or not low <= value <= high:
        raise Error('INVALID_INTEGER')
    return value


def text(value):
    try:
        if isinstance(value, str) and len(value.encode('utf-8')) <= 128:
            return
    except UnicodeError:
        pass
    raise Error('INVALID_TEXT')


def validate_row(relation, row):
    a, b = ('balance', 'note') if relation == 'accounts' else ('label', 'weight')
    if not isinstance(row, dict) or row.keys() != {a, b}:
        raise Error('INVALID_ROW')
    primary, optional = (integer, text) if relation == 'accounts' else (text, integer)
    primary(row[a])
    if row[b] is not None:
        optional(row[b])


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Error('INVALID_JSON')
    return result


def token(value):
    if (not isinstance(value, str) or len(value) != 32
            or any(char not in '0123456789abcdef' for char in value)):
        raise Error('INVALID_TOKEN')
    return value


def review_pairs(value):
    if not isinstance(value, list) or len(value) > 32:
        raise Error('INVALID_REVIEW')
    pairs = []
    seen = set()
    for item in value:
        if not isinstance(item, dict) or set(item) != {'relation', 'key'}:
            raise Error('INVALID_REVIEW')
        if item['relation'] not in RELATIONS:
            raise Error('INVALID_RELATION')
        pair = item['relation'], integer(item['key'])
        if pair in seen:
            raise Error('INVALID_REVIEW')
        seen.add(pair)
        pairs.append(pair)
    return pairs


def invalid_constant(_):
    raise Error('INVALID_JSON')


def frame(sock, buffer, deadline):
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        end = buffer.find(b'\n')
        if end != -1:
            line = bytes(buffer[:end])
            del buffer[:end + 1]
            return line
        if len(buffer) >= FRAME:
            raise Error('FRAME_TOO_LARGE')
        sock.settimeout(remaining)
        received = sock.recv(min(4096, FRAME - len(buffer)))
        if not received:
            if buffer:
                raise Error('INCOMPLETE_FRAME')
            return None
        buffer.extend(received)


class Session:
    def __init__(self, store, db):
        self.store, self.db = store, db
        self.view = None
        self.secret = secrets.token_bytes(32)

    def close(self):
        if self.view is not None:
            self.store.release(self.view)
            self.view = None

    def signature(self, relation, lower, upper, key):
        payload = encode([self.view.token, self.view.revision, relation, lower, upper, key])
        return hmac.new(self.secret, payload.encode(), hashlib.sha256).hexdigest()

    def request(self, data):
        message = json.loads(data.decode('utf-8'), object_pairs_hook=unique_object,
                             parse_constant=invalid_constant)
        if not isinstance(message, dict) or not isinstance(message.get('op'), str):
            raise Error('INVALID_REQUEST')
        op = message.pop('op')
        if op not in FIELDS:
            raise Error('UNKNOWN_COMMAND')
        required, optional = (set(fields.split()) for fields in FIELDS[op])
        if not required <= message.keys() <= required | optional:
            raise Error('INVALID_FIELDS')
        if self.view and time.monotonic() >= self.view.deadline:
            self.close()
            raise Error('TX_EXPIRED')
        if op == 'begin':
            if self.view:
                raise Error('TX_ACTIVE')
            self.view = self.store.begin(self.db, secrets.token_hex(16))
            return dict(snapshot=self.view.snapshot)
        if op == 'status':
            return self.store.status(self.db)
        if op == 'collect':
            return self.store.collect(self.db)
        if op == 'outcome':
            return self.store.outcome(self.db, integer(message['slot'], 1, 32))
        if op == 'pending':
            return dict(pending=self.store.pending_info(self.db))
        if op == 'approve':
            return self.store.approve(self.db, token(message['token']))
        if op == 'abandon':
            self.store.abandon(self.db, token(message['token']))
            return {}
        view = self.view
        if view is None:
            raise Error('NO_TRANSACTION')
        if op == 'abort':
            self.close()
            return {}
        if op == 'commit':
            slot = step = None
            if view.writes or message:
                if message.keys() != {'slot', 'step'}:
                    raise Error('INVALID_FIELDS')
                slot = integer(message['slot'], 1, 32)
                step = integer(message['step'], 1)
            try:
                return self.store.commit(self.db, view, slot, step)
            finally:
                self.close()
        if op == 'suspend':
            slot = integer(message['slot'], 1, 32)
            step = integer(message['step'], 1)
            review = review_pairs(message['review'])
            try:
                return self.store.suspend(self.db, view, slot, step, review,
                                          secrets.token_hex(16))
            finally:
                self.close()
        relation = message['relation']
        if relation not in RELATIONS:
            raise Error('INVALID_RELATION')
        if op == 'scan':
            result = self.scan(message, relation)
        else:
            key = integer(message['key'])
            if op == 'get':
                row, version = self.store.get(self.db, view, relation, key)
                result = dict(row=row, version=version)
            else:
                body = message.get('row')
                if op == 'put':
                    validate_row(relation, body)
                if (relation, key) not in view.writes and len(view.writes) == 32:
                    raise Error('TX_CAPACITY')
                view.writes[relation, key] = body
                view.revision += 1
                result = {}
        if time.monotonic() >= view.deadline:
            self.close()
            raise Error('TX_EXPIRED')
        return result

    def scan(self, message, relation):
        lower = integer(message['lower'])
        upper = message['upper']
        if upper is not None:
            integer(upper, lower)
        limit = integer(message['limit'], 1, 64)
        after = None
        if 'cursor' in message:
            try:
                cursor = message['cursor']
                if not isinstance(cursor, str) or not cursor.isascii() or len(cursor) > 85:
                    raise ValueError
                raw, signature = cursor.split(':')
                after = integer(int(raw))
                if not hmac.compare_digest(signature, self.signature(relation, lower, upper, after)):
                    raise ValueError
            except (ValueError, Error):
                raise Error('INVALID_CURSOR') from None
        rows, more = self.store.scan(self.db, self.view, relation, lower, upper, after, limit)
        cursor = None
        if more:
            key = rows[-1]['key']
            cursor = f'{key}:{self.signature(relation, lower, upper, key)}'
        return dict(rows=rows, cursor=cursor)


def send(sock, response):
    sock.settimeout(3)
    sock.sendall(encode(response).encode() + b'\n')


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        with self.server.store.connection() as db:
            session = Session(self.server.store, db)
            buffer = bytearray()
            try:
                while True:
                    deadline = time.monotonic() + 15
                    if session.view:
                        deadline = min(deadline, session.view.deadline)
                    try:
                        line = frame(self.request, buffer, deadline)
                    except TimeoutError:
                        send(self.request, dict(ok=False, error='TX_EXPIRED' if session.view and
                             time.monotonic() >= session.view.deadline else 'IDLE_TIMEOUT'))
                        return
                    except Error as exc:
                        send(self.request, dict(ok=False, error=str(exc)))
                        return
                    if line is None:
                        return
                    try:
                        response = dict(ok=True, **session.request(line))
                    except Error as exc:
                        response = dict(ok=False, error=str(exc))
                    except (ValueError, RecursionError):
                        response = dict(ok=False, error='INVALID_JSON')
                    except sqlite3.Error:
                        response = dict(ok=False, error='STORAGE_ERROR')
                    send(self.request, response)
            except OSError:
                return
            finally:
                session.close()


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    request_queue_size = 8

    def __init__(self, store, port):
        self.store = store
        self.slots = threading.BoundedSemaphore(8)
        self.connections = set()
        self.connections_lock = threading.Lock()
        super().__init__(('127.0.0.1', port), Handler)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            try:
                request.setblocking(False)
                request.send(b'{"ok":false,"error":"SERVER_BUSY"}\n')
            except OSError:
                pass
            self.shutdown_request(request)
            return
        with self.connections_lock:
            self.connections.add(request)
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.release_slot(request)
            raise

    def release_slot(self, request):
        with self.connections_lock:
            self.connections.discard(request)
        self.slots.release()

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.release_slot(request)

    def server_close(self):
        with self.connections_lock:
            for request in self.connections:
                try:
                    request.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        super().server_close()


@contextmanager
def open_store(path, *, barrier=None, lifetime=60):
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with (path.parent / '.snapshot-relations.lock').open('ab') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Error('DIRECTORY_BUSY') from None
        # Reject aliases through hard links, which could bypass the directory lock.
        if path.exists() and path.stat().st_nlink != 1:
            raise Error('DATABASE_HAS_ALIASES')
        yield Store(path, barrier, lifetime)


def serve(path, port, *, barrier=None, lifetime=60):
    with open_store(path, barrier=barrier, lifetime=lifetime) as store:
        stopping = False

        def stop(*_):
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        with Server(store, port) as server:
            server.timeout = 0.1
            print(encode(dict(port=server.server_address[1])), flush=True)
            while not stopping:
                server.handle_request()
