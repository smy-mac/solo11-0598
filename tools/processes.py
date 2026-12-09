"""Subprocess lifecycle and JSONL client shared by tests and benchmarks."""
import errno
import json
import os
import select
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

from snapshot_relations.__main__ import connect

PYTHON = sys.executable or os.readlink('/proc/self/exe')
CLI = [PYTHON, '-B', '-m', 'snapshot_relations']


def endpoint_args(endpoint):
    name, value = next(iter(endpoint.items()))
    return [f'--{name}', str(value)]


def transport():
    try:
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EPERM, errno.EAFNOSUPPORT):
            raise
        return 'pipes'
    return 'tcp'


class Client:
    def __init__(self, endpoint):
        self.socket = None
        if 'pipes' in endpoint:
            read_fd, write_fd = endpoint['pipes']
            self.replies = os.fdopen(read_fd, 'rb', buffering=0)
            self.writer = os.fdopen(write_fd, 'wb', buffering=0)
        else:
            self.socket = connect(endpoint['port'])
            self.replies = self.socket.makefile('rb')

    def __enter__(self):
        return self

    def close(self):
        self.replies.close()
        if self.socket is not None:
            self.socket.close()
        else:
            self.writer.close()

    def __exit__(self, *_):
        self.close()

    def raw(self, request):
        if self.socket is None:
            self.writer.write(request)
            if not select.select([self.replies], [], [], 5)[0]:
                raise TimeoutError('pipe reply')
        else:
            self.socket.sendall(request)
        reply = self.replies.readline()
        if not reply:
            raise EOFError('service disconnected')
        return json.loads(reply)

    def request(self, op, **fields):
        return self.raw(json.dumps(dict(op=op, **fields)).encode() + b'\n')

    def call(self, op, **fields):
        reply = self.request(op, **fields)
        if not reply['ok']:
            raise RuntimeError(f'{op}: {reply}')
        return reply


def ready_line(fd, label, timeout=8):
    deadline = time.monotonic() + timeout
    line = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise TimeoutError(label)
        char = os.read(fd, 1)
        if not char:
            raise EOFError(label)
        if char == b'\n':
            return json.loads(line)
        line.extend(char)


class Service:
    """Direct child, reaped exclusively by wait4, including on failure."""
    def __init__(self, db, mode, *, test_stage=None, lifetime=60, connections=8,
                 shared=False, extra_env=None):
        db = Path(db).resolve()
        self.clients = []
        child_pairs = []
        actions = []
        child_fds = []
        if mode == 'pipes':
            for index in range(connections):
                input_read, input_write = os.pipe()
                output_read, output_write = os.pipe()
                self.clients.append((output_read, input_write))
                targets = (100 + index * 2, 101 + index * 2)
                child_pairs.append(targets)
                for fd, target in zip((input_read, output_write), targets):
                    actions.append((os.POSIX_SPAWN_DUP2, fd, target))
                    child_fds.append(fd)
        endpoint = {'port': 0} if mode == 'tcp' else {'pipes': child_pairs}
        serve_args = ['serve', '--db', str(db)]
        if mode == 'tcp':
            serve_args.extend(endpoint_args(endpoint))
        if shared:
            serve_args.append('--shared')
        normal_command = CLI + serve_args
        fault_endpoint = dict(endpoint)
        if shared:
            fault_endpoint['shared'] = True
        fault_command = [PYTHON, '-B', '-m', 'tests.fault_service', str(db),
                         json.dumps(fault_endpoint), test_stage or '-', str(lifetime)]
        command = (normal_command
                   if mode == 'tcp' and test_stage is None and lifetime == 60
                   else fault_command)
        child_env = dict(os.environ)
        if extra_env:
            child_env.update(extra_env)
        read_fd, write_fd = os.pipe()
        self.fd = read_fd
        self.pid = None
        self.rss = None
        self.shared = shared
        try:
            self.pid = os.posix_spawn(PYTHON, command, child_env, file_actions=actions + [
                (os.POSIX_SPAWN_DUP2, write_fd, 1), (os.POSIX_SPAWN_CLOSE, read_fd),
                (os.POSIX_SPAWN_CLOSE, write_fd)])
        except BaseException:
            os.close(read_fd)
            raise
        finally:
            os.close(write_fd)
            for fd in child_fds:
                os.close(fd)
        try:
            self.endpoint = ready_line(self.fd, 'service startup')
        except BaseException:
            self.stop(force=True)
            raise

    def next_endpoint(self):
        return {'pipes': self.clients.pop(0)} if 'pipes' in self.endpoint else self.endpoint

    def client(self):
        return Client(self.next_endpoint())

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        if self.pid is not None:
            self.stop(force=exc_type is not None)

    def stop(self, force=False):
        for pair in self.clients:
            for fd in pair:
                os.close(fd)
        self.clients.clear()
        os.kill(self.pid, signal.SIGKILL if force else signal.SIGTERM)
        deadline = time.monotonic() + 8
        timed_out = False
        while True:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() >= deadline:
                os.kill(self.pid, signal.SIGKILL)
                pid, status, usage = os.wait4(self.pid, 0)
                timed_out = True
                break
            time.sleep(.01)
        self.pid = None
        os.close(self.fd)
        if sys.platform in ('linux', 'darwin'):
            self.rss = usage.ru_maxrss / (1024 if sys.platform == 'darwin' else 1)
        code = os.waitstatus_to_exitcode(status)
        if timed_out or (not force and code != 0):
            raise RuntimeError(f'service exit: {code}, timed out: {timed_out}')
        return code


def rejected(db, mode, *, shared=False, extra_args=()):
    command = CLI + ['serve', '--db', str(db), '--port', '0']
    if shared:
        command.append('--shared')
    command.extend(extra_args)
    return subprocess.run(command,
                          capture_output=True, text=True, timeout=8)
