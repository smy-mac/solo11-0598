import argparse
import socket
import sqlite3
import sys

from .service import FRAME, serve
from .store import Error, encode


def connect(port):
    return socket.create_connection(('127.0.0.1', port), timeout=5)


def client(port):
    with connect(port) as sock, sock.makefile('rb') as replies:
        for line in iter(lambda: sys.stdin.buffer.readline(FRAME + 1), b''):
            wire = line if line.endswith(b'\n') else line + b'\n'
            if len(wire) > FRAME:
                raise Error('FRAME_TOO_LARGE')
            sock.sendall(wire)
            reply = replies.readline(131073)
            if not reply.endswith(b'\n'):
                raise Error('CONNECTION_LOST')
            sys.stdout.buffer.write(reply)
            sys.stdout.buffer.flush()


def main():
    parser = argparse.ArgumentParser(description='Local snapshot transaction service')
    commands = parser.add_subparsers(dest='command', required=True)
    server = commands.add_parser('serve')
    server.add_argument('--db', required=True)
    server.add_argument('--port', type=int, default=0)
    server.add_argument('--mode', choices=('exclusive', 'shared'), default='exclusive',
                        help='exclusive (default): one process per data directory; '
                             'shared: allow multiple explicitly-enabled processes to '
                             'serve the same directory and history')
    server.add_argument('--shared', action='store_true',
                        help='alias for --mode shared: dual-process mode with a shared '
                             'directory lock; conflicts with an exclusive holder')
    server.add_argument('--dual', action='store_true', help='alias for --shared')
    commands.add_parser('client').add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    if not (0 if args.command == 'serve' else 1) <= args.port <= 65535:
        parser.error('invalid port')
    try:
        if args.command == 'serve':
            shared = args.mode == 'shared' or args.shared or args.dual
            serve(args.db, args.port, shared=shared)
        else:
            client(args.port)
    except (Error, OSError, sqlite3.Error) as exc:
        print(encode(dict(ok=False, error=str(exc))), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
