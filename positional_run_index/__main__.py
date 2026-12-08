"""Loopback JSON-line server and single-request command line client."""
import argparse
import json
import os
import queue
import select
import signal
import socket
import sys
import threading
import time

from .local import Channel
from .index import Index, IndexErrorResponse, invalid, json_bytes

FRAME = 192 * 1024
ACTIVE = 8
QUEUED = 16
READ_TIMEOUT = 5
REPLY_TIMEOUT = 30


def read_frame(sock, timeout):
    data = bytearray()
    deadline = time.monotonic() + timeout
    while len(data) <= FRAME:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('frame deadline')
        sock.settimeout(remaining)
        chunk = sock.recv(min(8192, FRAME + 1 - len(data)))
        if not chunk:
            raise invalid('incomplete or oversized frame')
        body, newline, extra = chunk.partition(b'\n')
        data.extend(body)
        if newline and len(data) <= FRAME and not extra:
            return decode(data)
        if newline:
            break
    raise invalid('expected a single frame of at most 192 KiB')


def decode(data):
    try:
        return json.loads(data.decode('utf-8'), parse_constant=reject_constant)
    except (ValueError, RecursionError) as exc:
        raise invalid('invalid UTF-8 JSON') from exc


def reject_constant(_):
    raise ValueError('non-finite number')


def request(port, value):
    try:
        data = json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    except UnicodeEncodeError:
        raise invalid('invalid Unicode in request') from None
    if len(data) > FRAME:
        raise invalid('encoded request exceeds frame limit')
    if inherited := os.environ.get('PRI_CLIENT_PIPE'):
        channel = Channel(*map(int, inherited.split(',')))
        channel.sendall(data + b'\n')
        return read_frame(channel, REPLY_TIMEOUT)
    with socket.create_connection(('127.0.0.1', port), timeout=READ_TIMEOUT) as sock:
        sock.sendall(data + b'\n')
        return read_frame(sock, REPLY_TIMEOUT)


def dispatch(index, value):
    if not isinstance(value, dict):
        raise invalid('expected request object')
    op = value.get('op')
    if op == 'mutate':
        return index.mutate(value.get('operations'))
    if op == 'query':
        return index.query(value.get('terms'), value.get('mode', 'all'), value.get('limit', 64))
    if op == 'compact':
        return index.compact()
    if op == 'status':
        return index.status()
    raise invalid('unknown operation')


def error(code, message):
    return {'ok': False, 'error': {'code': code, 'message': message}}


def handle(index, sock):
    try:
        result = {'ok': True, **dispatch(index, read_frame(sock, READ_TIMEOUT))}
    except IndexErrorResponse as exc:
        result = error(exc.code, str(exc))
    except TimeoutError as exc:
        result = error('timeout', str(exc))
    except OSError:
        return
    try:
        sock.settimeout(READ_TIMEOUT)
        sock.sendall(json_bytes(result) + b'\n')
    except OSError:
        pass


def serve(directory, port, barriers):
    index = Index(directory, barriers)
    stop = threading.Event()
    pending = queue.Queue(QUEUED)
    workers = []

    def run_worker():
        while not stop.is_set():
            try:
                sock = pending.get(timeout=.1)
            except queue.Empty:
                continue
            with sock:
                handle(index, sock)

    def shutdown(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    def run_channel(channel):
        while not stop.is_set():
            if select.select([channel.read_fd], [], [], .1)[0]:
                handle(index, channel)

    try:
        if inherited := os.environ.get('PRI_SERVER_PIPES'):
            for pair in inherited.split(';'):
                channel = Channel(*map(int, pair.split(',')))
                thread = threading.Thread(target=run_channel, args=(channel,))
                thread.start()
                workers.append(thread)
            print('{"ok":true,"port":null}', flush=True)
            stop.wait()
            return
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', port))
            listener.listen(QUEUED)
            listener.settimeout(.1)
            for number in range(ACTIVE):
                thread = threading.Thread(target=run_worker, name=f'client-{number}')
                thread.start()
                workers.append(thread)
            print(json_bytes({'ok': True, 'port': listener.getsockname()[1]}).decode(), flush=True)
            while not stop.is_set():
                try:
                    sock, _ = listener.accept()
                except TimeoutError:
                    continue
                try:
                    pending.put_nowait(sock)
                except queue.Full:
                    with sock:
                        sock.setblocking(False)
                        try:
                            sock.send(json_bytes(error('busy', 'request queue full')) + b'\n')
                        except OSError:
                            pass
    finally:
        stop.set()
        for thread in workers:
            thread.join()
        while not pending.empty():
            pending.get_nowait().close()
        index.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dir')
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('serve').add_argument('--port', type=int, default=0)
    sub.add_parser('client').add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535 or args.command == 'client' and args.port == 0 and not os.environ.get('PRI_CLIENT_PIPE'):
        parser.error('invalid port')
    try:
        if args.command == 'serve':
            if not args.dir:
                parser.error('--dir is required for serve')
            serve(args.dir, args.port, os.environ.get('PRI_TEST_BARRIERS'))
            return 0
        data = sys.stdin.buffer.read(FRAME + 2)
        if len(data.rstrip(b'\n')) > FRAME or len(data) > FRAME + 1:
            raise invalid('stdin exceeds frame limit')
        result = request(args.port, decode(data))
    except IndexErrorResponse as exc:
        result = error(exc.code, str(exc))
    except OSError as exc:
        result = error('transport' if args.command == 'client' else 'listen_failed',
                       f'{type(exc).__name__}: {exc}')
    print(json_bytes(result).decode())
    return 0 if result['ok'] else 1


if __name__ == '__main__':
    sys.exit(main())
