"""Subprocess lifecycle and the independent query oracle used by verification."""
import functools
import json
import os
import select
import shutil
import subprocess
import sys
import time
import unicodedata
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = [sys.executable or shutil.which('python3') or os.readlink('/proc/self/exe'), '-B']
CLI = [*PYTHON, '-m', 'positional_run_index']
FROZEN_COMMIT = '56fe134d0a5cc4a7efce96ee47ad53c56d0d171c'


def materialize_frozen(destination):
    """Extract the frozen baseline tree (pre-v2) into an empty directory."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    if not any(destination.iterdir()):
        archive = subprocess.run(['git', 'archive', FROZEN_COMMIT], cwd=ROOT, check=True,
                                 stdout=subprocess.PIPE).stdout
        subprocess.run(['tar', '-x', '-C', str(destination)], input=archive, check=True)
    return destination


def spawn(command, **kwargs):
    if log := os.environ.get('PRI_COMMAND_LOG'):
        with open(log, 'a') as out:
            print(json.dumps(command), file=out)
    rlimits = kwargs.pop('rlimits', None)
    if rlimits:
        previous = kwargs.get('preexec_fn')

        def apply_limits():
            import resource as res_module
            for res_id, limit in rlimits.items():
                res_module.setrlimit(res_id, (limit, limit))
            if previous:
                previous()

        kwargs['preexec_fn'] = apply_limits
    return subprocess.Popen(command, cwd=kwargs.pop('cwd', ROOT), **kwargs)


def reap(proc, seconds):
    deadline = time.monotonic() + seconds
    while True:
        pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
        if pid:
            proc.returncode = os.waitstatus_to_exitcode(status)
            return usage
        if time.monotonic() >= deadline:
            raise TimeoutError(f'PID {proc.pid} did not exit')
        time.sleep(.01)


class Service:
    def __init__(self, directory, barriers=None, code_root=None, rlimits=None):
        self.directory = directory
        self.barriers = barriers
        self.code_root = Path(code_root) if code_root else ROOT
        self.rlimits = rlimits
        self.proc = None
        self.channels = []
        self.pipe_mode = os.environ.get('PRI_VERIFY_TRANSPORT') == 'pipes'

    def __enter__(self):
        env = os.environ.copy()
        env.pop('PRI_TEST_BARRIERS', None)
        if self.barriers:
            self.barriers.mkdir(exist_ok=True)
            env['PRI_TEST_BARRIERS'] = str(self.barriers)
        server_fds = []
        if self.pipe_mode:
            for _ in range(8):
                incoming, write = os.pipe()
                read, outgoing = os.pipe()
                self.channels.append((read, write, False))
                server_fds.extend((incoming, outgoing))
            env['PRI_SERVER_PIPES'] = ';'.join(f'{a},{b}' for a, b in zip(server_fds[::2], server_fds[1::2]))
        try:
            self.proc = spawn([*CLI, '--dir', str(self.directory), 'serve', '--port', '0'],
                              stdout=subprocess.PIPE, env=env, pass_fds=server_fds,
                              cwd=self.code_root, rlimits=self.rlimits)
        finally:
            for fd in server_fds:
                os.close(fd)
        try:
            if not select.select([self.proc.stdout], [], [], 15)[0]:
                raise TimeoutError('service readiness deadline')
            result = json.loads(self.proc.stdout.readline())
            if not result['ok']:
                raise RuntimeError(result)
            self.port = result['port']
            return self
        except BaseException:
            self.shutdown(kill=True, check=False)
            raise

    def shutdown(self, kill=False, check=True):
        if self.proc.returncode is not None:
            return
        if kill:
            self.proc.kill()
        else:
            self.proc.terminate()
        try:
            self.usage = reap(self.proc, 12)
        except TimeoutError:
            self.proc.kill()
            reap(self.proc, 5)
            raise
        finally:
            self.proc.stdout.close()
            for read, write, _ in self.channels:
                os.close(read)
                os.close(write)
        expected = -9 if kill else 0
        if check and self.proc.returncode != expected:
            raise RuntimeError(f'server exit {self.proc.returncode}, expected {expected}')

    def __exit__(self, *_):
        self.shutdown()

    def client(self, message):
        return Client(self, message)

    def take_channel(self):
        for index, (read, write, busy) in enumerate(self.channels):
            if not busy:
                self.channels[index] = (read, write, True)
                return index, (read, write)
        raise RuntimeError('no verification pipe available')

    def return_channel(self, index):
        read, write, _ = self.channels[index]
        self.channels[index] = (read, write, False)

    def client_env(self, fds):
        env = os.environ.copy()
        if fds:
            env['PRI_CLIENT_PIPE'] = f'{fds[0]},{fds[1]},{self.proc.pid}'
        return env

    def call(self, message):
        with self.client(message) as client:
            return client.result()

    def request(self, message):
        from positional_run_index.__main__ import REPLY_TIMEOUT, json_bytes, read_frame, request
        if not self.pipe_mode:
            return request(self.port, message)
        from positional_run_index.local import Channel
        lane, fds = self.take_channel()
        try:
            channel = Channel(*fds, self.proc.pid)
            channel.sendall(json_bytes(message) + b'\n')
            return read_frame(channel, REPLY_TIMEOUT)
        finally:
            self.return_channel(lane)

    def arm(self, stage):
        (self.barriers / (stage + '.arm')).touch()

    def entered(self, stage):
        deadline = time.monotonic() + 10
        while not (self.barriers / (stage + '.entered')).exists():
            if time.monotonic() > deadline:
                raise TimeoutError(stage)
            time.sleep(.005)

    def release(self, stage):
        (self.barriers / (stage + '.release')).touch()


class Client:
    def __init__(self, service, message):
        self.service, self.message = service, message
        self.lane = None

    def __enter__(self):
        fds = ()
        if self.service.pipe_mode:
            self.lane, fds = self.service.take_channel()
        self.proc = spawn([*CLI, 'client', '--port', str(self.service.port or 0)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, env=self.service.client_env(fds), pass_fds=fds)
        try:
            self.proc.stdin.write(json.dumps(self.message, ensure_ascii=False).encode())
            self.proc.stdin.close()
            self.proc.stdin = None
            return self
        except BaseException:
            self.__exit__()
            raise

    def result(self):
        data, _ = self.proc.communicate(timeout=32)
        response = json.loads(data)
        if self.proc.returncode != (0 if response['ok'] else 1):
            raise RuntimeError(f'unexpected client exit: {self.proc.returncode}, {response}')
        return response

    def __exit__(self, *_):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.communicate(timeout=5)
        if self.lane is not None:
            self.service.return_channel(self.lane)


def replace(doc, text):
    return {'op': 'replace', 'id': doc, 'text': text}


def delete(doc):
    return {'op': 'delete', 'id': doc}


def mutate(*operations):
    return {'op': 'mutate', 'operations': list(operations)}


def query(*terms, mode='phrase', limit=64):
    return {'op': 'query', 'terms': list(terms), 'mode': mode, 'limit': limit}


@functools.lru_cache(maxsize=2048)
def words(text):
    normalized = unicodedata.normalize('NFKC', text).casefold()
    return tuple(re.findall(r'\w+', normalized))


class Oracle:
    def __init__(self):
        self.upper = 0
        self.docs = {}

    def advance(self, history, upper):
        if not self.upper <= upper <= len(history):
            raise AssertionError(f'invalid query revision {upper}')
        for rev in range(self.upper + 1, upper + 1):
            op = history[rev - 1]
            if op['op'] == 'delete':
                self.docs.pop(op['id'], None)
            else:
                sequence = words(op['text'])
                self.docs[op['id']] = (rev, sequence, set(sequence))
        self.upper = upper

    def expected(self, request):
        terms = tuple(words(term)[0] for term in request['terms'])
        needed = set(terms)
        found = []
        limit = request['limit']
        for doc, (rev, sequence, vocabulary) in sorted(self.docs.items()):
            if not needed <= vocabulary:
                continue
            row = {'id': doc, 'revision': rev}
            if request['mode'] == 'phrase':
                starts = [p for p in range(len(sequence) - len(terms) + 1)
                          if sequence[p:p + len(terms)] == terms]
                if not starts:
                    continue
                row['positions'] = starts
            found.append(row)
            if len(found) > limit:
                break
        return {'ok': True, 'upper': self.upper, 'matches': found[:limit], 'truncated': len(found) > limit}
