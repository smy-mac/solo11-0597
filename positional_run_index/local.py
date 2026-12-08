"""Inherited pipe transport for verification in environments without sockets."""
import os
import select
import time


class Channel:
    def __init__(self, read_fd, write_fd, peer=None):
        self.read_fd, self.write_fd, self.peer = read_fd, write_fd, peer
        self.timeout = 5

    def settimeout(self, timeout):
        self.timeout = timeout

    def recv(self, length):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            if select.select([self.read_fd], [], [], min(.05, max(0, deadline - time.monotonic())))[0]:
                return os.read(self.read_fd, length)
            if self.peer is not None:
                try:
                    os.kill(self.peer, 0)
                except ProcessLookupError:
                    raise ConnectionResetError('service process exited')
        raise TimeoutError('pipe read deadline')

    def sendall(self, data):
        deadline = time.monotonic() + self.timeout
        remaining = memoryview(data)
        while remaining:
            if not select.select([], [self.write_fd], [], max(0, deadline - time.monotonic()))[1]:
                raise TimeoutError('pipe write deadline')
            remaining = remaining[os.write(self.write_fd, remaining[:4096]):]
