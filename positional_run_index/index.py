"""Snapshots, durable publication, and the background merge worker."""
import contextlib
import fcntl
import hashlib
import heapq
import json
import os
import re
import stat
import threading
import time
import unicodedata
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

from .segment import (BUDGET, MAX_REV, NAME, Corrupt, Segment, require, write_segment)

FAN_IN = 4
MAX_SEGMENTS = 64
MAX_DOCS = 4096
MANIFEST_LIMIT = 32768
CAPACITY = BUDGET - 2 * MANIFEST_LIMIT
ACTIVE_LIMIT = CAPACITY // 2
# Parked wait-batches are application-layer queue entries, like the 16 queued
# connections accepted by the TCP front end.
MAX_WAITING = 16
WAIT_MS_MAX = 600_000
WAIT_PUMP_INTERVAL = 0.2
TEMP_NAME = re.compile(r'\.tmp-(?:seg-[0-9a-f]{32}\.pri|manifest)')


class IndexErrorResponse(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def invalid(message):
    return IndexErrorResponse('invalid_request', message)


def parse_wait_ms(value):
    """Validate the optional mutate wait budget. Returns milliseconds or None."""
    if value is None:
        return None
    if type(value) is not int or isinstance(value, bool):
        raise invalid('wait_ms must be a non-negative integer number of milliseconds')
    if value < 0 or value > WAIT_MS_MAX:
        raise invalid(f'wait_ms must be between 0 and {WAIT_MS_MAX} milliseconds')
    return value


class _SlotFull(Exception):
    """Internal signal: the active segment count is at the hard cap."""


def tokens(text):
    normalized = unicodedata.normalize('NFKC', text).casefold()
    current = []
    for char in normalized:
        if char == '_' or unicodedata.category(char)[0] in ('L', 'N'):
            current.append(char)
        elif current:
            yield ''.join(current)
            current.clear()
    if current:
        yield ''.join(current)


def checked_text(value, maximum, label, empty=False):
    if not isinstance(value, str) or (not empty and not value):
        raise invalid(f'invalid {label}')
    try:
        if len(value.encode('utf-8')) <= maximum:
            return value
    except UnicodeEncodeError:
        raise invalid(f'invalid Unicode in {label}') from None
    raise invalid(f'{label} exceeds {maximum} UTF-8 bytes')


def batch(operations):
    if not isinstance(operations, list) or not 1 <= len(operations) <= 16:
        raise invalid('operations must contain 1–16 items')
    for op in operations:
        if not isinstance(op, dict) or op.get('op') not in ('replace', 'delete'):
            raise invalid('expected replace or delete operation')
        doc = checked_text(op.get('id'), 128, 'id')
        if op['op'] == 'delete':
            yield doc, None
        else:
            words = list(tokens(checked_text(op.get('text'), 8192, 'text', empty=True)))
            if len(words) > 256:
                raise invalid('text exceeds 256 positions')
            for word in words:
                checked_text(word, 128, 'term')
            yield doc, words


def query_args(terms, mode, limit):
    if not isinstance(terms, list) or not 1 <= len(terms) <= 8:
        raise invalid('terms must contain 1–8 items')
    if mode not in ('all', 'phrase') or type(limit) is not int or not 1 <= limit <= 64:
        raise invalid('expected all or phrase and a limit of 1–64')
    words = []
    for value in terms:
        normalized = list(tokens(checked_text(value, 8192, 'query element')))
        if len(normalized) != 1:
            raise invalid('each query element must normalize to one term')
        words.append(checked_text(normalized[0], 128, 'term'))
    return words


def json_bytes(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=True, allow_nan=False).encode()


def latest(segments):
    docs = {}
    for segment in segments:
        for doc, value in segment.docs.items():
            if doc not in docs or value[0] > docs[doc][0]:
                docs[doc] = value
    return docs


@dataclass(frozen=True)
class View:
    generation: int
    upper: int
    compactions: int
    segments: tuple
    docs: dict


@dataclass
class WaitTicket:
    seq: int
    validated: list
    deadline: float
    reply: object = None
    state: str = 'waiting'
    result: dict = None
    exc: Exception = None
    event: threading.Event = field(default_factory=threading.Event)


class Index:
    def __init__(self, directory, barriers=None, max_waiting=MAX_WAITING):
        self.directory = Path(directory).resolve()
        self.barriers = Path(barriers) if barriers else None
        self.max_waiting = max_waiting
        self.state = threading.Condition()
        self.writer = threading.Lock()
        self.pins, self.retired = {}, set()
        self.reserved = self.rejections = 0
        self.fault = None
        self.closing = False
        self.wake = True
        self.requested = self.completed = 0
        self.waiters = deque()
        self.wait_seq = 0
        self.wait_committed = self.wait_timeouts = 0
        self.view = None
        self.owner = self.dirfd = None
        try:
            missing = []
            ancestor = self.directory
            while not ancestor.exists():
                missing.append(ancestor)
                ancestor = ancestor.parent
            self.directory.mkdir(parents=True, exist_ok=True)
            for entry in reversed(missing):
                parent = os.open(entry.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(parent)
                finally:
                    os.close(parent)
            lockfd = os.open(self.directory / 'LOCK', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            self.owner = os.fdopen(lockfd, 'a+b')
            require(stat.S_ISREG(os.fstat(lockfd).st_mode), 'invalid lock file')
            try:
                fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise IndexErrorResponse('directory_locked', 'another process owns this directory') from None
            self.dirfd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            self.view = self.recover()
            self.worker = threading.Thread(target=self.background, name='compaction', daemon=True)
            self.worker.start()
            self.pump = threading.Thread(target=self.wait_pump, name='wait-pump', daemon=True)
            self.pump.start()
        except IndexErrorResponse:
            self.release_files()
            raise
        except Exception as exc:
            self.release_files()
            raise IndexErrorResponse('open_failed', f'recovery: {type(exc).__name__}: {exc}') from exc

    def recover(self):
        root = self.directory / 'MANIFEST'
        if not os.path.lexists(root):
            require(not any(NAME.fullmatch(p.name) for p in self.directory.iterdir()),
                    'manifest missing with published segment files')
            (self.directory / '.tmp-manifest').unlink(missing_ok=True)
            self.write_manifest(View(0, 0, 0, (), {}))
        fd = os.open(root, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, 'rb') as handle:
            require(stat.S_ISREG(os.fstat(fd).st_mode), 'invalid manifest file type')
            data = handle.read(MANIFEST_LIMIT + 1)
        require(len(data) <= MANIFEST_LIMIT, 'manifest too large')
        magic, checksum, payload = data.split(b'\n', 2)
        require(magic == b'PRIM1' and hashlib.sha256(payload).hexdigest().encode() == checksum,
                'invalid manifest version or checksum')
        value = json.loads(payload)
        generation, upper, compactions = (value[k] for k in ('generation', 'upper', 'compactions'))
        require(all(type(n) is int and 0 <= n <= MAX_REV for n in (generation, upper, compactions))
                and compactions <= generation, 'invalid manifest counters')
        segments, names = [], set()
        try:
            rows = value['segments']
            require(isinstance(rows, list) and len(rows) <= MAX_SEGMENTS, 'invalid segment count')
            for name, level in rows:
                require(isinstance(name, str) and NAME.fullmatch(name) and name not in names
                        and type(level) is int and 0 <= level <= 2, 'invalid segment reference')
                segments.append(Segment(self.directory / name, level, upper))
                names.add(name)
            docs = latest(segments)
            require(len(docs) <= MAX_DOCS and max((r for r, _ in docs.values()), default=0) == upper
                    and sum(s.size for s in segments) <= ACTIVE_LIMIT, 'invalid manifest state')
            for path in self.directory.iterdir():
                if path.name not in names and (NAME.fullmatch(path.name) or TEMP_NAME.fullmatch(path.name)):
                    path.unlink()
            os.fsync(self.dirfd)
            return View(generation, upper, compactions, tuple(segments), docs)
        except BaseException:
            for segment in segments:
                segment.close()
            raise

    def write_manifest(self, view, operation=None):
        payload = json_bytes({'generation': view.generation, 'upper': view.upper,
                              'compactions': view.compactions,
                              'segments': [[s.path.name, s.level] for s in view.segments]})
        temp = self.directory / '.tmp-manifest'
        with temp.open('xb') as out:
            out.write(b'PRIM1\n' + hashlib.sha256(payload).hexdigest().encode() + b'\n' + payload)
            out.flush()
            os.fsync(out.fileno())
        if operation:
            self.pause(operation + '_before_manifest')
        os.replace(temp, self.directory / 'MANIFEST')
        os.fsync(self.dirfd)
        if operation:
            self.pause(operation + '_after_durable')

    def pause(self, stage):
        if self.barriers is None:
            return
        arm = self.barriers / (stage + '.arm')
        entered = self.barriers / (stage + '.entered')
        try:
            arm.rename(entered)
        except FileNotFoundError:
            return
        deadline = time.monotonic() + 20
        while not (self.barriers / (stage + '.release')).exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f'test barrier {stage}')
            time.sleep(.005)

    def healthy(self):
        if self.fault:
            raise IndexErrorResponse('unavailable', self.fault)

    def fail(self, stage, exc):
        with self.state:
            self.fault = f'{stage}: {type(exc).__name__}: {exc}'
            self.state.notify_all()
        return IndexErrorResponse('storage_error', self.fault)

    def reserve(self, estimate):
        space = sum(s.size for s in (*self.view.segments, *self.retired))
        if space + self.reserved + estimate > CAPACITY:
            return False
        self.reserved += estimate
        return True

    def capacity(self):
        self.rejections += 1
        raise IndexErrorResponse('capacity', 'document, revision, segment or disk capacity reached')

    def build(self, level, upper, docs, rows, allowance):
        path = self.directory / f'seg-{uuid.uuid4().hex}.pri'
        temp = path.with_name('.tmp-' + path.name)
        write_segment(temp, docs, rows)
        require(temp.stat().st_size <= allowance, 'candidate exceeded reservation')
        os.replace(temp, path)
        os.fsync(self.dirfd)
        return Segment(path, level, upper)

    def mutate(self, operations, wait_ms=None):
        """Commit one validated ordered batch.

        Without ``wait_ms`` the historical behavior is preserved: a full segment
        cap or disk budget raises ``capacity`` immediately.  With a millisecond
        budget the batch is parked server-side and committed by the wait pump as
        soon as a compaction frees an active segment slot; the call blocks until
        the batch is committed or the budget expires (``timeout``).
        """
        validated = list(batch(operations))
        budget = parse_wait_ms(wait_ms)
        if budget is None:
            return self._commit_batch(validated)
        ticket = self._enqueue_wait(validated, budget)
        ticket.event.wait()
        if ticket.exc is not None:
            raise ticket.exc
        return ticket.result

    def submit_wait(self, operations, wait_ms, reply=None):
        """Validate and park a wait-batch. Returns the pending ticket immediately;
        the server delivers the terminal response through ``reply`` from the pump."""
        validated = list(batch(operations))
        budget = parse_wait_ms(wait_ms)
        if budget is None:
            raise invalid('wait_ms must be a non-negative integer')
        return self._enqueue_wait(validated, budget, reply=reply)

    def _enqueue_wait(self, validated, budget_ms, reply=None):
        ticket = WaitTicket(seq=0, validated=validated,
                            deadline=time.monotonic() + budget_ms / 1000.0, reply=reply)
        with self.state:
            self.healthy()
            if len(self.waiters) >= self.max_waiting:
                raise IndexErrorResponse('busy', 'waiting write queue full')
            self.wait_seq += 1
            ticket.seq = self.wait_seq
            self.waiters.append(ticket)
            self.state.notify_all()
        return ticket

    def _complete_ticket(self, ticket, result=None, exc=None):
        with self.state:
            if ticket.state != 'waiting':
                return
            if exc is None:
                ticket.state, ticket.result = 'done', result
                self.wait_committed += 1
            else:
                ticket.state = 'timeout' if getattr(exc, 'code', None) == 'timeout' else 'failed'
                ticket.exc = exc
                if ticket.state == 'timeout':
                    self.wait_timeouts += 1
            try:
                self.waiters.remove(ticket)
            except ValueError:
                pass
            ticket.event.set()
            self.state.notify_all()
        if ticket.reply is not None:
            try:
                ticket.reply(ticket)
            except Exception:
                pass

    def wait_pump(self):
        """Single committer for parked wait-batches.

        Budget time is measured from after request validation (the ticket deadline).
        The wait only covers the active-segment-count gate; once a batch passes the
        gate its commit follows the ordinary success/storage/disconnect semantics.
        """
        while True:
            try:
                with self.state:
                    if self.closing:
                        return
                    now = time.monotonic()
                    expired = [ticket for ticket in self.waiters
                               if ticket.state == 'waiting' and ticket.deadline <= now]
                for ticket in expired:
                    self._complete_ticket(
                        ticket, exc=IndexErrorResponse(
                            'timeout', 'wait_ms budget exhausted while waiting for a segment slot'))
                with self.state:
                    if self.closing:
                        return
                    if not self.waiters:
                        self.state.wait(timeout=WAIT_PUMP_INTERVAL)
                        continue
                    ticket = self.waiters[0]
                    if ticket.state != 'waiting':
                        self.waiters.popleft()
                        continue
                try:
                    result = self._commit_batch(ticket.validated, waitable=True)
                except _SlotFull:
                    with self.state:
                        if self.closing:
                            return
                        remaining = ticket.deadline - time.monotonic()
                        if remaining > 0:
                            self.state.wait(timeout=min(WAIT_PUMP_INTERVAL, remaining))
                    continue
                except IndexErrorResponse as exc:
                    self._complete_ticket(ticket, exc=exc)
                except Exception as exc:
                    self._complete_ticket(
                        ticket, exc=IndexErrorResponse(
                            'storage_error', f'wait commit: {type(exc).__name__}: {exc}'))
                else:
                    self._complete_ticket(ticket, result=result)
            except Exception as exc:  # never let the pump die and strand waiters
                try:
                    self.fail('wait pump', exc)
                except Exception:
                    pass
                with self.state:
                    for ticket in list(self.waiters):
                        self._complete_ticket(
                            ticket, exc=IndexErrorResponse('unavailable', f'wait pump failure: {exc}'))
                time.sleep(0.05)

    def _commit_batch(self, validated, waitable=False):
        with self.writer:
            with self.state:
                self.healthy()
                upper = self.view.upper
                if (len(self.view.docs.keys() | {doc for doc, _ in validated}) > MAX_DOCS
                        or upper + len(validated) > MAX_REV):
                    self.capacity()
            changes = {doc: (upper + index, words)
                       for index, (doc, words) in enumerate(validated, 1)}
            docs, rows = {}, []
            estimate = 128
            for doc, (rev, words) in changes.items():
                docs[doc] = rev, words is None
                id_bytes = len(doc.encode())
                estimate += id_bytes + 16
                positions = {}
                for pos, word in enumerate(words or ()):
                    positions.setdefault(word, []).append(pos)
                for word, hits in positions.items():
                    rows.append((word, doc, rev, hits))
                    estimate += len(word.encode()) + id_bytes + 48 + 2 * len(hits)
            rows.sort()
            with self.state:
                if len(self.view.segments) >= MAX_SEGMENTS:
                    # Waiting is scoped to the segment-count gate only.
                    if waitable:
                        raise _SlotFull()
                    self.capacity()
                if (sum(s.size for s in self.view.segments) + estimate > ACTIVE_LIMIT
                        or not self.reserve(estimate)):
                    self.capacity()
            segment = None
            try:
                end = upper + len(validated)
                segment = self.build(0, end, docs, rows, estimate)
                with self.state:
                    self.healthy()
                    current = self.view
                    view = View(current.generation + 1, end, current.compactions,
                                (*current.segments, segment), current.docs | docs)
                    self.write_manifest(view, 'write')
                    self.view = view
                    segment = None
                    self.reserved -= estimate
                    self.wake = True
                    self.state.notify_all()
                return {'first_revision': upper + 1, 'last_revision': end}
            except Exception as exc:
                if segment:
                    segment.close()
                raise self.fail('write segment or manifest publication', exc) from exc

    @contextlib.contextmanager
    def snapshot(self):
        with self.state:
            self.healthy()
            view = self.view
            for segment in view.segments:
                self.pins[segment] = self.pins.get(segment, 0) + 1
        try:
            yield view
        finally:
            with self.state:
                for segment in view.segments:
                    self.pins[segment] -= 1
                    if not self.pins[segment]:
                        del self.pins[segment]
                try:
                    self.reap()
                except OSError as exc:
                    raise self.fail('retired segment cleanup', exc) from exc

    def reap(self):
        for segment in self.retired.difference(self.pins):
            segment.path.unlink()
            segment.close()
            self.retired.remove(segment)
            self.wake = True
            self.state.notify_all()

    def query(self, terms, mode='all', limit=64):
        words = query_args(terms, mode, limit)
        try:
            with self.snapshot() as view:
                self.pause('query_snapshot')
                result = self.search(view, words, mode, limit)
                with self.state:
                    self.healthy()
                return result
        except (OSError, Corrupt) as exc:
            raise self.fail('query posting read', exc) from exc

    @staticmethod
    def search(view, words, mode, limit):
        def visible(term):
            rows = heapq.merge(*(s.lookup(term) for s in view.segments), key=lambda row: row[0])
            for doc, rev, positions in rows:
                if view.docs.get(doc) == (rev, False):
                    yield doc, rev, positions

        distinct = list(dict.fromkeys(words))
        others = {term: iter(visible(term)) for term in distinct[1:]}
        cursors = {term: next(stream, None) for term, stream in others.items()}
        results = []
        for doc, rev, positions in visible(words[0]):
            if any(row is None for row in cursors.values()):
                break
            hits = {words[0]: positions}
            for term, stream in others.items():
                row = cursors[term]
                while row is not None and row[0] < doc:
                    row = next(stream, None)
                cursors[term] = row
                if row is None or row[0] != doc:
                    break
                hits[term] = row[2]
            if len(hits) != len(distinct):
                continue
            result = {'id': doc, 'revision': rev}
            if mode == 'phrase':
                position_sets = {term: set(values) for term, values in hits.items()}
                starts = [p for p in positions
                          if all(p + i in position_sets[term] for i, term in enumerate(words[1:], 1))]
                if not starts:
                    continue
                result['positions'] = starts
            if len(results) == limit:
                return {'upper': view.upper, 'matches': results, 'truncated': True}
            results.append(result)
        return {'upper': view.upper, 'matches': results, 'truncated': False}

    def select(self):
        for level in (2, 1, 0):
            candidates = tuple(s for s in self.view.segments if s.level == level)
            if len(candidates) >= FAN_IN:
                return min(level + 1, 2), candidates[:FAN_IN]
        return None

    def background(self):
        while True:
            with self.state:
                self.state.wait_for(lambda: self.wake or self.closing or self.fault)
                if self.closing or self.fault:
                    return
                self.wake = False
                work = self.select()
                if work:
                    level, inputs = work
                    allowance = sum(s.size for s in inputs)
                    if not self.reserve(allowance):
                        work = None
                if not work:
                    self.completed = self.requested
                    self.state.notify_all()
                    continue
                upper = self.view.upper
            output = None
            try:
                self.pause('compact_selected')
                docs = latest(inputs)
                rows = heapq.merge(*(s.rows() for s in inputs), key=lambda row: (row[0], row[1]))
                winners = (row for row in rows if docs[row[1]] == (row[2], False))
                output = self.build(level, upper, docs, winners, allowance)
                with self.state:
                    self.healthy()
                    current = self.view
                    if all(s in current.segments for s in inputs):
                        remaining = tuple(s for s in current.segments if s not in inputs)
                        view = View(current.generation + 1, current.upper, current.compactions + 1,
                                    (*remaining, output), current.docs)
                        self.write_manifest(view, 'compact')
                        self.view = view
                        self.retired.update(inputs)
                        output = None
                        self.reap()
                        self.state.notify_all()
                    else:
                        output.path.unlink()
                        output.close()
                        output = None
                    self.reserved -= allowance
                    self.wake = True
            except Exception as exc:
                if output:
                    output.close()
                self.fail('compaction segment, manifest or cleanup', exc)
                return

    def compact(self):
        with self.state:
            self.healthy()
            self.requested += 1
            ticket = self.requested
            self.wake = True
            self.state.notify_all()
            if not self.state.wait_for(lambda: self.completed >= ticket or self.fault, timeout=25):
                raise IndexErrorResponse('timeout', 'compaction still pending')
            self.healthy()
            return self.status()

    def status(self):
        with self.state:
            self.healthy()
            view = self.view
            layers = [[s.size for s in view.segments if s.level == level] for level in range(3)]
            return {'generation': view.generation, 'upper': view.upper,
                    'compactions': view.compactions,
                    'levels': [{'segments': len(layer), 'bytes': sum(layer)} for layer in layers],
                    'retired_bytes': sum(s.size for s in self.retired), 'capacity_rejections': self.rejections,
                    'waiting_writers': len(self.waiters),
                    'waiting_limit': self.max_waiting,
                    'waiting_committed': self.wait_committed,
                    'waiting_timeouts': self.wait_timeouts}

    def release_files(self):
        if self.view:
            for segment in (*self.view.segments, *self.retired):
                segment.close()
        if self.dirfd is not None:
            os.close(self.dirfd)
        if self.owner is not None:
            self.owner.close()

    def close(self):
        with self.state:
            self.closing = True
            self.state.notify_all()
        self.worker.join()
        self.pump.join(timeout=2)
        self.release_files()
