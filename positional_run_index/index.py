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
from dataclasses import dataclass
from pathlib import Path

from .segment import (BUDGET, MAX_REV, NAME, Corrupt, Segment, require, write_segment)

FAN_IN = 4
MAX_SEGMENTS = 64
MAX_DOCS = 4096
MANIFEST_LIMIT = 32768
CAPACITY = BUDGET - 2 * MANIFEST_LIMIT
ACTIVE_LIMIT = CAPACITY // 2
TEMP_NAME = re.compile(r'\.tmp-(?:seg-[0-9a-f]{32}\.pri|manifest)')


class IndexErrorResponse(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def invalid(message):
    return IndexErrorResponse('invalid_request', message)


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


class Index:
    def __init__(self, directory, barriers=None):
        self.directory = Path(directory).resolve()
        self.barriers = Path(barriers) if barriers else None
        self.state = threading.Condition()
        self.writer = threading.Lock()
        self.pins, self.retired = {}, set()
        self.reserved = self.rejections = 0
        self.fault = None
        self.closing = False
        self.wake = True
        self.requested = self.completed = 0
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

    def sync(self, fd):
        os.fsync(fd)
        self.syncs += 1

    def build(self, level, upper, docs, rows, allowance, segment_sync=False):
        path = self.directory / f'seg-{uuid.uuid4().hex}.pri'
        temp = path.with_name('.tmp-' + path.name)
        write_segment(temp, docs, rows)
        require(temp.stat().st_size <= allowance, 'candidate exceeded reservation')
        os.replace(temp, path)
        if segment_sync:
            self.sync(self.dirfd)
        return Segment(path, level, upper)

    @dataclass
    class Pending:
        changes: dict
        docs: dict
        rows: list
        estimate: int
        first: int
        last: int
        segment: object
        done: threading.Event
        error: object = None

    def stage(self, validated):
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
        if (len(self.view.segments) >= MAX_SEGMENTS
                or sum(s.size for s in self.view.segments) + estimate > ACTIVE_LIMIT
                or not self.reserve(estimate)):
            self.capacity()
        pending = Index.Pending(changes, docs, rows, estimate, upper + 1,
                                upper + len(validated), None, threading.Event())
        self.queue.append(pending)
        return pending

    def mutate(self, operations):
        validated = list(batch(operations))
        with self.state:
            self.healthy()
            pending = self.stage(validated)
            if self.flushing:
                self.state.notify_all()
                while not pending.done.is_set():
                    self.healthy()
                    self.state.wait()
                return self.result(pending)
            self.flushing = True
        try:
            return self.flush(pending)
        except IndexErrorResponse as exc:
            with self.state:
                if pending.error is None:
                    pending.error = exc
                pending.done.set()
            raise
        except Exception as exc:
            with self.state:
                if pending.error is None:
                    pending.error = IndexErrorResponse(
                        'storage_error', f'write segment or manifest publication: {exc}')
                pending.done.set()
            raise

    def flush(self, first):
        batch = [first]
        while True:
            with self.state:
                entry = self.queue.pop(0)
                batch.append(entry)
                if self.barriers:
                    self.state.notify_all()
                    while self.queue:
                        self.state.wait()
                self.healthy()
                waves = list(batch)
                batch = []
            for pending in waves:
                pending.segment = self.build(0, pending.last, pending.docs, pending.rows,
                                             pending.estimate, True)
            try:
                self.own(waves, 'write')
            except Exception:
                return self.result(first)

    def own(self, batch, kind):
        """Publish one wave; all segments in it share one durable manifest publication."""
        first, last = batch[0], batch[-1]
        try:
            with self.state:
                self.healthy()
                current = self.view
                view = View(current.generation + 1, last.last, current.compactions,
                            (*current.segments, *(pending.segment for pending in batch)),
                            current.docs | {doc: value for pending in batch
                                            for doc, value in pending.docs.items()})
                self.write_manifest(view, kind)
                self.view = view
                for pending in batch:
                    self.reserved -= pending.estimate
            return view
        except Exception as exc:
            with self.state:
                if isinstance(exc, IndexErrorResponse):
                    error = exc
                else:
                    error = IndexErrorResponse('storage_error',
                                               f'write segment or manifest publication: {exc}')
                for pending in batch:
                    if pending.error is None:
                        pending.error = error
            raise
        finally:
            with self.state:
                for pending in batch:
                    pending.done.set()
                self.flushing = False
                self.wake = True
                self.state.notify_all()

    @staticmethod
    def result(pending):
        if pending.error is not None:
            raise pending.error
        return {'first_revision': pending.first, 'last_revision': pending.last}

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
                    'retired_bytes': sum(s.size for s in self.retired), 'capacity_rejections': self.rejections}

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
        self.release_files()
