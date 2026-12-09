"""Version 1 immutable segments. All fixed-width integers are big endian."""
import hashlib
import os
import re
import stat
import struct
from pathlib import Path

BUDGET = 192 << 20
SEGMENT_LIMIT = BUDGET // 2
HEADER = struct.Struct('>8sQQQQ32s')
MAGIC = b'PRIDX\x00\x01\x00'
OFFSET = struct.Struct('>Q')
ENTRY = struct.Struct('>QQI')
NAME = re.compile(r'seg-[0-9a-f]{32}\.pri')
MAX_REV = (1 << 63) - 1


class Corrupt(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Corrupt(message)


def uvar(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return result


def string(value):
    data = value.encode('utf-8')
    return uvar(len(data)) + data


class Range:
    def __init__(self, fd, start, end):
        self.fd, self.pos, self.end = fd, start, end
        self.buffer = b''
        self.base = start

    def take(self, length):
        require(0 <= length <= self.end - self.pos, 'truncated record')
        index = self.pos - self.base
        if index + length > len(self.buffer):
            self.base = self.pos
            self.buffer = os.pread(self.fd, min(max(4096, length), self.end - self.pos), self.pos)
            index = 0
        data = self.buffer[index:index + length]
        require(len(data) == length, 'short segment read')
        self.pos += length
        return data

    def number(self, maximum):
        value = 0
        for shift in range(0, 63, 7):
            byte = self.take(1)[0]
            value |= (byte & 127) << shift
            if byte < 128:
                require(value <= maximum and (shift == 0 or byte != 0), 'invalid varint')
                return value
        raise Corrupt('oversized varint')

    def text(self, maximum):
        length = self.number(maximum)
        require(length > 0, 'empty string')
        return self.take(length).decode('utf-8')

    def done(self):
        require(self.pos == self.end, 'trailing record bytes')


def write_segment(path, docs, rows, sync=os.fsync):
    """Rows stream in (term, id) order. Buffer only the encoded dictionary."""
    dictionary, offsets = bytearray(), bytearray()
    with path.open('xb+') as out:
        out.write(bytes(HEADER.size))
        out.write(uvar(len(docs)))
        for doc, (rev, deleted) in sorted(docs.items()):
            out.write(string(doc) + uvar(rev) + bytes([deleted]))
        posting_start = out.tell()
        term, start, count = None, posting_start, 0

        def finish_term():
            offsets.extend(OFFSET.pack(len(dictionary)))
            dictionary.extend(ENTRY.pack(start, out.tell() - start, count))
            dictionary.extend(string(term))

        for next_term, doc, rev, positions in rows:
            if next_term != term:
                if count:
                    finish_term()
                term, start, count = next_term, out.tell(), 0
            encoded = string(doc) + uvar(rev) + uvar(len(positions))
            previous = -1
            for pos in positions:
                encoded.extend(uvar(pos - previous))
                previous = pos
            out.write(encoded)
            count += 1
        if count:
            finish_term()
        dict_start = out.tell()
        out.write(dictionary)
        offsets_start = out.tell()
        out.write(offsets)
        end = out.tell()
        require(end <= SEGMENT_LIMIT, 'segment exceeds format limit')
        fields = (MAGIC, posting_start, dict_start, offsets_start, len(offsets) // OFFSET.size)
        prefix = HEADER.pack(*fields, bytes(32))[:-32]
        checksum = hashlib.sha256(prefix)
        out.seek(HEADER.size)
        while data := out.read(65536):
            checksum.update(data)
        out.seek(0)
        out.write(HEADER.pack(*fields, checksum.digest()))
        out.flush()
        sync(out.fileno())


class Segment:
    def __init__(self, path: Path, level, upper):
        self.path, self.level = path, level
        self.fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            info = os.fstat(self.fd)
            require(stat.S_ISREG(info.st_mode), 'invalid segment file type')
            self.size = info.st_size
            require(HEADER.size < self.size <= SEGMENT_LIMIT, 'invalid segment size')
            raw = os.pread(self.fd, HEADER.size, 0)
            magic, self.post, self.dictionary, self.offsets, self.terms, digest = HEADER.unpack(raw)
            require(magic == MAGIC, 'unsupported segment version')
            require(HEADER.size < self.post <= self.dictionary <= self.offsets <= self.size
                    and self.offsets + self.terms * OFFSET.size == self.size, 'invalid segment bounds')
            checksum = hashlib.sha256(raw[:-32])
            for start in range(HEADER.size, self.size, 65536):
                checksum.update(os.pread(self.fd, min(65536, self.size - start), start))
            require(checksum.digest() == digest, 'segment checksum mismatch')
            table = Range(self.fd, HEADER.size, self.post)
            self.docs = {}
            previous = ''
            for _ in range(table.number(4096)):
                doc, rev, flag = table.text(128), table.number(upper), table.number(1)
                require(doc > previous and rev > 0, 'invalid document order or revision')
                self.docs[doc] = (rev, bool(flag))
                previous = doc
            table.done()
            self.validate()
        except BaseException:
            self.close()
            raise

    def close(self):
        os.close(self.fd)

    def offset(self, index):
        if index == self.terms:
            return self.offsets
        value, = OFFSET.unpack(os.pread(self.fd, OFFSET.size, self.offsets + index * OFFSET.size))
        return self.dictionary + value

    def entry(self, index):
        start, end = self.offset(index), self.offset(index + 1)
        require(self.dictionary <= start < end <= self.offsets, 'invalid dictionary offset')
        reader = Range(self.fd, start, end)
        position, length, count = ENTRY.unpack(reader.take(ENTRY.size))
        term = reader.text(128)
        reader.done()
        require(self.post <= position < position + length <= self.dictionary and 0 < count <= 4096,
                'invalid posting range or count')
        return term, position, length, count

    def postings(self, entry):
        _, start, length, count = entry
        reader = Range(self.fd, start, start + length)
        for _ in range(count):
            doc, rev, size = reader.text(128), reader.number(MAX_REV), reader.number(256)
            positions, pos = [], -1
            require(size > 0, 'empty posting')
            for _ in range(size):
                delta = reader.number(256)
                pos += delta
                require(delta > 0 and pos < 256, 'invalid position')
                positions.append(pos)
            yield doc, rev, positions
        reader.done()

    def validate(self):
        require(self.offset(0) == self.dictionary, 'invalid dictionary start')
        previous_term, next_pos = '', self.post
        for index in range(self.terms):
            entry = self.entry(index)
            term, position, length, _ = entry
            require(term > previous_term and position == next_pos, 'unsorted term or posting gap')
            previous_term, next_pos = term, position + length
            previous_doc = ''
            for doc, rev, _ in self.postings(entry):
                require(doc > previous_doc and self.docs.get(doc) == (rev, False), 'invalid posting owner')
                previous_doc = doc
        require(next_pos == self.dictionary, 'unclaimed posting bytes')

    def lookup(self, term):
        low, high = 0, self.terms
        while low < high:
            middle = (low + high) // 2
            entry = self.entry(middle)
            if entry[0] == term:
                yield from self.postings(entry)
                return
            if entry[0] < term:
                low = middle + 1
            else:
                high = middle

    def rows(self):
        for index in range(self.terms):
            entry = self.entry(index)
            for doc, rev, positions in self.postings(entry):
                yield entry[0], doc, rev, positions
