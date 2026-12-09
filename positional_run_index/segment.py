"""On-disk segment formats. All fixed-width integers are big endian.

Version 2 segments (``PRIDX\\0\\x02\\0``) identify documents by their implicit
document number: the document table is sorted by ID and its row index is the
docno, so postings encode a varint docno delta instead of repeating the full
document ID string and revision on every posting record. Version 1 segments
(``PRIDX\\0\\x01\\0``) remain fully readable so directories written by older
releases open without rewriting their active segments.
"""
import hashlib
import os
import re
import stat
import struct

BUDGET = 192 << 20
SEGMENT_LIMIT = BUDGET // 2
HEADER = struct.Struct('>8sQQQQ32s')
MAGIC_V1 = b'PRIDX\x00\x01\x00'
MAGIC_V2 = b'PRIDX\x00\x02\x00'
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


class SegmentBase:
    """Shared header handling, on-disk dictionary binary search and lifecycle."""

    MAGIC = None

    def __init__(self, path, level, upper):
        self.path, self.level = path, level
        self.fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            info = os.fstat(self.fd)
            require(stat.S_ISREG(info.st_mode), 'invalid segment file type')
            self.size = info.st_size
            require(HEADER.size < self.size <= SEGMENT_LIMIT, 'invalid segment size')
            raw = os.pread(self.fd, HEADER.size, 0)
            magic, self.post, self.dictionary, self.offsets, self.terms, digest = HEADER.unpack(raw)
            require(magic == self.MAGIC, 'unsupported segment version')
            require(HEADER.size < self.post <= self.dictionary <= self.offsets <= self.size
                    and self.offsets + self.terms * OFFSET.size == self.size, 'invalid segment bounds')
            checksum = hashlib.sha256(raw[:-32])
            for start in range(HEADER.size, self.size, 65536):
                checksum.update(os.pread(self.fd, min(65536, self.size - start), start))
            require(checksum.digest() == digest, 'segment checksum mismatch')
            self.docs = {}
            self._read_doc_table(upper)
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

    # Implemented by each format.
    def _read_doc_table(self, upper):
        raise NotImplementedError

    def postings(self, entry):
        raise NotImplementedError

    def validate(self):
        raise NotImplementedError

    def rows(self):
        for index in range(self.terms):
            entry = self.entry(index)
            for doc, rev, positions in self.postings(entry):
                yield entry[0], doc, rev, positions


def open_segment(path, level, upper):
    """Dispatch on the format magic without trusting the file name."""
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        magic = os.pread(fd, len(MAGIC_V2), 0)
    finally:
        os.close(fd)
    if magic == MAGIC_V2:
        from .v2 import SegmentV2
        return SegmentV2(path, level, upper)
    if magic == MAGIC_V1:
        from .v1 import SegmentV1
        return SegmentV1(path, level, upper)
    raise Corrupt('unsupported segment version')