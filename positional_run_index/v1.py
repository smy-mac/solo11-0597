"""Immutable version 1 segments: full document ID and revision per posting."""
import os

from .segment import (ENTRY, HEADER, MAGIC_V1, MAX_REV, OFFSET, SEGMENT_LIMIT,
                      Range, SegmentBase, hashlib, require, string, uvar)


def write_segment(path, docs, rows):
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
        fields = (MAGIC_V1, posting_start, dict_start, offsets_start, len(offsets) // OFFSET.size)
        prefix = HEADER.pack(*fields, bytes(32))[:-32]
        checksum = hashlib.sha256(prefix)
        out.seek(HEADER.size)
        while data := out.read(65536):
            checksum.update(data)
        out.seek(0)
        out.write(HEADER.pack(*fields, checksum.digest()))
        out.flush()
        os.fsync(out.fileno())


class SegmentV1(SegmentBase):
    MAGIC = MAGIC_V1

    def _read_doc_table(self, upper):
        table = Range(self.fd, HEADER.size, self.post)
        previous = ''
        for _ in range(table.number(4096)):
            doc, rev, flag = table.text(128), table.number(upper), table.number(1)
            require(doc > previous and rev > 0, 'invalid document order or revision')
            self.docs[doc] = (rev, bool(flag))
            previous = doc
        table.done()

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
