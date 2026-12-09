"""Immutable version 2 segments.

Documents are identified by docno, the implicit zero-based row index of the
ID-sorted document table. Each posting record stores a strictly positive
varint docno delta relative to the term's previous record (the first is
``docno + 1``), followed by the position count and strictly increasing
positive position deltas. No document ID strings or revisions are repeated in
the posting region, and term lookups stream one buffered posting range at a
time instead of materializing the segment's positions.
"""
import os

from .segment import (ENTRY, HEADER, MAGIC_V2, OFFSET, SEGMENT_LIMIT,
                      Range, SegmentBase, hashlib, require, string, uvar)


def write_segment(path, docs, rows):
    """Rows stream in (term, id) order. Buffer only the encoded dictionary."""
    ordered = sorted(docs)
    docnos = {doc: index for index, doc in enumerate(ordered)}
    dictionary, offsets = bytearray(), bytearray()
    with path.open('xb+') as out:
        out.write(bytes(HEADER.size))
        out.write(uvar(len(ordered)))
        for doc in ordered:
            rev, deleted = docs[doc]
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
                previous_docno = -1
            docno = docnos[doc]
            encoded = bytearray()
            encoded.extend(uvar(docno - previous_docno))
            previous_docno = docno
            encoded.extend(uvar(len(positions)))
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
        fields = (MAGIC_V2, posting_start, dict_start, offsets_start, len(offsets) // OFFSET.size)
        prefix = HEADER.pack(*fields, bytes(32))[:-32]
        checksum = hashlib.sha256(prefix)
        out.seek(HEADER.size)
        while data := out.read(65536):
            checksum.update(data)
        out.seek(0)
        out.write(HEADER.pack(*fields, checksum.digest()))
        out.flush()
        os.fsync(out.fileno())


class SegmentV2(SegmentBase):
    MAGIC = MAGIC_V2

    def _read_doc_table(self, upper):
        table = Range(self.fd, HEADER.size, self.post)
        self.order = []
        previous = ''
        for _ in range(table.number(4096)):
            doc = table.text(128)
            rev, flag = table.number(upper), table.number(1)
            require(doc > previous and rev > 0, 'invalid document order or revision')
            self.docs[doc] = (rev, bool(flag))
            self.order.append(doc)
            previous = doc
        table.done()

    def _records(self, entry):
        """Yield (docno, positions), streaming the posting range from disk."""
        _, start, length, count = entry
        reader = Range(self.fd, start, start + length)
        docno = -1
        for _ in range(count):
            delta = reader.number(len(self.order))
            require(delta > 0, 'invalid document number delta')
            docno += delta
            require(docno < len(self.order), 'posting document number out of range')
            size = reader.number(256)
            require(size > 0, 'empty posting')
            positions, pos = [], -1
            for _ in range(size):
                step = reader.number(256)
                pos += step
                require(step > 0 and pos < 256, 'invalid position')
                positions.append(pos)
            yield docno, positions
        reader.done()

    def postings(self, entry):
        for docno, positions in self._records(entry):
            doc = self.order[docno]
            rev, deleted = self.docs[doc]
            require(not deleted, 'invalid posting owner')
            yield doc, rev, positions

    def validate(self):
        require(self.offset(0) == self.dictionary, 'invalid dictionary start')
        previous_term, next_pos = '', self.post
        for index in range(self.terms):
            entry = self.entry(index)
            term, position, length, _ = entry
            require(term > previous_term and position == next_pos, 'unsorted term or posting gap')
            previous_term, next_pos = term, position + length
            previous_docno = -1
            for docno, _positions in self._records(entry):
                require(docno > previous_docno, 'unsorted posting document')
                previous_docno = docno
                require(not self.docs[self.order[docno]][1], 'invalid posting owner')
        require(next_pos == self.dictionary, 'unclaimed posting bytes')
