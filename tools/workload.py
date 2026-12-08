"""Deterministic input generator and independent workload client process."""
import json
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from positional_run_index.__main__ import request
from tools.harness import delete, mutate, query, replace

SEED = 27183
RECORDS = 768
WIDTH = 64
BATCH = 16
HOT = ('hot', 'warm', 'echo', 'near')
BACKGROUND = tuple(f'w{i:02}' for i in range(48))


def generate():
    rng = random.Random(SEED)

    def text(index):
        words = [rng.choice(HOT if rng.randrange(4) == 0 else BACKGROUND) for _ in range(WIDTH)]
        if index % 3 == 0:
            words[8:11] = ['echo'] * 3
        if index % 23 == 0:
            words[32:34] = ['rare', 'signal']
        return ' '.join(words)

    ids = [f'doc-{i:04}' for i in range(RECORDS)]
    initial = [replace(doc, text(i)) for i, doc in enumerate(ids)]
    order = ids[:]
    rng.shuffle(order)
    updates = []
    for group in range(RECORDS // BATCH):
        start = group * BATCH
        resurrect = order[start - 4:start] if group else []
        replacements = resurrect + order[start:start + 12 - len(resurrect)]
        operations = [replace(doc, text(group * 12 + n)) for n, doc in enumerate(replacements)]
        updates.append(mutate(*operations, *(delete(doc) for doc in order[start + 12:start + 16])))
    phrase = [('echo', 'echo'), ('rare', 'signal'), ('hot', 'warm'), ('near', 'hot', 'near'), ('missing',)]
    all_terms = [('hot', 'warm'), ('rare', 'signal'), ('near', 'echo', 'w01'), ('w08', 'w17'), ('missing', 'hot')]
    probes = []
    for i in range(RECORDS):
        mode = 'all' if i % 2 == 0 else 'phrase'
        terms = rng.choice(all_terms if mode == 'all' else phrase)
        probes.append(query(*terms, mode=mode, limit=rng.choice((1, 8, 16, 64))))
    return initial, updates, probes


def client(port, root, role):
    _, updates, queries = generate()
    (root / (role + '.ready')).touch()
    deadline = time.monotonic() + 15
    start = root / 'start'
    while not start.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError('workload start barrier')
        time.sleep(.001)
    with (root / (role + '.jsonl')).open('w') as out:
        for i, message in enumerate(updates if role == 'writer' else queries, 1):
            begin = time.monotonic_ns()
            result = request(port, message)
            end = time.monotonic_ns()
            if not result['ok']:
                raise RuntimeError(result)
            entry = {'begin': begin, 'end': end, 'response': result}
            if role == 'writer' and i % 8 == 0 and i < len(updates):
                status = request(port, {'op': 'status'})
                if not status['ok']:
                    raise RuntimeError(status)
                entry['observed_compactions'] = status['compactions']
            print(json.dumps(entry), file=out)


if __name__ == '__main__':
    client(int(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
