import hashlib
import multiprocessing as mp
import os
import random
import tempfile
import time
from collections import Counter
from functools import partial
from itertools import islice


def read_lines(path):
    with open(path, "rb") as f:
        yield from f


def read_chunks(path, size=1 << 20):
    with open(path, "rb") as f:
        while chunk := f.read(size):
            yield chunk


def _run_stages(stages, items):
    for kind, fn in stages:
        if kind == "map":
            items = [fn(x) for x in items]
        else:
            items = [x for x in items if fn(x)]
    return items


def _split(iterator, size):
    while part := list(islice(iterator, size)):
        yield part


class Pipeline:
    def __init__(self, source, stages=()):
        self.source = source
        self.stages = tuple(stages)

    def map(self, fn):
        return Pipeline(self.source, self.stages + (("map", fn),))

    def filter(self, fn):
        return Pipeline(self.source, self.stages + (("filter", fn),))

    def run(self, workers=0, chunk=1024):
        parts = _split(iter(self.source), chunk)
        if workers == 0:
            for part in parts:
                yield from _run_stages(self.stages, part)
            return
        with mp.Pool(workers) as pool:
            for out in pool.imap(partial(_run_stages, self.stages), parts):
                yield from out

    def window(self, size, **kwargs):
        yield from _split(self.run(**kwargs), size)


def parse(line):
    ip, method, path, status, size = line.split()
    return {"ip": ip, "method": method, "path": path, "status": int(status), "bytes": int(size)}


def is_error(rec):
    return rec["status"] >= 500


def fingerprint(rec):
    key = f"{rec['ip']} {rec['path']}".encode()
    for _ in range(200):
        key = hashlib.sha256(key).digest()
    return rec["path"], key.hex()[:12]


def write_sample_log(path, n=200_000):
    rng = random.Random(0)
    paths = ["/", "/login", "/search", "/api/items", "/api/orders"]
    with open(path, "w") as f:
        for _ in range(n):
            status = rng.choices([200, 404, 500, 503], [90, 6, 3, 1])[0]
            f.write(f"10.0.{rng.randrange(256)}.{rng.randrange(256)} GET {rng.choice(paths)} "
                    f"{status} {rng.randrange(100, 50_000)}\n")


def server_errors(log):
    return (
        Pipeline(read_lines(log))
        .map(bytes.decode)
        .map(parse)
        .filter(is_error)
        .map(fingerprint)
    )


if __name__ == "__main__":
    log = os.path.join(tempfile.gettempdir(), "spool-sample.log")
    if not os.path.exists(log):
        write_sample_log(log)

    for workers in (0, 4):
        start = time.perf_counter()
        counts = Counter(path for path, _ in server_errors(log).run(workers=workers))
        print(f"workers={workers} errors={sum(counts.values())} {time.perf_counter() - start:.2f}s")
    print(dict(counts.most_common()))
