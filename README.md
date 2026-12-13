# spool

General-purpose streaming data engine in pure Python for processing files and streams
such as server logs, images, video and large binaries. It is not a model training tool.

A pipeline reads a source lazily, runs map and filter stages over it in chunks, optionally
across a pool of worker processes, and emits results in source order. `window(n)` groups
the output into fixed-size windows.

```python
from spool import Pipeline, read_lines

errors = (
    Pipeline(read_lines("access.log"))
    .map(bytes.decode)
    .map(parse)
    .filter(lambda r: r["status"] >= 500)
)
for rec in errors.run(workers=4):
    ...
```

`python spool.py` runs a demo that scans a generated access log for server errors.
