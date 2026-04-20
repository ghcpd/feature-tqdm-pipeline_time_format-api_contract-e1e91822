"""
Inserting `tqdm` as a "pipe" in a chain of coroutines.
Not to be confused with `asyncio.coroutine`.

Supports pipeline stage instrumentation: each stage tracks items
processed and can apply transformations with progress reporting.
"""
from functools import wraps

from tqdm.auto import tqdm
from tqdm.contrib import DummyTqdmFile, autonext, tqdm_pipe


def _sizeof(obj):
    """Return approximate size of an object for throughput tracking."""
    if isinstance(obj, (bytes, bytearray)):
        return len(obj)
    if isinstance(obj, str):
        return len(obj.encode('utf-8', errors='replace'))
    return 1


@autonext
def transform_pipe(target, func, **tqdm_kwargs):
    """
    Coroutine pipe that applies *func* to each item before forwarding.

    Parameters
    ----------
    target  : coroutine
        Next stage in the pipeline.
    func  : callable
        Transformation applied to every item.
    tqdm_kwargs  : dict, optional
        Passed to tqdm for progress display.
    """
    with tqdm(**tqdm_kwargs) as pbar:
        while True:
            obj = (yield)
            target.send(func(obj))
            pbar.update()


@autonext
def throughput_pipe(target, **tqdm_kwargs):
    """
    Coroutine pipe that tracks data throughput (bytes) via tqdm.

    Items are measured by :func:`_sizeof` and passed through unchanged.
    Useful for monitoring I/O-bound pipelines.

    Parameters
    ----------
    target  : coroutine
        Next stage in the pipeline.
    tqdm_kwargs  : dict, optional
        Overrides for tqdm (defaults: ``unit='B'``, ``unit_scale=True``,
        ``unit_divisor=1024``).
    """
    defaults = dict(unit='B', unit_scale=True, unit_divisor=1024)
    defaults.update(tqdm_kwargs)
    with tqdm(**defaults) as pbar:
        while True:
            obj = (yield)
            target.send(obj)
            pbar.update(_sizeof(obj))


def source(target, items=None):
    """Send *items* into the pipeline head *target*, then close it."""
    if items is None:
        items = ["foo", "bar", "baz", "pythonista", "python", "py"]
    for i in items:
        target.send(i)
    target.close()


@autonext
def grep(pattern, target):
    """Forward only items containing *pattern*."""
    while True:
        line = (yield)
        if pattern in line:
            target.send(line)


@autonext
def sink(file=None):
    """Terminal stage that writes items via `tqdm.write`."""
    while True:
        line = (yield)
        if file is not None:
            file.write(str(line) + "\n")
        else:
            tqdm.write(line)


if __name__ == "__main__":
    # Use the contrib tqdm_pipe for progress tracking
    source(
        tqdm_pipe(
            grep('python',
                 sink()),
            desc="pipeline"))
